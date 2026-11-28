package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/ftpstore"
	"github.com/yakugate/yakugate/internal/platform/logging"
	"github.com/yakugate/yakugate/internal/restorereq"
)

// The daily backup to the backup server (customer scope NF-05/06, Saleem 18 Nov
// 2026). At each UTC day change the day that just ended is sent to ONE
// server (SFTP, FTPS or FTP: internal/ftpstore): each company's day tables
// of the hot store (<kind>_<company>_<YYYYMMDD>), dumped as a full backup
// dumps them (bodies sealed with the gateway key), and/or as CSV, with a
// MANIFEST.json sent last. A day missed while the gateway was down, or one
// that failed, is sent later, oldest first, within the catch-up days.
// day_backups (config store, config/0185) says what was sent.
//
// It runs inside the backup role's Step, which holds the gateway-wide lease:
// one deployment sends. One company-day per Step, so a restore waiting is
// never held up behind a whole night of days.

// daySetup is the YAKU_FTP_* and YAKU_RESTORE_* settings.
type daySetup struct {
	ftp      ftpstore.Settings
	problem  error // the settings cannot be used: nothing is sent or restored
	format   string
	kinds    []string
	grace    time.Duration
	catchup  int
	keep     time.Duration
	warnings []string
}

// readDaySetup reads the settings through get (os.Getenv).
func readDaySetup(get func(string) string, resolve func(string) (string, error)) daySetup {
	s := daySetup{format: FormatDump, kinds: restorereq.Kinds, grace: 30 * time.Minute, catchup: 7, keep: 24 * time.Hour}
	s.ftp, s.problem = ftpstore.FromEnv(get, resolve)
	if s.problem == nil {
		s.warnings = s.ftp.Warnings()
	}
	bad := func(err error) {
		if s.problem == nil {
			s.problem = err
		}
	}
	if v := strings.ToLower(strings.TrimSpace(get("YAKU_FTP_BACKUP_FORMAT"))); v != "" {
		switch v {
		case FormatDump, FormatCSV, FormatBoth:
			s.format = v
		default:
			bad(fmt.Errorf("YAKU_FTP_BACKUP_FORMAT %q is not dump, csv or both", v))
		}
	}
	if v := strings.TrimSpace(get("YAKU_FTP_BACKUP_KINDS")); v != "" {
		k, err := restorereq.CleanKinds(strings.Split(v, ","))
		if err != nil {
			bad(fmt.Errorf("YAKU_FTP_BACKUP_KINDS: %v", err))
		} else {
			s.kinds = k
		}
	}
	num := func(key string, min, max int, set func(int)) {
		v := strings.TrimSpace(get(key))
		if v == "" {
			return
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < min || n > max {
			bad(fmt.Errorf("%s %q is not a whole number from %d to %d", key, v, min, max))
			return
		}
		set(n)
	}
	num("YAKU_FTP_BACKUP_GRACE_MIN", 0, 24*60-1, func(n int) { s.grace = time.Duration(n) * time.Minute })
	num("YAKU_FTP_BACKUP_CATCHUP_DAYS", 1, restorereq.MaxHotDays, func(n int) { s.catchup = n })
	num("YAKU_RESTORE_KEEP_HOURS", 1, 24*30, func(n int) { s.keep = time.Duration(n) * time.Hour })
	return s
}

// usable says the backup server can be used: named, and its settings good.
func (s daySetup) usable() bool { return s.ftp.Enabled() && s.problem == nil }

// The day push's timing.
const (
	// planEvery: how often the days to send are looked for while none waits.
	planEvery = 5 * time.Minute
	// dayRetryFirst, dayRetryMax: the wait after a failed send, doubling
	// with each try.
	dayRetryFirst = 15 * time.Minute
	dayRetryMax   = 12 * time.Hour
)

// dayRetryWait is the wait before the next send after tries failed ones.
func dayRetryWait(tries int) time.Duration {
	w := dayRetryFirst
	for i := 1; i < tries && w < dayRetryMax; i++ {
		w *= 2
	}
	if w > dayRetryMax {
		w = dayRetryMax
	}
	return w
}

// dayItem is one company's day waiting to be sent.
type dayItem struct {
	day     time.Time
	company int64
	tables  []string // name order
	tries   int      // failed sends so far
}

// dayPush sends the company-days.
type dayPush struct {
	log  *logging.Logger
	set  daySetup
	dial func(ctx context.Context) (ftpstore.Client, error)
	rows dal.DayBackups
	// hot is the hot store as a backup reads it (a fresh reader each call).
	hot func() dal.TableReads
	// dump writes one table's rows (the role's dumpTable: bodies sealed).
	dump   func(ctx context.Context, db dal.TableReads, table, path string) (int, error)
	sealed func() bool
	root   string // local folder the files are made in before they are sent
	now    func() time.Time

	kinds  map[string]bool
	plan   []dayItem
	planAt time.Time

	mu   sync.Mutex
	stat dayStat
}

// dayStat is what the monitoring shows of the day push.
type dayStat struct {
	lastDayDone string
	failedDays  int
	nextTryAt   time.Time
	lastError   string
}

func newDayPush(log *logging.Logger, set daySetup, rows dal.DayBackups, hot func() dal.TableReads,
	dump func(ctx context.Context, db dal.TableReads, table, path string) (int, error), sealed func() bool, root string) *dayPush {
	d := &dayPush{log: log, set: set, rows: rows, hot: hot, dump: dump, sealed: sealed, root: root,
		now: func() time.Time { return time.Now().UTC() }, kinds: map[string]bool{}}
	for _, k := range set.kinds {
		d.kinds[k] = true
	}
	d.dial = func(ctx context.Context) (ftpstore.Client, error) { return ftpstore.Dial(ctx, set.ftp) }
	return d
}

// tick sends at most one company-day.
func (d *dayPush) tick(ctx context.Context) {
	if len(d.plan) == 0 {
		now := d.now()
		if now.Before(d.planAt) {
			return
		}
		d.planAt = now.Add(planEvery)
		if err := d.makePlan(ctx, now); err != nil {
			if ctx.Err() == nil {
				d.log.Printf("daily backup: could not work out which days to send: %v — asking again in %s", err, planEvery)
				d.note(err)
			}
			return
		}
		if len(d.plan) == 0 {
			return
		}
	}
	it := d.plan[0]
	d.plan = d.plan[1:]
	d.send(ctx, it)
	if len(d.plan) == 0 {
		d.planAt = time.Time{} // look again at once: the marks of what was just sent are read
	}
}

// window is the days that may be sent at now: from the oldest of the
// catch-up days to yesterday, once the grace after midnight has passed (else
// to the day before yesterday).
func (d *dayPush) window(now time.Time) (oldest, newest time.Time) {
	u := now.UTC()
	today := time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
	newest = today.AddDate(0, 0, -1)
	if now.Before(today.Add(d.set.grace)) {
		newest = newest.AddDate(0, 0, -1)
	}
	return today.AddDate(0, 0, -d.set.catchup), newest
}

// makePlan lists the company-days to send, oldest day first: each company
// with day tables (of the kinds set) on a day of the window that is not done
// and not waiting for its next try.
func (d *dayPush) makePlan(ctx context.Context, now time.Time) error {
	oldest, newest := d.window(now)
	if newest.Before(oldest) {
		return nil
	}
	names, err := d.hot().Tables(ctx)
	if err != nil {
		return err
	}
	type key struct {
		day     time.Time
		company int64
	}
	byKey := map[key][]string{}
	for _, n := range names {
		rt, ok := restorereq.ParseTable(n)
		if !ok || !d.kinds[rt.Kind] || rt.Day.Before(oldest) || rt.Day.After(newest) {
			continue
		}
		k := key{rt.Day, rt.CompanyID}
		byKey[k] = append(byKey[k], n)
	}
	rows, err := d.rows.DayRows(ctx, oldest, newest)
	if err != nil {
		return err
	}
	marks := map[key]dal.DayBackup{}
	for _, r := range rows {
		marks[key{r.Day.UTC(), r.CompanyID}] = r
	}
	var plan []dayItem
	var nextTry time.Time
	failedDays := map[time.Time]bool{}
	pendingDays := map[time.Time]bool{}
	for k, tables := range byKey {
		m, had := marks[k]
		if had && m.Status == dal.DayDone {
			continue
		}
		pendingDays[k.day] = true
		if had && m.Status == dal.DayFailed {
			failedDays[k.day] = true
		}
		if had && !m.NextTryAt.IsZero() && now.Before(m.NextTryAt) {
			if nextTry.IsZero() || m.NextTryAt.Before(nextTry) {
				nextTry = m.NextTryAt
			}
			continue
		}
		sort.Strings(tables)
		plan = append(plan, dayItem{day: k.day, company: k.company, tables: tables, tries: m.Tries})
	}
	sort.Slice(plan, func(i, j int) bool {
		if !plan[i].day.Equal(plan[j].day) {
			return plan[i].day.Before(plan[j].day)
		}
		return plan[i].company < plan[j].company
	})
	d.plan = plan
	// The newest day of the window with nothing left to send.
	last := ""
	for day := newest; !day.Before(oldest); day = day.AddDate(0, 0, -1) {
		if !pendingDays[day] {
			last = day.Format("2006-01-02")
			break
		}
	}
	d.mu.Lock()
	d.stat.lastDayDone, d.stat.failedDays, d.stat.nextTryAt = last, len(failedDays), nextTry
	d.mu.Unlock()
	return nil
}

func (d *dayPush) note(err error) {
	d.mu.Lock()
	d.stat.lastError = err.Error()
	d.mu.Unlock()
}

// send dumps one company's day into a folder of its own under the backup
// root, sends it, and marks the day done; or failed, with the next try.
func (d *dayPush) send(ctx context.Context, it dayItem) {
	dayText := it.day.Format("2006-01-02")
	files, bytes, rows, err := d.sendDay(ctx, it)
	if ctx.Err() != nil {
		return // the role is stopping: the day is sent again later
	}
	mark := dal.DayBackup{Day: it.day, CompanyID: it.company, Tries: it.tries}
	if err != nil {
		mark.Status, mark.Tries, mark.Error = dal.DayFailed, it.tries+1, err.Error()
		wait := dayRetryWait(mark.Tries)
		mark.NextTryAt = d.now().Add(wait).Truncate(time.Second)
		d.log.Printf("daily backup: company %d's day %s could NOT be sent (try %d): %v — the next try is in %s",
			it.company, dayText, mark.Tries, err, wait)
		d.note(err)
		d.mu.Lock()
		if d.stat.nextTryAt.IsZero() || mark.NextTryAt.Before(d.stat.nextTryAt) {
			d.stat.nextTryAt = mark.NextTryAt
		}
		d.mu.Unlock()
	} else {
		mark.Status, mark.Files, mark.Bytes = dal.DayDone, files, bytes
		d.log.Printf("daily backup: company %d's day %s sent to %s: %d table(s), %d row(s), %d file(s), %s",
			it.company, dayText, d.set.ftp.Where(), len(it.tables), rows, files, sizeText(bytes))
	}
	if merr := d.rows.MarkDay(ctx, mark); merr != nil && ctx.Err() == nil {
		d.log.Printf("daily backup: company %d's day %s: could not write its mark: %v", it.company, dayText, merr)
	}
}

// sendDay makes the day's files and sends them. It answers the files and
// bytes sent (the manifest too) and the rows.
func (d *dayPush) sendDay(ctx context.Context, it dayItem) (int, int64, int64, error) {
	dayText := it.day.Format("2006-01-02")
	dir := filepath.Join(d.root, ".daypush", fmt.Sprintf("%d_%s", it.company, it.day.Format("20060102")))
	_ = os.RemoveAll(dir)
	if err := os.MkdirAll(dir, dirMode); err != nil {
		return 0, 0, 0, err
	}
	defer os.RemoveAll(dir)
	db := d.hot()
	wantDump := d.set.format != FormatCSV
	wantCSV := d.set.format != FormatDump
	rowsOf := map[string]int64{}
	man := DayManifest{CompanyID: it.company, Day: dayText, BackupFormat: d.set.format, MadeAt: d.now(), EncryptedBodies: d.sealed()}
	var total int64
	for _, t := range it.tables {
		rt, _ := restorereq.ParseTable(t)
		data := filepath.Join(dir, t+".jsonl.gz")
		n, err := d.dump(ctx, db, t, data)
		if err != nil {
			return 0, 0, 0, fmt.Errorf("table %s: %w", t, err)
		}
		schema := filepath.Join(dir, t+".sql")
		if err := db.DumpSchema(ctx, t, schema, fileMode); err != nil {
			return 0, 0, 0, fmt.Errorf("table %s: its CREATE TABLE: %w", t, err)
		}
		if wantCSV {
			ddl, err := os.ReadFile(schema)
			if err != nil {
				return 0, 0, 0, err
			}
			c, err := csvFromDump(data, filepath.Join(dir, t+".csv"), ddlColumns(string(ddl)))
			if err != nil {
				return 0, 0, 0, fmt.Errorf("table %s: CSV: %w", t, err)
			}
			rowsOf[t+".csv"] = c
		}
		if wantDump {
			rowsOf[t+".jsonl.gz"] = int64(n)
		} else {
			os.Remove(data)
			os.Remove(schema)
		}
		man.Tables = append(man.Tables, DayTable{Table: t, Kind: rt.Kind, Rows: int64(n)})
		total += int64(n)
	}
	m, err := writeDayManifest(dir, man, rowsOf)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("manifest: %w", err)
	}
	c, err := d.dial(ctx)
	if err != nil {
		return 0, 0, 0, err
	}
	defer c.Close()
	remote := ftpstore.Join(d.set.ftp.Base, strconv.FormatInt(it.company, 10), dayText)
	if err := c.MkdirAll(ctx, remote); err != nil {
		return 0, 0, 0, err
	}
	var bytes int64
	for _, f := range m.Files {
		if err := c.Put(ctx, filepath.Join(dir, f.Path), ftpstore.Join(remote, f.Path)); err != nil {
			return 0, 0, 0, err
		}
		bytes += f.Bytes
	}
	// The manifest last: a folder that has it was sent whole.
	st, err := os.Stat(filepath.Join(dir, ManifestName))
	if err != nil {
		return 0, 0, 0, err
	}
	if err := c.Put(ctx, filepath.Join(dir, ManifestName), ftpstore.Join(remote, ManifestName)); err != nil {
		return 0, 0, 0, err
	}
	return len(m.Files) + 1, bytes + st.Size(), total, nil
}

// section is the day push for the monitoring.
func (d *dayPush) section() map[string]any {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := map[string]any{"enabled": true, "failed_days": d.stat.failedDays, "format": d.set.format,
		"server": d.set.ftp.Where()}
	if d.stat.lastDayDone != "" {
		out["last_day_done"] = d.stat.lastDayDone
	} else {
		out["last_day_done"] = nil
	}
	if !d.stat.nextTryAt.IsZero() {
		out["next_try_at"] = d.stat.nextTryAt.UTC().Format(time.RFC3339)
	} else {
		out["next_try_at"] = nil
	}
	if d.stat.lastError != "" {
		out["last_error"] = d.stat.lastError
	}
	return out
}

// errNoServer is the reason a restore cannot run without the backup server.
var errNoServer = errors.New("no backup server is set (YAKU_FTP_HOST)")

// sizeText is a byte count for the log in words the log's number masking
// leaves alone: a run of 7 digits or more is read as a phone number and
// starred, so "2108736 bytes" came out "******* bytes" (NEWC-F5, 23 Nov
// 2026). The exact count is on the day's day_backups row.
func sizeText(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d bytes", n)
}

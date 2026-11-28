package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/ftpstore"
	"github.com/yakugate/yakugate/internal/platform/logging"
	"github.com/yakugate/yakugate/internal/restorereq"
)

// Restore from the portal (customer scope NF-07, Saleem 18 Nov 2026). An admin
// asks for a company's days; the Admin API writes a restore_requests row
// (config/0185, status queued). The backup role — one deployment, under the
// gateway-wide lease — takes the oldest, one at a time across the gateway,
// and brings each day table back from the backup server into a temporary
// table of the hot store, rst_<kind>_<company>_<YYYYMMDD>, one table per
// Step, writing its progress after each. A table whose file does not match
// its manifest fails the request and the tables it loaded are dropped. The
// row says cancelled: it stops between tables and drops them. Done: ready_at,
// and expires_at = ready + YAKU_RESTORE_KEEP_HOURS. Every hour the rst_
// tables no live request (running, or done and not expired) covers are
// dropped, and the done requests past their time are marked expired.

// The restore's timing.
const (
	// restoreLook: how often the queue is asked while no restore runs.
	restoreLook = 10 * time.Second
	// restoreSweep: how often expired restores' tables are dropped.
	restoreSweep = time.Hour
)

// restoreItem is one table to bring back.
type restoreItem struct {
	day    time.Time
	table  string // as backed up: mt_7_20260801
	dst    string // rst_mt_7_20260801
	remote string // the day's folder on the server
	data   ManifestFile
	schema ManifestFile
}

// restoreRun is the restore under way.
type restoreRun struct {
	req     dal.RestoreRequest
	dir     string
	items   []restoreItem
	next    int
	made    []string // rst_ tables this run created (dropped if it fails)
	rows    int64
	missing []string // days with nothing on the server
}

// restoreJob works the restore requests.
type restoreJob struct {
	log  *logging.Logger
	set  daySetup
	dial func(ctx context.Context) (ftpstore.Client, error)
	rows dal.DayBackups
	// open opens the hot store for loading (dal.OpenRestorer).
	open func(ctx context.Context) (dal.Restorer, error)
	// tables lists the hot store's tables.
	tables func(ctx context.Context) ([]string, error)
	// hotDays is the gateway's days kept in hot (YAKU_HOT_DAYS).
	hotDays int
	root    string
	now     func() time.Time

	cur       *restoreRun
	looked    bool
	nextLook  time.Time
	nextSweep time.Time

	mu      sync.Mutex
	running int64
	queued  int
}

func newRestoreJob(log *logging.Logger, set daySetup, rows dal.DayBackups, open func(ctx context.Context) (dal.Restorer, error),
	tables func(ctx context.Context) ([]string, error), hotDays int, root string) *restoreJob {
	j := &restoreJob{log: log, set: set, rows: rows, open: open, tables: tables, hotDays: hotDays, root: root,
		now: func() time.Time { return time.Now().UTC() }}
	j.dial = func(ctx context.Context) (ftpstore.Client, error) { return ftpstore.Dial(ctx, set.ftp) }
	return j
}

// tick does one piece of restore work: the sweep when due, then one table of
// the restore under way, or takes the next request.
func (j *restoreJob) tick(ctx context.Context) {
	now := j.now()
	if !j.looked {
		// A request left running by a role that stopped is put back in the
		// queue (its tables are dropped by the sweep just after): this
		// process has no restore under way, and only one runs the role.
		j.looked = true
		if left, err := j.rows.RestoresIn(ctx, dal.RestoreRunning); err == nil {
			for _, r := range left {
				if err := j.rows.RequeueRestore(ctx, r.ID); err == nil {
					j.log.Printf("restore %d (company %d) was cut short when the backup role stopped: it is queued again and starts over", r.ID, r.CompanyID)
				}
			}
		} else if ctx.Err() == nil {
			j.log.Printf("restore: could not read the requests left running: %v", err)
			j.looked = false
			return
		}
		j.nextSweep = time.Time{}
	}
	if !now.Before(j.nextSweep) {
		j.nextSweep = now.Add(restoreSweep)
		j.sweep(ctx, now)
	}
	if j.cur != nil {
		j.step(ctx)
		return
	}
	if now.Before(j.nextLook) {
		return
	}
	j.nextLook = now.Add(restoreLook)
	if n, err := j.rows.QueuedRestores(ctx); err == nil {
		j.mu.Lock()
		j.queued = n
		j.mu.Unlock()
		if n == 0 {
			return
		}
	}
	req, err := j.rows.TakeRestore(ctx, now)
	if err != nil {
		if ctx.Err() == nil {
			j.log.Printf("restore: could not take the next request: %v", err)
		}
		return
	}
	if req == nil {
		return
	}
	j.start(ctx, *req)
}

// start checks a request just taken and reads the manifests of its days.
func (j *restoreJob) start(ctx context.Context, req dal.RestoreRequest) {
	run := &restoreRun{req: req, dir: filepath.Join(j.root, ".restore", strconv.FormatInt(req.ID, 10))}
	j.cur = run
	j.mu.Lock()
	j.running = req.ID
	j.mu.Unlock()
	from, to := req.FromDay.Format("2006-01-02"), req.ToDay.Format("2006-01-02")
	j.log.Printf("restore %d: company %d, %s to %s, asked by %s — started", req.ID, req.CompanyID, from, to, orNobody(req.RequestedBy))
	if !j.set.usable() {
		why := errNoServer
		if j.set.problem != nil {
			why = fmt.Errorf("the backup server settings cannot be used: %v", j.set.problem)
		}
		j.fail(ctx, why.Error())
		return
	}
	if j.set.format == FormatCSV {
		j.fail(ctx, "the daily backup is sent as CSV only (YAKU_FTP_BACKUP_FORMAT=csv); a restore needs the dump format (dump or both)")
		return
	}
	hot := j.hotDays
	if d, m, err := j.rows.CompanyHotDays(ctx, req.CompanyID); err == nil {
		if d <= 0 && m > 0 {
			d = m * 30
		}
		if d > 0 {
			hot = d
		}
	}
	if hot > restorereq.MaxHotDays {
		hot = restorereq.MaxHotDays
	}
	clean, err := restorereq.CleanRequest(req.CompanyID, from, to, req.Kinds, hot, j.now())
	if err != nil {
		j.fail(ctx, "refused: "+err.Error())
		return
	}
	kinds := map[string]bool{}
	for _, k := range clean.Kinds {
		kinds[k] = true
	}
	_ = os.RemoveAll(run.dir)
	if err := os.MkdirAll(run.dir, dirMode); err != nil {
		j.fail(ctx, err.Error())
		return
	}
	c, err := j.dial(ctx)
	if err != nil {
		j.fail(ctx, err.Error())
		return
	}
	defer c.Close()
	co := strconv.FormatInt(req.CompanyID, 10)
	for day := clean.From; !day.After(clean.To); day = day.AddDate(0, 0, 1) {
		if ctx.Err() != nil {
			return
		}
		dayText := day.Format("2006-01-02")
		remote := ftpstore.Join(j.set.ftp.Base, co, dayText)
		local := filepath.Join(run.dir, dayText+"."+ManifestName)
		if err := c.Get(ctx, ftpstore.Join(remote, ManifestName), local); err != nil {
			if errors.Is(err, ftpstore.ErrNotExist) {
				run.missing = append(run.missing, dayText)
				continue
			}
			j.fail(ctx, err.Error())
			return
		}
		m, err := readDayManifest(local)
		if err != nil {
			j.fail(ctx, fmt.Sprintf("the manifest of %s on the server cannot be read: %v", dayText, err))
			return
		}
		if m.CompanyID != req.CompanyID || m.Day != dayText {
			j.fail(ctx, fmt.Sprintf("the manifest in %s is of company %d's day %s, not this one", remote, m.CompanyID, m.Day))
			return
		}
		if !m.HasDump() {
			j.fail(ctx, fmt.Sprintf("the day %s was sent as %s only; a restore needs the dump format", dayText, m.BackupFormat))
			return
		}
		for _, t := range m.Tables {
			rt, ok := restorereq.ParseTable(t.Table)
			if !ok || rt.CompanyID != req.CompanyID || !rt.Day.Equal(day) {
				j.fail(ctx, fmt.Sprintf("the manifest of %s names a table that is not this company's day: %q", dayText, t.Table))
				return
			}
			if !kinds[rt.Kind] {
				continue
			}
			data, schema := m.File(t.Table+".jsonl.gz"), m.File(t.Table+".sql")
			if data == nil || schema == nil || data.Rows == nil {
				j.fail(ctx, fmt.Sprintf("the manifest of %s lacks the files of %s", dayText, t.Table))
				return
			}
			run.items = append(run.items, restoreItem{day: day, table: t.Table, dst: restorereq.RestoredName(t.Table),
				remote: remote, data: *data, schema: *schema})
		}
	}
	if len(run.items) == 0 {
		j.fail(ctx, fmt.Sprintf("nothing of company %d's days %s to %s is on the backup server (of the kinds asked)", req.CompanyID, from, to))
		return
	}
	j.progress(ctx)
}

// step brings back one table; the last one makes the request ready.
func (j *restoreJob) step(ctx context.Context) {
	run := j.cur
	if st, err := j.rows.RestoreState(ctx, run.req.ID); err == nil && st != dal.RestoreRunning {
		j.stop(ctx, st)
		return
	} else if err != nil {
		if ctx.Err() == nil {
			j.log.Printf("restore %d: could not read its state: %v — trying again", run.req.ID, err)
		}
		return
	}
	it := run.items[run.next]
	n, made, err := j.load(ctx, it)
	if made {
		run.made = append(run.made, it.dst)
	}
	if err != nil {
		if ctx.Err() != nil {
			return // the role is stopping; the next start queues it again
		}
		j.fail(ctx, fmt.Sprintf("%s (%s): %v", it.table, it.day.Format("2006-01-02"), err))
		return
	}
	run.rows += n
	run.next++
	j.progress(ctx)
	if run.next < len(run.items) {
		return
	}
	now := j.now()
	ready, expires := now.Truncate(time.Second), now.Add(j.set.keep).Truncate(time.Second)
	note := ""
	if len(run.missing) > 0 {
		note = fmt.Sprintf("nothing on the backup server for %d day(s): %s", len(run.missing), strings.Join(run.missing, ", "))
	}
	if err := j.rows.FinishRestore(ctx, run.req.ID, dal.RestoreDone, note, ready, expires); err != nil {
		j.log.Printf("restore %d: the tables are in, but the request could not be marked done: %v", run.req.ID, err)
	}
	j.log.Printf("restore %d: company %d's days are back: %d table(s), %d row(s), in rst_ tables until %s%s",
		run.req.ID, run.req.CompanyID, len(run.items), run.rows, expires.Format(time.RFC3339), map[bool]string{true: "; " + note, false: ""}[note != ""])
	j.end()
}

// load brings one table back: both files fetched and checked against the
// manifest, the table made under its rst_ name, the rows loaded. made says
// this restore created the table.
func (j *restoreJob) load(ctx context.Context, it restoreItem) (rows int64, made bool, err error) {
	run := j.cur
	data := filepath.Join(run.dir, it.data.Path)
	schema := filepath.Join(run.dir, it.schema.Path)
	defer os.Remove(data)
	defer os.Remove(schema)
	c, err := j.dial(ctx)
	if err != nil {
		return 0, false, err
	}
	for _, f := range []struct {
		local string
		want  ManifestFile
	}{{schema, it.schema}, {data, it.data}} {
		if err := c.Get(ctx, ftpstore.Join(it.remote, f.want.Path), f.local); err != nil {
			c.Close()
			return 0, false, err
		}
		if err := checkFile(f.local, &f.want); err != nil {
			c.Close()
			return 0, false, fmt.Errorf("the file %s on the backup server does not match its manifest: %v", ftpstore.Join(it.remote, f.want.Path), err)
		}
	}
	c.Close()
	ddl, err := os.ReadFile(schema)
	if err != nil {
		return 0, false, err
	}
	create, err := renameDDL(string(ddl), it.table, it.dst)
	if err != nil {
		return 0, false, err
	}
	conn, err := j.open(ctx)
	if err != nil {
		return 0, false, err
	}
	defer conn.Close()
	exists, _, err := conn.TableState(ctx, it.dst)
	if err != nil {
		return 0, false, err
	}
	if exists {
		// Another request that is still ready has it: used as it is, and
		// kept while either needs it (sweep).
		if j.coveredByOther(ctx, it.dst, run.req.ID) {
			return *it.data.Rows, false, nil
		}
		if err := conn.DropTable(ctx, it.dst); err != nil {
			return 0, false, fmt.Errorf("a table %s was left from before and could not be dropped: %w", it.dst, err)
		}
	}
	if err := conn.CreateTable(ctx, create); err != nil {
		return 0, false, fmt.Errorf("create %s: %w", it.dst, err)
	}
	n, err := conn.RestoreTable(ctx, it.dst, data, it.data.Rows)
	return n, true, err
}

// coveredByOther says a request other than id, running or ready, covers the
// table.
func (j *restoreJob) coveredByOther(ctx context.Context, table string, id int64) bool {
	live, err := j.live(ctx)
	if err != nil {
		return true // not known: keep it, never drop another's table
	}
	for _, r := range live {
		if r.ID != id && covers(r, table) {
			return true
		}
	}
	return false
}

// live are the requests whose tables are kept: running, and done whose time
// has not come.
func (j *restoreJob) live(ctx context.Context) ([]dal.RestoreRequest, error) {
	rs, err := j.rows.RestoresIn(ctx, dal.RestoreRunning, dal.RestoreDone)
	if err != nil {
		return nil, err
	}
	now := j.now()
	var out []dal.RestoreRequest
	for _, r := range rs {
		if r.Status == dal.RestoreDone && !r.ExpiresAt.IsZero() && !now.Before(r.ExpiresAt) {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

// covers says a request's days and kinds hold the restored table.
func covers(r dal.RestoreRequest, table string) bool {
	rt, ok := restorereq.ParseTable(strings.TrimPrefix(table, "rst_"))
	if !ok || rt.CompanyID != r.CompanyID || rt.Day.Before(r.FromDay) || rt.Day.After(r.ToDay) {
		return false
	}
	if len(r.Kinds) == 0 {
		return true
	}
	for _, k := range r.Kinds {
		if strings.EqualFold(strings.TrimSpace(k), rt.Kind) {
			return true
		}
	}
	return false
}

// progress writes the run's progress on its row.
func (j *restoreJob) progress(ctx context.Context) {
	run := j.cur
	if err := j.rows.RestoreProgress(ctx, run.req.ID, run.next, len(run.items), run.rows); err != nil && ctx.Err() == nil {
		j.log.Printf("restore %d: could not write its progress: %v", run.req.ID, err)
	}
}

// fail ends the run: the tables it made are dropped, the row says why.
func (j *restoreJob) fail(ctx context.Context, why string) {
	run := j.cur
	dropped := j.dropMade(ctx)
	if err := j.rows.FinishRestore(ctx, run.req.ID, dal.RestoreFailed, why, time.Time{}, time.Time{}); err != nil {
		j.log.Printf("restore %d: could not be marked failed: %v", run.req.ID, err)
	}
	j.log.Printf("restore %d (company %d) FAILED: %s — %d table(s) it had loaded were dropped", run.req.ID, run.req.CompanyID, why, dropped)
	j.end()
}

// stop ends a run whose row is no longer running (cancelled from the
// portal): the tables it made are dropped.
func (j *restoreJob) stop(ctx context.Context, state string) {
	run := j.cur
	dropped := j.dropMade(ctx)
	j.log.Printf("restore %d (company %d) is %s: stopped after %d of %d table(s); %d table(s) it had loaded were dropped",
		run.req.ID, run.req.CompanyID, orNobody(state), run.next, len(run.items), dropped)
	j.end()
}

// dropMade drops the tables this run created.
func (j *restoreJob) dropMade(ctx context.Context) int {
	run := j.cur
	if len(run.made) == 0 {
		return 0
	}
	conn, err := j.open(ctx)
	if err != nil {
		j.log.Printf("restore %d: could not open the hot store to drop its tables (%v); the hourly sweep drops them", run.req.ID, err)
		return 0
	}
	defer conn.Close()
	n := 0
	for _, t := range run.made {
		if err := conn.DropTable(ctx, t); err != nil {
			j.log.Printf("restore %d: could not drop %s: %v; the hourly sweep drops it", run.req.ID, t, err)
			continue
		}
		n++
	}
	return n
}

// end forgets the run and its local files.
func (j *restoreJob) end() {
	if j.cur != nil {
		_ = os.RemoveAll(j.cur.dir)
	}
	j.cur = nil
	j.nextLook = time.Time{}
	j.mu.Lock()
	j.running = 0
	j.mu.Unlock()
}

// sweep marks done requests past their time expired, then drops every rst_
// table no live request covers.
func (j *restoreJob) sweep(ctx context.Context, now time.Time) {
	done, err := j.rows.RestoresIn(ctx, dal.RestoreDone)
	if err != nil {
		if ctx.Err() == nil {
			j.log.Printf("restore sweep: could not read the requests: %v", err)
		}
		return
	}
	for _, r := range done {
		if !r.ExpiresAt.IsZero() && !now.Before(r.ExpiresAt) {
			if err := j.rows.ExpireRestore(ctx, r.ID); err == nil {
				j.log.Printf("restore %d (company %d) has expired: its tables are dropped", r.ID, r.CompanyID)
			}
		}
	}
	live, err := j.live(ctx)
	if err != nil {
		return
	}
	names, err := j.tables(ctx)
	if err != nil {
		if ctx.Err() == nil {
			j.log.Printf("restore sweep: could not list the hot store's tables: %v", err)
		}
		return
	}
	var drop []string
	for _, n := range names {
		if !dal.RestoredTable.MatchString(n) {
			continue
		}
		kept := false
		for _, r := range live {
			if covers(r, n) {
				kept = true
				break
			}
		}
		if !kept {
			drop = append(drop, n)
		}
	}
	if len(drop) == 0 {
		return
	}
	conn, err := j.open(ctx)
	if err != nil {
		j.log.Printf("restore sweep: could not open the hot store: %v", err)
		return
	}
	defer conn.Close()
	n := 0
	for _, t := range drop {
		if err := conn.DropTable(ctx, t); err != nil {
			j.log.Printf("restore sweep: could not drop %s: %v", t, err)
			continue
		}
		n++
	}
	j.log.Printf("restore sweep: dropped %d restored table(s) no request needs any more", n)
}

// section is the restore for the monitoring.
func (j *restoreJob) section() map[string]any {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := map[string]any{"queued": j.queued, "running_id": nil}
	if j.running != 0 {
		out["running_id"] = j.running
	}
	return out
}

func orNobody(s string) string {
	if strings.TrimSpace(s) == "" {
		return "(not named)"
	}
	return s
}

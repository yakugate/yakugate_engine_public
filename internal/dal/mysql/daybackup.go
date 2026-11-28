package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/dbpool"
)

// The daily backup's rows and the restore requests in the config store
// (config/0185, 18 Nov 2026): dal.DayBackups. Times are written and read as
// UTC text, so the DSN's parseTime does not matter.

// The statements are in BackupStmts (backup.go), beside the backup's own.
var (
	stDayRows = BackupStmts.Add("daybackup.day_rows", `SELECT DATE_FORMAT(day,'%Y-%m-%d'), company_id, status, files, bytes, tries,
		       COALESCE(error,''), COALESCE(DATE_FORMAT(next_try_at,'%Y-%m-%d %H:%i:%s'),'')
		  FROM day_backups WHERE day BETWEEN ? AND ? ORDER BY day, company_id LIMIT 100000`, false)
	stDayMark = BackupStmts.Add("daybackup.mark_day", `INSERT INTO day_backups (day, company_id, status, files, bytes, tries, error, next_try_at)
		VALUES (?,?,?,?,?,?,?,?)
		ON DUPLICATE KEY UPDATE status=VALUES(status), files=VALUES(files), bytes=VALUES(bytes), tries=VALUES(tries),
		                        error=VALUES(error), next_try_at=VALUES(next_try_at)`, false)
	stRestoreOldest = BackupStmts.Add("daybackup.restore_oldest", `SELECT id FROM restore_requests
		WHERE status='queued' ORDER BY id LIMIT 1`, false)
	stRestoreTake = BackupStmts.Add("daybackup.restore_take", `UPDATE restore_requests
		   SET status='running', started_at=?, files_done=0, files_total=0, rows_done=0, error=NULL, ready_at=NULL, expires_at=NULL
		 WHERE id=? AND status='queued'`, false)
	stRestoreRow = BackupStmts.Add("daybackup.restore_row", `SELECT `+restoreCols+` FROM restore_requests WHERE id=?`, false)
	stRestoresIn = BackupStmts.Add("daybackup.restores_in", `SELECT `+restoreCols+` FROM restore_requests
		WHERE status IN (<states>) ORDER BY id LIMIT 500`, false)
	stRestoreState    = BackupStmts.Add("daybackup.restore_state", `SELECT status FROM restore_requests WHERE id=?`, false)
	stRestoreProgress = BackupStmts.Add("daybackup.restore_progress", `UPDATE restore_requests
		SET files_done=?, files_total=?, rows_done=? WHERE id=? AND status='running'`, false)
	stRestoreFinish = BackupStmts.Add("daybackup.restore_finish", `UPDATE restore_requests
		   SET status = CASE WHEN status='running' THEN ? ELSE status END,
		       error = ?, ready_at = ?, expires_at = ?
		 WHERE id=?`, false)
	stRestoreRequeue = BackupStmts.Add("daybackup.restore_requeue", `UPDATE restore_requests
		   SET status='queued', started_at=NULL, files_done=0, files_total=0, rows_done=0
		 WHERE id=? AND status='running'`, false)
	stRestoreExpire = BackupStmts.Add("daybackup.restore_expire", `UPDATE restore_requests
		SET status='expired' WHERE id=? AND status='done'`, false)
	stRestoreQueued  = BackupStmts.Add("daybackup.restores_queued", `SELECT COUNT(*) FROM restore_requests WHERE status='queued'`, false)
	stRestoreHotDays = BackupStmts.Add("daybackup.company_hot_days",
		`SELECT COALESCE(CAST(data_retention->>'$.hot_days' AS UNSIGNED), 0),
		        COALESCE(CAST(data_retention->>'$.hot_months' AS UNSIGNED), 0) FROM companies WHERE id=?`, false)
	// stRestoreDrop is DropTable's statement, for the list.
	stRestoreDrop = BackupStmts.Add("daybackup.drop_restored", "DROP TABLE IF EXISTS `rst_<kind>_<company>_<YYYYMMDD>`", false)
)

const restoreCols = `id, company_id, DATE_FORMAT(from_day,'%Y-%m-%d'), DATE_FORMAT(to_day,'%Y-%m-%d'), COALESCE(CAST(kinds AS CHAR),''),
	status, files_done, files_total, rows_done, COALESCE(error,''), COALESCE(requested_by,''),
	COALESCE(DATE_FORMAT(created_at,'%Y-%m-%d %H:%i:%s'),''), COALESCE(DATE_FORMAT(started_at,'%Y-%m-%d %H:%i:%s'),''),
	COALESCE(DATE_FORMAT(ready_at,'%Y-%m-%d %H:%i:%s'),''), COALESCE(DATE_FORMAT(expires_at,'%Y-%m-%d %H:%i:%s'),'')`

var _ = serves(func(d *dal.Driver) { d.DayBackups = openDayBackups })

// openDayBackups opens the rows on the config store's one pool.
func openDayBackups(cfg config.Config) (dal.DayBackups, error) {
	db, err := dbpool.Get(cfg.ConfigDSN)
	if err != nil {
		return nil, err
	}
	return &DayBackups{db: db}, nil
}

// DayBackups is dal.DayBackups on the MySQL config store.
type DayBackups struct{ db *sql.DB }

// NewDayBackups is DayBackups on a handle (tests).
func NewDayBackups(db *sql.DB) *DayBackups { return &DayBackups{db: db} }

const (
	sqlDay  = "2006-01-02"
	sqlTime = "2006-01-02 15:04:05"
)

func dayArg(t time.Time) string { return t.UTC().Format(sqlDay) }

func timeArg(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC().Format(sqlTime)
}

func textArg(s string) any {
	if s == "" {
		return nil
	}
	return cut512(s)
}

// cut512 keeps an error inside its VARCHAR(512).
func cut512(s string) string {
	if r := []rune(s); len(r) > 512 {
		return string(r[:509]) + "..."
	}
	return s
}

func parseUTC(form, s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, _ := time.ParseInLocation(form, s, time.UTC)
	return t
}

func (b *DayBackups) DayRows(ctx context.Context, from, to time.Time) ([]dal.DayBackup, error) {
	rows, err := b.db.QueryContext(ctx, stDayRows.SQL, dayArg(from), dayArg(to))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.DayBackup
	for rows.Next() {
		var d dal.DayBackup
		var day, next string
		if err := rows.Scan(&day, &d.CompanyID, &d.Status, &d.Files, &d.Bytes, &d.Tries, &d.Error, &next); err != nil {
			return nil, err
		}
		d.Day, d.NextTryAt = parseUTC(sqlDay, day), parseUTC(sqlTime, next)
		out = append(out, d)
	}
	return out, rows.Err()
}

func (b *DayBackups) MarkDay(ctx context.Context, d dal.DayBackup) error {
	_, err := b.db.ExecContext(ctx, stDayMark.SQL, dayArg(d.Day), d.CompanyID, d.Status, d.Files, d.Bytes, d.Tries,
		textArg(d.Error), timeArg(d.NextTryAt))
	return err
}

func (b *DayBackups) TakeRestore(ctx context.Context, now time.Time) (*dal.RestoreRequest, error) {
	for try := 0; try < 5; try++ {
		var id int64
		err := b.db.QueryRowContext(ctx, stRestoreOldest.SQL).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		res, err := b.db.ExecContext(ctx, stRestoreTake.SQL, timeArg(now), id)
		if err != nil {
			return nil, err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			continue // cancelled (or taken) a moment ago: the next one
		}
		r, err := scanRestore(b.db.QueryRowContext(ctx, stRestoreRow.SQL, id))
		if err != nil {
			return nil, err
		}
		return &r, nil
	}
	return nil, nil
}

type rowScanner interface{ Scan(dest ...any) error }

func scanRestore(row rowScanner) (dal.RestoreRequest, error) {
	var r dal.RestoreRequest
	var from, to, kinds, created, started, ready, expires string
	if err := row.Scan(&r.ID, &r.CompanyID, &from, &to, &kinds, &r.Status, &r.FilesDone, &r.FilesTotal, &r.RowsDone,
		&r.Error, &r.RequestedBy, &created, &started, &ready, &expires); err != nil {
		return r, err
	}
	r.FromDay, r.ToDay = parseUTC(sqlDay, from), parseUTC(sqlDay, to)
	r.CreatedAt, r.StartedAt = parseUTC(sqlTime, created), parseUTC(sqlTime, started)
	r.ReadyAt, r.ExpiresAt = parseUTC(sqlTime, ready), parseUTC(sqlTime, expires)
	r.Kinds = parseKinds(kinds)
	return r, nil
}

// parseKinds reads the kinds column: a JSON array of names. Anything else
// (NULL, empty, not an array) is every kind; a restore cleans the names.
func parseKinds(s string) []string {
	var out []string
	if strings.TrimSpace(s) == "" || json.Unmarshal([]byte(s), &out) != nil {
		return nil
	}
	return out
}

func (b *DayBackups) RestoresIn(ctx context.Context, states ...string) ([]dal.RestoreRequest, error) {
	if len(states) == 0 {
		return nil, nil
	}
	q := strings.Replace(stRestoresIn.SQL, "<states>", strings.TrimSuffix(strings.Repeat("?,", len(states)), ","), 1)
	args := make([]any, len(states))
	for i, s := range states {
		args[i] = s
	}
	rows, err := b.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.RestoreRequest
	for rows.Next() {
		r, err := scanRestore(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (b *DayBackups) RestoreState(ctx context.Context, id int64) (string, error) {
	var s string
	err := b.db.QueryRowContext(ctx, stRestoreState.SQL, id).Scan(&s)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return s, err
}

func (b *DayBackups) RestoreProgress(ctx context.Context, id int64, filesDone, filesTotal int, rowsDone int64) error {
	_, err := b.db.ExecContext(ctx, stRestoreProgress.SQL, filesDone, filesTotal, rowsDone, id)
	return err
}

func (b *DayBackups) FinishRestore(ctx context.Context, id int64, status, errText string, readyAt, expiresAt time.Time) error {
	_, err := b.db.ExecContext(ctx, stRestoreFinish.SQL, status, textArg(errText), timeArg(readyAt), timeArg(expiresAt), id)
	return err
}

func (b *DayBackups) RequeueRestore(ctx context.Context, id int64) error {
	_, err := b.db.ExecContext(ctx, stRestoreRequeue.SQL, id)
	return err
}

func (b *DayBackups) ExpireRestore(ctx context.Context, id int64) error {
	_, err := b.db.ExecContext(ctx, stRestoreExpire.SQL, id)
	return err
}

func (b *DayBackups) QueuedRestores(ctx context.Context) (int, error) {
	var n int
	err := b.db.QueryRowContext(ctx, stRestoreQueued.SQL).Scan(&n)
	return n, err
}

func (b *DayBackups) CompanyHotDays(ctx context.Context, company int64) (int, int, error) {
	var d, m int
	err := b.db.QueryRowContext(ctx, stRestoreHotDays.SQL, company).Scan(&d, &m)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	return d, m, err
}

// DropTable drops a table a restore made (rst_…); any other name is
// refused before the database is asked.
func (r *Restorer) DropTable(ctx context.Context, table string) error {
	if !dal.RestoredTable.MatchString(table) {
		return dal.ErrNotRestored
	}
	_, err := r.conn.ExecContext(ctx, "DROP TABLE IF EXISTS `"+table+"`")
	return err
}

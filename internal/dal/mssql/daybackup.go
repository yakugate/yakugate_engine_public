package mssql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/golang-sql/civil"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// The daily backup's rows and the restore requests in the config store
// (config/0185, 18 Nov 2026): dal.DayBackups on SQL Server, the twin of
// mysql/daybackup.go. updated_at is set here (no ON UPDATE).

var (
	stDBDayRows = BackupStmts.Add("daybackup.day_rows", `SELECT TOP (100000) [day], company_id, status, files, bytes, tries,
		       COALESCE(error, N''), next_try_at
		  FROM day_backups WHERE [day] BETWEEN @p1 AND @p2 ORDER BY [day], company_id`, false)
	stDBDayUpdate = BackupStmts.Add("daybackup.mark_day.update", `UPDATE day_backups WITH (UPDLOCK, SERIALIZABLE)
		   SET status=@p3, files=@p4, bytes=@p5, tries=@p6, error=@p7, next_try_at=@p8, updated_at=SYSUTCDATETIME()
		 WHERE [day]=@p1 AND company_id=@p2`, false)
	stDBDayInsert = BackupStmts.Add("daybackup.mark_day.insert", `INSERT INTO day_backups ([day], company_id, status, files, bytes, tries, error, next_try_at)
		VALUES (@p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8)`, false)
	stDBRestoreTake = BackupStmts.Add("daybackup.restore_take", `WITH yk_take AS (
		SELECT TOP (1) id, status, started_at, files_done, files_total, rows_done, error, ready_at, expires_at, updated_at
		  FROM restore_requests WITH (ROWLOCK, UPDLOCK, READPAST)
		 WHERE status=N'queued' ORDER BY id)
		UPDATE yk_take
		   SET status=N'running', started_at=@p1, files_done=0, files_total=0, rows_done=0, error=NULL,
		       ready_at=NULL, expires_at=NULL, updated_at=SYSUTCDATETIME()
		OUTPUT inserted.id`, false)
	stDBRestoreRow = BackupStmts.Add("daybackup.restore_row", `SELECT `+mssqlRestoreCols+` FROM restore_requests WHERE id=@p1`, false)
	stDBRestoresIn = BackupStmts.Add("daybackup.restores_in", `SELECT TOP (500) `+mssqlRestoreCols+` FROM restore_requests
		WHERE status IN (<states>) ORDER BY id`, false)
	stDBRestoreState    = BackupStmts.Add("daybackup.restore_state", `SELECT status FROM restore_requests WHERE id=@p1`, false)
	stDBRestoreProgress = BackupStmts.Add("daybackup.restore_progress", `UPDATE restore_requests
		SET files_done=@p1, files_total=@p2, rows_done=@p3, updated_at=SYSUTCDATETIME() WHERE id=@p4 AND status=N'running'`, false)
	stDBRestoreFinish = BackupStmts.Add("daybackup.restore_finish", `UPDATE restore_requests
		   SET status = CASE WHEN status=N'running' THEN @p1 ELSE status END,
		       error=@p2, ready_at=@p3, expires_at=@p4, updated_at=SYSUTCDATETIME()
		 WHERE id=@p5`, false)
	stDBRestoreRequeue = BackupStmts.Add("daybackup.restore_requeue", `UPDATE restore_requests
		   SET status=N'queued', started_at=NULL, files_done=0, files_total=0, rows_done=0, updated_at=SYSUTCDATETIME()
		 WHERE id=@p1 AND status=N'running'`, false)
	stDBRestoreExpire = BackupStmts.Add("daybackup.restore_expire", `UPDATE restore_requests
		SET status=N'expired', updated_at=SYSUTCDATETIME() WHERE id=@p1 AND status=N'done'`, false)
	stDBRestoreQueued = BackupStmts.Add("daybackup.restores_queued", `SELECT COUNT(*) FROM restore_requests WHERE status=N'queued'`, false)
	stDBHotDays       = BackupStmts.Add("daybackup.company_hot_days", `SELECT
		        COALESCE(TRY_CAST(FLOOR(TRY_CAST(JSON_VALUE(data_retention, '$.hot_days') AS FLOAT)) AS BIGINT), 0),
		        COALESCE(TRY_CAST(FLOOR(TRY_CAST(JSON_VALUE(data_retention, '$.hot_months') AS FLOAT)) AS BIGINT), 0)
		   FROM companies WHERE id=@p1`, false)
	// stDBDropRestored is DropTable's statement, for the list.
	stDBDropRestored = BackupStmts.Add("daybackup.drop_restored", "DROP TABLE IF EXISTS [rst_<kind>_<company>_<YYYYMMDD>]", false)
)

const mssqlRestoreCols = `id, company_id, from_day, to_day, COALESCE(kinds, N''), status, files_done, files_total, rows_done,
	COALESCE(error, N''), COALESCE(requested_by, N''), created_at, started_at, ready_at, expires_at`

var _ = serves(func(d *dal.Driver) {
	d.DayBackups = func(cfg config.Config) (dal.DayBackups, error) {
		db, err := Get(cfg.ConfigDSN)
		if err != nil {
			return nil, err
		}
		return &DayBackups{db: db}, nil
	}
})

// DayBackups is dal.DayBackups on the SQL Server config store.
type DayBackups struct{ db *sql.DB }

// NewDayBackups is DayBackups on a handle (tests).
func NewDayBackups(db *sql.DB) *DayBackups { return &DayBackups{db: db} }

func dateArg(t time.Time) civil.Date { return civil.DateOf(t.UTC()) }

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return Time(t)
}

func nullText(s string) any {
	if s == "" {
		return nil
	}
	if r := []rune(s); len(r) > 512 {
		s = string(r[:509]) + "..."
	}
	return s
}

func utcOf(t sql.NullTime) time.Time {
	if !t.Valid {
		return time.Time{}
	}
	v := t.Time
	return time.Date(v.Year(), v.Month(), v.Day(), v.Hour(), v.Minute(), v.Second(), v.Nanosecond(), time.UTC)
}

func (b *DayBackups) DayRows(ctx context.Context, from, to time.Time) ([]dal.DayBackup, error) {
	rows, err := b.db.QueryContext(ctx, stDBDayRows.SQL, dateArg(from), dateArg(to))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.DayBackup
	for rows.Next() {
		var d dal.DayBackup
		var day, next sql.NullTime
		if err := rows.Scan(&day, &d.CompanyID, &d.Status, &d.Files, &d.Bytes, &d.Tries, &d.Error, &next); err != nil {
			return nil, err
		}
		d.Day, d.NextTryAt = utcOf(day), utcOf(next)
		out = append(out, d)
	}
	return out, rows.Err()
}

func (b *DayBackups) MarkDay(ctx context.Context, d dal.DayBackup) error {
	args := []any{dateArg(d.Day), d.CompanyID, d.Status, d.Files, d.Bytes, d.Tries, nullText(d.Error), nullTime(d.NextTryAt)}
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, stDBDayUpdate.SQL, args...)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, err := tx.ExecContext(ctx, stDBDayInsert.SQL, args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (b *DayBackups) TakeRestore(ctx context.Context, now time.Time) (*dal.RestoreRequest, error) {
	var id int64
	err := b.db.QueryRowContext(ctx, stDBRestoreTake.SQL, Time(now)).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r, err := scanRestoreRow(b.db.QueryRowContext(ctx, stDBRestoreRow.SQL, id))
	if err != nil {
		return nil, err
	}
	return &r, nil
}

type restoreScanner interface{ Scan(dest ...any) error }

func scanRestoreRow(row restoreScanner) (dal.RestoreRequest, error) {
	var r dal.RestoreRequest
	var from, to, created, started, ready, expires sql.NullTime
	var kinds string
	if err := row.Scan(&r.ID, &r.CompanyID, &from, &to, &kinds, &r.Status, &r.FilesDone, &r.FilesTotal, &r.RowsDone,
		&r.Error, &r.RequestedBy, &created, &started, &ready, &expires); err != nil {
		return r, err
	}
	r.FromDay, r.ToDay = utcOf(from), utcOf(to)
	r.CreatedAt, r.StartedAt, r.ReadyAt, r.ExpiresAt = utcOf(created), utcOf(started), utcOf(ready), utcOf(expires)
	if strings.TrimSpace(kinds) != "" {
		var k []string
		if json.Unmarshal([]byte(kinds), &k) == nil {
			r.Kinds = k
		}
	}
	return r, nil
}

func (b *DayBackups) RestoresIn(ctx context.Context, states ...string) ([]dal.RestoreRequest, error) {
	if len(states) == 0 {
		return nil, nil
	}
	marks := make([]string, len(states))
	args := make([]any, len(states))
	for i, s := range states {
		marks[i] = fmt.Sprintf("@p%d", i+1)
		args[i] = s
	}
	q := strings.Replace(stDBRestoresIn.SQL, "<states>", strings.Join(marks, ", "), 1)
	rows, err := b.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.RestoreRequest
	for rows.Next() {
		r, err := scanRestoreRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (b *DayBackups) RestoreState(ctx context.Context, id int64) (string, error) {
	var s string
	err := b.db.QueryRowContext(ctx, stDBRestoreState.SQL, id).Scan(&s)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return s, err
}

func (b *DayBackups) RestoreProgress(ctx context.Context, id int64, filesDone, filesTotal int, rowsDone int64) error {
	_, err := b.db.ExecContext(ctx, stDBRestoreProgress.SQL, filesDone, filesTotal, rowsDone, id)
	return err
}

func (b *DayBackups) FinishRestore(ctx context.Context, id int64, status, errText string, readyAt, expiresAt time.Time) error {
	_, err := b.db.ExecContext(ctx, stDBRestoreFinish.SQL, status, nullText(errText), nullTime(readyAt), nullTime(expiresAt), id)
	return err
}

func (b *DayBackups) RequeueRestore(ctx context.Context, id int64) error {
	_, err := b.db.ExecContext(ctx, stDBRestoreRequeue.SQL, id)
	return err
}

func (b *DayBackups) ExpireRestore(ctx context.Context, id int64) error {
	_, err := b.db.ExecContext(ctx, stDBRestoreExpire.SQL, id)
	return err
}

func (b *DayBackups) QueuedRestores(ctx context.Context) (int, error) {
	var n int
	err := b.db.QueryRowContext(ctx, stDBRestoreQueued.SQL).Scan(&n)
	return n, err
}

func (b *DayBackups) CompanyHotDays(ctx context.Context, company int64) (int, int, error) {
	var d, m int64
	err := b.db.QueryRowContext(ctx, stDBHotDays.SQL, company).Scan(&d, &m)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	return int(d), int(m), err
}

// DropTable drops a table a restore made (rst_…); any other name is
// refused before the database is asked.
func (r *Restorer) DropTable(ctx context.Context, table string) error {
	if !dal.RestoredTable.MatchString(table) {
		return dal.ErrNotRestored
	}
	_, err := r.conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+Ident(table))
	return err
}

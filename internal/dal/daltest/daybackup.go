package daltest

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// DayBackups is what every DAL's DayBackups must do (config/0185, 18 Nov
// 2026). exec runs a statement on the same database; co is a company id no
// other row uses. The statements given to exec are written to read the same
// on MySQL and SQL Server.
func DayBackups(ctx context.Context, t *testing.T, b dal.DayBackups, exec func(string) error, co int64) {
	t.Helper()
	d1 := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	next := time.Date(2026, 8, 2, 3, 15, 0, 0, time.UTC)
	if err := b.MarkDay(ctx, dal.DayBackup{Day: d1, CompanyID: co, Status: dal.DayFailed, Tries: 1, Error: "boom", NextTryAt: next}); err != nil {
		t.Fatal(err)
	}
	if err := b.MarkDay(ctx, dal.DayBackup{Day: d1.AddDate(0, 0, 1), CompanyID: co, Status: dal.DayDone, Files: 5, Bytes: 1234}); err != nil {
		t.Fatal(err)
	}
	rows, err := b.DayRows(ctx, d1, d1.AddDate(0, 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	var mine []dal.DayBackup
	for _, r := range rows {
		if r.CompanyID == co {
			mine = append(mine, r)
		}
	}
	if len(mine) != 2 || !mine[0].Day.Equal(d1) || mine[0].Status != dal.DayFailed || mine[0].Error != "boom" || !mine[0].NextTryAt.Equal(next) ||
		mine[1].Files != 5 || mine[1].Bytes != 1234 || !mine[1].NextTryAt.IsZero() {
		t.Fatalf("rows = %+v", mine)
	}
	// Marked again: replaced.
	if err := b.MarkDay(ctx, dal.DayBackup{Day: d1, CompanyID: co, Status: dal.DayDone, Files: 3, Tries: 1}); err != nil {
		t.Fatal(err)
	}
	rows, _ = b.DayRows(ctx, d1, d1)
	for _, r := range rows {
		if r.CompanyID == co && (r.Status != dal.DayDone || r.Error != "" || !r.NextTryAt.IsZero()) {
			t.Fatalf("after the second mark: %+v", r)
		}
	}

	// Two requests: the oldest is taken first; a cancelled one never.
	for _, q := range []string{
		`INSERT INTO restore_requests (company_id, from_day, to_day, kinds, status, requested_by) VALUES (` + strconv.FormatInt(co, 10) + `, '2026-08-01', '2026-08-02', '["mt","dlr"]', 'queued', 'a@test')`,
		`INSERT INTO restore_requests (company_id, from_day, to_day, kinds, status) VALUES (` + strconv.FormatInt(co, 10) + `, '2026-08-03', '2026-08-03', NULL, 'cancelled')`,
		`INSERT INTO restore_requests (company_id, from_day, to_day, status) VALUES (` + strconv.FormatInt(co, 10) + `, '2026-08-04', '2026-08-04', 'queued')`,
	} {
		if err := exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := b.QueuedRestores(ctx); err != nil || n < 2 {
		t.Fatalf("queued = %d, %v", n, err)
	}
	now := time.Date(2026, 11, 18, 9, 0, 0, 0, time.UTC)
	var taken []dal.RestoreRequest
	for {
		r, err := b.TakeRestore(ctx, now)
		if err != nil {
			t.Fatal(err)
		}
		if r == nil {
			break
		}
		taken = append(taken, *r)
	}
	var ours []dal.RestoreRequest
	for _, r := range taken {
		if r.CompanyID == co {
			ours = append(ours, r)
		}
	}
	if len(ours) != 2 || ours[0].ID > ours[1].ID || ours[0].Status != dal.RestoreRunning || !ours[0].StartedAt.Equal(now) ||
		len(ours[0].Kinds) != 2 || ours[0].Kinds[1] != "dlr" || len(ours[1].Kinds) != 0 || ours[0].RequestedBy != "a@test" ||
		!ours[0].FromDay.Equal(d1) || !ours[0].ToDay.Equal(d1.AddDate(0, 0, 1)) {
		t.Fatalf("taken = %+v", ours)
	}
	a, c := ours[0].ID, ours[1].ID
	if err := b.RestoreProgress(ctx, a, 2, 4, 99); err != nil {
		t.Fatal(err)
	}
	ready, expires := now.Add(time.Minute), now.Add(25*time.Hour)
	if err := b.FinishRestore(ctx, a, dal.RestoreDone, "note", ready, expires); err != nil {
		t.Fatal(err)
	}
	// c is cancelled while it runs: finishing it keeps it cancelled.
	if err := exec("UPDATE restore_requests SET status='cancelled' WHERE id=" + strconv.FormatInt(c, 10)); err != nil {
		t.Fatal(err)
	}
	if err := b.RestoreProgress(ctx, c, 1, 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := b.FinishRestore(ctx, c, dal.RestoreFailed, "why", time.Time{}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if st, err := b.RestoreState(ctx, c); err != nil || st != dal.RestoreCancelled {
		t.Fatalf("cancelled one = %q %v", st, err)
	}
	if st, err := b.RestoreState(ctx, -1); err != nil || st != "" {
		t.Fatalf("no row = %q %v", st, err)
	}
	done, err := b.RestoresIn(ctx, dal.RestoreDone, dal.RestoreCancelled)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, r := range done {
		switch r.ID {
		case a:
			found++
			if r.FilesDone != 2 || r.FilesTotal != 4 || r.RowsDone != 99 || r.Error != "note" || !r.ReadyAt.Equal(ready) || !r.ExpiresAt.Equal(expires) {
				t.Fatalf("done = %+v", r)
			}
		case c:
			found++
			if r.FilesDone != 0 || r.Error != "why" {
				t.Fatalf("cancelled = %+v", r)
			}
		}
	}
	if found != 2 {
		t.Fatalf("listed %d of 2", found)
	}
	if err := b.ExpireRestore(ctx, a); err != nil {
		t.Fatal(err)
	}
	if st, _ := b.RestoreState(ctx, a); st != dal.RestoreExpired {
		t.Fatalf("expired = %q", st)
	}
	// A request left running is queued again, its progress cleared.
	if err := exec("UPDATE restore_requests SET status='running', files_done=3 WHERE id=" + strconv.FormatInt(c, 10)); err != nil {
		t.Fatal(err)
	}
	if err := b.RequeueRestore(ctx, c); err != nil {
		t.Fatal(err)
	}
	if st, _ := b.RestoreState(ctx, c); st != dal.RestoreQueued {
		t.Fatalf("requeued = %q", st)
	}
	d, m, err := b.CompanyHotDays(ctx, co)
	if err != nil && !strings.Contains(err.Error(), "companies") {
		t.Fatal(err)
	}
	if err == nil && (d != 0 || m != 0) {
		t.Fatalf("no such company: %d %d", d, m)
	}
}

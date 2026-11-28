package mssql

import (
	"context"
	"database/sql"
	"errors"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

var _ dal.ToldOnce = (*RecordStore)(nil)

// "Told once" without Redis (hot/0091, MIG-F7, Saleem 24 Nov 2026): MySQL's
// records_told.go, which says what it is for. The claim is the row: an
// insert where none is (the primary key refuses a second one that raced in),
// read back by ToldStatus, let go with open_msgs' sweep.

var (
	stRecToldClaim = RecordStmts.Add("record.told.claim", `INSERT INTO told_once (msg_id, company_id, status, error_code, told_by, told_at)
		SELECT @p1, @p2, @p3, @p4, @p5, SYSUTCDATETIME()
		WHERE NOT EXISTS (SELECT 1 FROM told_once WITH (UPDLOCK, HOLDLOCK) WHERE msg_id = @p1)`, true)
	stRecToldRead  = RecordStmts.Add("record.told.read", "SELECT TOP (1) status FROM told_once WHERE msg_id = @p1", true)
	stRecToldSweep = RecordStmts.Add("record.told.sweep", `WITH x AS (SELECT TOP (@p1) t.msg_id FROM told_once t
		WHERE t.told_at < DATEADD(DAY, -1, SYSUTCDATETIME())
		AND NOT EXISTS (SELECT 1 FROM open_msgs o WHERE o.msg_id = t.msg_id) ORDER BY t.told_at)
		DELETE FROM x`, false)
)

// SetTold claims what the client of the message ref names is told; true =
// this caller's claim is the one. A store without the table (hot/0091 not
// applied) claims nothing, as before it existed.
func (s *RecordStore) SetTold(ctx context.Context, ref model.RecordRef, st model.Status, errCode, by string) (bool, error) {
	res, err := rExec(ctx, s.db, stRecToldClaim, stRecToldClaim.SQL, Varchar(ref.MsgID), max(ref.CompanyID, 0),
		rTrunc(string(st), 16), rStr(rTrunc(errCode, 32)), rStr(rTrunc(by, 64)))
	switch {
	case MissingTable(err):
		return false, nil
	case IsDuplicate(err):
		return false, nil // another claim landed between the look and the insert
	case err != nil:
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// ToldStatus is what the client of ref was told in the vendor's place, or "".
func (s *RecordStore) ToldStatus(ctx context.Context, ref model.RecordRef) (string, error) {
	var st string
	err := rRow(ctx, s.db, stRecToldRead, stRecToldRead.SQL, Varchar(ref.MsgID)).Scan(&st)
	if errors.Is(err, sql.ErrNoRows) || MissingTable(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return st, nil
}

// sweepTold lets go of claims a day old whose message no longer waits.
func (s *RecordStore) sweepTold(ctx context.Context, limit int) (int64, error) {
	res, err := rExec(ctx, s.db, stRecToldSweep, stRecToldSweep.SQL, limit)
	if MissingTable(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

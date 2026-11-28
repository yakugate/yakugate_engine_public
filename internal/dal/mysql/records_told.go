package mysql

import (
	"context"
	"database/sql"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

var _ dal.ToldOnce = (*Store)(nil)

// "Told once" without Redis (hot/0091, MIG-F7, Saleem 24 Nov 2026: "make it
// work"): what a message's client was told in the vendor's place, claimed by
// one row a message. The receipt policy's answers (no_receipt, a replaced
// vendor receipt, on_accepted / on_refused at submit) may be reached for by
// the vendor role, a receipt on another gateway and the no-receipt sweep at
// once; the first INSERT of the id wins and only it tells the client. With
// Redis the receipt facts carry this (dlr.Service.teller is not used), so the
// table stays empty there. dlr.Teller.

// toldTTLDays is how long a claim outlives its message's wait: a day after
// the answer, once the message no longer waits in open_msgs.
const toldTTLDays = 1

// SetTold claims what the client of the message ref names is told; true =
// this caller's claim is the one, and it tells the client. A store without
// the table (hot/0091 not applied) claims nothing, as before it existed.
func (s *Store) SetTold(ctx context.Context, ref model.RecordRef, st model.Status, errCode, by string) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		"INSERT IGNORE INTO told_once (msg_id, company_id, status, error_code, told_by, told_at) VALUES (?, ?, ?, ?, ?, NOW())",
		ref.MsgID, max(ref.CompanyID, 0), trunc(string(st), 16), nsStr(trunc(errCode, 32)), nsStr(trunc(by, 64)))
	if isNoSuchTable(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// ToldStatus is what the client of ref was told in the vendor's place, or ""
// when nothing was (the vendor's own receipt is its answer).
func (s *Store) ToldStatus(ctx context.Context, ref model.RecordRef) (string, error) {
	var st string
	err := s.db.QueryRowContext(ctx, "SELECT status FROM told_once WHERE msg_id = ?", ref.MsgID).Scan(&st)
	if err == sql.ErrNoRows || isNoSuchTable(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return st, nil
}

// sweepTold lets go of claims a day old whose message no longer waits for a
// receipt (a receipt after that is an orphan, which needs no claim).
func (s *Store) sweepTold(ctx context.Context, limit int) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM told_once WHERE told_at < NOW() - INTERVAL ? DAY
		AND NOT EXISTS (SELECT 1 FROM open_msgs o WHERE o.msg_id = told_once.msg_id) ORDER BY told_at LIMIT ?`, toldTTLDays, limit)
	if isNoSuchTable(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

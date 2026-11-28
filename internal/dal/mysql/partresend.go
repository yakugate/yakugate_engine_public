package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/dbpool"
)

// Long messages' parts waiting to be sent again (dal/partresend.go), in the
// queue database's smpp_part_resend (queue/0052).
var _ = serves(func(d *dal.Driver) { d.PartResends = openPartResends })

func openPartResends(cfg config.Config) (dal.PartResends, error) {
	if !cfg.QueueStoreMySQL() {
		return nil, fmt.Errorf("no MySQL queue database (YAKU_QUEUE_DSN) to keep smpp_part_resend in")
	}
	db, err := dbpool.Get(cfg.QueueDSN)
	if err != nil {
		return nil, err
	}
	return NewPartResends(db), nil
}

var (
	stPartResendSave = TrafficStmts.Add("partresend.save", `
		INSERT INTO smpp_part_resend (msg_id, vendor_id, owner, claim_until, state, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE vendor_id = VALUES(vendor_id), owner = VALUES(owner),
		  claim_until = VALUES(claim_until), state = VALUES(state), updated_at = VALUES(updated_at)`, false)
	stPartResendDrop = TrafficStmts.Add("partresend.drop",
		`DELETE FROM smpp_part_resend WHERE msg_id = ?`, false)
	stPartResendDue = TrafficStmts.Add("partresend.due", `
		SELECT msg_id, owner, claim_until, state FROM smpp_part_resend
		 WHERE vendor_id = ? AND claim_until < ? ORDER BY claim_until LIMIT 50`, false)
	// partresend.take gives one record a new owner while its claim time is
	// still past: of two sessions that saw it, the second changes nothing.
	stPartResendTake = TrafficStmts.Add("partresend.take", `
		UPDATE smpp_part_resend SET owner = ?, claim_until = ?, updated_at = ?
		 WHERE msg_id = ? AND claim_until < ?`, false)
)

// PartResends keeps the records in smpp_part_resend.
type PartResends struct{ db *sql.DB }

var _ dal.PartResends = (*PartResends)(nil)

// NewPartResends keeps the records on db (the queue database).
func NewPartResends(db *sql.DB) *PartResends { return &PartResends{db: db} }

func (s *PartResends) Save(ctx context.Context, r dal.PartResend) error {
	_, err := s.db.ExecContext(ctx, stPartResendSave.SQL, r.MsgID, r.VendorID, r.Owner,
		r.ClaimUntil.UTC(), string(r.State), time.Now().UTC())
	return err
}

func (s *PartResends) Drop(ctx context.Context, _ int64, msgID string) error {
	_, err := s.db.ExecContext(ctx, stPartResendDrop.SQL, msgID)
	return err
}

func (s *PartResends) Claim(ctx context.Context, vendorID int64, owner string, now, until time.Time, n int) ([]dal.PartResend, error) {
	rows, err := s.db.QueryContext(ctx, stPartResendDue.SQL, vendorID, now.UTC())
	if err != nil {
		return nil, err
	}
	var due []dal.PartResend
	for rows.Next() {
		r := dal.PartResend{VendorID: vendorID}
		var state string
		if err := rows.Scan(&r.MsgID, &r.Owner, &r.ClaimUntil, &state); err != nil {
			rows.Close()
			return nil, err
		}
		r.State = []byte(state)
		due = append(due, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []dal.PartResend
	for _, r := range due {
		if len(out) >= n {
			break
		}
		res, err := s.db.ExecContext(ctx, stPartResendTake.SQL, owner, until.UTC(), time.Now().UTC(), r.MsgID, now.UTC())
		if err != nil {
			return out, err
		}
		if k, _ := res.RowsAffected(); k == 1 {
			r.Owner, r.ClaimUntil = owner, until
			out = append(out, r)
		}
	}
	return out, nil
}

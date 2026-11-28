package mssql

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// Long messages' parts waiting to be sent again (dal/partresend.go), in the
// queue database's smpp_part_resend (queue/0052; mirrors
// internal/dal/mysql/partresend.go).

// PartResendStmts is the records' statements.
var PartResendStmts = newRegistry()

var _ = serves(func(d *dal.Driver) { d.PartResends = openPartResends })

func openPartResends(cfg config.Config) (dal.PartResends, error) {
	if !config.IsSQLServerDSN(cfg.QueueDSN) {
		return nil, fmt.Errorf("no SQL Server queue database (YAKU_QUEUE_DSN) to keep smpp_part_resend in")
	}
	db, err := Get(cfg.QueueDSN)
	if err != nil {
		return nil, err
	}
	return NewPartResends(db), nil
}

var (
	stPartResendSave = AddUpsert(PartResendStmts, "partresend.save", UpsertSpec{
		Table: "smpp_part_resend", Keys: []string{"msg_id"},
		Set: []string{"vendor_id = $vendor_id", "owner = $owner", "claim_until = $claim_until",
			"state = $state", "updated_at = $updated_at"},
	}, false)
	stPartResendDrop = PartResendStmts.Add("partresend.drop",
		`DELETE FROM dbo.smpp_part_resend WHERE msg_id = @p1`, false)
	// partresend.claim gives up to @p4 records whose claim time has passed a
	// new owner in one statement (READPAST: a row another session is taking
	// is skipped), OUTPUT to the caller.
	stPartResendClaim = PartResendStmts.Add("partresend.claim", `SET NOCOUNT ON;
WITH due AS (
  SELECT TOP (@p4) msg_id, owner, claim_until, updated_at FROM dbo.smpp_part_resend WITH (UPDLOCK, READPAST, ROWLOCK)
   WHERE vendor_id = @p1 AND claim_until < @p2 ORDER BY claim_until)
UPDATE due SET owner = @p3, claim_until = @p5, updated_at = SYSUTCDATETIME()
OUTPUT inserted.msg_id;`, false)
	stPartResendRead = PartResendStmts.Add("partresend.read",
		`SELECT state FROM dbo.smpp_part_resend WHERE msg_id = @p1 AND owner = @p2`, false)
)

// PartResends keeps the records in smpp_part_resend.
type PartResends struct{ db *sql.DB }

var _ dal.PartResends = (*PartResends)(nil)

// NewPartResends keeps the records on db (the queue database).
func NewPartResends(db *sql.DB) *PartResends { return &PartResends{db: db} }

func (s *PartResends) Save(ctx context.Context, r dal.PartResend) error {
	_, err := stPartResendSave.Exec(ctx, s.db, sql.Named("msg_id", Varchar(r.MsgID)), sql.Named("vendor_id", r.VendorID),
		sql.Named("owner", r.Owner), sql.Named("claim_until", Time(r.ClaimUntil)), sql.Named("state", string(r.State)),
		sql.Named("updated_at", Time(time.Now())))
	return err
}

func (s *PartResends) Drop(ctx context.Context, _ int64, msgID string) error {
	start := time.Now()
	_, err := s.db.ExecContext(ctx, stPartResendDrop.SQL, Varchar(msgID))
	observe(stPartResendDrop, start, 1)
	return err
}

func (s *PartResends) Claim(ctx context.Context, vendorID int64, owner string, now, until time.Time, n int) ([]dal.PartResend, error) {
	if n <= 0 {
		return nil, nil
	}
	start := time.Now()
	rows, err := s.db.QueryContext(ctx, stPartResendClaim.SQL, vendorID, Time(now), owner, int64(n), Time(until))
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	observe(stPartResendClaim, start, int64(len(ids)))
	out := make([]dal.PartResend, 0, len(ids))
	for _, id := range ids {
		var state string
		err := s.db.QueryRowContext(ctx, stPartResendRead.SQL, Varchar(id), owner).Scan(&state)
		if err == sql.ErrNoRows {
			continue // dropped or taken again since
		}
		if err != nil {
			return out, err
		}
		out = append(out, dal.PartResend{MsgID: id, VendorID: vendorID, Owner: owner, ClaimUntil: until, State: []byte(state)})
	}
	return out, nil
}

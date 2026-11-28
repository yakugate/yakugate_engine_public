package bulk

import (
	"context"
	"errors"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// The charge mark of a prepare's paid lookups (19 Nov 2026, E-finish).
//
// A paid lookup is charged when its row is prepared (live HLR on a balance
// or a credit count, internal/billing), and its row is written later, with
// the batch, in the campaign database: two stores, never one transaction.
// A bulk-prep that stopped between the two would charge the lookups of that
// batch again when the next one carries on from the checkpoint.
//
// The house books money once by the way the work is laid out, with no
// once-only marks on the money's side (billing-money.md: "each moment
// happens once by itself"). So the mark is on the campaign's side: before a
// batch's lookups are charged, the mark is raised to the last row of the
// batch that has one; a lookup of a row at or before the mark is never
// charged again. A stop between the mark and the charges leaves those
// lookups charged at most once (charged, or free) — never twice, and never
// to the company's cost.
//
// It lives in bulk_jobs as the row of kind hlr, owned by nobody (owner ''),
// so the job calls reach it with no statement of its own; its checkpoint_seq
// is the mark, in prepare's checkpoint numbers (file × 10^12 + line).

// ChargeMark is the campaign's charge mark (0 = none).
func ChargeMark(ctx context.Context, s dal.CampaignStore, id int64) (int64, error) {
	j, err := s.Job(ctx, id, JobHLR)
	if errors.Is(err, dal.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return j.Checkpoint, nil
}

// SetChargeMark writes the campaign's charge mark.
func SetChargeMark(ctx context.Context, s dal.CampaignStore, id, mark int64) error {
	now := time.Now()
	if _, _, err := s.Claim(ctx, id, JobHLR, "", now, now); err != nil {
		return err
	}
	ok, err := s.Renew(ctx, id, JobHLR, "", now, mark)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("the charge mark was not written")
	}
	return nil
}

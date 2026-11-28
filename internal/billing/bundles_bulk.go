package billing

import (
	"context"
	"sort"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// A bulk campaign paid with bundle units (19 Nov 2026, build-spec.md section
// 5): the units are held from ONE bundle when the campaign is approved, the
// rest of its price from the balance; at the end the units not used go back
// to it. The campaign's messages then carry the units on their money events
// (Event.Bundles) without taking them again: with Redis the DB worker books
// units_used from those events, without Redis the row is the counter and
// TakeHeld moved it already.

// CampaignBundle is the first usable bundle of the company that covers the
// account's MT messages of the type and sender (the account's own first,
// then the company's; soonest expiry, then the oldest, as Cover orders
// them). The network is not judged: a campaign's rows are on many. 0 = none.
func (b *Bundles) CampaignBundle(company, account int64, msgType, sender string) int64 {
	if b == nil || company == 0 {
		return 0
	}
	now := b.now()
	r := CoverReq{Company: company, Account: account, MsgType: msgType, Sender: sender, Parts: 1}
	var cands []*bundle
	b.mu.RLock()
	for _, x := range b.byCompany[company] {
		if x.Status != dal.BundleActive {
			continue
		}
		y := *x
		y.nets = nil // a campaign's rows are on many networks
		if y.covers(r, now) {
			cands = append(cands, x)
		}
	}
	b.mu.RUnlock()
	if len(cands) == 0 {
		return 0
	}
	sort.SliceStable(cands, func(i, j int) bool { return before(cands[i], cands[j]) })
	return cands[0].ID
}

// TakeHeld takes up to n units of bundle id now, for a campaign's hold:
// taken and the units left after. Not usable or empty = 0 taken.
func (b *Bundles) TakeHeld(ctx context.Context, id, n int64) (taken, left int64, err error) {
	if b == nil || id <= 0 || n <= 0 {
		return 0, 0, nil
	}
	taken, left, err = b.take(ctx, id, n, b.now())
	if taken > 0 {
		b.took.Add(taken)
		b.held(ctx, id, taken)
	}
	return taken, left, err
}

// GiveHeld gives n units of a campaign's hold back to bundle id.
func (b *Bundles) GiveHeld(ctx context.Context, id, n int64) {
	if b == nil || id <= 0 || n <= 0 {
		return
	}
	b.Give(ctx, []BundleUse{{ID: id, Units: n}})
	b.held(ctx, id, -n)
}

// SpentHeld says n units of a campaign's hold on bundle id were spent (its
// messages queued: their events book units_used): no longer held.
func (b *Bundles) SpentHeld(ctx context.Context, id, n int64) {
	if b == nil || id <= 0 || n <= 0 {
		return
	}
	b.held(ctx, id, -n)
}

// held moves the bundle's units_held (config/0199, review of 19 Nov 2026).
// With Redis the held units live only as a take on the counter bdl:<id>
// until their messages are sent: a counter Redis lost is seeded from
// units_total - units_used - units_held, so they are not used twice.
// Without Redis the row is the counter (units_used moved at the hold): the
// column is not kept.
func (b *Bundles) held(ctx context.Context, id, n int64) {
	if b.live == nil {
		return
	}
	if err := b.store.AddHeld(context.WithoutCancel(ctx), id, n); err != nil {
		b.logf("bundle %d: %d units held not written (%v): a reseed of its counter may count them as left", id, n, err)
	}
}

// UsableNow says bundle id is one this process may take units from now
// (active or used up, started, not expired), as its view has it.
func (b *Bundles) UsableNow(company, id int64) bool {
	if b == nil || id <= 0 {
		return false
	}
	now := b.now()
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, x := range b.byCompany[company] {
		if x.ID == id {
			return !now.Before(x.StartsAt) && now.Before(x.ExpiresAt)
		}
	}
	return false
}

// HeldBundle reads the bundle a campaign holds units on, from the store
// (an expired or ended bundle is no longer in this process's view):
// found=false when there is none.
func (b *Bundles) HeldBundle(ctx context.Context, id int64) (dal.BundleRow, bool, error) {
	if b == nil || id <= 0 {
		return dal.BundleRow{}, false, nil
	}
	return b.store.Bundle(ctx, id)
}

// BundleOver says a bundle row can no longer be used at now: past its
// expiry, or ended (expired or cancelled).
func BundleOver(x dal.BundleRow, now time.Time) bool {
	return x.Ended || !now.Before(x.ExpiresAt) || x.Status == dal.BundleExpired || x.Status == dal.BundleCancelled
}

package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

// The money of a bulk campaign (build-spec.md section 5, 19 Nov 2026), for
// the Admin API, which calls these as it calls /admin/balance/credit:
//
//	POST /admin/bulk/hold    {campaign_id, by?}           when it is approved
//	POST /admin/bulk/release {campaign_id, reason, by?}   cancel, approval
//	                                                      expiry, an edit after approval
//
// The hold is by the campaign's pay source (bulk.Wallet.Hold): 402
// {error: INSUFFICIENT_BALANCE | BUNDLE_SHORT | CREDIT_LIMIT} when it cannot
// be taken; a second call answers the hold there (again: true). The release
// gives back what is held and not spent; a second call gives back nothing.
// Both write bulk_events; one campaign's calls go one at a time (the lease
// bulk_hold_<id>; 409 BUSY = try again).

// bulkAdmin is what the two endpoints need, opened on first use.
type bulkAdmin struct {
	once   sync.Once
	err    error
	camps  dal.BulkCampaigns
	store  dal.CampaignStore
	locks  dal.Locks
	wallet *bulk.Wallet
}

func (p *Process) bulkMoney() (*bulkAdmin, error) {
	b := &p.bulkAdm
	b.once.Do(func() {
		if !p.cfg.CampaignOn() {
			b.err = dal.ErrCampaignsOff
			return
		}
		if b.camps, b.err = dal.OpenBulkCampaigns(p.cfg); b.err != nil {
			return
		}
		if b.store, b.err = dal.OpenCampaignStore(p.cfg); b.err != nil {
			return
		}
		if l, err := dal.OpenLeases(p.cfg); err == nil {
			b.locks = l.Locks
		}
		w := &bulk.Wallet{Camps: b.camps, Store: b.store, Bundles: p.bundles, Credit: p.credit, Logf: p.log.Printf}
		switch {
		case p.balAdmin != nil:
			w.Balance = bulk.RedisBalance{R: p.balAdmin}
		case p.balances != nil:
			w.Balance = bulk.SQLBalance{DB: p.balances}
		}
		b.wallet = w
	})
	return b, b.err
}

type bulkMoneyIn struct {
	CampaignID int64  `json:"campaign_id"`
	Reason     string `json:"reason"`
	By         int64  `json:"by"`
}

// bulkCampaign reads the body and the campaign, under the campaign's lease;
// done ends the lease. ok=false: the answer is written.
func (p *Process) bulkCampaign(w http.ResponseWriter, r *http.Request) (b *bulkAdmin, in bulkMoneyIn, c dal.BulkCampaign, done func(), ok bool) {
	done = func() {}
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "POST only"})
		return
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in); err != nil || in.CampaignID <= 0 {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "body must be JSON {campaign_id, reason?, by?}"})
		return
	}
	b, err := p.bulkMoney()
	if errors.Is(err, dal.ErrCampaignsOff) {
		writeJSON(w, 409, map[string]string{"error": "CAMPAIGNS_OFF", "message": err.Error()})
		return
	}
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": "CAMPAIGNS_UNAVAILABLE", "message": err.Error()})
		return
	}
	if b.locks != nil {
		l, ans, err := b.locks.TryLock(r.Context(), "bulk_hold_"+strconv.FormatInt(in.CampaignID, 10))
		if err == nil && ans == dal.LockHeld {
			writeJSON(w, 409, map[string]string{"error": "BUSY", "message": "the campaign's money is being moved by another call; try again"})
			return
		}
		if ans == dal.LockTaken {
			done = l.Release
		}
	}
	c, err = b.camps.Campaign(r.Context(), in.CampaignID)
	if errors.Is(err, dal.ErrNoRows) {
		done()
		writeJSON(w, 404, map[string]string{"error": "NOT_FOUND", "message": "there is no campaign #" + strconv.FormatInt(in.CampaignID, 10)})
		return
	}
	if err != nil {
		done()
		writeJSON(w, 500, map[string]string{"error": "CAMPAIGN_READ_FAILED", "message": err.Error()})
		return
	}
	return b, in, c, done, true
}

// bulkPayer is who the campaign's money is held for, as its account stands.
func (p *Process) bulkPayer(c dal.BulkCampaign) bulk.Payer {
	py := bulk.Payer{Company: c.CompanyID, Account: c.AccountID, Prepaid: true, Sender: c.Sender,
		MsgType: model.MsgTransactional}
	if a, ok := p.ref.AccountByID(c.AccountID); ok && a != nil {
		py.Prepaid = a.Prepaid()
		py.MsgType = model.MsgTypeOf(a.MsgTypeOf(c.Sender))
		py.BundleExpiry = a.Campaigns().BundleExpiry
		py.BundleOnly = a.BundleUse == billing.BundleOnly
	}
	return py
}

func (p *Process) handleBulkHold(w http.ResponseWriter, r *http.Request) {
	b, in, c, done, ok := p.bulkCampaign(w, r)
	if !ok {
		return
	}
	defer done()
	switch c.State {
	case bulk.Prepared, bulk.PendingApproval, bulk.Approved, bulk.Running, bulk.Paused:
	default:
		writeJSON(w, 409, map[string]string{"error": "NOT_HOLDABLE", "message": "a campaign in state " + c.State + " holds no money"})
		return
	}
	res, err := b.wallet.Hold(context.WithoutCancel(r.Context()), c, p.bulkPayer(c), in.By)
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": "HOLD_FAILED", "message": err.Error()})
		return
	}
	if res.Refused != "" {
		writeJSON(w, 402, map[string]any{"ok": false, "error": res.Refused})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "held_micro": res.HeldMicro, "held_units": res.HeldUnits,
		"held_credit_micro": res.HeldCredit, "bundle_id": res.BundleID, "again": res.Again})
}

func (p *Process) handleBulkRelease(w http.ResponseWriter, r *http.Request) {
	b, in, c, done, ok := p.bulkCampaign(w, r)
	if !ok {
		return
	}
	defer done()
	reason := in.Reason
	if reason == "" {
		reason = "released"
	}
	// Not while rows may be on their way to a queue (a runner holds the
	// campaign, or rows are left sending): the bulk-run gives back what was
	// never queued itself once its runner lets go (19 Nov 2026, review).
	if busy, err := bulk.InFlight(r.Context(), b.store, c.ID, time.Now()); err != nil {
		writeJSON(w, 503, map[string]string{"error": "RELEASE_FAILED", "message": err.Error()})
		return
	} else if busy {
		writeJSON(w, 409, map[string]string{"error": "RUNNING", "message": "a bulk-run is sending this campaign (or rows of it are still on their way): it gives back what is not spent when it stops"})
		return
	}
	money, units, err := b.wallet.Release(context.WithoutCancel(r.Context()), c, p.bulkPayer(c), reason, in.By)
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": "RELEASE_FAILED", "message": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "released_micro": money, "released_units": units})
}

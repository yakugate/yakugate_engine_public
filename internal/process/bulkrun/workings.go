package bulkrun

import (
	"context"
	"errors"
	"strconv"

	"github.com/yakugate/yakugate/internal/acceptwire"
	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/refdata"
)

// Step looks for work, every second.
//
// INPUT   the test sends queued; the approved campaigns whose approval
//
//	expired; the campaigns that reached a final state still holding
//	money or rows; the approved and running campaigns.
//
// LOGIC   tests are sent (tests.go); an expired approval goes back to
//
//	pending_approval with its hold released; a final campaign's hold
//	is given back and its rows deleted; an account with campaigns to
//	send gets a runner here when this gateway takes its lock.
//
// OUTPUT  queued messages, state moves, events, money given back.
func (p *Process) Step(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			p.figs.fault.Note(p.now(), "campaigns not read: "+err.Error())
		}
	}()
	if p.off != "" {
		if !p.said {
			p.log.Printf("idle: %s", p.off)
			p.said = true
		}
		return nil
	}
	p.startOnce.Do(func() {
		p.ctx, p.cancel = context.WithCancel(context.Background())
		acceptwire.Start(p.ctx, p.ref, p.money, Role)
	})
	if !p.ref.Ref.Ready() {
		return nil // the reference cache is not loaded yet
	}
	p.sendTests(ctx)
	p.expireApprovals(ctx)
	p.settleFinal(ctx)
	return p.startRunners(ctx)
}

// payer is who a campaign's money is held for, as its account stands.
func payer(a *refdata.Account, c dal.BulkCampaign) bulk.Payer {
	py := bulk.Payer{Company: c.CompanyID, Account: c.AccountID, Prepaid: a == nil || a.Prepaid(),
		MsgType: model.MsgTypeOf(msgTypeOf(a, c.Sender)), Sender: c.Sender}
	if a != nil {
		py.BundleExpiry = a.Campaigns().BundleExpiry
		py.BundleOnly = a.BundleUse == billing.BundleOnly
	}
	return py
}

func msgTypeOf(a *refdata.Account, sender string) string {
	if a == nil {
		return model.MsgTransactional
	}
	return a.MsgTypeOf(sender)
}

// account is the campaign's account as the reference cache has it (a copy).
func (p *Process) account(id int64) (*refdata.Account, bool) {
	a, ok := p.ref.Ref.AccountByID(id)
	if !ok || a == nil {
		return nil, false
	}
	cp := *a
	return &cp, true
}

// expireApprovals sends an approved campaign not started by its
// approval_expires_at back for approval, its hold released.
func (p *Process) expireApprovals(ctx context.Context) {
	var after int64
	for {
		cs, err := p.camps.InStates(ctx, []string{bulk.Approved}, after, 200)
		if err != nil {
			return
		}
		for _, c := range cs {
			after = c.ID
			if c.ApprovalExpiresAt.IsZero() || p.now().Before(c.ApprovalExpiresAt) || !c.StartedAt.IsZero() {
				continue
			}
			unlock, locked := p.wallet.Lock(ctx, c.ID)
			if !locked {
				continue
			}
			ok, err := p.camps.Move(ctx, c.ID, dal.BulkMove{From: []string{bulk.Approved}, To: bulk.PendingApproval})
			if err != nil || !ok {
				unlock()
				continue
			}
			p.figs.approvalsExpired.Add(1)
			p.event(ctx, c.ID, bulk.EvApprovalExpired, 0, 0, map[string]any{"expired_at": c.ApprovalExpiresAt})
			a, _ := p.account(c.AccountID)
			if m, u, err := p.wallet.Release(ctx, c, payer(a, c), "approval expired", 0); err != nil {
				p.fault("campaign %d: hold not released after its approval expired: %v", c.ID, err)
			} else {
				p.figs.noteRelease(m, u)
			}
			unlock()
		}
		if len(cs) < 200 {
			return
		}
	}
}

// settleFinal gives back what a campaign in a final state still holds (one
// cancelled or terminated from the portal, one that failed) and deletes the
// rows of every final campaign still in the campaign database.
func (p *Process) settleFinal(ctx context.Context) {
	var after int64
	for {
		cs, err := p.camps.FinalHolding(ctx, after, 200)
		if err != nil {
			break
		}
		for _, c := range cs {
			after = c.ID
			a, _ := p.account(c.AccountID)
			// Not while a runner still holds it (a batch on its way to the
			// queues), and only once its rows left sending are settled: what
			// went is spent, what never reached a queue given back.
			if busy, err := p.runnerHolds(ctx, c.ID); err != nil || busy {
				continue
			}
			unlock, locked := p.wallet.Lock(ctx, c.ID)
			if !locked {
				continue // another moves its money now: looked at again
			}
			if p.settleSending(ctx, c, a) == 0 {
				if m, u, err := p.wallet.Release(ctx, c, payer(a, c), "campaign "+c.State, 0); err != nil {
					p.fault("campaign %d: hold not given back: %v", c.ID, err)
				} else {
					p.figs.noteRelease(m, u)
				}
			} // else rows too young to judge: looked at again
			unlock()
		}
		if len(cs) < 200 {
			break
		}
	}
	after = 0
	for {
		ids, err := p.store.JobCampaigns(ctx, after, 500)
		if err != nil {
			return
		}
		for _, id := range ids {
			after = id
			c, err := p.camps.Campaign(ctx, id)
			if err == nil && bulk.Final(c.State) {
				// Its money first (above): rows left sending are what it
				// is settled by.
				if m, u := bulk.Outstanding(c); m > 0 || u > 0 {
					continue
				}
				if busy, berr := p.runnerHolds(ctx, id); berr != nil || busy {
					continue
				}
				// Rows left sending (a postpaid campaign holds nothing) are
				// settled before the rows go: what went is counted sent.
				if n, _, _, serr := p.store.RowTotals(ctx, id, bulk.RowSending); serr != nil {
					continue
				} else if n > 0 {
					a, _ := p.account(c.AccountID)
					if p.settleSending(ctx, c, a) > 0 {
						continue
					}
				}
			}
			if err == dal.ErrNoRows || (err == nil && bulk.Final(c.State)) {
				if err := bulk.Cleanup(ctx, p.store, id); err != nil {
					p.fault("campaign %d: rows not deleted: %v", id, err)
				}
			}
		}
		if len(ids) < 500 {
			return
		}
	}
}

// runnerHolds says a bulk-run (this one or another) holds the campaign's run
// job now.
func (p *Process) runnerHolds(ctx context.Context, id int64) (bool, error) {
	j, err := p.store.Job(ctx, id, bulk.JobRun)
	if errors.Is(err, dal.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return j.Owner != "" && j.ClaimUntil.After(p.now()), nil
}

// startRunners gives every account with an approved or running campaign a
// runner here, when this gateway takes the account's lock and may send at
// least one of its campaigns.
func (p *Process) startRunners(ctx context.Context) error {
	var after int64
	seen := map[int64]bool{}
	for {
		cs, err := p.camps.InStates(ctx, []string{bulk.Approved, bulk.Running}, after, 500)
		if err != nil {
			return err
		}
		for _, c := range cs {
			after = c.ID
			if seen[c.AccountID] {
				continue
			}
			seen[c.AccountID] = true
			p.tryRunner(ctx, c.AccountID)
		}
		if len(cs) < 500 {
			return nil
		}
	}
}

func (p *Process) tryRunner(ctx context.Context, account int64) {
	p.mu.Lock()
	if p.runners[account] || p.now().Before(p.notHere[account]) {
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	a, ok := p.account(account)
	if !ok || !bulk.MayPrepare(p.here, a.Deployments) {
		return
	}
	var held dal.HeldLock
	if p.locks != nil {
		l, ans, err := p.locks.TryLock(ctx, "bulk_run_acct_"+strconv.FormatInt(account, 10))
		switch {
		case err != nil:
			// The lock could not be asked: each campaign's job claim decides.
		case ans == dal.LockHeld:
			return
		case ans == dal.LockTaken:
			held = l
		}
	}
	p.mu.Lock()
	p.runners[account] = true
	p.mu.Unlock()
	p.wg.Add(1)
	go p.runAccount(account, held)
}

func (p *Process) event(ctx context.Context, id int64, kind string, amount, units int64, detail map[string]any) {
	if err := p.camps.Event(context.WithoutCancel(ctx), dal.BulkEvent{CampaignID: id, Kind: kind, AmountMicro: amount,
		Units: units, Detail: bulk.Detail(detail)}); err != nil {
		p.fault("campaign %d: event %s not written: %v", id, kind, err)
	}
}

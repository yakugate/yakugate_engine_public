package bulkprep

import (
	"context"
	"strconv"
	"time"

	"github.com/yakugate/yakugate/internal/acceptwire"
	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/refdata"
)

// Step finds work, every two seconds.
//
// INPUT   the campaigns in state preparing and prep_paused (config store).
// LOGIC   a paused one resumes when its money is there again, and fails
//
//	once it has waited prep_pause_days; a preparing one this gateway
//	may prepare (its account is served here) is claimed — the lock
//	bulk_prep_<id> and the job's claim time — when a worker is free.
//
// OUTPUT  a goroutine a claimed campaign (prepare.go); state moves and
//
//	events for the paused.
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
	var after, pausedNow int64
	for {
		paused, err := p.camps.InStates(ctx, []string{bulk.PrepPaused}, after, 200)
		if err != nil {
			return err
		}
		for _, c := range paused {
			after = c.ID
			if p.judgePaused(ctx, c) {
				pausedNow++
			}
		}
		if len(paused) < 200 {
			break
		}
	}
	// The gauges are set once a full look is done (a look cut short by an
	// error leaves the last ones).
	p.figs.pausedNow.Store(pausedNow)
	after = 0
	var offNow, waitWorker int64
	for {
		cs, err := p.camps.InStates(ctx, []string{bulk.Preparing}, after, 200)
		if err != nil {
			return err
		}
		for _, c := range cs {
			after = c.ID
			switch p.freeFor(c.ID) {
			case slotHere:
				continue
			case slotFull:
				if _, mine := p.account(c); mine {
					waitWorker++
				}
				continue
			}
			if p.tryClaim(ctx, c) == claimAccountOff {
				offNow++
			}
		}
		if len(cs) < 200 {
			p.figs.accountOffNow.Store(offNow)
			p.figs.waitingWorker.Store(waitWorker)
			return nil
		}
	}
}

// What a worker slot is for a campaign: free, taken by this very campaign
// (it is being prepared here), or every worker busy.
const (
	slotFree = iota
	slotHere
	slotFull
)

func (p *Process) freeFor(id int64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, here := p.active[id]; here {
		return slotHere
	}
	if len(p.active) >= p.workers {
		return slotFull
	}
	return slotFree
}

// What tryClaim did.
const (
	claimNone       = iota // not claimed (not served here, held elsewhere, a fault)
	claimTaken             // claimed: a worker prepares it
	claimAccountOff        // its account is off: not prepared
)

// account is the campaign's account as the reference cache has it (a copy),
// when this gateway may prepare its campaigns.
func (p *Process) account(c dal.BulkCampaign) (*refdata.Account, bool) {
	a, ok := p.ref.Ref.AccountByID(c.AccountID)
	if !ok || a == nil {
		return nil, false
	}
	cp := *a
	return &cp, bulk.MayPrepare(p.here, cp.Deployments)
}

// tryClaim takes a campaign: the database lock (held for as long as it is
// prepared here; it goes when this process dies), then the job's claim time,
// which another gateway waits out before it carries on from the checkpoint.
func (p *Process) tryClaim(ctx context.Context, c dal.BulkCampaign) int {
	a, ok := p.account(c)
	if !ok {
		return claimNone
	}
	if a.Off(p.now()) {
		// Suspended or expired: not prepared (no paid lookup is made) until
		// it is on again; the campaign says why.
		if c.WaitingReason != bulk.WaitAccountOff {
			p.camps.SetWaiting(ctx, c.ID, bulk.WaitAccountOff)
		}
		return claimAccountOff
	}
	if c.WaitingReason == bulk.WaitAccountOff {
		p.camps.SetWaiting(ctx, c.ID, bulk.WaitNone)
	}
	var held dal.HeldLock
	if p.locks != nil {
		l, ans, err := p.locks.TryLock(ctx, "bulk_prep_"+strconv.FormatInt(c.ID, 10))
		switch {
		case err != nil:
			// The lock could not be asked: the claim time alone decides.
		case ans == dal.LockHeld:
			return claimNone
		case ans == dal.LockTaken:
			held = l
		}
	}
	now := p.now()
	job, ok, err := p.store.Claim(ctx, c.ID, bulk.JobPrep, p.owner, now, now.Add(p.claimFor))
	if err != nil || !ok {
		if held != nil {
			held.Release()
		}
		if err != nil {
			p.fault("campaign %d: prepare job not claimed: %v", c.ID, err)
		}
		return claimNone
	}
	look := &prepLook{since: p.now(), account: c.AccountID}
	p.mu.Lock()
	p.active[c.ID] = look
	p.mu.Unlock()
	p.wg.Add(1)
	go p.prepare(c, held, job, look)
	return claimTaken
}

func (p *Process) done(id int64, held dal.HeldLock) {
	if held != nil {
		held.Release()
	}
	p.mu.Lock()
	delete(p.active, id)
	p.mu.Unlock()
	p.wg.Done()
}

// pausedSince is when the campaign's prepare last paused (its last
// prep_paused event, one query; the row's updated_at when there is none).
func (p *Process) pausedSince(ctx context.Context, c dal.BulkCampaign) time.Time {
	if e, found, err := p.camps.LastEvent(ctx, c.ID, []string{bulk.EvPrepPaused}); err == nil && found {
		return e.CreatedAt
	}
	return c.UpdatedAt
}

// judgePaused resumes a prepare paused for money when it is there again
// (prepaid: a balance above 0; postpaid: under the credit limit), and fails
// one that waited longer than the account's prep_pause_days. It answers
// whether the campaign is one of this gateway's and still paused (the
// status's paused_for_balance).
func (p *Process) judgePaused(ctx context.Context, c dal.BulkCampaign) bool {
	a, ok := p.account(c)
	if !ok {
		return false
	}
	days := a.Campaigns().PrepPauseDays
	if days <= 0 {
		days = 3
	}
	if since := p.pausedSince(ctx, c); !since.IsZero() && p.now().Sub(since) > time.Duration(days)*24*time.Hour {
		why := "prepare paused for money longer than " + strconv.Itoa(days) + " day(s)"
		if p.fail(ctx, c.ID, []string{bulk.PrepPaused}, why) {
			p.log.Printf("campaign %d: %s", c.ID, why)
			return false
		}
		return true
	}
	if a.Off(p.now()) || !p.covered(ctx, a) {
		return true
	}
	wait := bulk.WaitNone
	if ok, err := p.camps.Move(ctx, c.ID, dal.BulkMove{From: []string{bulk.PrepPaused}, To: bulk.Preparing, Wait: &wait}); err == nil && ok {
		p.figs.resumed.Add(1)
		p.event(ctx, c.ID, bulk.EvPrepResumed, 0, 0, nil)
		return false
	}
	return true
}

// covered says a paid lookup can be charged now.
func (p *Process) covered(ctx context.Context, a *refdata.Account) bool {
	if a.Prepaid() {
		bal, ok := p.money.Reserver.(interface {
			Balance(ctx context.Context, companyID int64) (float64, error)
		})
		if !ok {
			return false
		}
		v, err := bal.Balance(ctx, a.CompanyID)
		return err == nil && v > 0
	}
	return !p.money.Credit.Reached(ctx, a.CompanyID, a.CompanyCredit)
}

// fail ends a campaign's prepare as failed (from one of states), with why,
// and deletes its rows. false when it was not in those states.
func (p *Process) fail(ctx context.Context, id int64, from []string, why string) bool {
	ok, err := p.camps.Move(context.WithoutCancel(ctx), id, dal.BulkMove{From: from, To: bulk.Failed, Finished: true, Error: &why})
	if err != nil || !ok {
		return false
	}
	p.figs.failed.Add(1)
	p.event(ctx, id, bulk.EvFailed, 0, 0, map[string]any{"why": why})
	if err := bulk.Cleanup(context.WithoutCancel(ctx), p.store, id); err != nil {
		p.fault("campaign %d: rows not deleted after it failed: %v", id, err)
	}
	return true
}

func (p *Process) event(ctx context.Context, id int64, kind string, amount, units int64, detail map[string]any) {
	if err := p.camps.Event(context.WithoutCancel(ctx), dal.BulkEvent{CampaignID: id, Kind: kind, AmountMicro: amount,
		Units: units, Detail: bulk.Detail(detail)}); err != nil {
		p.fault("campaign %d: event %s not written: %v", id, kind, err)
	}
}

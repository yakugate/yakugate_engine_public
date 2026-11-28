package bulkrun

import (
	"context"
	"reflect"
	"sort"
	"strconv"
	"time"

	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/refdata"
)

// camp is what an account runner keeps of one of its campaigns.
type camp struct {
	claimed   bool
	cursor    int64 // the last seq looked at (the job's checkpoint)
	renewedAt time.Time
	wait      string // the waiting reason last written
	// The vendors of the ready rows and whether each is placed here, read
	// again every vendorsEvery.
	vendorsAt time.Time
	placed    bool
	hourAt    time.Time // the spread window sentHour counts (bulk.WindowStart)
	sentHour  int64
	// settledAt is when rows left sending were last looked at (zero = at
	// the next batch), sending how many were still to judge then.
	settledAt time.Time
	sending   int
	// The bundle the campaign holds units on, read again every
	// vendorsEvery: its expiry and whether it has ended.
	bundleAt    time.Time
	bundleID    int64
	bundleFound bool
	bundleEnds  time.Time
	bundleOver  bool
	// base is the seq before the first row of this run (run_base_seq of
	// its started event): a row's slot is its position after it.
	base     int64
	baseRead bool
	// fails is how often each row was refused for now (dropped at maxTries).
	fails map[int64]int
	// idMs is the ULID time (ms) of the last batch's message ids: each batch
	// gets a later one (batchIDs), so settleSending can tell a batch apart.
	idMs uint64
	// startLooked: the reference cache was looked at again before this
	// campaign's start (NEWB-F7).
	startLooked bool
}

// pos is a row's position in this run (0 = its first row), for its slot and
// validity.
func (st *camp) pos(seq int64) int64 { return max(seq-1-st.base, 0) }

const vendorsEvery = 30 * time.Second

// runAccount sends one account's campaigns while this gateway holds the
// account (its lock), until none is left to send, the lock is lost, or the
// role stops. Each tick: why each campaign waits, or a batch of its rows.
func (p *Process) runAccount(account int64, held dal.HeldLock) {
	ctx := p.ctx
	camps := map[int64]*camp{}
	defer func() {
		for id, c := range camps {
			if c.claimed && !p.dies {
				p.store.Release(context.WithoutCancel(ctx), id, bulk.JobRun, p.owner)
			}
		}
		if held != nil {
			held.Release()
		}
		p.mu.Lock()
		delete(p.runners, account)
		p.mu.Unlock()
		p.forgetCamps(account, 0)
		p.wg.Done()
	}()
	pacer := &bulk.Pacer{}
	t := time.NewTicker(p.tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if held != nil {
			if err := held.Alive(ctx); err != nil {
				p.fault("account %d: its lock is lost (%v); its campaigns are left to another gateway", account, err)
				return
			}
		}
		if !p.accountTick(ctx, account, pacer, camps) {
			return
		}
	}
}

// accountTick is one tick of an account's runner: false = nothing left
// for it here.
func (p *Process) accountTick(ctx context.Context, account int64, pacer *bulk.Pacer, camps map[int64]*camp) bool {
	a, ok := p.account(account)
	if !ok || !bulk.MayPrepare(p.here, a.Deployments) {
		return false
	}
	cs, err := p.camps.OfAccount(ctx, account, []string{bulk.Approved, bulk.Running})
	if err != nil {
		p.fault("account %d: campaigns not read: %v", account, err)
		return true
	}
	if len(cs) == 0 {
		return false
	}
	cfg := a.Campaigns()
	pacer.TPS = max(cfg.TPS, 1)
	switches, err := p.camps.Switches(ctx)
	if err != nil {
		// Not known whether a kill switch is on: nothing is sent this tick.
		p.fault("account %d: kill switches not read (%v): waits", account, err)
		return true
	}
	p.figs.noteSwitches(p.now(), switches)
	running := 0
	for _, c := range cs {
		if c.State == bulk.Running {
			running++
		}
	}
	// Running ones first, then the approved in id order.
	sort.SliceStable(cs, func(i, j int) bool {
		if (cs[i].State == bulk.Running) != (cs[j].State == bulk.Running) {
			return cs[i].State == bulk.Running
		}
		return cs[i].ID < cs[j].ID
	})
	sendable := false
	for _, c := range cs {
		st := camps[c.ID]
		if st == nil {
			// The reason the row holds now, written by an earlier runner (a
			// restart, another gateway, a runner that ended and came back):
			// what a new reason is compared with. Starting from "" left a
			// stored "schedule" in place for good once the campaign could send
			// (Saleem, 23 Nov 2026: "waiting for start" stayed after Start).
			st = &camp{wait: c.WaitingReason}
			camps[c.ID] = st
		}
		wait := p.judge(ctx, c, a, cfg, switches, running, st)
		if wait == "" && c.State == bulk.Approved && p.ref.Syncer == nil && !st.startLooked {
			// Without Redis the reference cache looks for changes every 30 s
			// (YAKU_CACHE_REFRESH_SEC) and the Admin API's nudge reaches the
			// http-server only: a Campaigns-tab change saved just before the
			// start was not used (NEWB-F7, 23 Nov 2026). Looked at once more
			// now (the fingerprint; a reload only when something moved); when
			// the account's campaign settings moved, the tick ends and the next
			// one judges and starts with them.
			st.startLooked = true
			if err := p.ref.Ref.Refresh(ctx); err == nil {
				if fresh, ok := p.account(account); ok && !reflect.DeepEqual(fresh.Campaigns(), cfg) {
					return true
				}
			}
		}
		if wait == "" && c.State == bulk.Approved {
			// A run from the start (started_at empty: the first, or one after
			// it went back to prepared): its slots count from its first
			// ready row.
			var base int64
			if c.StartedAt.IsZero() {
				if first, err := p.store.Rows(ctx, c.ID, bulk.RowReady, 0, 1); err == nil && len(first) == 1 {
					base = first[0].Seq - 1
				}
			} else {
				base = p.runBase(ctx, c.ID)
			}
			if ok, err := p.camps.Move(ctx, c.ID, dal.BulkMove{From: []string{bulk.Approved}, To: bulk.Running,
				Started: true}); err == nil && ok {
				running++
				c.State = bulk.Running
				c.StartedAt = p.now().UTC().Truncate(time.Second)
				if cur, err := p.camps.Campaign(ctx, c.ID); err == nil {
					c = cur
				}
				st.base, st.baseRead = base, true
				p.event(ctx, c.ID, bulk.EvStarted, 0, 0, map[string]any{"deployment": p.here, "run_base_seq": base})
			} else {
				continue
			}
		}
		if wait == "" {
			sendable = true
			wait = p.sendSome(ctx, c, a, cfg, pacer, switches, st)
		} else if wait != bulk.WaitDeployment {
			sendable = true
		}
		if wait != st.wait {
			p.camps.SetWaiting(ctx, c.ID, wait)
			switch wait {
			case bulk.WaitQuiet:
				p.event(ctx, c.ID, bulk.EvQuiet, 0, 0, map[string]any{"window": cfg.QuietWindow})
			case bulk.WaitSwitch:
				p.event(ctx, c.ID, bulk.EvSwitch, 0, 0, nil)
			}
			st.wait = wait
		}
		p.showCamp(account, c.ID, wait)
	}
	// A campaign that left the list (terminated, paused, cancelled, back to
	// prepared): its run job is let go now, so its money can be settled
	// (settleFinal, /admin/bulk/release) — a batch of it was finished above.
	listed := map[int64]bool{}
	for _, c := range cs {
		listed[c.ID] = true
	}
	for id, st := range camps {
		if listed[id] {
			continue
		}
		if st.claimed {
			p.store.Release(context.WithoutCancel(ctx), id, bulk.JobRun, p.owner)
		}
		delete(camps, id)
		p.forgetCamps(account, id)
	}
	if !sendable {
		// Nothing of this account can be sent here: leave it to a gateway
		// that can, for a while.
		p.mu.Lock()
		p.notHere[account] = p.now().Add(p.backoff)
		p.mu.Unlock()
		return false
	}
	return true
}

// judge says why a campaign waits now ("" = it may send): the schedule
// (an approved one, by its time or its trigger), max_running, a kill
// switch for all or its company, the account's campaign quiet window, and
// whether every vendor of its rows is placed on this gateway.
func (p *Process) judge(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, cfg model.CampaignConfig,
	switches []dal.BulkSwitch, running int, st *camp) string {
	now := p.now()
	if a.Off(now) {
		// Suspended (the account or its company) or expired: nothing of it
		// is sent until it is on again (review, 19 Nov 2026).
		return bulk.WaitAccountOff
	}
	if w := p.bundleExpiry(ctx, c, a, cfg, st); w != "" {
		return w
	}
	if c.State == bulk.Approved {
		if c.ScheduleAt.IsZero() || now.Before(c.ScheduleAt) {
			return bulk.WaitSchedule // a trigger from the portal starts one with no time
		}
		if running >= max(cfg.MaxRunning, 1) {
			return bulk.WaitMaxRunning
		}
	}
	for _, s := range switches {
		if s.On && (s.Scope == "all" || (s.Scope == "company" && s.RefID == c.CompanyID)) {
			return bulk.WaitSwitch
		}
	}
	if w, err := bulk.ParseWindow(cfg.QuietWindow); err == nil && w.Quiet(now, bulk.Zone(a.CompanyTimezone)) {
		return bulk.WaitQuiet
	}
	if now.Sub(st.vendorsAt) >= vendorsEvery {
		st.placed = p.placedHere(ctx, c, a)
		st.vendorsAt = now
	}
	if !st.placed {
		return bulk.WaitDeployment
	}
	return ""
}

// placedHere says the account is served here and every vendor of the
// campaign's ready rows is placed here.
func (p *Process) placedHere(ctx context.Context, c dal.BulkCampaign, a *refdata.Account) bool {
	ids, err := p.store.ReadyVendors(ctx, c.ID)
	if err != nil {
		return false
	}
	deps := map[int64]deployment.List{}
	for _, r := range p.ref.Ref.Routes() {
		if _, ok := deps[r.VendorID]; !ok {
			deps[r.VendorID] = r.VendorDeployments
		}
	}
	var vendors []bulk.Allower
	for _, id := range ids {
		if l, ok := deps[id]; ok {
			vendors = append(vendors, l)
		}
	}
	return bulk.MaySend(p.here, a.Deployments, vendors)
}

// bundleExpiry acts on the account's bundle_expiry (Campaigns tab) for a
// campaign that holds units on a bundle (19 Nov 2026, E-finish):
//
//   - keep: nothing — the units held stay valid after the bundle expires
//     (what is not spent at the end goes back to a bundle that has ended,
//     which keeps nothing back, as its own units at expiry).
//   - pause: once the bundle has expired (or ended), the campaign goes back
//     to prepared, waiting_reason bundle_expired, its approval cleared and
//     what it holds (units and money) given back; its rows stay ready. The
//     creator picks how to pay again and it is approved again.
//   - refuse: the hold refused it already when its last message would be
//     due at or after the expiry; an approved one whose start (a trigger
//     now, or its time) would make it so goes back to prepared the same way,
//     waiting_reason bundle_expires; one whose bundle ended anyway, as pause.
//
// Answers the waiting reason when it sent the campaign back ("" = it may go
// on).
func (p *Process) bundleExpiry(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, cfg model.CampaignConfig, st *camp) string {
	mode := cfg.BundleExpiry
	if c.PaySource != bulk.PayBundle || c.BundleID == 0 || (mode != model.CampaignBundlePause && mode != model.CampaignBundleRefuse) {
		return ""
	}
	if _, units := bulk.Outstanding(c); units <= 0 {
		return ""
	}
	now := p.now()
	if st.bundleID != c.BundleID || now.Sub(st.bundleAt) >= vendorsEvery {
		x, found, err := p.wallet.Bundles.HeldBundle(ctx, c.BundleID)
		if err != nil {
			return "" // looked at again at the next tick
		}
		st.bundleAt, st.bundleID, st.bundleFound = now, c.BundleID, found
		st.bundleEnds, st.bundleOver = x.ExpiresAt, found && (x.Ended || x.Status == dal.BundleExpired || x.Status == dal.BundleCancelled)
	}
	if !st.bundleFound {
		return ""
	}
	over := st.bundleOver || !now.Before(st.bundleEnds)
	switch {
	case over:
		return p.bundleBack(ctx, c, a, st, mode, bulk.WaitBundleExpired)
	case mode == model.CampaignBundleRefuse && c.State == bulk.Approved && !c.ScheduleAt.IsZero() && !c.ScheduleAt.After(now):
		// Due to start now: its last message would be due when?
		n, _, _, err := p.store.RowTotals(ctx, c.ID, bulk.RowReady)
		if err == nil && n > 0 && !bulk.LastSlot(now, n, c.PerHour, c.SpreadMinutes).Before(st.bundleEnds) {
			return p.bundleBack(ctx, c, a, st, mode, bulk.WaitBundleExpires)
		}
	}
	return ""
}

// bundleBack sends a campaign whose bundle expired back to prepared: its
// approval cleared, what it holds given back, its run job let go.
func (p *Process) bundleBack(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, st *camp, mode, wait string) string {
	ctx = context.WithoutCancel(ctx)
	if p.settleSending(ctx, c, a) > 0 {
		return "" // rows a stopped bulk-run left sending are judged first
	}
	unlock, locked := p.wallet.Lock(ctx, c.ID)
	if !locked {
		return "" // the campaign's money is being moved: tried again
	}
	defer unlock()
	ok, err := p.camps.Move(ctx, c.ID, dal.BulkMove{From: []string{bulk.Approved, bulk.Running}, To: bulk.Prepared,
		Wait: &wait, ClearApproval: true, ClearStarted: true})
	if err != nil || !ok {
		return ""
	}
	cur, err := p.camps.Campaign(ctx, c.ID)
	if err != nil {
		cur = c
	}
	money, units, err := p.wallet.Release(ctx, cur, payer(a, cur), "bundle "+strconv.FormatInt(c.BundleID, 10)+" expired", 0)
	if err != nil {
		p.fault("campaign %d: hold not given back after its bundle expired: %v", c.ID, err)
	} else {
		p.figs.noteRelease(money, units)
	}
	p.event(ctx, c.ID, bulk.EvBundleExpired, money, units, map[string]any{"mode": mode, "bundle_id": c.BundleID,
		"expires_at": st.bundleEnds.UTC().Format(time.RFC3339), "refunded_micro": money, "refunded_units": units,
		"waiting_reason": wait})
	if st.claimed {
		p.store.Release(ctx, c.ID, bulk.JobRun, p.owner)
		st.claimed = false
	}
	p.log.Printf("campaign %d: back to prepared (%s): bundle %d expires %s", c.ID, wait, c.BundleID, st.bundleEnds.UTC().Format(time.RFC3339))
	return wait
}

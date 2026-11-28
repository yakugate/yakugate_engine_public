package bulkrun

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/crypto"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/pipeline"
	"github.com/yakugate/yakugate/internal/refdata"
)

// sendPriority is a campaign message's priority: behind live traffic (5,
// or the client's own), as the PO ruled on 19 Nov 2026.
const sendPriority = 9

// sendSome sends one batch of a running campaign's rows: as many as the
// account's tps leaves this second and the campaign's per_hour leaves this
// spread window (spread_minutes), in seq order from its checkpoint, skipping the rows of paused
// networks and of vendors switched off, dropping (and giving back the money
// of) a row past its validity. It answers why the campaign waits now ("" =
// it does not).
func (p *Process) sendSome(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, cfg model.CampaignConfig,
	pacer *bulk.Pacer, switches []dal.BulkSwitch, st *camp) string {
	now := p.now()
	if !st.claimed || now.Sub(st.renewedAt) > p.claimFor/3 {
		if !p.claim(ctx, c, st) {
			return bulk.WaitNone // another gateway holds the job until its claim time passes
		}
	}
	if now.Sub(st.settledAt) >= p.settleEvery {
		// Rows a stopped bulk-run left sending: looked at when this owner
		// takes the job, and again while any is left.
		st.settledAt = now
		st.sending = p.settleSending(ctx, c, a)
		if st.sending == 0 {
			st.settledAt = now.Add(time.Hour) // none: looked at again only after a new claim
		}
	}
	want := p.batch
	if c.PerHour > 0 {
		win := bulk.WindowStart(now, c.SpreadMinutes)
		if !win.Equal(st.hourAt) {
			n, err := p.store.SentSince(ctx, c.ID, win)
			if err != nil {
				return st.wait
			}
			st.hourAt, st.sentHour = win, n
		}
		want = bulk.WindowAllows(c.PerHour, st.sentHour, want)
		if want == 0 {
			if left, _, _, err := p.store.RowTotals(ctx, c.ID, bulk.RowReady); err == nil && left == 0 {
				p.completeIfSettled(ctx, c, a, st) // the last of its rows went in this window's share
				return bulk.WaitNone
			}
			// The window's share is sent. Not "schedule": that reads "Waiting
			// for its start time" on a campaign already sending (Saleem, 23
			// Nov 2026: the banner stayed after Start).
			return bulk.WaitSpread
		}
	}
	n := pacer.Take(now, want)
	if n == 0 {
		return bulk.WaitNone // the second's share is sent
	}
	rows, err := p.store.Rows(ctx, c.ID, bulk.RowReady, st.cursor, max(n*2, 50))
	if err != nil {
		pacer.Give(now, n)
		p.fault("campaign %d: rows not read: %v", c.ID, err)
		return st.wait
	}
	if len(rows) == 0 {
		pacer.Give(now, n)
		if st.cursor > 0 {
			st.cursor = 0 // rows skipped earlier (a paused network) are looked at again
			// Not a new reason: the one written stays (NEWB-F4: "" here made
			// the banner of a paused network or a vendor switched off come
			// and go at every other tick).
			return st.wait
		}
		if left, _, _, err := p.store.RowTotals(ctx, c.ID, bulk.RowReady); err == nil && left == 0 {
			p.completeIfSettled(ctx, c, a, st)
		}
		return bulk.WaitNone
	}
	paused := map[string]bool{}
	ps, err := p.camps.NetPauses(ctx, c.ID)
	if err != nil {
		// Not known which networks are paused: nothing is sent now.
		pacer.Give(now, n)
		p.fault("campaign %d: paused networks not read (%v): waits", c.ID, err)
		return st.wait
	}
	for _, x := range ps {
		paused[x.MCC+"/"+x.MNC] = true
	}
	if !st.baseRead {
		st.base, st.baseRead = p.runBase(ctx, c.ID), true
	}
	vendorOff := map[int64]bool{}
	for _, s := range switches {
		if s.On && s.Scope == "vendor" {
			vendorOff[s.RefID] = true
		}
	}
	validity := max(cfg.ValidityHours, 1)
	start := c.StartedAt
	if start.IsZero() {
		start = now
	}
	var send, expired []dal.BulkRow
	skippedNet, skippedSwitch := 0, 0
	for _, r := range rows {
		if len(send) >= n {
			break
		}
		st.cursor = r.Seq
		if bulk.PastValidity(start, st.pos(r.Seq), c.PerHour, c.SpreadMinutes, validity, now) {
			expired = append(expired, r)
			continue
		}
		if paused[r.MCC+"/"+r.MNC] {
			skippedNet++
			continue
		}
		if vendorOff[r.VendorID] {
			skippedSwitch++
			continue
		}
		send = append(send, r)
	}
	pacer.Give(now, n-len(send))
	moneyLeft, unitsLeft := bulk.Outstanding(c)
	// What rows still sending (left by a stop, not settled yet) will cost
	// is not free to spend again.
	if m, u, err := p.inFlight(ctx, c.ID); err != nil {
		pacer.Give(now, len(send))
		return st.wait
	} else {
		moneyLeft, unitsLeft = max(moneyLeft-m, 0), max(unitsLeft-u, 0)
	}
	if len(expired) > 0 {
		p.dropExpired(ctx, c, a, expired, &moneyLeft, &unitsLeft)
	}
	wait := bulk.WaitNone
	if len(send) == 0 {
		switch {
		case skippedSwitch > 0:
			wait = bulk.WaitSwitch
		case skippedNet > 0:
			wait = bulk.WaitNetworkPaused
		}
	} else {
		var queued int
		wait, queued = p.sendRows(ctx, c, a, start, validity, send, moneyLeft, unitsLeft, st)
		pacer.Give(now, len(send)-queued)
	}
	if len(send) == 0 && len(expired) == 0 && wait == st.wait {
		// Only rows passed over (a paused network, a vendor switched off)
		// and the same reason: the campaign row is not written again at
		// every tick (NEWB-F4); the run job keeps the position (Renew).
	} else if err := p.camps.SetRun(ctx, c.ID, st.cursor, wait); err == nil {
		st.wait = wait
	}
	if ok, err := p.store.Renew(ctx, c.ID, bulk.JobRun, p.owner, p.now().Add(p.claimFor), st.cursor); err == nil && !ok {
		st.claimed = false
	} else if err == nil {
		st.renewedAt = p.now()
	}
	return wait
}

// claim takes (or renews) the campaign's run job; a new owner carries on
// from the checkpoint.
func (p *Process) claim(ctx context.Context, c dal.BulkCampaign, st *camp) bool {
	now := p.now()
	if st.claimed {
		ok, err := p.store.Renew(ctx, c.ID, bulk.JobRun, p.owner, now.Add(p.claimFor), st.cursor)
		if err == nil && ok {
			st.renewedAt = now
			return true
		}
		st.claimed = false
	}
	before, _ := p.store.Job(ctx, c.ID, bulk.JobRun)
	job, ok, err := p.store.Claim(ctx, c.ID, bulk.JobRun, p.owner, now, now.Add(p.claimFor))
	if err != nil || !ok {
		return false
	}
	st.claimed, st.renewedAt, st.cursor = true, now, job.Checkpoint
	st.settledAt = time.Time{} // rows a stopped owner left sending are looked at first
	p.camps.SetOwner(ctx, c.ID, p.here)
	if before.Owner != "" && before.Owner != p.owner {
		p.figs.takeovers.Add(1)
		p.log.Printf("campaign %d: taken over from %s at row %d", c.ID, before.Owner, job.Checkpoint)
		p.event(ctx, c.ID, bulk.EvResumed, 0, 0, map[string]any{"taken_over_from": before.Owner, "checkpoint": job.Checkpoint,
			"deployment": p.here})
	}
	return true
}

// pays says how a row is paid: with its parts in bundle units while the
// hold has them, else with its price.
func pays(r dal.BulkRow, unitsLeft int64) (money, units int64) {
	if p := int64(max(r.Parts, 1)); unitsLeft >= p && r.Units > 0 {
		return 0, p
	}
	return r.CostMicro, 0
}

// dropExpired marks rows past their validity refunded and gives their money
// (or units) back.
func (p *Process) dropExpired(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, rows []dal.BulkRow, moneyLeft, unitsLeft *int64) {
	marks := make([]dal.BulkRowMark, len(rows))
	bySeq := map[int64]dal.BulkRow{}
	for i, r := range rows {
		marks[i] = dal.BulkRowMark{Seq: r.Seq, State: bulk.RowRefunded, Reason: bulk.DropValidity}
		bySeq[r.Seq] = r
	}
	done, err := p.store.MarkRows(ctx, c.ID, bulk.RowReady, marks)
	if err != nil {
		p.fault("campaign %d: rows past their validity not marked: %v", c.ID, err)
		return
	}
	var money, units int64
	for _, seq := range done {
		m, u := pays(bySeq[seq], *unitsLeft-units)
		money, units = money+m, units+u
	}
	if len(done) == 0 {
		return
	}
	p.listDrops(ctx, c.ID, bySeq, done, bulk.DropValidity)
	if err := p.camps.AddMoney(ctx, c.ID, dal.BulkMoney{DroppedRows: int64(len(done))}); err != nil {
		p.fault("campaign %d: dropped rows not counted: %v", c.ID, err)
	}
	p.figs.noteDropped(bulk.DropValidity, int64(len(done)))
	gm, gu, err := p.wallet.GiveBackRows(ctx, c, payer(a, c), money, units, bulk.EvDroppedValidity,
		"past validity: "+strconv.Itoa(len(done))+" row(s)")
	if err != nil {
		p.fault("campaign %d: money of rows past their validity not given back: %v", c.ID, err)
	} else {
		p.figs.noteGiveBack(len(done), gm, gu)
	}
	*moneyLeft -= min(money, *moneyLeft)
	*unitsLeft -= min(units, *unitsLeft)
	if gm == 0 && gu == 0 {
		// Nothing was held for them (postpaid, no credit limit): the event
		// says the rows all the same.
		p.event(ctx, c.ID, bulk.EvDroppedValidity, 0, 0, map[string]any{"rows": len(done)})
	}
}

// sendRows sends rows. Each is marked sending (with its new message id)
// before it is queued, so a row is never sent twice; the rows queued are
// then marked sent and only those are counted spent. A row the queue
// refused for now is marked ready again; one refused for good is dropped
// and its money given back. A bulk-run that stops between the marks leaves
// rows sending: the next owner settles them (settleSending). Answers why the
// campaign waits ("" = it does not) and how many were sent.
func (p *Process) sendRows(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, start time.Time, validity int,
	rows []dal.BulkRow, moneyLeft, unitsLeft int64, st *camp) (string, int) {
	type pick struct {
		row          dal.BulkRow
		id           string
		money, units int64
		part         int // the part of the batch it is queued in (splitParts)
	}
	var picks []pick
	var need int64
	// The blocklist and the opt-outs are judged again at send (review, 19 Nov
	// 2026; the PO ruled "sent as approved" for the HLR, the route and the
	// price — compliance is checked on top): a number blocked or opted out
	// since prepare is dropped, reason blocked, its money given back.
	var blocked []dal.BulkRow
	keep := rows[:0:0]
	for _, r := range rows {
		if p.ref.Ref.Blocked(r.MSISDN, a.ID, a.CompanyID, c.Sender) {
			blocked = append(blocked, r)
			continue
		}
		keep = append(keep, r)
	}
	if len(blocked) > 0 {
		p.dropRows(ctx, c, a, blocked, bulk.RowReady, bulk.DropBlocked, &moneyLeft, &unitsLeft)
	}
	rows = keep
	// The batch is queued in a few parts at once (NEWB-F3, 24 Nov 2026: one
	// row after another sent 294–486 rows/s against a tps of 500). Each part
	// is a run of rows in seq order with its own id time (batchIDs), queued
	// one row at a time and stopped on its own, so settleSending's rule
	// holds for each part as it did for a whole batch.
	parts := splitParts(len(rows), p.parts)
	for pi, g := range parts {
		nextID := batchIDs(st)
		for _, r := range rows[g[0]:g[1]] {
			m, u := pays(r, unitsLeft)
			unitsLeft -= u
			need += m
			picks = append(picks, pick{row: r, id: nextID(), money: m, units: u, part: pi})
		}
	}
	if need > moneyLeft {
		// The hold is used up (the held units ran out, or prices moved):
		// more is taken now, or the campaign waits for it.
		ok, err := p.wallet.TopUp(ctx, c, payer(a, c), need-moneyLeft)
		if err != nil {
			p.fault("campaign %d: more money not held: %v", c.ID, err)
		}
		if !ok {
			if st.wait != bulk.WaitBalance {
				p.figs.topUpsRefused.Add(1) // once a wait, not at every tick of it
			}
			return bulk.WaitBalance, 0
		}
		p.figs.topUps.Add(1)
	}
	now := p.now().UTC()
	marks := make([]dal.BulkRowMark, len(picks))
	for i, k := range picks {
		marks[i] = dal.BulkRowMark{Seq: k.row.Seq, State: bulk.RowSending, MessageID: k.id, SentAt: now}
		if k.units > 0 {
			marks[i].Reason = bulk.PaidUnits
		}
	}
	marked, err := p.store.MarkRows(ctx, c.ID, bulk.RowReady, marks)
	if err != nil {
		p.fault("campaign %d: rows not marked sending: %v", c.ID, err)
		return st.wait, 0
	}
	if p.crash != nil && p.crash("marked", 0) {
		return st.wait, 0 // a test: the process "dies" here
	}
	ok := map[int64]bool{}
	for _, s := range marked {
		ok[s] = true
	}
	// A row marked sending is finished whatever happens to the role's
	// context (a stop): its queue write and its marks are not cut off half
	// way.
	done := ctx
	ctx = context.WithoutCancel(ctx)
	var spent dal.BulkMoney
	wait := bulk.WaitNone
	var undo, sent []dal.BulkRowMark
	bySeq := map[int64]pick{}
	// mu guards what the parts share: wait, undo, sent, bySeq, spent,
	// st.fails, crashed. A refusal for good is handled under it too (rare;
	// its drop and give-back are not run side by side).
	var mu sync.Mutex
	crashed := false
	// outcome files one queued (or refused) row under mu. halt: nothing more
	// of its part is queued (NEWB-F5). A row queued with no record, or
	// refused with its drop not written, stays sending with no record;
	// queueing nothing after it in its part keeps the rule settleSending
	// reads: of a part's rows left sending with no record, only the first
	// may have reached its queue. died: a test's crash hook stopped the run.
	outcome := func(k pick, rej *pipeline.Reject, noRecord bool) (halt, died bool) {
		mu.Lock()
		defer mu.Unlock()
		if rej != nil {
			if rej.Code >= 500 || rej.Code == 402 {
				// The queue or the money is away for now: tried again — at
				// most maxTries times for one row, then dropped.
				if st.fails == nil {
					st.fails = map[int64]int{}
				}
				st.fails[k.row.Seq]++
				if st.fails[k.row.Seq] < maxTries {
					undo = append(undo, dal.BulkRowMark{Seq: k.row.Seq, State: bulk.RowReady})
					wait = bulk.WaitVendorBusy
					p.log.Printf("campaign %d: row %d not queued (%d %s); tried again", c.ID, k.row.Seq, rej.Code, rej.Reason)
					return false, false
				}
				delete(st.fails, k.row.Seq)
				p.fault("campaign %d: row %d not queued %d times (%s): dropped", c.ID, k.row.Seq, maxTries, rej.Reason)
			}
			// Refused for good: the row is dropped, its money given back.
			why := cut40(bulk.DropRefusedPrefix + code(rej.Reason))
			if d, err := p.store.MarkRows(ctx, c.ID, bulk.RowSending, []dal.BulkRowMark{{Seq: k.row.Seq, State: bulk.RowDropped,
				Reason: why}}); len(d) == 1 {
				p.listDrops(ctx, c.ID, map[int64]dal.BulkRow{k.row.Seq: k.row}, d, why)
				spent.DroppedRows++
				if gm, gu, err := p.wallet.GiveBackRows(ctx, c, payer(a, c), k.money, k.units, bulk.EvRefunded, "refused: "+rej.Reason); err == nil {
					p.figs.noteGiveBack(1, gm, gu)
				}
			} else if err != nil {
				return true, false // left sending with no record: the rest of the part waits
			}
			return false, false
		}
		sent = append(sent, dal.BulkRowMark{Seq: k.row.Seq, State: bulk.RowSent})
		bySeq[k.row.Seq] = k
		if noRecord {
			// Queued, but its record is not written (the record store or
			// queue away): the rest of the part is put back to ready.
			halt = true
			p.fault("campaign %d: row %d queued but its record not written: the rest of its part waits", c.ID, k.row.Seq)
		}
		if p.crash != nil && p.crash("queued", len(sent)) {
			crashed = true // a test: the process "dies" here
			return halt, true
		}
		return halt, false
	}
	// queuePart queues one part's rows one at a time, in seq order.
	queuePart := func(part []pick) {
		halt := false
		for _, k := range part {
			if !ok[k.row.Seq] {
				continue // sent already (by another owner before us)
			}
			mu.Lock()
			died, stop := crashed, halt || wait != bulk.WaitNone || done.Err() != nil
			if stop && !died {
				undo = append(undo, dal.BulkRowMark{Seq: k.row.Seq, State: bulk.RowReady})
			}
			mu.Unlock()
			if died {
				return
			}
			if stop {
				continue
			}
			noRecord := false
			rej := p.sendRow(ctx, c, a, start, validity, k.row, k.id, k.units, st.pos(k.row.Seq), &noRecord)
			var dead bool
			if halt, dead = outcome(k, rej, noRecord); dead {
				return
			}
		}
	}
	byPart := make([][]pick, len(parts))
	for _, k := range picks {
		byPart[k.part] = append(byPart[k.part], k)
	}
	if len(byPart) <= 1 {
		for _, part := range byPart {
			queuePart(part)
		}
	} else {
		var wg sync.WaitGroup
		for _, part := range byPart {
			wg.Add(1)
			go func(part []pick) {
				defer wg.Done()
				queuePart(part)
			}(part)
		}
		wg.Wait()
	}
	if crashed {
		return st.wait, 0 // a test: the process "died"; its rows are left as they are
	}
	if len(undo) > 0 {
		if _, err := p.store.MarkRows(ctx, c.ID, bulk.RowSending, undo); err != nil {
			p.fault("campaign %d: %d row(s) not marked ready again: %v", c.ID, len(undo), err)
		}
	}
	if len(sent) > 0 {
		got, err := p.store.MarkRows(ctx, c.ID, bulk.RowSending, sent)
		if err != nil {
			// Left sending: settled (and counted) by settleSending.
			p.fault("campaign %d: %d queued row(s) not marked sent: %v", c.ID, len(sent), err)
			st.settledAt = time.Time{}
		}
		for _, seq := range got {
			k := bySeq[seq]
			spent.SentRows++
			spent.SpentMicro += k.money
			spent.SpentUnits += k.units
			st.sentHour++
			delete(st.fails, seq)
		}
		p.wallet.Bundles.SpentHeld(ctx, c.BundleID, spent.SpentUnits)
	}
	if !spent.Zero() {
		if err := p.camps.AddMoney(ctx, c.ID, spent); err != nil {
			p.fault("campaign %d: money spent not counted: %v", c.ID, err)
		}
		p.figs.rowsSent.Add(spent.SentRows)
		p.figs.noteDropped("refused", spent.DroppedRows)
	}
	return wait, len(sent)
}

// settleSending settles the campaign's rows left sending by a bulk-run that
// stopped between marking them and marking them sent (19 Nov 2026,
// E-finish): a row whose message has its record (mt_, written with or right
// after its queue write; through the record queue it may come a little
// later) was queued — it is marked sent and counted spent now; a row with no
// record YAKU_BULK_LOST_SEC after it was marked never reached its queue — it
// is dropped, reason lost, and its money given back. Each move is guarded
// by the state sending, so a row is counted once. Answers how many rows are
// still sending (too young to judge, or not readable now).
func (p *Process) settleSending(ctx context.Context, c dal.BulkCampaign, a *refdata.Account) int {
	now := p.now()
	var sent, lost, back []dal.BulkRowMark
	bySeq := map[int64]dal.BulkRow{}
	pending := 0
	var after int64
	var all []sendingRow
	for {
		rows, err := p.store.Rows(ctx, c.ID, bulk.RowSending, after, 500)
		if err != nil {
			p.fault("campaign %d: rows sending not read: %v", c.ID, err)
			return 1
		}
		for _, r := range rows {
			after = r.Seq
			bySeq[r.Seq] = r
			there, known := p.reached(ctx, c, r)
			all = append(all, sendingRow{Seq: r.Seq, MessageID: r.MessageID, There: there, Known: known})
		}
		if len(rows) < 500 {
			break
		}
	}
	// Rows a stop left before their turn came (NEWB-F5): never handed to a
	// queue, so they go back to ready and are sent later — never twice. Told
	// only from records; with no record store nothing can be told.
	var never map[int64]bool
	if p.status != nil {
		never = neverTried(all)
	}
	for _, x := range all {
		r := bySeq[x.Seq]
		switch {
		case x.There:
			sent = append(sent, dal.BulkRowMark{Seq: r.Seq, State: bulk.RowSent})
		case x.Known && (r.SentAt.IsZero() || now.Sub(r.SentAt) >= p.lostAfter):
			if never[r.Seq] {
				back = append(back, dal.BulkRowMark{Seq: r.Seq, State: bulk.RowReady})
			} else {
				lost = append(lost, dal.BulkRowMark{Seq: r.Seq, State: bulk.RowDropped, Reason: bulk.DropLost})
			}
		default:
			pending++
		}
	}
	if len(sent) == 0 && len(lost) == 0 && len(back) == 0 {
		return pending
	}
	paid := func(r dal.BulkRow) (money, units int64) {
		if r.Reason == bulk.PaidUnits {
			return 0, int64(max(r.Parts, 1))
		}
		return r.CostMicro, 0
	}
	ctx = context.WithoutCancel(ctx)
	var m dal.BulkMoney
	if len(sent) > 0 && !p.rebookUsage(ctx, c, a, bySeq, sent) {
		// Their usage could not be queued again (RETEST-F1): they stay
		// sending and are settled at the next look.
		pending += len(sent)
		sent = nil
	}
	if len(sent) > 0 {
		got, err := p.store.MarkRows(ctx, c.ID, bulk.RowSending, sent)
		if err != nil {
			p.fault("campaign %d: rows queued before a stop not marked sent: %v", c.ID, err)
			pending += len(sent)
		}
		for _, seq := range got {
			mo, u := paid(bySeq[seq])
			m.SentRows++
			m.SpentMicro += mo
			m.SpentUnits += u
		}
		p.wallet.Bundles.SpentHeld(ctx, c.BundleID, m.SpentUnits)
	}
	var backMoney, backUnits int64
	var lostRows int
	if len(lost) > 0 {
		got, err := p.store.MarkRows(ctx, c.ID, bulk.RowSending, lost)
		if err != nil {
			p.fault("campaign %d: rows lost before a stop not marked: %v", c.ID, err)
			pending += len(lost)
		}
		for _, seq := range got {
			mo, u := paid(bySeq[seq])
			backMoney += mo
			backUnits += u
			lostRows++
		}
		p.listDrops(ctx, c.ID, bySeq, got, bulk.DropLost)
		m.DroppedRows += int64(lostRows)
	}
	backRows := 0
	if len(back) > 0 {
		// Their money stays held: they are sent as any ready row.
		got, err := p.store.MarkRows(ctx, c.ID, bulk.RowSending, back)
		if err != nil {
			p.fault("campaign %d: rows never queued before a stop not put back: %v", c.ID, err)
			pending += len(back)
		}
		if backRows = len(got); backRows > 0 {
			p.event(ctx, c.ID, bulk.EvRequeued, 0, 0, map[string]any{"rows": backRows})
		}
	}
	if !m.Zero() {
		if err := p.camps.AddMoney(ctx, c.ID, m); err != nil {
			p.fault("campaign %d: rows settled after a stop not counted: %v", c.ID, err)
		}
		p.figs.rowsSent.Add(m.SentRows)
		p.figs.noteDropped(bulk.DropLost, m.DroppedRows)
	}
	if lostRows > 0 {
		cur, err := p.camps.Campaign(ctx, c.ID)
		if err != nil {
			cur = c
		}
		gm, gu, err := p.wallet.GiveBackRows(ctx, cur, payer(a, cur), backMoney, backUnits, bulk.EvLost,
			"lost: "+strconv.Itoa(lostRows)+" row(s) never reached their queue")
		if err != nil {
			p.fault("campaign %d: money of lost rows not given back: %v", c.ID, err)
		} else {
			p.figs.noteGiveBack(lostRows, gm, gu)
		}
		if gm == 0 && gu == 0 {
			p.event(ctx, c.ID, bulk.EvLost, 0, 0, map[string]any{"rows": lostRows})
		}
	}
	p.log.Printf("campaign %d: rows left sending by a stop settled: %d sent, %d lost, %d put back to send, %d still to judge",
		c.ID, m.SentRows, lostRows, backRows, pending)
	return pending
}

// sendingRow is a row left sending as settleSending judged it: its record
// there (There), or whether that can be told now (Known).
type sendingRow struct {
	Seq       int64
	MessageID string
	There     bool
	Known     bool
}

// neverTried says which rows left sending were never handed to their queue
// (NEWB-F5, 23 Nov 2026). A batch's message ids share one ULID time
// (batchIDs) and its rows are queued one at a time in seq order, each
// record written before the next row is tried; sendRows queues nothing more
// of a batch after a row it could not record or drop. Since NEWB-F3 (24 Nov
// 2026) "a batch" here is each PART of a batch (splitParts): the parts are
// queued side by side, each with its own id time, so the rule holds per
// part and one row per part may be lost at a stop. So of a batch's rows
// left sending with no record, the first (lowest seq) may have reached its
// queue — the stop came during its turn — and every later one never did.
// The first stays for settleSending's "lost"; the later ones are named
// here. A batch is passed over when anything about it is not known yet, or
// when a row with its record comes after a row without one (the rule does
// not hold: nothing is put back).
func neverTried(rows []sendingRow) map[int64]bool {
	batches := map[uint64][]sendingRow{}
	for _, r := range rows {
		id, err := ulid.ParseStrict(r.MessageID)
		if err != nil {
			continue // not a batch this build marked: never put back
		}
		batches[id.Time()] = append(batches[id.Time()], r)
	}
	out := map[int64]bool{}
	for _, b := range batches {
		sort.Slice(b, func(i, j int) bool { return b[i].Seq < b[j].Seq })
		first := -1
		ok := true
		for i, r := range b {
			if !r.Known {
				ok = false
				break
			}
			if !r.There && first < 0 {
				first = i
			} else if r.There && first >= 0 {
				ok = false // a record after a row without one
				break
			}
		}
		if !ok || first < 0 {
			continue
		}
		for _, r := range b[first+1:] {
			out[r.Seq] = true
		}
	}
	return out
}

// minPartRows is the fewest rows a part of a batch gets: a smaller batch is
// queued in fewer parts (a batch of 10 is one part, as before).
const minPartRows = 25

// splitParts cuts a batch of n rows into at most want runs of rows in seq
// order ([from, to) each), each of at least minPartRows rows but for a
// batch smaller than that (one part).
func splitParts(n, want int) [][2]int {
	if n <= 0 {
		return nil
	}
	k := min(max(want, 1), max(n/minPartRows, 1))
	out := make([][2]int, 0, k)
	from := 0
	for i := 0; i < k; i++ {
		to := from + n/k
		if i < n%k {
			to++
		}
		out = append(out, [2]int{from, to})
		from = to
	}
	return out
}

// batchIDs makes one batch's message ids: one ULID time (ms) for the whole
// batch, later than the batch before it (st.idMs), the ids rising in the
// order the rows are queued (NEWB-F5: settleSending tells a batch by its
// ids' time). The time is now's, so the record's accepted_at is as before.
func batchIDs(st *camp) func() string {
	ms := ulid.Now()
	if ms <= st.idMs {
		ms = st.idMs + 1
	}
	st.idMs = ms
	ent := ulid.Monotonic(rand.Reader, 0)
	return func() string {
		id, err := ulid.New(ms, ent)
		if err != nil {
			return ulid.Make().String() // another time: a batch of its own, never put back with this one
		}
		return id.String()
	}
}

// reached says a row's message reached its queue: its record is there.
// known=false: it cannot be told yet. With no record store nothing can be
// told: the row is taken as never queued (the company is never charged for
// what cannot be shown sent).
func (p *Process) reached(ctx context.Context, c dal.BulkCampaign, r dal.BulkRow) (there, known bool) {
	return p.reachedID(ctx, c.CompanyID, r.MessageID, r.SentAt)
}

// reachedID is reached for a message id marked at at (review, 19 Nov 2026:
// the record queue may lag): its record written = there; its record still
// in the record queue = there; neither, while the record queue still holds
// a task queued before at + a minute (the DB worker has not reached what
// was queued then) = not known yet; neither and the queue past it = never
// queued.
func (p *Process) reachedID(ctx context.Context, company int64, msgID string, at time.Time) (there, known bool) {
	if msgID == "" || p.status == nil {
		return false, true
	}
	_, found, err := p.status.StatusByIDFresh(ctx, model.RecordRef{MsgID: msgID, CompanyID: company})
	if err != nil {
		return false, false
	}
	if found {
		return true, true
	}
	if p.recq == nil {
		return false, true // records written by the role itself: no lag
	}
	if pending, err := p.recq.Pending(ctx, msgID); err != nil {
		return false, false
	} else if pending {
		return true, true
	}
	if behind, err := p.recq.WaitingBefore(ctx, at.Add(time.Minute)); err != nil || behind {
		return false, false
	}
	return false, true
}

// inFlight is what the campaign's rows left sending will cost: money and
// units (by how each was paid).
func (p *Process) inFlight(ctx context.Context, id int64) (money, units int64, err error) {
	n, _, _, err := p.store.RowTotals(ctx, id, bulk.RowSending)
	if err != nil || n == 0 {
		return 0, 0, err
	}
	var after int64
	for {
		rows, err := p.store.Rows(ctx, id, bulk.RowSending, after, 1000)
		if err != nil {
			return 0, 0, err
		}
		for _, r := range rows {
			after = r.Seq
			if r.Reason == bulk.PaidUnits {
				units += int64(max(r.Parts, 1))
			} else {
				money += r.CostMicro
			}
		}
		if len(rows) < 1000 {
			return money, units, nil
		}
	}
}

// dropRows drops rows in state from with reason and gives their money (or
// units) back.
func (p *Process) dropRows(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, rows []dal.BulkRow, from, reason string,
	moneyLeft, unitsLeft *int64) {
	marks := make([]dal.BulkRowMark, len(rows))
	bySeq := map[int64]dal.BulkRow{}
	for i, r := range rows {
		marks[i] = dal.BulkRowMark{Seq: r.Seq, State: bulk.RowDropped, Reason: reason}
		bySeq[r.Seq] = r
	}
	done, err := p.store.MarkRows(ctx, c.ID, from, marks)
	if err != nil || len(done) == 0 {
		return
	}
	var money, units int64
	for _, seq := range done {
		m, u := pays(bySeq[seq], *unitsLeft-units)
		money, units = money+m, units+u
	}
	p.listDrops(ctx, c.ID, bySeq, done, reason)
	if err := p.camps.AddMoney(ctx, c.ID, dal.BulkMoney{DroppedRows: int64(len(done))}); err != nil {
		p.fault("campaign %d: dropped rows not counted: %v", c.ID, err)
	}
	p.figs.noteDropped(reason, int64(len(done)))
	if gm, gu, err := p.wallet.GiveBackRows(ctx, c, payer(a, c), money, units, bulk.EvRefunded,
		reason+": "+strconv.Itoa(len(done))+" row(s)"); err != nil {
		p.fault("campaign %d: money of rows dropped (%s) not given back: %v", c.ID, reason, err)
	} else {
		p.figs.noteGiveBack(len(done), gm, gu)
		if gm == 0 && gu == 0 {
			p.event(ctx, c.ID, bulk.EvRefunded, 0, 0, map[string]any{"rows": len(done), "reason": reason})
		}
	}
	*moneyLeft -= min(money, *moneyLeft)
	*unitsLeft -= min(units, *unitsLeft)
}

// listDrops writes the rows dropped while sending to the campaign's list
// of dropped rows (bulk_drops, file bulk.SendDropFile, line = seq; NEWB-F6,
// 23 Nov 2026), so the drops list and its download name them as they do
// the rows prepare dropped. Only a list: a failed write is logged.
func (p *Process) listDrops(ctx context.Context, id int64, bySeq map[int64]dal.BulkRow, seqs []int64, reason string) {
	if len(seqs) == 0 {
		return
	}
	ds := make([]dal.BulkDrop, 0, len(seqs))
	for _, seq := range seqs {
		ds = append(ds, dal.BulkDrop{CampaignID: id, FileID: bulk.SendDropFile, LineNo: seq,
			MSISDNRaw: bySeq[seq].MSISDN, Reason: reason})
	}
	if err := p.store.PutDrops(context.WithoutCancel(ctx), ds); err != nil {
		p.fault("campaign %d: %d row(s) dropped while sending not listed: %v", id, len(ds), err)
	}
}

// maxTries is how often one row may be refused for now (the queue or the
// money away) before it is dropped.
const maxTries = 5

// runBase is the seq before the campaign's first ready row when this run
// started (its started event, run_base_seq): a row's slot is its position
// after it. 0 = from the first row.
func (p *Process) runBase(ctx context.Context, id int64) int64 {
	e, found, err := p.camps.LastEvent(ctx, id, []string{bulk.EvStarted})
	if err != nil || !found {
		return 0
	}
	var d struct {
		Base int64 `json:"run_base_seq"`
	}
	_ = json.Unmarshal([]byte(e.Detail), &d)
	return d.Base
}

// sendRow queues one row's message as it was prepared and approved.
func (p *Process) sendRow(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, start time.Time, validity int,
	r dal.BulkRow, id string, units int64, pos int64, noRecord *bool) *pipeline.Reject {
	m, err := p.messageOf(ctx, r)
	if err != nil {
		return pipeline.NewReject(503, "INTERNAL_ERROR: "+err.Error())
	}
	m.ID = id
	m.ValidUntil = bulk.ValidUntil(start, pos, c.PerHour, c.SpreadMinutes, validity)
	m.Priority = sendPriority
	var uses []billing.BundleUse
	if units > 0 && c.BundleID > 0 {
		uses = []billing.BundleUse{{ID: c.BundleID, Units: units}}
	}
	return p.eo.Enqueue(ctx, &pipeline.Envelope{Msg: m, Account: a},
		pipeline.BulkSend{BulkID: c.ID, Held: true, Quote: r.Quote, Bundles: uses, NoRecord: noRecord})
}

// messageOf is a row's prepared message with its text opened.
func (p *Process) messageOf(ctx context.Context, r dal.BulkRow) (*model.Message, error) {
	var m model.Message
	if r.Msg != "" {
		if err := json.Unmarshal([]byte(r.Msg), &m); err != nil {
			return nil, fmt.Errorf("row %d's message cannot be read: %w", r.Seq, err)
		}
	} else {
		m.Destination, m.MCC, m.MNC, m.VendorID, m.Encoding, m.Segments = r.MSISDN, r.MCC, r.MNC, r.VendorID, r.Encoding, r.Parts
	}
	body, err := p.open(ctx, r.Text)
	if err != nil {
		return nil, err
	}
	m.Body = body
	if m.OrigBody, err = p.open(ctx, m.OrigBody); err != nil {
		return nil, err
	}
	m.Status, m.Quote, m.Bundle, m.Priced = "", "", nil, nil
	return &m, nil
}

// open opens a sealed text (fail closed: no encryption here = not sent).
func (p *Process) open(ctx context.Context, v string) (string, error) {
	if !crypto.IsCiphertext(v) {
		return v, nil
	}
	if p.cry == nil {
		return "", fmt.Errorf("a sealed text and no encryption on this gateway")
	}
	return p.cry.Decrypt(ctx, v)
}

// completeIfSettled completes the campaign unless rows are still sending
// (left by a stopped bulk-run, not judged yet): it waits for them.
func (p *Process) completeIfSettled(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, st *camp) {
	if n, _, _, err := p.store.RowTotals(ctx, c.ID, bulk.RowSending); err != nil || n > 0 {
		if st.sending == 0 {
			st.settledAt = time.Time{} // settled at the next batch
		}
		return
	}
	p.complete(ctx, c, a, st)
}

// complete ends a running campaign whose rows are all done: completed, what
// it holds and did not spend given back, its rows deleted.
func (p *Process) complete(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, st *camp) {
	unlock, locked := p.wallet.Lock(ctx, c.ID)
	if !locked {
		return // the campaign's money is being moved: completed at a later tick
	}
	defer unlock()
	wait := bulk.WaitNone
	ok, err := p.camps.Move(ctx, c.ID, dal.BulkMove{From: []string{bulk.Running}, To: bulk.Completed, Finished: true, Wait: &wait})
	if err != nil || !ok {
		return
	}
	p.figs.completed.Add(1)
	cur, err := p.camps.Campaign(ctx, c.ID)
	if err != nil {
		cur = c
	}
	money, units, err := p.wallet.Release(ctx, cur, payer(a, cur), "campaign completed", 0)
	if err != nil {
		p.fault("campaign %d: hold not given back at completion: %v", c.ID, err)
	} else {
		p.figs.noteRelease(money, units)
	}
	p.event(ctx, c.ID, bulk.EvCompleted, cur.SpentMicro, cur.SpentUnits, map[string]any{"sent": cur.SentRows,
		"dropped": cur.DroppedRows, "refunded_micro": money, "refunded_units": units})
	st.claimed = false
	if err := bulk.Cleanup(context.WithoutCancel(ctx), p.store, c.ID); err != nil {
		p.fault("campaign %d: rows not deleted: %v", c.ID, err)
	}
	p.log.Printf("campaign %d completed: %d sent, %d dropped", c.ID, cur.SentRows, cur.DroppedRows)
}

func code(reason string) string {
	c, _, _ := strings.Cut(reason, ":")
	return strings.TrimSpace(c)
}

func cut40(s string) string {
	if len(s) > 40 {
		return s[:40]
	}
	return s
}

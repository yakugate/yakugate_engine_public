package smppvendor

// What a vendor's TPS counts, and how it is shared between its sessions
// (Saleem, 12 Nov 2026: "jazz is throttling and it considers all incoming dlr
// as well in our mt tps … in two or more combined we need to measure their
// incoming dlr tps and also mo if combined, and submit the remaining mt to
// them, we also need to submit equal load to all sessions"; "this is not only
// for jazz it is for all").
//
// A carrier may meter every PDU on the account against one rate: our
// submit_sm and the deliver_sm it sends us. With protocol_config.tps_counts
// set, each receipt and/or MO the vendor sends is owed to its rate (chargeIn)
// and the next grant pays it first (sendBudget), so what we submit is the
// rate less what came in. The rule of what may be stored is
// provision.CleanTPSCounts (the Admin API's routes/resources.js).
//
// protocol_config.tps_per (14 Nov 2026) says whether the deployment's TPS is
// for the whole deployment (default) or for each of its sessions (rateNow);
// provision.CleanTPSPer is its rule.

import (
	"context"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/model"
)

// tpsCountsOf reads protocol_config.tps_counts: an unknown or empty word is
// "mt", as before the setting.
func tpsCountsOf(w string) string {
	switch w = strings.ToLower(strings.TrimSpace(w)); w {
	case "mt_dlr", "mt_mo", "all":
		return w
	}
	return "mt"
}

// tpsPerOf reads protocol_config.tps_per: an unknown or empty word is
// "deployment", as before the setting (14 Nov 2026).
func tpsPerOf(w string) string {
	if strings.EqualFold(strings.TrimSpace(w), "session") {
		return "session"
	}
	return "deployment"
}

// rateNow is v's rate this slot with live sessions up in this process: its
// TPS when the TPS is for the whole deployment; its TPS for each live
// session when it is for each session (Saleem, 14 Nov 2026), so a bind that
// is down never pushes its share through the others. 0 = no rate.
//
// While a throttle has the vendor's TPS lowered (throttle_mode reduce, 25
// Nov 2026), the lowered TPS stands for the set one.
func (v vendorConn) rateNow(live int) int {
	if v.submitTPS <= 0 {
		return 0
	}
	tps := v.submitTPS
	if v.ctl != nil {
		tps = v.ctl.Rate(v.submitTPS, time.Now())
	}
	if v.tpsPer == "session" {
		return tps * max(live, 1)
	}
	return tps
}

// inCap is the most the receipts and MO v sends us may owe its rate: one
// second of it with all its sessions up.
func (v vendorConn) inCap() int { return v.rateNow(v.sessions) }

// countsIn says whether the vendor's rate counts the receipts (receipt) or
// the MO it sends us.
func (v vendorConn) countsIn(receipt bool) bool {
	switch v.tpsCounts {
	case "all":
		return true
	case "mt_dlr":
		return receipt
	case "mt_mo":
		return !receipt
	}
	return false
}

// inKey is where the incoming PDUs a vendor's rate counts are owed: apart
// from the long messages' parts (rateKey), because only these are capped.
func inKey(key string) string { return key + "|in" }

// chargeIn owes one unit of v's rate for a receipt or an MO PDU the vendor
// sent us, when its rate counts them. What is owed is capped at one second
// of the rate: a flood of receipts stops our sends for that second (the
// carrier is over anyway), and is then forgotten rather than holding them
// back for minutes after it. A vendor with no rate owes nothing.
func (p *Process) chargeIn(v vendorConn, key sessionKey, receipt bool) {
	v = p.withLive(v)
	if v.submitTPS <= 0 || !v.countsIn(receipt) {
		return
	}
	// Sending evenly, it is a packet of this session's last second: the
	// MT it may send now is that much less (even.go).
	if v.evenly() {
		p.meterOf(key).add(time.Now(), 1)
		p.bump(key, func(s *vendorState) { s.countedIn++ })
		return
	}
	p.owed.AddUpTo(inKey(rateKey(v.cid)), 1, v.inCap())
	p.bump(key, func(s *vendorState) { s.countedIn++ })
}

// dealer shares one vendor's sends equally between its sessions in this
// process (Saleem, 12 Nov 2026: "we also need to submit equal load to all
// sessions"). Once a check interval (a slot) the first session to ask takes
// the slot's messages off the queue for all of them — within the vendor's
// rate (sendBudget, which pays what is owed first) — and hands them out one
// by one in turn, so every session that is alive gets the same number. A
// session is alive when it asked in this slot or the one before.
//
// Dealing the BUDGET was not enough (the rig, 13 Nov 2026): when less waited
// than the rate allowed, the first session to ask took everything ready and
// the others found the queue empty (5,865 / 2,004 / 1,988 sends).
//
// What a session cannot take (its window is full) is left for the vendor's
// other sessions in the same slot; what nobody took is handed out again in
// the next, and goes back on its queue once held for heldFor or when a
// session of the vendor ends.
type dealer struct {
	mu   sync.Mutex
	slot int64
	seen map[int]int64     // session -> the last slot it asked in
	own  map[int][]heldMsg // each session's share of this slot
	left []heldMsg         // shares not taken: any session may take them
	more bool              // this slot's take came back full: more waits
	turn int
	// rate is the rate the last slot was dealt at (rateNow), for
	// monitoring. Atomic, not under mu: the status report reads it while
	// holding p.mu, and a slot holds mu while claim may take p.mu.
	rate atomic.Int64
}

func (p *Process) dealerOf(id int64) *dealer {
	p.dealMu.Lock()
	defer p.dealMu.Unlock()
	if p.dealers == nil {
		p.dealers = map[int64]*dealer{}
	}
	d := p.dealers[id]
	if d == nil {
		d = &dealer{seen: map[int]int64{}, own: map[int][]heldMsg{}}
		p.dealers[id] = d
	}
	return d
}

// dealt is what session key of v sends this check, at most room: its share of
// the vendor's messages for the slot, then what other sessions left. A vendor
// with no rate is not dealt: the session takes from the queue itself, as
// before. more says more is probably waiting (the take came back full, or
// shares are still left).
func (p *Process) dealt(ctx context.Context, v vendorConn, key sessionKey, room int, every time.Duration, now time.Time) (out []heldMsg, more bool, err error) {
	if room <= 0 {
		return nil, false, nil
	}
	if v.submitTPS <= 0 {
		budget := p.sendBudget(v.cid, v.submitTPS, room)
		msgs, err := p.claim(ctx, v, budget)
		for _, m := range msgs {
			out = append(out, heldMsg{msg: m, at: now})
		}
		return out, len(msgs) >= budget, err
	}
	if every <= 0 {
		every = pumpEvery
	}
	d := p.dealerOf(v.id)
	slot := now.UnixNano() / int64(every)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seen[key.Idx] = slot
	if slot != d.slot {
		d.slot = slot
		err = p.dealSlot(ctx, v, d, slot, every, now)
	}
	mine := d.own[key.Idx]
	delete(d.own, key.Idx)
	n := min(room, len(mine))
	out = append(out, mine[:n]...)
	d.left = append(d.left, mine[n:]...)
	if extra := min(room-n, len(d.left)); extra > 0 {
		out = append(out, d.left[:extra]...)
		d.left = d.left[extra:]
	}
	return out, d.more || len(d.left) > 0, err
}

// dealSlot starts slot: what was not taken last slot is kept (and put back on
// its queue when held for heldFor), the slot's messages are taken within the
// rate, and the lot is handed out in turn to the sessions alive.
func (p *Process) dealSlot(ctx context.Context, v vendorConn, d *dealer, slot int64, every time.Duration, now time.Time) error {
	var carry, stale []heldMsg
	keep := func(hs []heldMsg) {
		for _, h := range hs {
			if now.Sub(h.at) < heldFor {
				carry = append(carry, h)
			} else {
				stale = append(stale, h)
			}
		}
	}
	keep(d.left)
	for idx, hs := range d.own {
		keep(hs)
		delete(d.own, idx)
	}
	d.left = nil
	p.putBack(ctx, v.cid, heldMsgs(stale))

	var live []int
	for idx, at := range d.seen {
		if at >= slot-1 {
			live = append(live, idx)
		} else {
			delete(d.seen, idx)
		}
	}
	sort.Ints(live)

	var err error
	d.more = false
	rate := v.rateNow(len(live))
	d.rate.Store(int64(rate))
	if want := shareFor(rate, 1, every) - len(carry); want > 0 {
		if budget := p.sendBudget(v.cid, rate, want); budget > 0 {
			var msgs []model.Message
			msgs, err = p.claim(ctx, v, budget)
			for _, m := range msgs {
				carry = append(carry, heldMsg{msg: m, at: now})
			}
			d.more = len(msgs) >= budget
		}
	}
	for i, h := range carry {
		idx := live[(i+d.turn)%len(live)]
		d.own[idx] = append(d.own[idx], h)
	}
	d.turn++
	return err
}

// dealerRelease puts back on the queue what the vendor's dealer holds, as a
// session of the vendor ends: its other sessions take it again from there.
func (p *Process) dealerRelease(ctx context.Context, v vendorConn) {
	if v.submitTPS <= 0 {
		return
	}
	d := p.dealerOf(v.id)
	d.mu.Lock()
	var back []heldMsg
	back = append(back, d.left...)
	for idx, hs := range d.own {
		back = append(back, hs...)
		delete(d.own, idx)
	}
	d.left = nil
	d.mu.Unlock()
	p.putBack(ctx, v.cid, heldMsgs(back))
}

// rateNowOf is the rate vendor id's sends were last dealt at in this
// process (0 = no rate, or nothing dealt yet).
func (p *Process) rateNowOf(id int64) int {
	p.dealMu.Lock()
	d := p.dealers[id]
	p.dealMu.Unlock()
	if d == nil {
		return 0
	}
	return int(d.rate.Load())
}

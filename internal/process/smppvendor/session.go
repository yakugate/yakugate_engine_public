// One bound session: serving it, reading what the vendor sends, and
// unbinding it at the end.

package smppvendor

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/lib/smpp/pdu"
	"github.com/yakugate/yakugate/lib/smpp/session"
	"github.com/yakugate/yakugate/lib/smpp/window"
)

const (
	endStopped = "stopped" // we ended it
	endClosed  = "closed"  // the vendor closed the connection, or it broke
	endSilent  = "silent"  // nothing was heard from the vendor for too long
)

// serveVendor runs the read loop, submit pump and keepalive for one bound
// conn, and says why it ended.
//
// A bind the vendor has gone quiet on is ended here (2026-10-08). The session
// sent enquire_link and never looked for the answer: a vendor that stopped
// answering — or a firewall between that began dropping packets — left the
// session "bound" for as long as the machine's TCP stack took to notice, with
// every message handed to it timing out. Now, when NOTHING has come from the
// vendor (no answer to a keepalive, to a submit, no receipt) for one keepalive
// interval plus the response timeout, the bind is closed and made again.
func (p *Process) serveVendor(ctx context.Context, v vendorConn, key sessionKey, cl *session.Client, l *sessionLine) string {
	// The window and the record writer are the session's line, kept across
	// its binds (line.go, 16 Nov 2026): sends of the last bind still waiting
	// for an answer are in it, and its numbers carry on.
	win, outc := l.win, l.outc
	win.Reconnected()
	l.bound.Store(true)
	defer l.bound.Store(false)
	p.setBound(key, win)        // monitor: bind is up (item 7)
	defer p.setUnbound(key, "") // monitor: bind is down on any exit
	// Claimed by this session and not yet on the wire (see heldMsg).
	var held []heldMsg
	// When the bind ends (issue 22: a take leaves no lease):
	//   - the long messages waiting to send parts again go to another live
	//     session, the store, or are tried again whole (endParts);
	//   - each send with no answer is a timeout now (Saleem, 16 Nov 2026:
	//     "it should timeout waiting for its submit sms response and go to
	//     error, if it has retries then retry else fail"): its TIMEOUT answer,
	//     then kept, late, so the vendor's answer on the next bind is still
	//     taken; none by then and it is tried again after its gap, or failed
	//     (line.go);
	//   - what was taken and never written goes back as it was.
	defer func() {
		handled := p.endParts(ctx, v, key, ctx.Err() != nil, outc)
		forgetHandled(win, handled)
		p.timedOutSends(ctx, v, key, win, -1, time.Now(), outc, "the bind ended")
		p.putBack(ctx, v.cid, heldMsgs(held))
		// What the vendor's dealer holds goes back too: its other sessions
		// take it again from the queue (tpscount.go).
		p.dealerRelease(ctx, v)
	}()
	dead := make(chan struct{})
	var heardAt atomic.Int64 // when the vendor last sent anything at all
	heardAt.Store(time.Now().UnixNano())
	// The vendor's deliver_sm handed to the workers and not yet answered:
	// a session that is stopping waits for them before it unbinds.
	var due atomic.Int64
	go func() {
		defer close(dead)
		for {
			pd, err := cl.Read()
			if err != nil {
				return
			}
			heardAt.Store(time.Now().UnixNano())
			p.handlePDU(ctx, v, key, cl, win, pd, outc, &due)
		}
	}()
	respTimeout := respTimeoutOf(v)
	enquireEvery := v.enquireLinkEvery
	if enquireEvery <= 0 {
		enquireEvery = 20 * time.Second
	}
	// The vendor's queue is checked on a fixed interval, busy or idle, and a
	// check takes at most YAKU_QUEUE_MT_PER_INTERVAL (issue 7; Saleem, 26 Oct
	// 2026: "fixed interval always", 1000 ms by default). From 13 Oct until
	// then a session also sent again as soon as answers freed its window,
	// and checked an empty queue every 150 ms: 133 Redis commands a second
	// with no traffic. The window's own tick (timeouts, late answers, lease
	// holds) does no queue work.
	mt := p.mtCheck()
	check := time.NewTicker(mt.Every)
	tick := time.NewTicker(pumpEvery)
	keep := time.NewTicker(enquireEvery)
	// A vendor that sends evenly (even.go) has its due packets written on
	// this tick; it reads no queue.
	pace := time.NewTicker(paceEvery)
	defer pace.Stop()
	defer check.Stop()
	defer tick.Stop()
	defer keep.Stop()
	var kaSeq uint32 = 0x40000000
	var adoptAt time.Time
	// batchDue says a check found the last batch's answers still out
	// (YAKU_SMPP_WAIT_ANSWERS): the next batch goes on the first tick after
	// every one is answered or timed out, not a whole interval later.
	batchDue := false
	for {
		select {
		case <-check.C:
			// The vendor's setting as it is now (withLive): a change
			// needs no rebind.
			lv := p.withLive(v)
			if lv.evenly() {
				batchDue = false
				held = p.pumpEvenly(ctx, v, key, cl, win, held, true)
				p.noteHeld(key, held)
				continue
			}
			if p.answersOut(lv, win) {
				batchDue = true
				p.noteSendHeld(v.cid, "batch")
				continue
			}
			batchDue = false
			held, _ = p.pump(ctx, v, key, cl, win, held, mt.Every)
			p.noteHeld(key, held)
		case <-pace.C:
			if p.withLive(v).evenly() {
				held = p.pumpEvenly(ctx, v, key, cl, win, held, false)
				p.noteHeld(key, held)
			}
		case <-ctx.Done():
			// Graceful shutdown (item 4): stop sending, let the read loop drain
			// outstanding submit_sm_resp, then unbind cleanly before the caller
			// closes the socket. In-flight sends are never abandoned mid-window.
			// Parts of long messages waiting to go again go now, so their
			// answers are among those taken (drainParts).
			p.drainParts(ctx, v, key, cl, win)
			p.gracefulUnbind(v, cl, win, &due)
			return endStopped
		case <-dead:
			return endClosed
		case <-keep.C:
			if quiet := time.Since(time.Unix(0, heardAt.Load())); quiet > enquireEvery+respTimeout {
				p.log.ForVendor(v.cid).Warnf("bind_silent", "session %d: nothing heard from the vendor for %s (keepalive every %s, answers due in %s); closing the bind",
					key.Idx, quiet.Round(time.Second), enquireEvery, respTimeout)
				return endSilent
			}
			kaSeq++
			if cl.Write(pdu.EnquireLinkPDU(kaSeq)) != nil {
				return endClosed
			}
		case <-tick.C:
			now := time.Now()
			// Waiting parts left by a session or gateway that is gone
			// (YAKU_SMPP_PART_RESEND_STORE): looked for at the first tick
			// and every partAdoptEvery.
			if p.partStore != nil && now.After(adoptAt) {
				adoptAt = now.Add(partAdoptEvery)
				p.adoptParts(ctx, v, key, win.Free())
			}
			p.timedOutSends(ctx, v, key, win, respTimeout, now, outc, "")
			p.noAnswerSends(ctx, v, key, win, lateKeep(respTimeout), now, outc)
			if batchDue && !p.answersOut(p.withLive(v), win) {
				batchDue = false
				held, _ = p.pump(ctx, v, key, cl, win, held, mt.Every)
				p.noteHeld(key, held)
			}
		}
	}
}

// gracefulUnbind drains outstanding sends (up to drainTimeout) then sends an SMPP
// unbind so the vendor sees a clean teardown, not a dropped socket. The read-loop
// goroutine is still running here and keeps acking submit_sm_resp, which is what
// lets the window drain. [SCOPE P3] item 4
//
// The vendor's receipts and MO still with the workers (due) are waited for in
// the same time: answered before the unbind, they are not sent again on the
// next bind. One that is not answered by then the vendor does send again.
func (p *Process) gracefulUnbind(v vendorConn, cl *session.Client, win *window.Window[model.Message], due *atomic.Int64) {
	deadline := time.Now().Add(p.drainTimeout)
	for (win.Depth() > 0 || due.Load() > 0) && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if left := win.Depth(); left > 0 {
		p.log.ForVendor(v.cid).Warnf("shutdown", "shutdown with %d sends still outstanding (timed out: each is tried again after its gap, or failed when its tries are used up)", left)
	}
	if left := due.Load(); left > 0 {
		p.log.ForVendor(v.cid).Warnf("shutdown", "shutdown with %d receipt(s)/MO not yet answered: the vendor sends them again", left)
	}
	_ = cl.Write(pdu.UnbindPDU(0x7F000001))
}

// handlePDU dispatches an inbound PDU from the vendor.
func (p *Process) handlePDU(ctx context.Context, v vendorConn, key sessionKey, cl *session.Client, win *window.Window[model.Message], pd *pdu.PDU, outc chan<- outcome, due *atomic.Int64) {
	switch pd.Header.CommandID {
	case pdu.SubmitSMResp:
		p.onSubmitResp(ctx, v, key, win, pd, outc)
	case pdu.DeliverSM:
		p.onDeliverSM(ctx, v, key, cl, pd, due)
	case pdu.EnquireLink:
		cl.Write(pdu.EnquireLinkRespPDU(pd.Header.SequenceNumber))
	case pdu.Unbind:
		cl.Write(pdu.UnbindRespPDU(pd.Header.SequenceNumber))
		cl.Close() // triggers reader EOF -> reconnect
	}
}

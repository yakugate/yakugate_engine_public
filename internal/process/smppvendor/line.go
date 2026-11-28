// A session's line: what it keeps across its binds.
//
// Saleem, 16 Nov 2026, on a vendor that drops the bind after a submit_sm and
// before its submit_sm_resp: "it should timeout waiting for its submit sms
// response and go to error, if it has retries then retry else fail" — and an
// answer the vendor sends on the new bind, after the reconnect, is taken as
// the answer. Until then each bind had a window of its own: what was waiting
// for an answer went back on the queue as it was, ready at once and no try
// counted, so a vendor that dropped every bind had the message sent for ever
// (the dev box that day: 23 sends of one message, Attempts 0); and the new
// bind's numbers started at 1 again, so an old answer was matched to a new
// send.
//
// Now the window outlives the bind. When a bind ends, each send without an
// answer times out at once (its TIMEOUT answer) and is kept, late, for one
// more response timeout: an answer on the new bind, or on another bind of the
// vendor here, finds it and is its answer. None by then: tried again after
// its gap if it has tries left, else failed (noAnswerSends → tryAgain), as a
// submit that timed out on a live bind always was. Between binds the line
// ticks itself, so a vendor that stays down still times its sends out.

package smppvendor

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/lib/smpp/window"
)

// sessionLine is one session's window and record writer, kept across its
// binds.
type sessionLine struct {
	win  *window.Window[model.Message]
	outc chan outcome
	// bound is set while a bind serves the line: its own tick looks after
	// the window then; between binds the line's ticker does.
	bound atomic.Bool
	// stopWriter stops the record writer; writerDone is closed once it has
	// written its last.
	stopWriter context.CancelFunc
	writerDone chan struct{}
	stopTick   context.CancelFunc
	tickDone   chan struct{}
	closeOnce  sync.Once
}

// maxSessionsPerVendor is the most sessions a vendor has on one gateway
// (deployment.MaxSessions): the sequence numbers are shared out by it.
const maxSessionsPerVendor = 64

// sessionRange is session idx's own sequence numbers: one 64th of
// 1..0x7FFFFFFF each, so no two sessions of a vendor in this process ever
// use the same number.
func sessionRange(idx int) (lo, hi uint32) {
	const span = (0x7FFFFFFF - 1) / maxSessionsPerVendor
	i := uint32(idx % maxSessionsPerVendor)
	if idx < 0 {
		i = 0
	}
	lo = 1 + i*span
	return lo, lo + span
}

// respTimeoutOf is the vendor's response timeout, 60 s when none is set.
func respTimeoutOf(v vendorConn) time.Duration {
	if v.respTimeout > 0 {
		return v.respTimeout
	}
	return 60 * time.Second
}

// openLine makes a session's line: its window, with the session's own
// sequence numbers, and its record writer.
func (p *Process) openLine(ctx context.Context, v vendorConn, key sessionKey) *sessionLine {
	lo, hi := sessionRange(key.Idx)
	l := &sessionLine{
		win:        window.NewRange[model.Message](v.window, lo, hi),
		outc:       make(chan outcome, 4096),
		writerDone: make(chan struct{}),
		tickDone:   make(chan struct{}),
	}
	// Batch record writer (2026-07-26 rework): onSubmitResp used to persist
	// each outcome inline on the READ goroutine — 5 SQL statements + 1 ack per
	// message, measured 41 msg/s, and while the reader sat in MySQL the window
	// never freed, so the configured window was a fiction. Outcomes now flow
	// through this channel to a writer goroutine that flushes multi-row
	// terminal batches plus ONE batched ack. [SCOPE P3-BATCH]
	//
	// The writer must outlive the parent cancel: gracefulUnbind drains
	// submit_sm_resp after ctx is cancelled and those outcomes still need
	// persisting, and closeLine times out what is left after that. stopWriter
	// is its only stop signal.
	wctx, wcancel := context.WithCancel(context.WithoutCancel(ctx))
	l.stopWriter = wcancel
	go func() {
		defer close(l.writerDone)
		p.batchWriter(wctx, v, l.outc)
	}()
	tctx, tcancel := context.WithCancel(ctx)
	l.stopTick = tcancel
	go func() {
		defer close(l.tickDone)
		p.tickLine(tctx, v, key, l)
	}()
	p.lines.Store(key, l)
	return l
}

// tickLine times out the line's late sends while no bind serves it.
func (p *Process) tickLine(ctx context.Context, v vendorConn, key sessionKey, l *sessionLine) {
	t := time.NewTicker(pumpEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if l.bound.Load() {
				continue
			}
			v = p.withLive(v)
			p.noAnswerSends(ctx, v, key, l.win, lateKeep(respTimeoutOf(v)), time.Now(), l.outc)
		}
	}
}

// closeLine ends a session for good (the process stops, the session or its
// vendor is taken away): no answer can come now, so every send still waiting
// for one is timed out and tried again after its gap, or failed. What its
// long messages answered is written; then the writer writes its last.
func (p *Process) closeLine(ctx context.Context, v vendorConn, key sessionKey, l *sessionLine) {
	// It runs as the process stops too: what it books and puts back must
	// not die with the stop.
	ctx = context.WithoutCancel(ctx)
	l.closeOnce.Do(func() {
		l.stopTick()
		<-l.tickDone
		p.lines.Delete(key)
		now := time.Now()
		p.timedOutSends(ctx, v, key, l.win, -1, now, l.outc, "the session ended")
		p.noAnswerSends(ctx, v, key, l.win, -1, now, l.outc)
		// What is left of its long messages: answers written; a message
		// with parts due and none out is tried again (none out: it is not
		// among the sends above).
		rows, back := p.partsBook(key).stale(0, now)
		if len(rows) > 0 {
			l.outc <- outcome{loose: rows}
		}
		for _, m := range back {
			p.tryAgain(ctx, v, m)
		}
		p.partBooks.Delete(key)
		l.stopWriter()
		select {
		case <-l.writerDone:
		case <-time.After(writerStopFor):
			p.log.ForVendor(v.cid).Warnf("shutdown", "session %d: its last records were not written within %s", key.Idx, writerStopFor)
		}
	})
}

// ackElsewhere finds an answer the vendor sent on another of its binds in
// this process: the send it answers, the session that sent it, and that
// session's line.
func (p *Process) ackElsewhere(key sessionKey, seq uint32) (sessionKey, *sessionLine, *window.Pending[model.Message], bool) {
	var (
		foundKey  sessionKey
		foundLine *sessionLine
		pend      *window.Pending[model.Message]
	)
	p.lines.Range(func(k, val any) bool {
		other := k.(sessionKey)
		if other.VendorID != key.VendorID || other == key {
			return true
		}
		l := val.(*sessionLine)
		if pd, ok := l.win.Ack(seq); ok {
			foundKey, foundLine, pend = other, l, pd
			return false
		}
		return true
	})
	return foundKey, foundLine, pend, pend != nil
}

// timedOutSends is what a send with no answer in time becomes: logged,
// counted, and its TIMEOUT answer filed (sub_). A part of a long message
// counts as answered with it (a part with no answer and none refused: the
// message is sent, Saleem 26 Oct 2026). It stays, late, so an answer that
// comes after it is still taken (lateKeep); after that noAnswerSends tries it
// again. ttl < 0 times out every send waiting (the bind is gone); why says
// so in the log.
func (p *Process) timedOutSends(ctx context.Context, v vendorConn, key sessionKey, win *window.Window[model.Message], ttl time.Duration, now time.Time, outc chan<- outcome, why string) {
	book := p.partsBook(key)
	keep := lateKeep(respTimeoutOf(v))
	for _, exp := range win.Expired(ttl, now) {
		if why == "" {
			p.log.ForVendor(v.cid).Warnf("submit_timeout", "session %d submit timeout msg=%s (not retransmitted; a late answer is still taken for %s)",
				key.Idx, exp.Msg.ID, keep)
		} else {
			p.log.ForVendor(v.cid).Warnf("submit_timeout", "session %d: %s with no answer to msg=%s part %d/%d: a timeout (a late answer, on any bind of the vendor here, is still taken for %s)",
				key.Idx, why, exp.Msg.ID, exp.WirePart, exp.WireParts, keep)
		}
		// Counted for monitoring as well as logged: a rising timeout count
		// is a vendor that has stopped answering, which shows up here long
		// before it shows up as a delivery complaint.
		p.countTimeout(key)
		ta := timeoutAnswer(v, key, exp, now)
		if d, loose := book.timedOut(exp, ta); loose {
			outc <- outcome{loose: []model.SubmitAnswer{ta}}
		} else if d != nil {
			p.recordParts(ctx, v, key, exp.Msg, d, outc)
		}
	}
}

// noAnswerSends lets go of the sends that had no answer keep after their
// timeout (keep < 0: all of them) and tries each message again after its gap
// if it has tries left, else fails it (tryAgain).
func (p *Process) noAnswerSends(ctx context.Context, v vendorConn, key sessionKey, win *window.Window[model.Message], keep time.Duration, now time.Time, outc chan<- outcome) {
	gone := win.DropLate(keep, now)
	if len(gone) == 0 {
		return
	}
	p.log.ForVendor(v.cid).Warnf("submit_timeout", "session %d: %d send(s) had no answer %s after their timeout; each is tried again after its gap, or failed when its tries are used up",
		key.Idx, len(gone), lateKeep(respTimeoutOf(v)))
	book := p.partsBook(key)
	for _, g := range gone {
		if !g.IsLead() {
			continue
		}
		m := g.Msg
		// A submit that was never answered: a vendor that charges on
		// submission charges it (billing.Moments.VendorAnswered).
		p.bill.VendorAnswered(ctx, &m, v.id, false)
		// A long message goes again: what its parts answered this try is
		// kept as rows of their own.
		as, stored := book.letGo(m.ID)
		if len(as) > 0 {
			outc <- outcome{loose: as}
		}
		if stored {
			p.dropParts(ctx, v, m.ID)
		}
		// It left its queue when it was taken (issue 22).
		p.tryAgain(ctx, v, m)
	}
}

// forgetHandled takes out of the window the sends of the long messages that
// went elsewhere as the bind ended (handed to another session, kept in the
// store, or tried again whole): their parts are sent again there, so these
// sends are neither timed out nor tried again here.
func forgetHandled(win *window.Window[model.Message], handled map[string]bool) {
	if len(handled) == 0 {
		return
	}
	for _, w := range win.Waiting(0, time.Now()) {
		if handled[w.Msg.ID] {
			win.Ack(w.Seq)
		}
	}
}

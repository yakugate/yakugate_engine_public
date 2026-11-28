// The pump: taking messages off the vendor's queue and sending them as
// submit_sm while the window has room.

package smppvendor

import (
	"context"
	"encoding/binary"
	"errors"
	"time"

	"github.com/yakugate/yakugate/internal/crypto"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/queuecheck"
	"github.com/yakugate/yakugate/lib/smpp/session"
	"github.com/yakugate/yakugate/lib/smpp/window"
)

// pumpEvery is how often a session looks after its window: submit timeouts,
// late answers, lease holds. A Process a test builds by hand also checks its
// vendor's queue this often (mtCheck).
const pumpEvery = 150 * time.Millisecond

// mtCheck is how often a session checks its vendor's queue and how much one
// check takes: YAKU_QUEUE_MT_*, read in New; a Process a test builds by hand
// checks every pumpEvery and takes what the window and the rate allow.
func (p *Process) mtCheck() queuecheck.Check {
	if p.mt.Every > 0 {
		return p.mt
	}
	return queuecheck.Check{Every: pumpEvery}
}

// heldMsg is a message this session has claimed and could not put on the wire
// in the same tick: the window had room for the count claimed, but a long
// message takes a slot per part, so the tail of a claim can be left over.
//
// Until 2026-10-06 that tail was simply dropped ("left on queue"): its lease
// kept everyone else off it for 30 s or more, and the claim had counted an attempt
// for a send that never happened (the lease is 30 s on a first claim and
// doubles each time). A vendor coming back to a backlog did this on every
// tick — in the load test a thousand messages of 54,000 waited 30 to 118 s
// behind a vendor that was up and idle. Now the session keeps the tail
// and sends it first on its next tick, 150 ms later.
type heldMsg struct {
	msg model.Message
	at  time.Time // when it was claimed
	// parts is how many packets it goes as, once a send was tried (0 = not
	// known yet): a session that sends evenly asks for that room again
	// without opening the message a second time (even.go).
	parts int
}

// heldFor is how long a session keeps a claimed message it has not sent.
// Well under the queue's lease — 30 s on a message's first claim, doubling
// each time: past this the session lets go, and the message is claimed again
// — by any session — when its lease ends. Longer, and another session could
// claim it while this one still meant to send it.
const heldFor = 10 * time.Second

// pump is one check of the vendor's queue: it submits what this session
// already holds, then claims and submits as many more messages as the window,
// the vendor's rate and YAKU_QUEUE_MT_PER_INTERVAL allow. It returns what is
// claimed and still not on the wire, for the next check.
//
// every is how often the session checks (the share of the vendor's rate it
// may ask for). more reports that work is probably still waiting — the claim
// came back full, or claimed messages are held for want of room.
func (p *Process) pump(ctx context.Context, v vendorConn, key sessionKey, cl *session.Client, win *window.Window[model.Message], held []heldMsg, every time.Duration) (left []heldMsg, more bool) {
	// Let go of what has been held too long, whatever stops this tick below:
	// back on its queue for any session (issue 22: a take leaves no lease).
	now := time.Now()
	held = p.dropStale(ctx, v, held, now)
	// The settings a live bind can take are read fresh every tick (rate,
	// validity, encodings, multipart mode, TON/NPI, fair share, breaker).
	v = p.withLive(v)
	// Circuit breaker (item: configurable threshold): a vendor whose error rate
	// tripped the breaker keeps its bind up (the fault is usually upstream
	// routing/balance, not this TCP session) but stops receiving new work until
	// the cooldown elapses. [SCOPE P3-BREAKER]
	if p.breakerOpen(v.id) {
		return held, false
	}
	// Session-level throttle backoff (item 6): after an ESME_RTHROTTLED the whole
	// session pauses for throttlePause, so we honour the vendor's "slow down"
	// instead of immediately blasting the next message and risking a bind kill.
	if p.paused(key) {
		return held, false
	}
	// How many may be outstanding follows how the answers are coming back
	// (window.Pace): a window set far above what this path answers a second
	// would otherwise fill in a few ticks, and every send in it then waits
	// tens of seconds for its answer.
	quick, slow := answerPace(v.respTimeout)
	win.Pace(now, quick, slow)
	free := win.Free()
	if free <= 0 {
		return held, true // full: there is more to send the moment answers come
	}
	// Parts of long messages the vendor refused while it took the others go
	// again first, each in its own window slot (resendParts).
	if free -= p.resendParts(ctx, v, key, cl, win, now, free); free <= 0 {
		return held, true
	}
	// [SCOPE P3-TPS] Take the vendor's rate budget BEFORE claiming, and claim
	// only what we may actually send.
	//
	// The first version checked the rate after claiming and returned when it
	// was over — which burned the claimed rows' leases and pushed them into
	// exponential backoff, so a vendor capped at 5/s actually drained at about
	// 5 per ten seconds and every skipped message had its attempts counter
	// inflated for a send that never happened. Caught by running it, not by
	// reading it.
	//
	// What the session already holds goes first and needs no new budget: it
	// was counted when it was claimed.
	work := held
	// Sending waits while the receipt workers are behind (inboundPool.behind):
	// the reader that would bring this session's submit answers is the one
	// that waits on those workers, so more sent now is more left unanswered.
	// What is already claimed still goes out.
	// It eases off as their work piles up rather than stopping dead when half
	// their queues are taken (inboundPool.ease): stop-and-go was what made the
	// rate out uneven.
	room := free - len(held)
	if room > 0 {
		switch ease := p.inbound.ease(); {
		case ease <= 0:
			p.noteSendHeld(v.cid, "receipts")
			room = 0
		case ease < 1:
			if room = int(float64(room) * ease); room < 1 {
				room = 1
			}
		}
	}
	// …and while its own answers are coming back late. The window says how
	// many sends may be outstanding; it does not say they will be answered in
	// time. A window set far above what is answered a second (20,000 on a
	// path doing 400/s) fills in seconds, every answer is then tens of
	// seconds behind, and past the response timeout each one is counted lost
	// and the message sent again. So once the OLDEST unanswered send is a
	// quarter of the timeout old, nothing more is claimed until it is
	// answered: what is outstanding can still be answered well inside the
	// timeout, however large the window was set.
	if room > 0 && win.OldestAge(now) > answerLagLimit(v.respTimeout) {
		p.noteSendHeld(v.cid, "answers")
		room = 0
	}
	// …and while the record queue is full (YAKU_RECORDS_VIA=worker): what is
	// sent now could not be recorded. The messages stay queued, unclaimed,
	// until the DB worker has written some.
	if room > 0 && p.recQ.Full() {
		p.noteSendHeld(v.cid, "records")
		room = 0
	}
	// One check takes at most YAKU_QUEUE_MT_PER_INTERVAL (issue 7).
	if per := p.mt.PerInterval; per > 0 && room > per {
		room = per
	}
	if room > 0 {
		// One check takes this session's equal share of the vendor's
		// messages for the interval (dealt: taken once for all the vendor's
		// sessions, within its rate, what is owed paid first). At the cap
		// this second the rows stay queued.
		got, more2, err := p.dealt(ctx, v, key, room, every, now)
		if err == nil || len(got) > 0 {
			work = make([]heldMsg, 0, len(held)+len(got))
			work = append(work, held...)
			work = append(work, got...)
			more = more2
		}
	}
	left, more2 := p.sendWork(ctx, v, key, cl, win, work, nil)
	return left, more || more2
}

// sendWork puts work on the wire in order, each message whole, and returns
// what is claimed and still not sent. With a gate (even.go) a message goes
// only when its packets fit (gate.allow) and they are counted once written
// (gate.sent); without one the parts after the first are owed (oweParts).
func (p *Process) sendWork(ctx context.Context, v vendorConn, key sessionKey, cl *session.Client, win *window.Window[model.Message], work []heldMsg, gate *sendGate) (left []heldMsg, more bool) {
	if len(work) == 0 {
		return nil, false
	}
	// rest is what stays claimed and unsent from position i on.
	rest := func(i int) []heldMsg { return append([]heldMsg(nil), work[i:]...) }
	for i := range work {
		m := work[i].msg
		// Its packets known from a try before: no room, no need to open it.
		if gate != nil && work[i].parts > 0 && (win.Free() < work[i].parts || !gate.allow(work[i].parts)) {
			return rest(i), true
		}
		// Decrypt for the WIRE only. m itself keeps the stored (possibly encrypted)
		// body, so the MDR record written from the window stays encrypted at rest.
		// This must happen before wireParts, which splits/encodes the text. [P1-CRYPTO]
		wm := m
		plain, err := p.plainBody(ctx, m.Body)
		if err != nil {
			p.log.Printf("decrypt %s: %v (tried again later)", m.ID, err)
			p.tryAgain(ctx, v, m)
			continue
		}
		wm.Body = plain
		parts, dc, esm, sars := wireParts(wm, v)
		// What the vendor receives, for its side of the price (PO
		// 2026-09-21): it bills the PDUs it gets, which can be fewer than
		// the gateway's own count (SAR parts carry 160, not 153) or more (a
		// vendor that takes Latin-1 as UCS-2). The client is still charged
		// by the gateway's count.
		m.SentParts = vendorParts(wm, v, len(parts))
		// A long message needs one window slot per part; if the window can't take
		// the whole group now, leave it queued rather than send a partial message.
		if win.Free() < len(parts) {
			work[i].parts = len(parts)
			return rest(i), true // this one and those after it wait for room, not a lease
		}
		if gate != nil && !gate.allow(len(parts)) {
			work[i].parts = len(parts)
			return rest(i), true // its packets do not fit the last second yet
		}
		reg := registeredDelivery(v) // a receipt asked for, unless the vendor sends none
		if len(parts) > 1 {
			// Its record waits for every part's answer (parts.go).
			p.partsBook(key).start(m, len(parts))
		}
		// [SCOPE P13-CAPTURE] Resolved once per message, reused for every PDU
		// of a long one. One atomic load when nothing is being captured.
		cap := p.captureFor(m.AccountID, v.cid)
		for n, short := range parts {
			// The PDU index is WINDOW bookkeeping — kept off the message so the
			// record still persists the message's real concatenation group. [D-038]
			// One PDU is one send, the way a carrier meters it — so the parts
			// AFTER the first each cost another unit. Owed, never gated: a
			// long message that stopped halfway would leave the handset with
			// a fragment. The next budget pays them first (oweParts).
			if n > 0 && gate == nil {
				p.oweParts(v.cid, v.submitTPS, 1)
			}
			seq, ok := win.ReservePart(m, time.Now(), n+1, len(parts))
			if !ok {
				// Part of this message may be out already, so it is not
				// held (it would be sent whole again): it is tried again
				// after its gap; those after it are held.
				p.tryAgain(ctx, v, m)
				return rest(i + 1), true
			}
			opt := v.submitOpt
			opt.ValidityPeriod = validityFor(v.validityMode, m.ValidUntil, time.Now())
			sm := submitPDU(v, m, short, dc, esm, sars[n], reg, seq, opt)
			if err := cl.Write(sm); err != nil {
				win.Ack(seq) // send failed; release the slot
				// The session is going down: nothing is held past it. What
				// was not sent goes back on its queue; a message with a part
				// out already goes back with the session's unanswered sends.
				back := heldMsgs(work[i+1:])
				if n == 0 {
					back = append(back, m)
				}
				p.putBack(ctx, v.cid, back)
				return nil, false
			}
			// Captured AFTER the write succeeds: a PDU that never reached the
			// socket did not go to the vendor, and recording it as though it
			// had would send an operator looking for a response that can never
			// arrive. wm.Body is the decrypted wire text (see config/0084).
			if len(parts) > 1 {
				// Kept until the message is decided: a refused part is sent
				// again as it was (14 Nov 2026, resendParts).
				p.partsBook(key).keep(m.ID, n+1, sm)
			}
			p.captureSubmit(cap, m, v.cid, wm.Body, len(short), seq, n+1, len(parts), dc)
			p.wireMT(v, key, m, dal.WireOut, n+1, sm) // the wire log (12 Nov 2026)
		}
		if gate != nil {
			gate.sent(len(parts))
		}
		// Monitor: its packets, once all are on the wire (item 7; packets,
		// not messages, since 11 Nov 2026).
		p.countSubmitted(key, int64(len(parts)))
		p.countEncoding(key, wm.Encoding)
	}
	return nil, more
}

// claim takes up to n of the vendor's messages to send (take: its rate
// split between its short codes the vendor's way; those past their validity
// or out of tries are refused there, issue 22).
func (p *Process) claim(ctx context.Context, v vendorConn, n int) ([]model.Message, error) {
	msgs, err := p.take(ctx, v, n)
	return stampSender(msgs), err
}

// stampSender marks every claimed message with THIS deployment as the one
// that sent it (hot/0046). Stamped at the claim, not at the record write, so
// every path out of this role — sent, failed, retried into a terminal record —
// carries it without six separate call sites having to remember.
//
// The accepting deployment rode the queue row and is already on the message;
// these two are what tell an operator that a submit landed in one site and
// left from another, which is exactly what pinning a vendor to a deployment
// makes routine.
func stampSender(msgs []model.Message) []model.Message {
	id := deployment.ID()
	for i := range msgs {
		msgs[i].SentDeploymentID = id
	}
	return msgs
}

// plainBody returns the body as the vendor must see it. Values that were never
// encrypted pass straight through, so mixed plaintext/ciphertext queues work with
// no flag check on the read path. [SCOPE P1-CRYPTO]
func (p *Process) plainBody(ctx context.Context, stored string) (string, error) {
	if p.cry == nil {
		// An encrypted body with no way to open it must never go out: the
		// handset would receive "enc:v1:…" as its text. Refusing leaves the
		// message queued until encryption is fixed or the message expires.
		if crypto.IsCiphertext(stored) {
			return "", errors.New("encrypted body, but encryption failed to start in this process")
		}
		return stored, nil
	}
	return p.cry.Decrypt(ctx, stored)
}

// resendParts sends again the parts of long messages that are due (refused
// while the message's other parts were taken: parts.go), at most room, and
// says how many went. Each is its PDU as first written with a new sequence
// number, so the phone gets the part it is missing under the same
// concatenation reference. One that cannot go now (no window slot, a write
// that failed) is due again at the next check.
func (p *Process) resendParts(ctx context.Context, v vendorConn, key sessionKey, cl *session.Client, win *window.Window[model.Message], now time.Time, room int) int {
	book := p.partsBook(key)
	sent := 0
	for _, r := range book.dueResends(now, room) {
		seq, ok := win.ReservePart(r.msg, now, r.part, r.total)
		if !ok {
			book.notSent(r.msg.ID, r.part)
			continue
		}
		sm := withSeq(r.pdu, seq)
		if err := cl.Write(sm); err != nil {
			win.Ack(seq)
			book.notSent(r.msg.ID, r.part)
			return sent
		}
		if !v.evenly() {
			p.oweParts(v.cid, v.submitTPS, 1) // one more packet for the vendor's rate
		}
		p.countSubmitted(key, 1)
		p.bump(key, func(s *vendorState) { s.partResends++ })
		p.wireMT(v, key, r.msg, dal.WireOut, r.part, sm)
		p.log.ForVendor(v.cid).Infof("part_resend", "message %s: part %d of %d sent again (session %d)", r.msg.ID, r.part, r.total, key.Idx)
		sent++
	}
	return sent
}

// withSeq is a copy of a PDU with its sequence number (header bytes 12-15)
// replaced.
func withSeq(pdu []byte, seq uint32) []byte {
	out := append([]byte(nil), pdu...)
	if len(out) >= 16 {
		binary.BigEndian.PutUint32(out[12:16], seq)
	}
	return out
}

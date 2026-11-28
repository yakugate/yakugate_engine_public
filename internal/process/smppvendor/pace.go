// How fast a session sends: its share of the vendor's rate, the answer
// pace, and the holds while receipts or answers are behind.

package smppvendor

import (
	"os"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/lib/smpp/window"
)

// shareFor is how much of a vendor's rate one session asks for in one check
// that comes every d: the rate for that long, shared between the vendor's
// sessions, and a tenth more so a check that came late is made up by the
// next. The limiter still holds the total to the rate. 0 = no rate set.
//
// At a 150 ms interval a second's allowance is spread over the second (go-live
// test P3 F1, 2026-10-12: a session that asked for the whole second at once
// sent it in a burst and then nothing — "gives high tps and then stop for a
// second"). At 1000 ms, the default since issue 7, one check asks for the
// whole second, and sends it in one go.
func shareFor(tps, sessions int, d time.Duration) int {
	if tps <= 0 {
		return 0
	}
	if sessions < 1 {
		sessions = 1
	}
	if d <= 0 {
		d = pumpEvery
	}
	share := float64(tps) * d.Seconds() * 1.1 / float64(sessions)
	n := int(share)
	if float64(n) < share {
		n++
	}
	if n < 1 {
		n = 1
	}
	return n
}

// answerPace is the pair window.Pace steers by: answers within `quick` mean
// the path can carry more, an answer older than `slow` means it is carrying
// too much. A twelfth of the response timeout (5 s at the default 60 s),
// never under two seconds; quick is a fifth of that.
func answerPace(respTimeout time.Duration) (quick, slow time.Duration) {
	if respTimeout <= 0 {
		respTimeout = 60 * time.Second
	}
	slow = respTimeout / 12
	if slow < 2*time.Second {
		slow = 2 * time.Second
	}
	return slow / 5, slow
}

// answerLagLimit is how old a session's oldest unanswered send may be before
// the session stops claiming more: a quarter of the response timeout (60 s
// when the vendor sets none), never under two seconds.
func answerLagLimit(respTimeout time.Duration) time.Duration {
	if respTimeout <= 0 {
		respTimeout = 60 * time.Second
	}
	if lim := respTimeout / 4; lim > 2*time.Second {
		return lim
	}
	return 2 * time.Second
}

// waitAnswersName is the setting that makes a session wait for its last
// batch's answers before it sends the next (answersOut).
const waitAnswersName = "YAKU_SMPP_WAIT_ANSWERS"

// waitAnswersOn reads YAKU_SMPP_WAIT_ANSWERS, the gateway's default for a
// vendor that names none: off unless it says 1, true, on or yes (Saleem,
// 28 Nov 2026: "default is off").
func waitAnswersOn() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(waitAnswersName))) {
	case "1", "true", "on", "yes":
		return true
	}
	return false
}

// waitAnswersOf reads protocol_config.wait_answers: "yes", "no", or "" (the
// gateway's setting) for anything else. provision.CleanWaitAnswers is the
// rule both doors write by.
func waitAnswersOf(w string) string {
	switch w = strings.ToLower(strings.TrimSpace(w)); w {
	case "yes", "no":
		return w
	}
	return ""
}

// waitsForAnswers says whether this vendor's sessions wait for the last
// batch's answers: its own protocol_config.wait_answers, else the gateway's
// YAKU_SMPP_WAIT_ANSWERS.
func (p *Process) waitsForAnswers(v vendorConn) bool {
	switch v.waitAnswers {
	case "yes":
		return true
	case "no":
		return false
	}
	return p.waitAnswers
}

// answersOut says a session may not send its next batch yet: its vendor
// waits for answers (waitsForAnswers) and a submit_sm it sent is still in
// the window. A send leaves the window when its submit_sm_resp comes or its
// response timeout passes (a late answer is still taken then, but no longer
// waited for).
//
// Saleem, 28 Nov 2026: "each submit_sm in one second must wait for
// submit_sm_responses then submit new chunk" — sending a new batch every
// check while the last one was unanswered stressed the vendor. Then: the
// gateway's default is off and each vendor can say yes or no. Without it a
// check sends whatever the window has free, so batches overlap. Parts of
// long messages sent again (resendParts) and messages held from the last
// check wait too: they go in the next batch.
func (p *Process) answersOut(v vendorConn, win *window.Window[model.Message]) bool {
	return p.waitsForAnswers(v) && win.Depth() > 0
}

// noteSendHeld counts a tick on which a session did not claim — because the
// last batch is not all answered yet ("batch"), because the
// receipt workers were behind ("receipts"), because its own answers were
// coming back late ("answers") or because the record queue is full
// ("records") — and says so in the vendor's log at most once
// every ten seconds: an operator looking at a queue that is not emptying must
// be able to read WHY without a profiler.
func (p *Process) noteSendHeld(cid, why string) {
	p.sendHolds.Add(1)
	now := time.Now().UnixNano()
	last := p.sendHoldSaid.Load()
	if now-last < int64(10*time.Second) || !p.sendHoldSaid.CompareAndSwap(last, now) {
		return
	}
	if why == "records" {
		p.log.ForVendor(cid).Warnf("send_held", "sending is waiting for the DB worker: the record queue is full (%v)", p.recQ.Stats())
		return
	}
	if why == "batch" {
		p.log.ForVendor(cid).Infof("send_wait", "the next batch waits: a submit_sm of the last batch has no answer yet; it goes once every one is answered or timed out (YAKU_SMPP_WAIT_ANSWERS)")
		return
	}
	if why == "answers" {
		p.log.ForVendor(cid).Warnf("send_held", "sending is waiting for answers: the oldest unanswered send is over a quarter of the response timeout old, so no more is sent until it is answered (the window is larger than what this path answers a second; receipts waiting for a worker: %d of %d)",
			p.inbound.queued(), p.inbound.capacity())
		return
	}
	p.log.ForVendor(cid).Warnf("send_held", "sending is waiting for receipts: %d of %d waiting for a worker (the database is behind, or raise YAKU_SMPP_VENDOR_INBOUND_WORKERS); it goes on as they are applied",
		p.inbound.queued(), p.inbound.capacity())
}

// sendBudget reports how many sends this vendor may take right now, at most
// max. A limit of 0 (every vendor today) means max — no cap, no change from
// before this column was read.
//
// Counted one at a time rather than asked for in bulk because the limiter
// records what it grants: asking for 10 and being refused would spend nothing
// and tell us nothing about how many were actually available.
// sendBudget paces submits to one vendor against THIS DEPLOYMENT's share of
// its rate (config/0124). The key carries the deployment id, so each gateway
// counts its own — and with Redis on, every smpp-vendor process in that
// deployment shares one counter, which is what makes a carrier's contracted
// total something you allocate rather than multiply by however many
// processes happen to be running.
func (p *Process) sendBudget(cid string, limit, max int) int {
	if limit <= 0 {
		return max
	}
	key := rateKey(cid)
	in := inKey(key)
	// Packets sent past an earlier grant (the parts after a long message's
	// first), and the receipts and MO the vendor sent us when its rate
	// counts them (chargeIn), are paid first out of this one
	// (ratelimit.Owed).
	want := max + p.owed.Of(key) + p.owed.Of(in)
	pay := func(got int) int { return min(p.owed.Pay(in, p.owed.Pay(key, got)), max) }
	// The shared (Redis) limiter gives the whole budget in one call; asking
	// for it one message at a time was a round trip per message.
	if t, ok := p.rate.(interface {
		Take(key string, limit, max int) int
	}); ok {
		return pay(t.Take(key, limit, want))
	}
	n := 0
	for n < want && p.rate.Allow(key, limit, 1) {
		n++
	}
	return pay(n)
}

// rateKey names a vendor's rate bucket: this deployment's share of it.
func rateKey(cid string) string {
	key := "vendor:" + cid
	if id := deployment.ID(); id != "" {
		key = "dep:" + id + "|" + key
	}
	return key
}

// oweParts records the packets of a long message after its first: the
// claim paid one unit for the message, the vendor meters every PDU (Saleem,
// 11 Nov 2026: packets everywhere). They are owed, on the same key
// sendBudget uses, and paid out of the next budget — never gated: a long
// message stopped halfway would leave the handset with a fragment. Until
// 11 Nov they were spent on the bucket of the second they went out, which
// the next second forgot, so long traffic went out at up to its parts times
// the rate.
func (p *Process) oweParts(cid string, limit, n int) {
	if limit <= 0 || n < 1 {
		return
	}
	p.owed.Add(rateKey(cid), n)
}

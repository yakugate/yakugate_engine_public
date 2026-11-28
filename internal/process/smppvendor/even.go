// Sending evenly, counted in packets (Saleem, 28 Nov 2026).
//
// "we need to send tps packets wise, 100 mean 100 packets mt+dlr, if 60 were
// dlrs in that second we need to 40 mt only, this the way actually how
// business works". A carrier like Jazz gives each bind a TPS in packets: the
// submit_sm we send AND the deliver_sm it sends us (when its TPS counts them,
// tps_counts), in any one second. Sent the usual way the second's share went
// out in one burst at the check, and a long message's other parts were paid
// for only after they were sent (oweParts), so one second could carry three
// times the TPS and the carrier answered 0x58.
//
// With protocol_config.send_evenly = yes (a vendor with a TPS), each session:
//
//   - keeps a count of the packets of the LAST SECOND (packetMeter): every
//     submit_sm it wrote, parts and parts sent again included, and every
//     deliver_sm the vendor sent on it that its TPS counts;
//   - sends a message only when ALL its packets fit: count + its packets <=
//     the session's limit (sessionLimit). A message never goes in pieces; one
//     larger than the limit goes alone, when the last second is empty;
//   - spaces its packets evenly: the next message goes no sooner than its
//     packets × (1 s ÷ limit) after the last (one every 10 ms at 100);
//   - takes from the queue once a check (YAKU_QUEUE_MT_EVERY_MS), only what
//     it lacks for one second of packets: what it holds is "in memory"
//     (monitoring shows it), goes first, and goes back on the queue after
//     heldFor or when the session ends, as before.
//
// No parts are owed (oweParts) and receipts owe nothing (chargeIn): every
// packet is counted in the second it happens. The vendor's other holds stand
// (circuit breaker, throttle pause, the receipt workers, answers coming back
// late, the record queue); its throttle_mode reduce lowers the limit.
// "Next batch waits for answers" (wait_answers) is not used: a second's sends
// now span the second.
//
// The limit is the session's own: its TPS when the TPS is for each session;
// the deployment's TPS shared equally by the vendor's sessions up in this
// process when it is for the whole deployment. The shared per-deployment
// bucket (sendBudget) is not asked: each session keeps its own count.

package smppvendor

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/lib/smpp/session"
	"github.com/yakugate/yakugate/lib/smpp/window"
)

// paceEvery is how often a session that sends evenly looks whether its next
// message is due. Short, so the packets of a second spread over it; it reads
// no queue (the queue is read once a check).
const paceEvery = 10 * time.Millisecond

// meterSpan is the stretch the carrier counts its TPS over.
const meterSpan = time.Second

// sendEvenlyOf reads protocol_config.send_evenly: yes is on, anything else
// off. provision.CleanSendEvenly is the rule both doors write by.
func sendEvenlyOf(w string) bool {
	return strings.EqualFold(strings.TrimSpace(w), "yes")
}

// evenly says whether v's sessions send evenly, counted in packets: it asks
// for it and has a TPS to count against.
func (v vendorConn) evenly() bool { return v.sendEvenly && v.submitTPS > 0 }

// packetMeter is one session's packets in the last second, and when its next
// message may go.
type packetMeter struct {
	mu     sync.Mutex
	events []meterEvent
	used   int // packets in events
	nextAt time.Time
	limit  int // the limit of the last turn, for monitoring
	// perMsg is the packets of a message, on average, of what it sent (0 =
	// nothing yet): a take asks the queue for that many fewer messages.
	perMsg float64
}

type meterEvent struct {
	at time.Time
	n  int
}

// prune drops what is older than a second. Called locked.
func (m *packetMeter) prune(now time.Time) {
	cut := 0
	for cut < len(m.events) && now.Sub(m.events[cut].at) >= meterSpan {
		m.used -= m.events[cut].n
		cut++
	}
	if cut > 0 {
		m.events = append(m.events[:0], m.events[cut:]...)
	}
}

// add counts n packets now: sent by us or sent to us.
func (m *packetMeter) add(now time.Time, n int) {
	if n <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prune(now)
	m.events = append(m.events, meterEvent{at: now, n: n})
	m.used += n
}

// inLastSecond is the packets of the last second.
func (m *packetMeter) inLastSecond(now time.Time) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prune(now)
	return m.used
}

// packetsPerMessage is the packets of a message on average so far (1 before
// anything was sent).
func (m *packetMeter) packetsPerMessage() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return max(m.perMsg, 1)
}

// lastLimit is the session's limit at its last turn (0 = none yet).
func (m *packetMeter) lastLimit() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.limit
}

// fits says whether a message of parts packets may go now under limit: its
// turn has come and the last second has room for all of it (or is empty, for
// a message larger than the limit).
func (m *packetMeter) fits(now time.Time, parts, limit int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if now.Before(m.nextAt) {
		return false
	}
	m.prune(now)
	return m.used+parts <= limit || m.used == 0
}

// sent counts a message's packets and sets when the next may go: its packets
// times the gap after this one's turn — from the turn, not from now, so the
// rate is the limit whatever the pacing tick; never earlier than a pacing
// tick back, so an idle session does not catch up in a burst.
func (m *packetMeter) sent(now time.Time, parts, limit int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prune(now)
	m.events = append(m.events, meterEvent{at: now, n: parts})
	m.used += parts
	if limit < 1 {
		limit = 1
	}
	if m.perMsg == 0 {
		m.perMsg = float64(parts)
	} else {
		m.perMsg = m.perMsg*0.9 + float64(parts)*0.1
	}
	// From its own turn when it went on time (a pacing tick late takes
	// nothing from the rate); from now after an idle spell, so no catching
	// up in a burst.
	base := m.nextAt
	if base.Before(now.Add(-paceEvery)) {
		base = now
	}
	m.nextAt = base.Add(time.Duration(parts) * meterSpan / time.Duration(limit))
}

// meterOf is a session's packet meter, made on first use; it outlives the
// session's binds as its line does.
func (p *Process) meterOf(key sessionKey) *packetMeter {
	if m, ok := p.meters.Load(key); ok {
		return m.(*packetMeter)
	}
	m, _ := p.meters.LoadOrStore(key, &packetMeter{})
	return m.(*packetMeter)
}

// sessionLimit is the most packets one session of v may have in a second:
// its TPS when the TPS is for each session; the deployment's TPS shared
// equally by v's sessions up in this process when it is for the whole
// deployment. A throttle that lowered the TPS (throttle_mode reduce) lowers
// it. At least 1.
func (p *Process) sessionLimit(v vendorConn, now time.Time) int {
	tps := v.submitTPS
	if v.ctl != nil {
		tps = v.ctl.Rate(v.submitTPS, now)
	}
	if v.tpsPer != "session" {
		tps /= max(p.boundSessions(v.id), 1)
	}
	return max(tps, 1)
}

// boundSessions is how many sessions of the vendor are bound in this process.
func (p *Process) boundSessions(id int64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for k, s := range p.state {
		if k.VendorID == id && s.bound {
			n++
		}
	}
	return n
}

// heldPackets is what the held messages will send: each one's packets when
// known (a send was tried), else its segments.
func heldPackets(held []heldMsg) int {
	n := 0
	for _, h := range held {
		n += h.packets()
	}
	return n
}

func (h heldMsg) packets() int {
	if h.parts > 0 {
		return h.parts
	}
	return max(h.msg.Segments, 1)
}

// dropStale lets go of what was held past heldFor: back on its queue for any
// session (issue 22: a take leaves no lease).
func (p *Process) dropStale(ctx context.Context, v vendorConn, held []heldMsg, now time.Time) []heldMsg {
	kept := held[:0]
	var stale []model.Message
	for _, h := range held {
		if now.Sub(h.at) < heldFor {
			kept = append(kept, h)
		} else {
			stale = append(stale, h.msg)
		}
	}
	p.putBack(ctx, v.cid, stale)
	return kept
}

// pumpEvenly is one turn of a session that sends evenly: the refused parts of
// long messages due again, then — at a check (take) — what it lacks for a
// second of packets from the queue, then every held message whose turn has
// come and whose packets fit the last second. It returns what it still holds.
func (p *Process) pumpEvenly(ctx context.Context, v vendorConn, key sessionKey, cl *session.Client, win *window.Window[model.Message], held []heldMsg, take bool) []heldMsg {
	now := time.Now()
	held = p.dropStale(ctx, v, held, now)
	v = p.withLive(v)
	if p.breakerOpen(v.id) || p.paused(key) {
		return held
	}
	limit := p.sessionLimit(v, now)
	m := p.meterOf(key)
	m.mu.Lock()
	m.limit = limit
	m.mu.Unlock()
	// Parts of long messages the vendor refused while it took the others go
	// again first, within the second's room; each is a packet.
	if room := min(win.Free(), limit-m.inLastSecond(now)); room > 0 {
		if n := p.resendParts(ctx, v, key, cl, win, now, room); n > 0 {
			m.add(time.Now(), n)
		}
	}
	if take {
		held = p.takeEvenly(ctx, v, key, win, held, limit, now)
	}
	gate := &sendGate{
		allow: func(parts int) bool { return m.fits(time.Now(), parts, limit) },
		sent:  func(parts int) { m.sent(time.Now(), parts, limit) },
	}
	left, _ := p.sendWork(ctx, v, key, cl, win, held, gate)
	return left
}

// takeEvenly tops up what the session holds to one second of packets from
// the vendor's queue, under the same holds as pump: the receipt workers, the
// answers coming back late, the record queue, YAKU_QUEUE_MT_PER_INTERVAL.
func (p *Process) takeEvenly(ctx context.Context, v vendorConn, key sessionKey, win *window.Window[model.Message], held []heldMsg, limit int, now time.Time) []heldMsg {
	want := limit - heldPackets(held)
	if want <= 0 {
		return held
	}
	if ease := p.inbound.ease(); ease <= 0 {
		p.noteSendHeld(v.cid, "receipts")
		return held
	} else if ease < 1 {
		want = max(int(float64(want)*ease), 1)
	}
	if win.OldestAge(now) > answerLagLimit(v.respTimeout) {
		p.noteSendHeld(v.cid, "answers")
		return held
	}
	if p.recQ.Full() {
		p.noteSendHeld(v.cid, "records")
		return held
	}
	// Packets to messages: as long as the messages it sent were.
	want = int(float64(want)/p.meterOf(key).packetsPerMessage() + 0.5)
	if want <= 0 {
		return held
	}
	if per := p.mt.PerInterval; per > 0 && want > per {
		want = per
	}
	got, err := p.claim(ctx, v, want)
	if err != nil && len(got) == 0 {
		return held
	}
	for _, m := range got {
		held = append(held, heldMsg{msg: m, at: now})
	}
	return held
}

// sendGate lets a message go when its packets fit (allow) and counts them
// once written (sent). nil = the usual way: no gate, parts owed.
type sendGate struct {
	allow func(parts int) bool
	sent  func(parts int)
}

// noteHeld puts what a session holds on its status: messages, their packets,
// and how long the oldest has waited.
func (p *Process) noteHeld(key sessionKey, held []heldMsg) {
	var oldest time.Time
	for _, h := range held {
		if oldest.IsZero() || h.at.Before(oldest) {
			oldest = h.at
		}
	}
	n, pk := len(held), heldPackets(held)
	p.bump(key, func(s *vendorState) { s.heldMsgs, s.heldPackets, s.heldOldest = n, pk, oldest })
}

// heldAgeMs is how long the oldest held message has waited, 0 = none.
func heldAgeMs(oldest, now time.Time) int64 {
	if oldest.IsZero() {
		return 0
	}
	return now.Sub(oldest).Milliseconds()
}

// packetsLastSecond and packetLimit are a session's meter for its status: 0
// for a session that never sent evenly. They take no p.mu (the status report
// holds it).
func (p *Process) packetsLastSecond(key sessionKey, now time.Time) int {
	if m, ok := p.meters.Load(key); ok {
		return m.(*packetMeter).inLastSecond(now)
	}
	return 0
}

func (p *Process) packetLimit(key sessionKey) int {
	if m, ok := p.meters.Load(key); ok {
		return m.(*packetMeter).lastLimit()
	}
	return 0
}

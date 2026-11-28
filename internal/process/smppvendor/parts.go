package smppvendor

import (
	"fmt"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/lib/smpp/pdu"
	"github.com/yakugate/yakugate/lib/smpp/window"
)

// Every answer a vendor gives is a row of sub_ (issue 25.4): per part, per
// try — accepted, refused, not now, or no answer in time. A message sent as
// several PDUs is recorded once EVERY part has answered or timed out
// (issue 14, Saleem 22 and 26 Oct 2026):
//
//   - every part accepted, or a part with no answer and none refused: the
//     message is sent (its mt_ row), with every part's answer;
//   - parts refused with a code that may be tried again (retry, throttle, or
//     a code with no row) while others were taken: ONLY the refused parts are
//     sent again, from this session's memory, after YAKU_SMPP_PART_RESEND_SEC
//     (3 s; partresend.go also says how they outlive a session) — the
//     same PDU, the same concatenation reference, a new sequence number — up
//     to the vendor's tries for each part (Saleem, 14 Nov 2026: "if all
//     packets error send whole message to delayed, if few are accepted then
//     resubmit the failed packets after a few sec, and packets can be kept in
//     memory"). The phone gets the missing part and completes the message;
//     the message is decided once every part has its final answer;
//   - EVERY part refused with such a code: the whole message goes back on its
//     queue after its gap (tryAgain), nothing having reached the phone;
//   - a part refused for good (a permanent row, a code action) or out of
//     tries: the whole message is refused, with every part's answer.
//
// Until 26 Oct the record was written on the first part's answer and the
// other parts' answers were only logged.
//
// Since 14 Nov 2026 the first part's refusal waits for the others too.

// answerOf is a vendor's submit_sm_resp to one PDU, as its sub_ row.
func answerOf(v vendorConn, key sessionKey, pend *window.Pending[model.Message], pd *pdu.PDU, action string, now time.Time) model.SubmitAnswer {
	m := pend.Msg
	st := pd.Header.CommandStatus
	a := model.SubmitAnswer{
		MsgID: m.ID, AccountID: m.AccountID, CompanyID: m.CompanyID,
		Part: pend.WirePart, Parts: pend.WireParts, Attempt: model.TryOf(m),
		VendorID: v.id, VendorMsgID: pdu.DecodeSubmitSMResp(pd.Body), VendorProtocol: string(model.TransportSMPP),
		CommandStatus: st, HasStatus: true,
		Result: resultOf(action), SentAt: pend.SentAt, AnsweredAt: now,
		Deployment: deployment.ID(), Session: fmt.Sprintf("%s#%d", v.cid, key.Idx),
	}
	if st != pdu.ESME_ROK || a.Result != model.AnswerAccepted {
		a.Code = fmt.Sprintf("SMPP_%02X", st)
		a.Words = pdu.StatusName(st)
	}
	if a.Part < 1 {
		a.Part, a.Parts = 1, 1
	}
	return a
}

// timeoutAnswer is a PDU that had no answer within the response timeout.
func timeoutAnswer(v vendorConn, key sessionKey, pend *window.Pending[model.Message], now time.Time) model.SubmitAnswer {
	m := pend.Msg
	a := model.SubmitAnswer{
		MsgID: m.ID, AccountID: m.AccountID, CompanyID: m.CompanyID,
		Part: pend.WirePart, Parts: pend.WireParts, Attempt: model.TryOf(m),
		VendorID: v.id, VendorProtocol: string(model.TransportSMPP),
		Result: model.AnswerTimeout, Code: "TIMEOUT", Words: "no answer within the response timeout",
		SentAt: pend.SentAt, AnsweredAt: now,
		Deployment: deployment.ID(), Session: fmt.Sprintf("%s#%d", v.cid, key.Idx),
	}
	if a.Part < 1 {
		a.Part, a.Parts = 1, 1
	}
	return a
}

// resultOf is the sub_ result of a classified answer.
func resultOf(action string) string {
	switch action {
	case "success":
		return model.AnswerAccepted
	case "retry", "throttle":
		return model.AnswerNotNow
	}
	return model.AnswerRefused
}

// partGroup is one long message's answers while its parts are out.
type partGroup struct {
	total   int
	answers map[int]model.SubmitAnswer // by part
	// msg is the message as its parts went on the wire (the window's entry),
	// for a part sent again.
	msg model.Message
	// pdus is each part's submit_sm as written, kept so a refused part can
	// be sent again as it was (its sequence number replaced).
	pdus map[int][]byte
	// whys is how each refused part's answer was read.
	whys map[int]partRefusal
	// resends is how many times each part was sent again.
	resends map[int]int
	// due is the parts to send again and when (not on the wire yet); out is
	// the parts sent again whose answer is awaited.
	due map[int]time.Time
	out map[int]bool
	// earlier are answers a part's later try replaced: still rows of sub_.
	earlier []model.SubmitAnswer
	// lead is set once the first part was accepted: what to record when
	// every part is in.
	lead    *leadAnswer
	started time.Time
	// stored says a record of the group is in YAKU_SMPP_PART_RESEND_STORE
	// (partresend.go): removed when the message is decided.
	stored bool
}

// partRefusal is how a part's refusal was read: its command status, its
// action (classifyRule) and what the vendor's row said.
type partRefusal struct {
	status uint32
	action string
	rule   codeRule
}

// leadAnswer is what the first part's acceptance decided, kept until the
// other parts are in.
type leadAnswer struct {
	pend      window.Pending[model.Message]
	vmid      string
	latencyMs int64
}

// partsBook holds the answers of one session's long messages until each is
// whole. A message's group is made when its parts go on the wire; answers are
// read on the session's reader goroutine and timeouts on its tick: both write
// here.
type partsBook struct {
	mu     sync.Mutex
	groups map[string]*partGroup
}

func newPartsBook() *partsBook { return &partsBook{groups: map[string]*partGroup{}} }

// start opens a long message's group, before its first PDU is written.
func (b *partsBook) start(m model.Message, total int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.groups[m.ID] = &partGroup{total: total, answers: map[int]model.SubmitAnswer{}, started: time.Now(), msg: m,
		pdus: map[int][]byte{}, whys: map[int]partRefusal{}, resends: map[int]int{}, due: map[int]time.Time{}, out: map[int]bool{}}
}

// keep files a part's submit_sm as written, for a send again.
func (b *partsBook) keep(msgID string, part int, pdu []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if g, ok := b.groups[msgID]; ok {
		g.pdus[part] = append([]byte(nil), pdu...)
	}
}

// whole says every part has its final answer (none waiting to be sent again
// or answered again) and the first part has answered.
func (g *partGroup) whole() bool {
	return g.lead != nil && len(g.answers) >= g.total && len(g.due) == 0 && len(g.out) == 0
}

// replaced moves a part's earlier answer aside when a later try of it
// answers. Called locked.
func (g *partGroup) replaced(part int) {
	if !g.out[part] {
		return
	}
	if prev, had := g.answers[part]; had {
		g.earlier = append(g.earlier, prev)
	}
	delete(g.out, part)
}

// all is every part's answer, in part order, after the answers its parts'
// later tries replaced.
func (g *partGroup) all() []model.SubmitAnswer {
	out := make([]model.SubmitAnswer, 0, len(g.answers)+len(g.earlier))
	out = append(out, g.earlier...)
	for i := 1; i <= g.total; i++ {
		if a, ok := g.answers[i]; ok {
			out = append(out, a)
		}
	}
	return out
}

// partsDone is a group that is whole: what to record.
type partsDone struct {
	lead    leadAnswer
	answers []model.SubmitAnswer
	// refused is the code of the first part not taken, "" = every part
	// accepted or had no answer.
	refused     string
	refusedPart int
	refusedWhy  partRefusal
	// whys is every refused part's reading; taken how many parts were
	// accepted or had no answer; resends each part's sends again so far.
	whys    map[int]partRefusal
	taken   int
	resends map[int]int
	// group is the group itself, to put back when only some parts are sent
	// again (reopen).
	group *partGroup
	msgID string
}

// answer files a part's answer that is not the first part's. It returns the
// group when that made it whole; loose=true when the message is not waiting
// here (its first part decided otherwise, it was recorded already, or it was
// let go): the answer is a row of its own.
func (b *partsBook) answer(pend *window.Pending[model.Message], a model.SubmitAnswer, why partRefusal) (d *partsDone, loose bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g, ok := b.groups[pend.Msg.ID]
	if !ok {
		return nil, true
	}
	if prev, had := g.answers[pend.WirePart]; had && prev.Result != model.AnswerTimeout && !g.out[pend.WirePart] {
		return nil, true // answered already: a copy
	}
	g.replaced(pend.WirePart)
	// A late answer after the part's timeout is the part's answer.
	g.answers[pend.WirePart] = a
	if a.Result != model.AnswerAccepted {
		g.whys[pend.WirePart] = why
	} else {
		delete(g.whys, pend.WirePart)
	}
	// The first part refused: the group still waits for every other part
	// before anything is decided (only the refused parts may go again).
	if pend.IsLead() && g.lead == nil {
		g.lead = &leadAnswer{pend: *pend}
	}
	return b.takeIfWhole(pend.Msg.ID, g), false
}

// accepted files the first part's acceptance and returns the group when that
// made it whole. found=false: no group waits for this message (it was not
// sent here as parts): the caller records it alone.
func (b *partsBook) accepted(pend *window.Pending[model.Message], a model.SubmitAnswer, lead leadAnswer) (d *partsDone, found bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g, ok := b.groups[pend.Msg.ID]
	if !ok {
		return nil, false
	}
	g.replaced(pend.WirePart)
	g.answers[pend.WirePart] = a
	delete(g.whys, pend.WirePart)
	g.lead = &lead
	return b.takeIfWhole(pend.Msg.ID, g), true
}

// timedOut files a part that had no answer in time. It returns the group
// when that made it whole; loose=true when nothing waits here for it (a
// single-PDU message, or one recorded already): the timeout is a row of its
// own. A first part's timeout keeps its group waiting: its late answer is
// taken, or the message goes again when its lease ends (letGo).
func (b *partsBook) timedOut(pend *window.Pending[model.Message], a model.SubmitAnswer) (d *partsDone, loose bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g, ok := b.groups[pend.Msg.ID]
	if !ok {
		return nil, true
	}
	if _, had := g.answers[pend.WirePart]; had && !g.out[pend.WirePart] {
		return nil, false
	}
	g.replaced(pend.WirePart)
	delete(g.whys, pend.WirePart)
	g.answers[pend.WirePart] = a
	if pend.IsLead() {
		return nil, false
	}
	return b.takeIfWhole(pend.Msg.ID, g), false
}

// letGo forgets a message whose first part never answered: it goes again
// when its lease ends. What its parts answered is returned, to be written;
// stored says a record of it is in the store, to remove.
func (b *partsBook) letGo(msgID string) (answers []model.SubmitAnswer, stored bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g, ok := b.groups[msgID]
	if !ok {
		return nil, false
	}
	delete(b.groups, msgID)
	return g.all(), g.stored
}

// takeIfWhole removes and returns a group that is whole. Called locked.
func (b *partsBook) takeIfWhole(msgID string, g *partGroup) *partsDone {
	if !g.whole() {
		return nil
	}
	delete(b.groups, msgID)
	d := &partsDone{lead: *g.lead, answers: g.all(), whys: map[int]partRefusal{}, resends: g.resends, group: g, msgID: msgID}
	for i := 1; i <= g.total; i++ {
		if why, refused := g.whys[i]; refused {
			d.whys[i] = why
			if d.refused == "" {
				d.refused, d.refusedPart, d.refusedWhy = g.answers[i].Code, i, why
			}
			continue
		}
		d.taken++
	}
	return d
}

// reopen puts a whole group back with its refused parts due to be sent
// again at `at`. false = a part cannot be sent again (its PDU was not
// kept): the caller decides the message.
func (b *partsBook) reopen(d *partsDone, parts []int, at time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	g := d.group
	for _, part := range parts {
		if len(g.pdus[part]) == 0 {
			return false
		}
	}
	for _, part := range parts {
		g.due[part] = at
		g.resends[part]++
	}
	g.started = at
	b.groups[d.msgID] = g
	return true
}

// partResend is one part due to be sent again.
type partResend struct {
	msg         model.Message
	part, total int
	pdu         []byte
}

// dueResends hands out the parts due by now, at most n; each is marked out
// (its answer awaited). One that does not reach the wire goes back with
// notSent.
func (b *partsBook) dueResends(now time.Time, n int) []partResend {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []partResend
	for _, g := range b.groups {
		for part, at := range g.due {
			if len(out) >= n {
				return out
			}
			if now.Before(at) {
				continue
			}
			delete(g.due, part)
			g.out[part] = true
			out = append(out, partResend{msg: g.msg, part: part, total: g.total, pdu: g.pdus[part]})
		}
	}
	return out
}

// notSent puts a part handed out by dueResends back as due now: it did not
// reach the wire (no window room, a write that failed).
func (b *partsBook) notSent(msgID string, part int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if g, ok := b.groups[msgID]; ok && g.out[part] {
		delete(g.out, part)
		g.due[part] = time.Now()
	}
}

// takeWaiting removes and returns the groups waiting to send parts again (a
// part due, or out on the wire: its answer cannot come on a session that
// ends, so it is due again now).
func (b *partsBook) takeWaiting(now time.Time) map[string]*partGroup {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := map[string]*partGroup{}
	for id, g := range b.groups {
		if len(g.due) == 0 && len(g.out) == 0 {
			continue
		}
		for part := range g.out {
			delete(g.out, part)
			g.due[part] = now
		}
		g.started = now
		out[id] = g
		delete(b.groups, id)
	}
	return out
}

// put files groups taken from another session's book or from the store.
func (b *partsBook) put(groups map[string]*partGroup) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, g := range groups {
		b.groups[id] = g
	}
}

// stateOf is a waiting group as the store keeps it.
func (b *partsBook) stateOf(msgID string) (partState, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g, ok := b.groups[msgID]
	if !ok {
		return partState{}, false
	}
	return g.toState(), true
}

// markStored notes that a group's record is in the store.
func (b *partsBook) markStored(msgID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if g, ok := b.groups[msgID]; ok {
		g.stored = true
	}
}

// stale lets go of groups older than d — a session's parts wait no longer
// than their timeout and its late keep — and of every group when the session
// ends (d = 0): their answers are returned, to be written.
//
// back is the messages that had a part waiting to be sent again: no window
// entry holds them, so they go back on their queue whole (the parts the
// vendor took may reach the phone twice).
func (b *partsBook) stale(d time.Duration, now time.Time) (out []model.SubmitAnswer, back []model.Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, g := range b.groups {
		if d <= 0 || now.Sub(g.started) > d {
			out = append(out, g.all()...)
			// One with a part out on the wire comes back with the
			// window's unanswered sends instead (not twice).
			if len(g.due) > 0 && len(g.out) == 0 {
				back = append(back, g.msg)
			}
			delete(b.groups, id)
		}
	}
	return out, back
}

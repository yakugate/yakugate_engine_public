package smppvendor

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/lib/smpp/session"
	"github.com/yakugate/yakugate/lib/smpp/window"
)

// A long message's refused parts that wait to be sent again (parts.go) are
// kept in the session's memory. Saleem, 14 Nov 2026: "we need both, setting
// should be in config and when to retry also be in settings in seconds, both
// failed and resends be logged … can also be db". So:
//
//   - YAKU_SMPP_PART_RESEND_SEC: how long a refused part waits (3 s);
//   - YAKU_SMPP_PART_RESEND_MAX: how many times one packet may be sent again
//     alone (3; 0 = never); then the whole message goes again with its own
//     tries and gap, as today; a message with no tries left sends no packet
//     again;
//   - a session that ends hands its waiting messages to another live session
//     of the same vendor in this process (handOverParts), so a bind that drops
//     loses nothing; a session that is stopped sends what is due before it
//     unbinds (drainParts);
//   - YAKU_SMPP_PART_RESEND_STORE = redis (the main Redis) or sqldatabase
//     (smpp_part_resend in the queue database) keeps each waiting message
//     there too (dal.PartResends): a gateway that stops or dies leaves the
//     record, and once its claim time has passed a session of the same vendor
//     on any gateway takes it and sends the missing parts (adoptParts).
//     memory (the default) keeps them in memory only: with no other session
//     to take them the whole message goes back on its queue, as before.
//   - every part sent again, every part refused again, a hand-over, a store
//     and an adoption are logged and counted on the session.

const (
	partResendSecName   = "YAKU_SMPP_PART_RESEND_SEC"
	partResendMaxName   = "YAKU_SMPP_PART_RESEND_MAX"
	partResendStoreName = "YAKU_SMPP_PART_RESEND_STORE"
	defaultPartResend   = 3 * time.Second
	defaultPartMax      = 3

	partStoreMemory = "memory"
	partStoreRedis  = "redis"
	partStoreSQL    = "sqldatabase"

	// partAdoptEvery is how often a session looks for records left by a
	// session or gateway that is gone; partAdoptMost is the most it takes a
	// look.
	partAdoptEvery = 10 * time.Second
	partAdoptMost  = 20
	// partClaimGrace pads the claim time a live owner writes beyond the
	// longest its round can last (the wait, an answer's timeout and its late
	// keep).
	partClaimGrace = 60 * time.Second
)

// partResendWait reads YAKU_SMPP_PART_RESEND_SEC: whole seconds, at least 1;
// anything else is the default (3 s).
func partResendWait() time.Duration {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(partResendSecName))); err == nil && n >= 1 {
		return time.Duration(n) * time.Second
	}
	return defaultPartResend
}

// partResendMax reads YAKU_SMPP_PART_RESEND_MAX: the most times one refused
// packet is sent again alone, a whole number, 0 = never (the whole message
// then goes again at once); anything else is the default (3).
func partResendMax() int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(partResendMaxName))); err == nil && n >= 0 {
		return n
	}
	return defaultPartMax
}

// partMax is the most times one refused packet is sent again alone.
func (p *Process) partMax() int {
	if p.resendMax == nil {
		return defaultPartMax
	}
	return *p.resendMax
}

// partWait is how long a refused part waits before it is sent again.
func (p *Process) partWait() time.Duration {
	if p.resendWait > 0 {
		return p.resendWait
	}
	return defaultPartResend
}

// partStoreSetting reads YAKU_SMPP_PART_RESEND_STORE: memory (unset), redis
// or sqldatabase (mysql and mssql read the same). redis with no Redis set is
// an error, as is a word it does not know.
func partStoreSetting(redisSet bool) (string, error) {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(partResendStoreName)))
	switch v {
	case "", partStoreMemory:
		return partStoreMemory, nil
	case partStoreSQL, "mysql", "mssql":
		return partStoreSQL, nil
	case partStoreRedis:
		if !redisSet {
			return "", fmt.Errorf("%s=redis but no Redis is configured (YAKU_REDIS_ADDR)", partResendStoreName)
		}
		return partStoreRedis, nil
	}
	return "", fmt.Errorf("%s=%q: it is memory, redis or sqldatabase", partResendStoreName, v)
}

// openPartStore opens the store the setting names, nil for memory. A setting
// it cannot use, or a store that does not open, is said loudly and memory
// is used.
func openPartStore(cfg config.Config, logf func(string, ...any)) dal.PartResends {
	store, err := partStoreSetting(cfg.RedisEnabled())
	if err != nil {
		logf("ERROR %v — refused parts of long messages wait in memory only", err)
		return nil
	}
	if store == partStoreMemory {
		logf("%s=memory: refused parts of long messages wait in the session's memory (handed to another live session of the vendor when a bind ends)", partResendStoreName)
		return nil
	}
	on := dal.SQL(cfg)
	if store == partStoreRedis {
		on = config.BackendRedis
	}
	s, err := dal.OpenPartResends(cfg, on)
	if err != nil {
		logf("ERROR %s=%s: %v — refused parts of long messages wait in memory only", partResendStoreName, store, err)
		return nil
	}
	where := "the main Redis"
	if store == partStoreSQL {
		where = "smpp_part_resend in the queue database (" + string(on) + ")"
	}
	logf("%s=%s: refused parts of long messages are also kept in %s; a session of the vendor on any gateway takes them when their gateway is gone", partResendStoreName, store, where)
	return s
}

// partOwner names this process in the records it writes.
func partOwner() string {
	host, _ := os.Hostname()
	return fmt.Sprintf("%s/%s/%d", deployment.ID(), host, os.Getpid())
}

// partState is a waiting message as the store keeps it.
type partState struct {
	Msg     model.Message              `json:"msg"`
	Total   int                        `json:"total"`
	Answers map[int]model.SubmitAnswer `json:"answers"`
	Earlier []model.SubmitAnswer       `json:"earlier,omitempty"`
	// PDUs are the waiting parts' submit_sm as first written.
	PDUs    map[int][]byte `json:"pdus"`
	Resends map[int]int    `json:"resends,omitempty"`
	// Waiting are the parts to send again (due or out on the wire).
	Waiting []int `json:"waiting"`
	Lead    struct {
		VMID      string    `json:"vmid,omitempty"`
		LatencyMs int64     `json:"latency_ms,omitempty"`
		SentAt    time.Time `json:"sent_at"`
	} `json:"lead"`
}

// toState is the group as the store keeps it. Called locked, or on a group
// no book holds.
func (g *partGroup) toState() partState {
	s := partState{Msg: g.msg, Total: g.total, Answers: map[int]model.SubmitAnswer{}, PDUs: map[int][]byte{},
		Resends: map[int]int{}, Earlier: append([]model.SubmitAnswer(nil), g.earlier...)}
	for k, a := range g.answers {
		s.Answers[k] = a
	}
	for k, n := range g.resends {
		s.Resends[k] = n
	}
	for part := range g.due {
		s.Waiting = append(s.Waiting, part)
	}
	for part := range g.out {
		s.Waiting = append(s.Waiting, part)
	}
	sort.Ints(s.Waiting)
	for _, part := range s.Waiting {
		s.PDUs[part] = g.pdus[part]
	}
	if g.lead != nil {
		s.Lead.VMID, s.Lead.LatencyMs, s.Lead.SentAt = g.lead.vmid, g.lead.latencyMs, g.lead.pend.SentAt
	}
	return s
}

// groupOf is a group made again from the store, every waiting part due at.
func groupOf(s partState, at time.Time) *partGroup {
	g := &partGroup{total: s.Total, msg: s.Msg, answers: map[int]model.SubmitAnswer{}, pdus: map[int][]byte{},
		whys: map[int]partRefusal{}, resends: map[int]int{}, due: map[int]time.Time{}, out: map[int]bool{},
		earlier: s.Earlier, started: at, stored: true}
	for k, a := range s.Answers {
		g.answers[k] = a
	}
	for k, n := range s.Resends {
		g.resends[k] = n
	}
	for _, part := range s.Waiting {
		if len(s.PDUs[part]) > 0 {
			g.pdus[part] = s.PDUs[part]
			g.due[part] = at
		}
	}
	g.lead = &leadAnswer{
		pend: window.Pending[model.Message]{Msg: s.Msg, WirePart: 1, WireParts: s.Total, SentAt: s.Lead.SentAt},
		vmid: s.Lead.VMID, latencyMs: s.Lead.LatencyMs,
	}
	return g
}

// claimFor is how long a live owner's record is not taken by another: the
// wait, one answer's timeout and its late keep, and a margin.
func (p *Process) claimFor(v vendorConn) time.Duration {
	resp := v.respTimeout
	if resp <= 0 {
		resp = 60 * time.Second
	}
	return p.partWait() + 2*resp + partClaimGrace
}

// storeCtx bounds one store call: the reader and the pump must not wait on a
// slow store for long.
func storeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
}

// claimableAtOnce is how far in the past a record meant to be taken at once
// is dated (endParts): any later take, even in the same tick of a coarse
// clock, finds its claim time already passed.
const claimableAtOnce = time.Millisecond

// saveParts writes a waiting message's record, claimable after until.
func (p *Process) saveParts(ctx context.Context, v vendorConn, s partState, until time.Time) error {
	if p.partStore == nil {
		return nil
	}
	body, err := json.Marshal(s)
	if err != nil {
		return err
	}
	c, cancel := storeCtx(ctx)
	defer cancel()
	err = p.partStore.Save(c, dal.PartResend{MsgID: s.Msg.ID, VendorID: v.id, Owner: p.partOwnerID, ClaimUntil: until, State: body})
	if err != nil {
		p.log.ForVendor(v.cid).Warnf("part_store", "message %s: its waiting parts were not written to %s: %v (kept in memory)", s.Msg.ID, partResendStoreName, err)
	}
	return err
}

// keepParts writes the record of a message put back to send parts again,
// when a store is set.
func (p *Process) keepParts(ctx context.Context, v vendorConn, key sessionKey, msgID string) {
	if p.partStore == nil {
		return
	}
	s, ok := p.partsBook(key).stateOf(msgID)
	if !ok {
		return
	}
	if p.saveParts(ctx, v, s, time.Now().Add(p.claimFor(v))) == nil {
		p.partsBook(key).markStored(msgID)
	}
}

// dropParts removes a decided message's record.
func (p *Process) dropParts(ctx context.Context, v vendorConn, msgID string) {
	if p.partStore == nil {
		return
	}
	c, cancel := storeCtx(ctx)
	defer cancel()
	if err := p.partStore.Drop(c, v.id, msgID); err != nil {
		p.log.ForVendor(v.cid).Warnf("part_store", "message %s: its record in %s was not removed: %v (a session may send its parts once more)", msgID, partResendStoreName, err)
	}
}

// liveSessionOf is another bound session of key's vendor in this process
// (the lowest numbered), if there is one.
func (p *Process) liveSessionOf(key sessionKey) (sessionKey, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	best, found := sessionKey{}, false
	for k, s := range p.state {
		if k.VendorID != key.VendorID || k.Idx == key.Idx || !s.bound {
			continue
		}
		if !found || k.Idx < best.Idx {
			best, found = k, true
		}
	}
	return best, found
}

// endParts is what a bind's long messages waiting to send parts again become
// when it ends: they go to another live session of the vendor (not when the
// process is stopping), else to the store, else they are tried again whole —
// one more try, after its gap, or failed when the tries are used up (Saleem,
// 16 Nov 2026: parts sent and refused are an error, "if it has retries then
// retry else fail"; until then they went back as they were). What their parts
// answered is written. The rest (parts still waiting for their first answers)
// stay in the session's book: their sends time out with the window's and a
// late answer still finds them (line.go). It returns the messages whose sends
// in the window are forgotten (forgetHandled).
func (p *Process) endParts(ctx context.Context, v vendorConn, key sessionKey, stopping bool, outc chan<- outcome) map[string]bool {
	book := p.partsBook(key)
	now := time.Now()
	waiting := book.takeWaiting(now)
	handled := map[string]bool{}
	var back []model.Message
	var rows []model.SubmitAnswer
	if len(waiting) > 0 {
		other, ok := sessionKey{}, false
		if !stopping {
			other, ok = p.liveSessionOf(key)
		}
		switch {
		case ok:
			p.partsBook(other).put(waiting)
			for id := range waiting {
				handled[id] = true
			}
			p.bump(other, func(s *vendorState) { s.partsAdopted += int64(len(waiting)) })
			p.log.ForVendor(v.cid).Infof("part_handover", "session %d ended: %d long message(s) with parts to send again handed to session %d", key.Idx, len(waiting), other.Idx)
		default:
			stored := 0
			for id, g := range waiting {
				handled[id] = true
				// Claimable at once: by this vendor's next bind here, or a
				// session on another gateway. A take needs a claim time
				// strictly before its own now, so the time written is just
				// past: on a clock that moves in steps (Windows: half a
				// millisecond or more) a take in the same step as this save
				// would see the two times equal and pass it over.
				if p.partStore != nil && p.saveParts(ctx, v, g.toState(), now.Add(-claimableAtOnce)) == nil {
					stored++
					continue
				}
				rows = append(rows, g.all()...)
				back = append(back, g.msg)
				if g.stored {
					p.dropParts(ctx, v, id)
				}
			}
			if stored > 0 {
				p.log.ForVendor(v.cid).Infof("part_stored", "session %d ended: %d long message(s) with parts to send again kept in %s for the vendor's next session", key.Idx, stored, partResendStoreName)
			}
			if len(back) > 0 {
				p.log.ForVendor(v.cid).Warnf("part_put_back", "session %d ended: %d long message(s) with parts to send again are tried again whole after their gap, or failed when their tries are used up (no other live session%s)",
					key.Idx, len(back), map[bool]string{true: ", the store refused", false: ", no store set"}[p.partStore != nil])
			}
		}
	}
	if len(rows) > 0 {
		outc <- outcome{loose: rows}
	}
	for _, m := range back {
		p.tryAgain(ctx, v, m)
	}
	return handled
}

// drainParts sends, as the session is stopped, every part waiting to go
// again, whatever its wait: their answers are then taken before the unbind.
func (p *Process) drainParts(ctx context.Context, v vendorConn, key sessionKey, cl *session.Client, win *window.Window[model.Message]) {
	if n := p.resendParts(context.WithoutCancel(ctx), v, key, cl, win, time.Now().Add(24*time.Hour), win.Free()); n > 0 {
		p.log.ForVendor(v.cid).Infof("part_resend", "session %d stopping: %d waiting part(s) sent now, before the unbind", key.Idx, n)
	}
}

// adoptParts takes the records of this vendor's waiting messages whose
// owner is gone (their claim time has passed) and puts them in this
// session's book, every waiting part due now.
func (p *Process) adoptParts(ctx context.Context, v vendorConn, key sessionKey, room int) {
	if p.partStore == nil || room <= 0 {
		return
	}
	now := time.Now()
	c, cancel := storeCtx(ctx)
	defer cancel()
	got, err := p.partStore.Claim(c, v.id, p.partOwnerID, now, now.Add(p.claimFor(v)), min(room, partAdoptMost))
	if err != nil {
		p.log.ForVendor(v.cid).Warnf("part_store", "session %d: waiting parts in %s not read: %v", key.Idx, partResendStoreName, err)
		return
	}
	if len(got) == 0 {
		return
	}
	groups := map[string]*partGroup{}
	for _, r := range got {
		var s partState
		if err := json.Unmarshal(r.State, &s); err != nil || s.Msg.ID == "" || len(s.Waiting) == 0 {
			p.log.ForVendor(v.cid).Warnf("part_store", "message %s: its record cannot be read (%v); dropped", r.MsgID, err)
			p.dropParts(ctx, v, r.MsgID)
			continue
		}
		groups[s.Msg.ID] = groupOf(s, now)
	}
	if len(groups) == 0 {
		return
	}
	p.partsBook(key).put(groups)
	p.bump(key, func(s *vendorState) { s.partsAdopted += int64(len(groups)) })
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	p.log.ForVendor(v.cid).Infof("part_adopted", "session %d took %d long message(s) whose parts wait to go again, left by a session or gateway that is gone: %s",
		key.Idx, len(groups), strings.Join(ids, ","))
}

// logResent logs, once a message whose parts were sent again is whole, how
// each part sent again fared: taken, or refused again.
func (p *Process) logResent(v vendorConn, key sessionKey, m model.Message, d *partsDone) {
	failed := 0
	for part, n := range d.resends {
		if n == 0 {
			continue
		}
		if w, refused := d.whys[part]; refused {
			failed++
			p.log.ForVendor(v.cid).Warnf("part_resend_failed", "message %s: part %d of %d refused again after %d send(s) again: %s (%s)",
				m.ID, part, d.lead.pend.WireParts, n, d.group.answers[part].Code, w.action)
		} else {
			p.log.ForVendor(v.cid).Infof("part_resend_taken", "message %s: part %d of %d taken after %d send(s) again", m.ID, part, d.lead.pend.WireParts, n)
		}
	}
	if failed > 0 {
		p.bump(key, func(s *vendorState) { s.partResendFailed += int64(failed) })
	}
}

func ptr[T any](v T) *T { return &v }

package httpvendor

// An HTTP vendor's Status Codes on its send answer (Saleem, 14 Nov 2026:
// "HTTP uses Status Codes"). Until then only an SMPP vendor's submit answer
// read them; an HTTP send was judged by its call's own lists alone
// (httpadapter.classify), and a row for it did nothing.
//
// A failed send's code is looked up on the vendor's rows (scope submit): its
// HTTP status ("429", "503"), or the gateway's word for a call that got no
// answer ("timeout", "connect_failed", "no_session", "vendor_error"). A row
// that matches wins over the call's own reading; no row, the call's reading
// stands, as before. What each action does:
//
//   success            the message counts as sent (our own id stands for the
//                      vendor's, as for an accepted answer that names none)
//   retry              on to the next vendor of its round, or the same vendor
//                      after its gap — the row's retry_on (next | same; none =
//                      next); a rule with no other vendor tries the same one
//   throttle           this vendor is held for its throttle_pause_sec (0 = not
//                      held), or its rate lowered (throttle_mode reduce; 25
//                      Nov 2026), and the message tried again on it after
//                      its gap
//   permanent          fails at once, with the vendor's code; no more tries
//   failover, hlr_retry, pause_vendor
//                      to the re-route inbox, as an SMPP vendor's code does
//                      (pause_vendor pauses the vendor first); a message sent
//                      as several parts cannot move and fails
//   block_destination  the number goes on the account's blocklist; it fails
//
// The shape is the SMPP role's (smppvendor/answers.go decide, codeactions.go),
// so both edges read a row the same way.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/platform/logging"
	"github.com/yakugate/yakugate/internal/vendors/httpadapter"
	"github.com/yakugate/yakugate/internal/vendorstatus"
)

// codeTimeout bounds the store writes a code action makes.
const codeTimeout = 5 * time.Second

// codeKeyOf is the code a failed send is looked up by: the HTTP status
// without its "HTTP_" ("429"), else the gateway's word in lower case.
func codeKeyOf(code string) string {
	if n := strings.TrimPrefix(code, "HTTP_"); n != code {
		return n
	}
	return strings.ToLower(code)
}

// codeRuleOf is the vendor's own row for a failed send, and the send's code
// ("HTTP_429", "TIMEOUT"). ok=false: no row, the call's reading stands.
func (p *Process) codeRuleOf(v vendorAdapter, sendErr error) (vendorstatus.Rule, string, bool) {
	if p.vstatus == nil || sendErr == nil {
		return vendorstatus.Rule{}, "", false
	}
	code, _ := vendorFailure(sendErr)
	if code == "" {
		return vendorstatus.Rule{}, "", false
	}
	r, ok := p.vstatus.SubmitCode(v.id, codeKeyOf(code))
	return r, code, ok
}

// ruledRefusal is a send the vendor's row says fails at once: it reads as a
// permanent refusal (ErrPermanent), carrying the vendor's code.
type ruledRefusal struct {
	code   string // "HTTP_429", "TIMEOUT"
	action string // permanent, block_destination, failover…
	err    error  // the call's own error
}

func (r *ruledRefusal) Error() string {
	return r.err.Error() + " (" + r.action + " by the vendor's status codes)"
}
func (r *ruledRefusal) Unwrap() []error { return []error{httpadapter.ErrPermanent, r.err} }

// isRuledRefusal says the send failed by a row of the vendor's: no tries
// are left to it.
func isRuledRefusal(err error) bool {
	var r *ruledRefusal
	return errors.As(err, &r)
}

// ruledCode is the vendor's code of a ruled refusal ("HTTP_429").
func ruledCode(err error) (string, bool) {
	var r *ruledRefusal
	if errors.As(err, &r) {
		return r.code, true
	}
	return "", false
}

// byCode applies the vendor's row to a failed send that carried msgs.
// done=true: the messages are taken care of (sent on, tried again). Else
// the caller carries on with err: nil = accepted (a success row), a ruled
// refusal = fails at once, or the call's own error unchanged (no row).
func (p *Process) byCode(ctx context.Context, v vendorAdapter, msgs []model.Message, sendErr error, answers func() []model.SubmitAnswer) (err error, done bool) {
	r, code, ok := p.codeRuleOf(v, sendErr)
	if !ok {
		return sendErr, false
	}
	lg := p.log.ForVendor(v.cid)
	fail := func(action string) error {
		return &ruledRefusal{code: code, action: action, err: sendErr}
	}
	switch r.Action {
	case "success":
		lg.Infof("status_code", "%s answered %s: success by its status codes; %d message(s) sent", v.cid, code, len(msgs))
		return nil, false
	case "permanent":
		return fail(r.Action), false
	case "block_destination":
		for _, m := range msgs {
			p.blockByCode(v, m, code)
		}
		return fail(r.Action), false
	case "retry", "throttle":
		failed(msgs, sendErr)
		for _, m := range msgs {
			p.bill.VendorAnswered(ctx, &m, v.id, false)
		}
		p.writeLooseAnswers(ctx, v.cid, answers())
		same := r.Action == "throttle" || r.RetryOn == "same"
		if r.Action == "throttle" {
			p.throttled(v)
		}
		left := msgs
		if !same {
			left = nil
			for _, m := range msgs {
				if !p.nextVendor(v, m, []model.Message{m}, code) {
					left = append(left, m)
				}
			}
		}
		if len(left) > 0 {
			p.tryAgain(ctx, v, left...)
		}
		return nil, true
	case model.ActionFailover, model.ActionHLRRetry, model.ActionPauseVendor:
		if r.Action == model.ActionPauseVendor {
			p.pauseVendorByCode(v, code, msgs[0].ID)
		}
		if len(msgs) > 1 && msgs[0].ConcatTotal > 1 {
			// One message sent as parts in one call: never sent another
			// way, it fails (a fragment may already be on the handset).
			return fail(r.Action), false
		}
		failed(msgs, sendErr)
		var moved []model.SubmitAnswer
		var stay []model.Message
		all := answers()
		for i, m := range msgs {
			if p.handTo(v, m, r.Action, code) {
				p.bill.VendorAnswered(ctx, &m, v.id, false)
				if i < len(all) {
					moved = append(moved, all[i])
				}
				continue
			}
			stay = append(stay, m)
		}
		p.writeLooseAnswers(ctx, v.cid, moved)
		if len(stay) == 0 {
			return nil, true
		}
		// What could not move fails, as the SMPP role's does.
		return fail(r.Action), false
	}
	lg.Warnf("status_code", "%s answered %s: its status codes say %q, which this role does not know; read as the call says", v.cid, code, r.Action)
	return sendErr, false
}

// handTo puts m in the re-route inbox for action (failover, hlr_retry,
// pause_vendor) and takes it off this vendor's queue. A message moves by a
// code once (model.CodeReroute), as on the SMPP edge.
func (p *Process) handTo(v vendorAdapter, m model.Message, action, code string) bool {
	lg := p.log.ForVendor(v.cid)
	if m.CodeReroute != "" && action != model.ActionPauseVendor {
		prev, prevCode, prevVendor := model.ParseRerouteAsk(m.CodeReroute)
		lg.Infof("status_code", "message %s: %s asked %s with %s, but %s already sent it another way (%s, %s); a message moves by a code once — it fails",
			m.ID, v.cid, action, code, prevVendor, prev, prevCode)
		return false
	}
	enq, ok := p.queue.(interface {
		Enqueue(context.Context, model.Message) error
	})
	if !ok {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), handTimeout)
	defer cancel()
	in := m
	in.Vendor = model.RerouteInbox
	in.Status = model.StatusQueued
	in.CodeReroute = model.RerouteAsk(action, code, v.cid)
	if err := enq.Enqueue(ctx, in); err != nil {
		lg.Warnf("status_code", "message %s: could not hand it to the re-route inbox: %v; it fails", m.ID, err)
		return false
	}
	if err := p.ack(ctx, v.cid, m.ID); err != nil {
		lg.Warnf("status_code", "message %s: handed to the re-route inbox but could not be taken off %s's queue: %v — it may be sent twice",
			m.ID, v.cid, err)
	}
	lg.Infof("status_code", "message %s: %s answered %s (%s); handed to the re-route inbox", m.ID, v.cid, code, action)
	return true
}

// holds is each vendor's send hold by a throttle row: no call before then.
var holds sync.Map // cid -> time.Time

// holdVendor holds the vendor's sends for d (the SMPP role pauses the
// session; an HTTP vendor has its worker).
func (p *Process) holdVendor(cid string, d time.Duration) {
	holds.Store(cid, time.Now().Add(d))
}

// heldFor is how long the vendor's sends are still held (0 = not held).
func heldFor(cid string, now time.Time) time.Duration {
	at, ok := holds.Load(cid)
	if !ok {
		return 0
	}
	if d := at.(time.Time).Sub(now); d > 0 {
		return d
	}
	holds.Delete(cid)
	return 0
}

// pauseVendorByCode switches the vendor off, as an operator's pause does, and
// says so to operators (as smppvendor's).
func (p *Process) pauseVendorByCode(v vendorAdapter, code, msgID string) {
	lg := p.log.ForVendor(v.cid)
	if p.traffic == nil {
		lg.Warnf("status_code", "%s answered %s (pause_vendor) but this process cannot change vendors", v.cid, code)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), codeTimeout)
	defer cancel()
	acts := p.traffic.CodeActions()
	n, err := acts.PauseVendor(ctx, v.id)
	if err != nil {
		lg.Warnf("status_code", "%s answered %s (pause_vendor) but it could not be paused: %v", v.cid, code, err)
		return
	}
	if n == 0 {
		return
	}
	det, _ := json.Marshal(map[string]any{"code": code, "msg_id": msgID, "action": "pause_vendor",
		"why": "the vendor answered a send with a code mapped to pause_vendor"})
	if err := acts.AuditVendorPaused(ctx, v.cid, string(det)); err != nil {
		lg.Warnf("status_code", "%s paused by its code %s, but the audit row was not written: %v", v.cid, code, err)
	}
	logging.New("http-vendor").Warn(logging.SystemScope, "vendor_paused_by_code",
		"a vendor was paused by its own status code; switch it back on when it is fixed",
		logging.Fields{"vendor": v.cid, "code": code, "msgId": msgID})
}

// blockByCode adds the number to the sending account's blocklist, with no
// expiry, unless an active block for it is already there (as smppvendor's).
func (p *Process) blockByCode(v vendorAdapter, m model.Message, code string) {
	lg := p.log.ForVendor(v.cid)
	if p.traffic == nil || m.Destination == "" || m.AccountID == 0 {
		lg.Warnf("status_code", "message %s: %s asked to block %s with %s, but it could not be recorded here", m.ID, v.cid, m.Destination, code)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), codeTimeout)
	defer cancel()
	reason := "vendor " + v.cid + " answered " + code + " (block_destination)"
	acts := p.traffic.CodeActions()
	n, err := acts.BlockForAccount(ctx, m.Destination, m.AccountID, reason)
	if err != nil {
		lg.Warnf("status_code", "message %s: could not block %s for account %d: %v", m.ID, m.Destination, m.AccountID, err)
		return
	}
	if n == 0 {
		return
	}
	det, _ := json.Marshal(map[string]any{"msisdn": m.Destination, "code": code, "vendor": v.cid, "msg_id": m.ID})
	if err := acts.AuditBlockAdded(ctx, m.AccountID, m.Destination, string(det)); err != nil {
		lg.Warnf("status_code", "blocked %s for account %d, but the audit row was not written: %v", m.Destination, m.AccountID, err)
	}
	lg.Infof("status_code", "message %s: %s answered %s — %s is now blocked for account %d", m.ID, v.cid, code, m.Destination, m.AccountID)
}

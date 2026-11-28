// Package giveup refuses an outgoing message at the moment a vendor role
// takes it from its queue (issue 22 of the design audit, Saleem and the PO,
// 23–26 Oct 2026): one whose validity ended (VALIDITY_EXPIRED) or whose tries
// ran out (MAX_ATTEMPTS_REACHED) is not sent. It replaces the expiry role and
// the retry role's sweep, which looked for such messages every half second.
//
// A refused message:
//   - keeps its mt_ row from acceptance and is closed by the gateway's own
//     receipt (dlr_, source system) with the code (the three-table design,
//     27 Oct 2026);
//   - is not charged: what was taken for it at acceptance is given back
//     (billing.Moments.GiveBackRefused), and its receipt is free;
//   - tells its client what its account's receipt policy says for the code,
//     else the gateway default's, else EXPIRED / UNDELIV (dlr.GatewayAnswer,
//     issue 23), when the client asked for a receipt;
//   - counts against the vendor it waited for (vendorquality).
//
// A record that cannot be written puts the message back on its queue for a
// little later, so nothing is lost while the record store is away.
//
// How many tries a message has, and how long it waits between them, is its
// routing rule's (Saleem, 16 Nov 2026: "there should not be any max attempts
// for messages with vendor, rule always"; model.Retry): each try that
// failed is a round (SendRound), and the message is written off when its
// rule's retries are used up. The vendors' max_attempts and
// YAKU_MAX_ATTEMPTS no longer cap a message.
package giveup

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/dal"
	dlrsvc "github.com/yakugate/yakugate/internal/dlr"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/receiptpolicy"
	"github.com/yakugate/yakugate/internal/vendorquality"
)

// Recorder writes a message's record and a receipt row beside it.
type Recorder interface {
	Write(ctx context.Context, m model.Message) error
	AppendRawDLR(ctx context.Context, ref model.RecordRef, entry string) error
}

// Deps is what refusing needs; a vendor role has all of it.
type Deps struct {
	Rec      Recorder
	Push     dlrsvc.ClientPusher                        // nil = no receipt is sent
	Bill     *billing.Moments                           // nil = nothing is booked
	Policies *receiptpolicy.Cache                       // nil = the standard words
	Requeue  func(context.Context, model.Message) error // the message's queue (Enqueue)
	Retries  *Retries                                   // each rule's retries; nil = the gateway's default
	Logf     func(string, ...any)
}

// Retries is every routing rule's retries, kept by a vendor role and read
// again with its vendors (the role holds no routing data otherwise). A
// message's are its rule's (Message.RouteID); a rule not known here, or a
// message with none, has the gateway's default (model.DefaultRetry).
type Retries struct {
	mu      sync.RWMutex
	byRoute map[int64]model.Retry
}

// RetrySource reads every rule's retries (dal.VendorSendSettings).
type RetrySource interface {
	RouteRetries(ctx context.Context) ([]dal.RouteRetryRow, error)
}

// Load reads every rule's retries. A read that fails keeps what was read
// last; a rule whose retries do not validate has the default, logged.
func (r *Retries) Load(ctx context.Context, src RetrySource, logf func(string, ...any)) error {
	if r == nil || src == nil {
		return nil
	}
	rows, err := src.RouteRetries(ctx)
	if err != nil {
		return err
	}
	by := make(map[int64]model.Retry, len(rows))
	for _, row := range rows {
		rt, verr := model.RuleRetry(row.Rounds.IntPtr(), row.FirstSec.IntPtr(), row.Backoff.Ptr(), row.MaxWaitSec.IntPtr())
		if verr != nil && logf != nil {
			logf("route %d: %v — its messages have the gateway's default retries", row.RouteID, verr)
		}
		by[row.RouteID] = rt
	}
	r.mu.Lock()
	r.byRoute = by
	r.mu.Unlock()
	return nil
}

// Set gives one rule's retries (tests, and a role told of a rule directly).
func (r *Retries) Set(routeID int64, rt model.Retry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byRoute == nil {
		r.byRoute = map[int64]model.Retry{}
	}
	r.byRoute[routeID] = rt
}

// For is message m's retries: its rule's, else the gateway's default.
func (r *Retries) For(m model.Message) model.Retry {
	if r == nil {
		return model.DefaultRetry
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if rt, ok := r.byRoute[m.RouteID]; ok {
		return rt
	}
	return model.DefaultRetry
}

// writeAgainAfter is how long a message whose refusal could not be written
// waits on its queue before it is taken, and refused, again.
const writeAgainAfter = 30 * time.Second

// Sort splits messages just taken: those to send, those past their validity
// and those whose tries ran out (more rounds failed than its rule allows
// retries: its rule was given fewer while it waited — Again writes off the
// others before they are put back). Past its validity wins over out of tries.
func Sort(ms []model.Message, now time.Time, retries *Retries) (send, expired, exhausted []model.Message) {
	for _, m := range ms {
		m = OldTries(m)
		switch {
		case !m.ValidUntil.IsZero() && m.ValidUntil.Before(now):
			expired = append(expired, m)
		case m.SendRound > retries.For(m).Rounds:
			exhausted = append(exhausted, m)
		default:
			send = append(send, m)
		}
	}
	return send, expired, exhausted
}

// Expired refuses a message whose validity ended before it was sent.
func (d Deps) Expired(ctx context.Context, m model.Message) {
	m.Status = model.StatusExpired
	// A vendor's answer to an earlier try stays the reason when there is one.
	if m.ErrorCode == "" {
		m.ErrorCode = receiptpolicy.CodeValidityExpired
	}
	if m.ErrorText == "" {
		m.ErrorText = ExpiredText(m)
	}
	d.refuse(ctx, m, receiptpolicy.CodeValidityExpired, "expired")
}

// Exhausted refuses a message taken whose tries ran out (Sort): it was put
// back after its last try, counted (Attempts), so its record names that try.
func (d Deps) Exhausted(ctx context.Context, m model.Message) {
	if m.Attempts > 0 {
		m.Attempts--
	}
	d.writtenOff(ctx, m)
}

// writtenOff refuses a message whose try just made (model.TryOf) was its
// last: its rule allows no more retries.
func (d Deps) writtenOff(ctx context.Context, m model.Message) {
	rt := d.Retries.For(m)
	m.Status = model.StatusFailed
	m.ErrorCode = receiptpolicy.CodeMaxAttempts
	m.ErrorText = fmt.Sprintf("written off after %d try(s): its routing rule allows %d retr%s", model.TryOf(m), rt.Rounds, map[bool]string{true: "y", false: "ies"}[rt.Rounds == 1])
	d.refuse(ctx, m, receiptpolicy.CodeMaxAttempts, "failed")
}

func (d Deps) refuse(ctx context.Context, m model.Message, code, verdict string) {
	if d.Bill != nil {
		d.Bill.Unsent(ctx, &m) // its price on the record, from its quote
	}
	ans := dlrsvc.GatewayAnswer(d.policies(m.AccountID), code)
	if err := d.Rec.Write(ctx, m); err != nil && !isDup(err) {
		d.logf("refused %s (%s) could not be written: %v — it waits %v on its queue and is refused again then", m.ID, code, err, writeAgainAfter)
		if d.Requeue != nil {
			m.NextAttemptAt = time.Now().Add(writeAgainAfter)
			if rerr := d.Requeue(ctx, m); rerr != nil {
				d.logf("LOST: refused %s could not be written nor put back on its queue: %v", m.ID, rerr)
			}
		}
		return
	}
	// What the client was told, by a rule, is a receipt row of its own (the
	// status pull answers it first).
	if e := ans.Entry(); e != "" {
		if err := d.Rec.AppendRawDLR(ctx, m.Ref(), e); err != nil {
			d.logf("record what %s was told: %v", m.ID, err)
		}
	}
	if d.Bill != nil {
		d.Bill.GiveBackRefused(ctx, m)
	}
	vendorquality.Note(m.VendorID, m.MCC, m.MNC, verdict)
	d.logf("refused msg=%s: %s (try %d)", m.ID, code, model.TryOf(m))
	if d.Push == nil || !ans.Wanted(m, d.levels(m.AccountID)) {
		return
	}
	if err := d.Push.PushToClient(ctx, m.AccountID, ans.Receipt(m)); err != nil {
		d.logf("receipt for refused %s: %v", m.ID, err)
	}
}

func (d Deps) policies(account int64) *receiptpolicy.Policy {
	if d.Policies == nil {
		return nil
	}
	return d.Policies.For(account)
}

func (d Deps) levels(account int64) string {
	if d.Policies == nil {
		return ""
	}
	return d.Policies.LevelsFor(account)
}

func (d Deps) logf(format string, args ...any) {
	if d.Logf != nil {
		d.Logf(format, args...)
	}
}

func isDup(err error) bool { return err != nil && strings.Contains(err.Error(), "Duplicate entry") }

// ExpiredText says why an expired message failed, for its record.
func ExpiredText(m model.Message) string {
	if m.ValidUntil.IsZero() {
		return "its validity ended before it could be sent"
	}
	return "its validity ended at " + m.ValidUntil.UTC().Format("2006-01-02 15:04:05") + " UTC, before it could be sent"
}

// Again is a try its vendor did not take (a "try again" answer, a call that
// failed, a submit never answered, a bind lost before the answer): a round
// failed. With retries left in its rule it is counted (Attempts, SendRound)
// and put back on its queue for the rule's wait (Saleem, 16 Nov 2026: "rule
// always"); with none it is written off (MAX_ATTEMPTS_REACHED). A take leaves
// no lease (issue 22), so this is the only way such a message is sent again.
func (d Deps) Again(ctx context.Context, m model.Message) {
	ctx = context.WithoutCancel(ctx)
	m = OldTries(m)
	rt := d.Retries.For(m)
	if !rt.TriesLeft(m) {
		d.writtenOff(ctx, m)
		return
	}
	m.Attempts++
	m.SendRound++
	m.NextAttemptAt = time.Now().Add(rt.Wait(m.SendRound))
	d.put(ctx, m)
}

// HasTriesLeft says a message a vendor refused may be sent once more
// (Saleem, 27 Oct 2026: "if it has retries then retry else fails it"): its
// rule allows more retries than the rounds it has already failed. A rule of
// no retries makes a refusal final.
func HasTriesLeft(m model.Message, retries *Retries) bool {
	return retries.For(m).TriesLeft(OldTries(m))
}

// OldTries counts the tries a build before the rule's retries made as rounds
// used (MIG2-F1, 24 Nov 2026). 1.2.1 counted a message's tries on one vendor
// in Attempts only and left SendRound for the moves to another vendor, so a
// message it queued for a retry came to 1.3.0 as "no round failed yet" and
// got its rule's retries again (rule 15, 3 retries: 8 tries). Since 1.3.0 a
// try again on the same vendor counts both (Again, the re-route inbox) and a
// move to another vendor starts Attempts at 0, so Attempts is never above
// SendRound; when it is, the message was put back by an older build, and
// its tries there are rounds failed. Idempotent: once counted, Attempts is
// no longer above SendRound.
func OldTries(m model.Message) model.Message {
	if m.Attempts > m.SendRound {
		m.SendRound += m.Attempts
	}
	return m
}

// Later puts a message back on its queue for `after`, its attempt as it was:
// one taken that could not be sent yet (a long message whose parts are not
// all there).
func (d Deps) Later(ctx context.Context, m model.Message, after time.Duration) {
	m.NextAttemptAt = time.Now().Add(after)
	d.put(context.WithoutCancel(ctx), m)
}

func (d Deps) put(ctx context.Context, m model.Message) {
	m.QueueItem = ""
	if d.Requeue == nil {
		d.logf("LOST: %s could not be put back on its queue: no queue", m.ID)
		return
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := d.Requeue(cctx, m); err != nil {
		d.logf("LOST: %s could not be put back on its queue: %v", m.ID, err)
	}
}

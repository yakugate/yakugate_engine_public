package pullvendor

import (
	"context"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	dlrsvc "github.com/yakugate/yakugate/internal/dlr"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/monitor"
	"github.com/yakugate/yakugate/internal/receiptpolicy"
	"github.com/yakugate/yakugate/internal/recordq"
)

// Filing what a fetch gave: once handed out a message is sent, and it is
// filed exactly as an HTTP vendor's accepted answer is (httpvendor chunk.go
// fileChunk), under our own id (the vendor has none): billed, its receipt
// facts, a sub_ row (an accepted answer) with the ack, the client's notice
// and what the account's receipt policy answers.

// recordRetryFor is how long a record write is tried again after the
// messages were handed out (as http-vendor).
const recordRetryFor = 20 * time.Second

// stamped is a message with what its client is told written onto it, and
// that outcome to send once the record exists (httpvendor tell.go).
type stamped struct {
	msg     model.Message
	outcome *receiptpolicy.Outcome
}

// file files the items a fetch gave. It reports whether the records were
// written; false = the messages were given and have no record.
func (p *Process) file(ctx context.Context, v pullVendor, items []handed) bool {
	if len(items) == 0 {
		return true
	}
	ctx = context.WithoutCancel(ctx)
	now := p.now()
	var filed []stamped
	var recs []dal.TerminalRecord
	var ids []string
	// The facts of messages whose client is owed a submit notice are filed
	// after the notices are queued (LOAD-F5b, 24 Nov 2026, as smpp-vendor
	// and http-vendor): their final can never be queued before the notice.
	type lateFact struct {
		ref, group string
		msg        model.Message
	}
	var late []lateFact
	fileLate := func() {
		for _, f := range late {
			p.note(ctx, v.id, f.ref, f.msg, f.group)
		}
		late = nil
	}
	for _, h := range items {
		ref := h.id()
		group := ""
		if len(h.parts) > 1 {
			group = dlrsvc.GroupParts // one receipt closes every part
		}
		for _, m := range h.parts {
			v.mark(&m)
			if p.bill != nil {
				p.bill.VendorAnswered(ctx, &m, v.id, true)
			}
			m.Status = model.StatusSent
			m.VendorMsgID = ref
			st := p.tellOnSubmit(m)
			filed = append(filed, st)
			ids = append(ids, m.ID)
			recs = append(recs, dal.TerminalRecord{Msg: st.msg, VendorMsgID: ref, AckAt: now,
				Answers: []model.SubmitAnswer{answerOf(v, st.msg, ref, now)}})
			if _, _, owed := p.submitNotice(v, st.msg); owed && p.svc != nil && p.svc.Pusher() != nil {
				late = append(late, lateFact{ref: ref, group: group, msg: st.msg})
				continue
			}
			p.note(ctx, v.id, ref, st.msg, group)
		}
	}
	acked, err := p.recordWrite(ctx, v.cid, ids, recs, now.Add(recordRetryFor))
	if err != nil {
		p.log.ForVendor(v.cid).Errorf("record", "record write of %d message(s) (first %s): %v (handed out, they have NO RECORD)",
			len(ids), ids[0], err)
		fileLate() // no notice goes, but their receipts still find them
		return false
	}
	if !acked { // with the DB worker the ack was made with the records
		p.ack(ctx, v.cid, ids...)
	}
	var pushes []dlrsvc.Push
	for _, f := range filed {
		m := f.msg
		monitor.Verdicts.Sent(v.id, m.AccountID, m.ID) // a receipt is now owed
		if p.svc != nil {
			if st, d, ok := p.submitNotice(v, m); ok {
				pushes = append(pushes, dlrsvc.Push{AccountID: m.AccountID, Receipt: dlrsvc.NoticeReceipt(m, st, d)})
			}
		}
	}
	if p.svc != nil {
		p.svc.PushMany(ctx, pushes)
		fileLate()
		// What those notices book: the gateway's own ACCEPTD under all_levels.
		for _, x := range pushes {
			if x.Receipt.Stat != "" || x.Receipt.Delay != 0 {
				continue
			}
			for i := range filed {
				if filed[i].msg.ID == x.Receipt.MsgID {
					p.svc.BookNotice(ctx, filed[i].msg)
					break
				}
			}
		}
		for _, f := range filed {
			if f.outcome != nil {
				p.svc.Tell(ctx, dlrsvc.TellFor(f.msg), *f.outcome)
			}
		}
	}
	return true
}

// answerOf is the sub_ row of a message handed out: an accepted answer under
// our own id, part 1 of 1 (a long message is one item).
func answerOf(v pullVendor, m model.Message, ref string, at time.Time) model.SubmitAnswer {
	return model.SubmitAnswer{
		MsgID: m.ID, AccountID: m.AccountID, CompanyID: m.CompanyID, Part: 1, Parts: 1, Attempt: model.TryOf(m),
		VendorID: v.id, VendorMsgID: ref, VendorProtocol: string(model.TransportPull), Result: model.AnswerAccepted,
		SentAt: at, AnsweredAt: at, Deployment: deployment.ID(), Session: v.cid,
	}
}

// recordWrite writes the records of the messages handed out, tried again
// until `until`. With the DB worker and the queues in Redis the records are
// queued and the messages acked in ONE Redis transaction (acked = true).
func (p *Process) recordWrite(ctx context.Context, cid string, ids []string, recs []dal.TerminalRecord, until time.Time) (acked bool, err error) {
	if p.rec == nil {
		return false, errNoRecordStore
	}
	wait := 50 * time.Millisecond
	txq, oneStep := p.queue.(recordq.TxAcker)
	oneStep = oneStep && p.recQ != nil
	for {
		if oneStep {
			err = p.recQ.RecordAndAck(ctx, txq, cid, ids, recs, false)
		} else {
			err = p.rec.WriteBatch(ctx, recs)
		}
		if err == nil || isDup(err) {
			return oneStep, nil
		}
		if ctx.Err() != nil || !time.Now().Before(until) {
			return false, err
		}
		select {
		case <-ctx.Done():
			return false, err
		case <-time.After(wait):
		}
		if wait < 2*time.Second {
			wait *= 2
		}
	}
}

type recordErr string

func (e recordErr) Error() string { return string(e) }

const errNoRecordStore = recordErr("no record store")

func isDup(err error) bool { return err != nil && strings.Contains(err.Error(), "Duplicate entry") }

// noteSent files what a receipt for this message will need, so the receipt
// that comes in at the vendor's DLR door is matched in Redis under our id
// (httpvendor record.go noteSent). Nothing for a vendor that sends no
// receipts.
func (p *Process) noteSent(ctx context.Context, vendorID int64, vendorMsgID string, m model.Message, group string) {
	if p.svc == nil || !p.svc.HasFacts() || vendorMsgID == "" || m.VendorSendsNoReceipts {
		return
	}
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	p.svc.NoteSent(fctx, vendorID, vendorMsgID, dlrsvc.Facts{
		MsgID: m.ID, AccountID: m.AccountID,
		NoReceipt: m.NoReceipt, FailureOnly: m.FailureReceiptOnly, WantIntermediate: m.WantsIntermediateReceipt(),
		BindSlot: m.BindSlot, Privacy: dal.PrivacyOf(m),
		MCC: m.MCC, MNC: m.MNC, Src: m.Sender, Dst: m.Destination,
		Owner: m.QueueOwner, Table: dal.MTLogTableFor(m),
		Wait:  m.ReceiptWait(),
		Group: group,
		Bill:  dlrsvc.BillOf(m),
		Told:  string(m.ToldStatus),
	})
}

// mark stamps a message with the vendor that took it and its receipt
// settings (D-136).
func (v pullVendor) mark(m *model.Message) {
	m.VendorID = v.id
	m.ReceiptWaitHours, m.VendorSendsNoReceipts = v.receiptWaitHours, v.sendsNoReceipts
}

// submitNotice is the notice a client gets when the vendor takes its
// message (dlr.SubmitNotice, the rule every vendor role applies).
func (p *Process) submitNotice(v pullVendor, m model.Message) (dlrsvc.Stat, time.Duration, bool) {
	if dlrsvc.CampaignSilent(m) {
		return "", 0, false
	}
	return dlrsvc.SubmitNotice(p.policies.LevelsFor(m.AccountID), p.policies.For(m.AccountID),
		m.WantsIntermediateReceipt(), v.ownIntermediate)
}

// tellOnSubmit applies the account's rule that closes a message its vendor
// has just taken (on_accepted), stamped before the record is written, and
// keeps "told once" for a final answer (httpvendor tell.go).
func (p *Process) tellOnSubmit(m model.Message) stamped {
	a, rule := p.policies.For(m.AccountID).Submitted()
	if a == nil {
		return stamped{msg: m}
	}
	o := receiptpolicy.Decide(a, rule, nil)
	if o.Status == "" {
		return stamped{msg: m}
	}
	if o.Final() {
		m.ToldStatus, m.ToldErr, m.ToldBy = o.Status, o.Err, o.Rule
		if p.svc != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			p.svc.MarkTold(ctx, m, o)
			cancel()
		}
	}
	return stamped{msg: m, outcome: &o}
}

package bulkrun

import (
	"context"
	"strings"

	"github.com/oklog/ulid/v2"

	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/pipeline"
)

// sendTests sends the test sends waiting (bulk_tests, state queued): each
// through the submit checks (a dry run; rate limit and the duplicate check
// are not judged) and the enqueue stage, charged like a live message (no
// approval, nothing held) and counted by the abuse monitor like live traffic
// (bulk_id 0; its campaign id "bulk:<id>" names the campaign, and bulk_tests
// keeps its message id). One gateway at a time
// (the lock bulk_tests); a test whose account is not served here is left for
// a gateway that serves it.
//
// The text is the campaign's own; a campaign whose text takes its values
// from the files is tested with its first prepared row's text.
func (p *Process) sendTests(ctx context.Context) {
	if p.locks != nil {
		l, ans, err := p.locks.TryLock(ctx, "bulk_tests")
		if err != nil || ans != dal.LockTaken {
			return // held by another gateway, or it could not be asked: next step
		}
		defer l.Release()
	}
	p.settleTests(ctx)
	ts, err := p.camps.QueuedTests(ctx, 20)
	if err != nil {
		return
	}
	for _, t := range ts {
		c, err := p.camps.Campaign(ctx, t.CampaignID)
		if err != nil {
			p.camps.FinishTest(ctx, t.ID, "failed", "", "no such campaign")
			continue
		}
		a, ok := p.account(c.AccountID)
		if !ok || !bulk.MayPrepare(p.here, a.Deployments) {
			continue
		}
		if a.Off(p.now()) {
			p.finishTest(ctx, c, t, "failed", "", "ACCOUNT_OFF: the account or its company is suspended, or it has expired")
			continue
		}
		// Taken first (queued -> sending, with the message id it will be
		// sent under): sent and charged once, whoever else looks at it.
		id := ulid.Make().String()
		if ok, err := p.camps.ClaimTest(ctx, t.ID, id); err != nil || !ok {
			continue
		}
		why := p.sendTest(ctx, c, t, id)
		state := "sent"
		if why != "" {
			state, id = "failed", ""
		}
		p.finishTest(ctx, c, t, state, id, why)
	}
}

func (p *Process) finishTest(ctx context.Context, c dal.BulkCampaign, t dal.BulkTest, state, id, why string) {
	if ok, err := p.camps.FinishTest(ctx, t.ID, state, id, why); err != nil || !ok {
		return
	}
	p.figs.tests.Add(1)
	if state == "failed" {
		p.figs.testsFailed.Add(1)
	}
	p.event(ctx, c.ID, bulk.EvTestSent, 0, 0, map[string]any{"test_id": t.ID, "state": state, "message_id": id,
		"error": why})
}

// settleTests settles test sends left sending by a bulk-run that stopped
// between taking and finishing them, as campaign rows are (settleSending):
// its message's record there (or still in the record queue) = sent; none
// once YAKU_BULK_LOST_SEC has passed and the record queue is past it =
// failed, "lost" (it was never queued: nothing was charged for it).
func (p *Process) settleTests(ctx context.Context) {
	ts, err := p.camps.SendingTests(ctx, p.now().Add(-p.lostAfter), 50)
	if err != nil {
		return
	}
	for _, t := range ts {
		c, err := p.camps.Campaign(ctx, t.CampaignID)
		if err != nil {
			p.camps.FinishTest(ctx, t.ID, "failed", "", "no such campaign")
			continue
		}
		there, known := p.reachedID(ctx, c.CompanyID, t.MessageID, t.TakenAt)
		switch {
		case there:
			p.finishTest(ctx, c, t, "sent", t.MessageID, "")
		case known:
			p.finishTest(ctx, c, t, "failed", "", "lost: never queued (a bulk-run stopped while sending it)")
		}
	}
}

// sendTest sends one test under message id: why it was not sent ("" = sent).
func (p *Process) sendTest(ctx context.Context, c dal.BulkCampaign, t dal.BulkTest, id string) string {
	a, _ := p.account(c.AccountID)
	number, ok := pipeline.CleanMSISDN(t.MSISDN)
	if !ok {
		return "INVALID_MSISDN"
	}
	text, why := p.testText(ctx, c)
	if why != "" {
		return why
	}
	m := &model.Message{ID: id, AccountID: a.ID, CompanyID: a.CompanyID, Username: a.Username,
		Sender: c.Sender, Destination: number, Body: text, Ingress: model.TransportHTTP, Direction: model.DirectionMT,
		Priority: sendPriority}
	env := &pipeline.Envelope{Msg: m, Account: a}
	tr := pipeline.NewDryRun(p.deps, pipeline.DryRunOptions{SkipIPAllow: true, LiveHLR: a.DefaultHLRSellCard > 0}).Trace(ctx, env)
	if tr.Reject != nil {
		return tr.Reject.Reason
	}
	m.ID = id // the dry run may not keep it
	if rej := p.eo.Enqueue(ctx, env, pipeline.BulkSend{BulkID: c.ID, Test: true}); rej != nil {
		return rej.Reason
	}
	return ""
}

// testText is the text a test sends.
func (p *Process) testText(ctx context.Context, c dal.BulkCampaign) (string, string) {
	layout, _ := bulk.ParseLayout(c.Layout)
	if (layout.Message == nil || *layout.Message == "") && !strings.Contains(c.Body, "{{") && strings.TrimSpace(c.Body) != "" {
		return c.Body, ""
	}
	rows, err := p.store.Rows(ctx, c.ID, "", 0, 1)
	if err != nil || len(rows) == 0 {
		return "", "the text takes its values from the campaign's rows: prepare it first"
	}
	text, err := p.open(ctx, rows[0].Text)
	if err != nil {
		return "", "the text cannot be opened: " + err.Error()
	}
	return text, ""
}

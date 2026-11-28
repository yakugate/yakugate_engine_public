package pipeline

import (
	"context"
	"errors"
	"log"
	"strconv"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/refdata"
)

// The enqueue stage alone, for a bulk campaign's messages (Saleem, 19 Nov
// 2026; build-spec.md section 6). The bulk-run role has a prepared row: its
// number, its final text, its route and the price its prepare staged. It is
// not run through the submit stages again ("the message is sent as
// approved": HLR, route and price are not checked again); it goes through
// the tail of the enqueue stage, the one copy of that logic: masking,
// receipts wanted, the record's stamps, sealing the text, the queue write
// with the mt_ record (through the record queue when the DB worker writes the
// records), and the money.
//
// The money of a campaign's row was held when the campaign was approved
// (POST /admin/bulk/hold): its events are booked for the usage books and no
// balance moves (BulkSend.Held). A test send is charged like a live message
// (Held false): the usual hold at acceptance, bundles first.
//
// Either way the message carries its campaign (Message.BulkID) and counts
// against no quota, no live campaign window, no abuse counter and no
// destination cap.

// BulkSend is what a campaign's message brings to the enqueue stage.
type BulkSend struct {
	// BulkID is the campaign (bulk_campaigns.id).
	BulkID int64
	// Held: the price was held at approval. Quote is then the staged quote
	// (billing.Quote JSON, from bulk_rows.quote) and Bundles the units of
	// the hold this message uses (none = it is paid with money).
	Held    bool
	Quote   string
	Bundles []billing.BundleUse
	// Test: a test send of the campaign (19 Nov 2026, review): charged like
	// live (Held false) and counted by the abuse monitor like live — its
	// message does NOT carry the campaign (bulk_id 0, so the abuse records
	// source and counters see it); it names the campaign in its campaign id
	// ("bulk:<id>", TestCampaignID) for display, and bulk_tests keeps its
	// message id.
	Test bool
	// NoRecord, when set, is told true when the message went on its queue
	// but its record (mt_) could not be written (NEWB-F5, 23 Nov 2026): the
	// bulk-run then queues nothing more of the batch, so a stop can leave at
	// most one row of a batch queued without a record (settleSending).
	NoRecord *bool
}

// TestCampaignID is what a campaign's test send carries as its campaign
// id (Message.CampaignID): "bulk:<id>".
func TestCampaignID(bulkID int64) string { return "bulk:" + strconv.FormatInt(bulkID, 10) }

func (b *BulkSend) held() bool { return b != nil && b.Held }

// EventQueuer is an optional Reserver capability (both billing reservers):
// QueueEvents puts money events on the billing queue and moves no balance.
type EventQueuer interface {
	QueueEvents(ctx context.Context, companyID int64, evs []billing.Event) error
}

var (
	_ EventQueuer = (*billing.RedisReserver)(nil)
	_ EventQueuer = (*billing.SQLReserver)(nil)
)

// EnqueueOnly is the enqueue stage alone (NewEnqueueOnly).
type EnqueueOnly struct{ s enqueueStage }

// NewEnqueueOnly builds the enqueue stage from the submit pipeline's
// dependencies. Its quota, campaign window, abuse and destination-cap
// counters are left out: a campaign's message counts against none of them.
func NewEnqueueOnly(d SubmitDeps) *EnqueueOnly {
	return &EnqueueOnly{s: enqueueStage{q: d.Queue, crypto: d.Crypto, reserve: d.Reserve,
		reservePrice: d.ReservePricePerSegment, pricer: d.Pricer, dedup: d.Dedupe, accepted: d.Accepted,
		abuse: d.AbuseCounts}} // the abuse counters: a test send's only
}

// Enqueue queues one campaign message. e.Msg is complete as the route stage
// leaves a message (id, account, sender, destination, text in plain, parts,
// encoding, route, vendor, network); the caller sets its ValidUntil and
// Priority. A refusal says why it was not queued; nothing was taken then.
func (q *EnqueueOnly) Enqueue(ctx context.Context, e *Envelope, b BulkSend) *Reject {
	s := q.s
	s.bulk = &b
	if e.Account == nil || e.Msg == nil {
		return reject(500, "INTERNAL_ERROR: a campaign message with no account")
	}
	return s.Run(ctx, e)
}

// heldEvents makes a held campaign message's acceptance events and moves
// no money: the price was taken from the balance (or the bundle, or the
// credit) when the campaign was approved. The quote says so: charged at
// acceptance (Point), Held for a prepaid company, Booked; the units of the
// bundle the hold took ride it. The events are queued only once the message
// is on its queue (queueHeld, 19 Nov 2026, E-finish): a bulk-run that stops
// between the two leaves a message that was never queued with no usage
// booked for it (the row is then settled as lost and its money given back),
// and one that was queued with its usage maybe missing — never the company
// invoiced for a message that never went.
func (s enqueueStage) heldEvents(e *Envelope, quote *billing.Quote, quoted bool) ([]billing.Event, *Reject) {
	evs := s.heldEventsOf(e, quote, quoted)
	if len(evs) == 0 {
		return nil, nil
	}
	if _, ok := s.reserve.(EventQueuer); !ok {
		return nil, reject(503, "INTERNAL_ERROR: usage could not be booked")
	}
	return evs, nil
}

// heldEventsOf is heldEvents' events (none = nothing to book). Each is
// marked Once (RETEST-F1, 24 Nov 2026): the bulk-run that settles a row a
// stop left sending queues the same message's usage again (HeldUsage), and
// the DB worker books whichever comes first, once.
func (s enqueueStage) heldEventsOf(e *Envelope, quote *billing.Quote, quoted bool) []billing.Event {
	if !quoted || e.Account.CompanyID == 0 {
		return nil // no price: nothing to book (D-130)
	}
	if quote.Cur == "" {
		quote.Cur = e.Account.CompanyCurrency
	}
	quote.Point = billing.PointAcceptance
	quote.Held = e.Account.Prepaid() && quote.MT != nil
	if units := billing.UnitsOf(s.bulk.Bundles); units > 0 {
		quote.Bundles = s.bulk.Bundles
		e.Msg.Bundle = billing.MarkOf(s.bulk.Bundles, model.BundleAtAcceptance)
	}
	evs := billing.AcceptEvents(billing.Accepted{MsgID: e.Msg.ID, Company: e.Account.CompanyID, Account: e.Account.ID,
		Vendor: e.Msg.VendorID, Sender: e.Msg.Sender, MsgType: model.MsgTypeOf(e.Msg.MsgType), Model: billingModelOf(e),
		Parts: e.Msg.Segments, Quote: *quote, Bundles: quote.Bundles})
	quote.Booked = true
	for i := range evs {
		evs[i].Once = true
	}
	return evs
}

// HeldUsage is the usage events a held campaign message's acceptance books
// (heldEventsOf, the one copy): m is the row's message as prepared (its id
// set), b its campaign, staged quote and bundle units, as the bulk-run sent
// it. For the bulk-run that settles a row a stop left sending as sent
// (RETEST-F1, 24 Nov 2026): its usage may never have been queued, so it is
// queued again — marked Once, so the DB worker books it only if the first
// copy was not booked. None for a test send (it is charged like live).
func HeldUsage(a *refdata.Account, m model.Message, b BulkSend) []billing.Event {
	if a == nil || !b.held() {
		return nil
	}
	b.Test, b.NoRecord = false, nil
	quote, quoted := billing.ParseQuote(b.Quote)
	s := enqueueStage{bulk: &b}
	return s.heldEventsOf(&Envelope{Msg: &m, Account: a}, &quote, quoted)
}

// QueueUsage queues events of a campaign message for the usage books (no
// balance moves), as queueHeld does: false when this process has no
// billing queue.
func (q *EnqueueOnly) QueueUsage(ctx context.Context, company int64, evs []billing.Event) error {
	if len(evs) == 0 {
		return nil
	}
	eq, ok := q.s.reserve.(EventQueuer)
	if !ok {
		return errNoUsageQueue
	}
	return eq.QueueEvents(ctx, company, evs)
}

// errNoUsageQueue: this process cannot queue usage events.
var errNoUsageQueue = errors.New("no billing queue in this process")

// queueHeld queues the events of a held campaign message that is on its
// queue now. A failure is logged: the message went, its money was held.
func (s enqueueStage) queueHeld(ctx context.Context, e *Envelope, evs []billing.Event) {
	if len(evs) == 0 {
		return
	}
	eq, ok := s.reserve.(EventQueuer)
	var err error
	for try := 0; ok && try < 3; try++ {
		if err = eq.QueueEvents(ctx, e.Account.CompanyID, evs); err == nil {
			return
		}
	}
	usageRefused.say(e.Account.ID, err)
	log.Printf("[pipeline] campaign %d: the usage of %s (queued) not booked: %v — needs manual reconciliation",
		s.bulk.BulkID, e.Msg.ID, err)
}

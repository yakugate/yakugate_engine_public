package bulkrun

import (
	"context"
	"encoding/json"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/pipeline"
	"github.com/yakugate/yakugate/internal/refdata"
)

// rebookUsage queues again the usage of rows a stop left sending whose
// messages were queued (their record is there), before settleSending marks
// them sent (RETEST-F1, 24 Nov 2026). A row's usage is queued only after its
// queue write and its record (pipeline queueHeld), so a bulk-run killed in
// between left a message that was sent, recorded and paid from the hold,
// but never booked in usage_buckets — about one row a kill. The events are
// the ones the send makes (pipeline.HeldUsage), marked once: the DB worker
// books them only when the send's own copy was not booked (usage_once), so
// each message is booked exactly once. Queued BEFORE the rows are marked
// sent: a stop after this queues them again at the next look, and they are
// still booked once. false = they could not be queued now (the rows wait).
func (p *Process) rebookUsage(ctx context.Context, c dal.BulkCampaign, a *refdata.Account, bySeq map[int64]dal.BulkRow, marks []dal.BulkRowMark) bool {
	if p.eo == nil || a == nil {
		return true // this process books no usage (nothing was ever queued here)
	}
	var evs []billing.Event
	for _, mk := range marks {
		r, ok := bySeq[mk.Seq]
		if !ok || r.MessageID == "" {
			continue
		}
		m := rowMessage(r)
		m.ID = r.MessageID
		var uses []billing.BundleUse
		if r.Reason == bulk.PaidUnits && c.BundleID > 0 {
			uses = []billing.BundleUse{{ID: c.BundleID, Units: int64(max(r.Parts, 1))}}
		}
		evs = append(evs, pipeline.HeldUsage(a, m, pipeline.BulkSend{BulkID: c.ID, Held: true, Quote: r.Quote, Bundles: uses})...)
	}
	if len(evs) == 0 {
		return true
	}
	if err := p.eo.QueueUsage(ctx, a.CompanyID, evs); err != nil {
		p.fault("campaign %d: usage of %d row(s) settled after a stop not queued (tried again): %v", c.ID, len(marks), err)
		return false
	}
	return true
}

// rowMessage is a row's prepared message as the send's money reads it
// (messageOf, its text left as stored: the usage needs none of it).
func rowMessage(r dal.BulkRow) model.Message {
	var m model.Message
	if r.Msg != "" && json.Unmarshal([]byte(r.Msg), &m) == nil {
		m.Body, m.OrigBody = "", ""
	} else {
		m = model.Message{Destination: r.MSISDN, MCC: r.MCC, MNC: r.MNC, VendorID: r.VendorID, Encoding: r.Encoding, Segments: r.Parts}
	}
	m.Status, m.Quote, m.Bundle, m.Priced = "", "", nil, nil
	return m
}

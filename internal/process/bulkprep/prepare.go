package bulkprep

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/crypto"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/pipeline"
	"github.com/yakugate/yakugate/internal/refdata"
)

// Checkpoint is the prep job's checkpoint for the last uploaded row done:
// its file and line, as one number (file × 10^12 + line; a file holds at
// most a million lines).
func Checkpoint(file, line int64) int64 { return file*1_000_000_000_000 + line }

// FromCheckpoint is the file and line a checkpoint names.
func FromCheckpoint(cp int64) (file, line int64) {
	return cp / 1_000_000_000_000, cp % 1_000_000_000_000
}

// run is one campaign being prepared.
type run struct {
	p      *Process
	c      dal.BulkCampaign
	a      *refdata.Account
	layout bulk.Layout
	sealed bool
	dry    *pipeline.Pipeline
	pricer pipeline.RaterPricer

	seq                  int64
	done, total          int64
	startDone            int64
	started              time.Time
	lookups, lookupMicro int64
	// mark is the charge mark (bulk.ChargeMark): a paid lookup of a row at
	// or before it is never charged again.
	mark int64
	// look is this campaign on the role's status (rows done, of about how
	// many); nil in a test that builds a run by hand.
	look *prepLook

	// opts is the dry run's options (each batch builds its own dry run,
	// flow.go); prefetch: the account's numbers are looked up in our HLR
	// data, so a batch reads its numbers in one go first.
	opts     pipeline.DryRunOptions
	prefetch bool
	// inflight counts, by duplicate key, the rows read and not yet written
	// (flow.go): a row whose key is there waits for the writer to say
	// whether the row before it was kept.
	mu       sync.Mutex
	inflight map[dal.BulkKey]int
}

// show puts how far the prepare is on the role's status.
func (r *run) show() {
	if r.look != nil {
		r.look.done.Store(r.done)
		r.look.total.Store(r.total)
	}
}

// paidLookup is a row's paid lookup, not charged yet: its events, its fee
// (millionths) and its row for the lookup log.
type paidLookup struct {
	evs []billing.Event
	fee int64
	log dal.LookupRow
}

// errPaused: a paid lookup could not be charged (the batch stops there).
var errPaused = errors.New("paused for money")

// prepare prepares one claimed campaign, batch by batch, from its job's
// checkpoint, until every uploaded row is done (state prepared), the money
// for a paid lookup is not there (prep_paused), the campaign moved on (it
// was cancelled or edited), the job was lost, or the role stops.
func (p *Process) prepare(c dal.BulkCampaign, held dal.HeldLock, job dal.BulkJob, look *prepLook) {
	defer p.done(c.ID, held)
	ctx := p.ctx
	a, ok := p.account(c)
	if !ok {
		p.store.Release(context.WithoutCancel(ctx), c.ID, bulk.JobPrep, p.owner)
		return
	}
	layout, err := bulk.ParseLayout(c.Layout)
	if err != nil {
		p.fail(ctx, c.ID, []string{bulk.Preparing}, "the campaign's layout cannot be read: "+err.Error())
		return
	}
	if len(layout.Columns) == 0 {
		_, layout.Columns = layout.ContactCells("", "", "", "", nil)
	}
	r := &run{p: p, c: c, a: a, look: look, layout: layout, sealed: a.BodyPrivacy == "all_encrypted", started: p.now(),
		pricer: pipeline.RaterPricer{R: p.money.Rater, FX: p.money.FX}}
	if r.sealed && p.cry == nil {
		// Fail closed: a sealed company's text is never kept plain.
		p.fail(ctx, c.ID, []string{bulk.Preparing}, "the company's text is sealed and this gateway has no encryption")
		return
	}
	if !r.pricer.Ready() {
		// No prices read yet: try again later.
		p.store.Release(context.WithoutCancel(ctx), c.ID, bulk.JobPrep, p.owner)
		return
	}
	r.opts = pipeline.DryRunOptions{Campaign: true, LiveHLR: a.DefaultHLRSellCard > 0}
	r.dry = pipeline.NewDryRun(p.deps, r.opts)
	r.prefetch = looksUpData(a)
	r.inflight = map[dal.BulkKey]int{}
	p.camps.SetOwner(ctx, c.ID, p.here)
	uploads, err := p.store.UploadCount(ctx, c.ID)
	if err != nil {
		p.fault("campaign %d: %v", c.ID, err)
		return
	}
	readyRows, _, _, err := p.store.RowTotals(ctx, c.ID, bulk.RowReady)
	if err != nil {
		p.fault("campaign %d: %v", c.ID, err)
		return
	}
	files, err := p.store.UploadFiles(ctx, c.ID)
	if err != nil {
		p.fault("campaign %d: %v", c.ID, err)
		return
	}
	// Rows made uploaded rows again by a prepare from the rows (reprepare):
	// never a fresh round, and its groups are never expanded again (the
	// contacts are among those rows).
	fromRows := false
	for f := range files {
		if f >= ReprepareFile {
			fromRows = true
		}
	}
	if lastSeq, err := p.store.LastSeq(ctx, c.ID); err == nil && job.Checkpoint != 0 && !fromRows {
		inConversion := func() bool { f, l := FromCheckpoint(job.Checkpoint); return f >= ReprepareFile && l == 0 }()
		// A new round of prepare whose job still has the last round's
		// checkpoint (a prepare that ended before 19 Nov 2026 kept its job;
		// the rows cleared after an edit): from the start, its charge mark
		// with it. Nothing prepared yet and no rows; or no uploaded rows and
		// prepared rows to prepare again.
		if (c.PrepDone == 0 && lastSeq == 0) || (uploads == 0 && readyRows > 0 && !inConversion) {
			if ok, err := p.store.Renew(ctx, c.ID, bulk.JobPrep, p.owner, p.now().Add(p.claimFor), 0); err != nil || !ok {
				p.fault("campaign %d: the last round's checkpoint not cleared (%v)", c.ID, err)
				return
			}
			if err := bulk.SetChargeMark(ctx, p.store, c.ID, 0); err != nil {
				p.fault("campaign %d: the last round's charge mark not cleared: %v", c.ID, err)
				return
			}
			p.log.Printf("campaign %d: a new round of prepare: the last round's checkpoint %d cleared", c.ID, job.Checkpoint)
			job.Checkpoint = 0
		}
	}
	if r.mark, err = bulk.ChargeMark(ctx, p.store, c.ID); err != nil {
		p.fault("campaign %d: the charge mark not read: %v", c.ID, err)
		return
	}
	file, line := FromCheckpoint(job.Checkpoint)
	switch {
	case job.Checkpoint == 0 && uploads == 0 && readyRows > 0, file >= ReprepareFile && line == 0:
		// Prepared again from its prepared rows (the text changed after
		// the uploaded rows were deleted): the rows become uploaded rows
		// of a file of their own, prepared as any.
		if file, err = r.reprepare(ctx, job.Checkpoint); err != nil {
			p.fault("campaign %d: rows not made ready to prepare again: %v", c.ID, err)
			p.store.Release(context.WithoutCancel(ctx), c.ID, bulk.JobPrep, p.owner)
			return
		}
		line = 0
		job.Checkpoint = Checkpoint(file, 0)
	}
	if files, err := p.store.UploadFiles(ctx, c.ID); err == nil {
		for f, last := range files {
			if f > 0 && f < ReprepareFile && last > int64(p.maxRows) {
				p.fail(ctx, c.ID, []string{bulk.Preparing}, fmt.Sprintf("file %d holds more than %d rows", f, p.maxRows))
				return
			}
		}
	}
	if job.Checkpoint == 0 && !fromRows {
		p.event(ctx, c.ID, bulk.EvPrepareStarted, 0, 0, map[string]any{"deployment": p.here})
		if err := r.expandGroups(ctx); err != nil {
			p.fault("campaign %d: groups not read: %v", c.ID, err)
			p.fail(ctx, c.ID, []string{bulk.Preparing}, "the contact groups cannot be read: "+err.Error())
			return
		}
	}
	if r.seq, err = p.store.LastSeq(ctx, c.ID); err != nil {
		p.fault("campaign %d: %v", c.ID, err)
		return
	}
	left, _ := p.store.UploadCount(ctx, c.ID)
	kept, _, _, _ := p.store.RowTotals(ctx, c.ID, bulk.RowReady)
	drops, _ := p.store.DropCounts(ctx, c.ID)
	for _, n := range drops {
		r.done += n
	}
	r.done += kept
	// The rows done before this run are still uploaded (deleted at the end):
	// what is left is the uploads after the checkpoint, roughly.
	r.total = max(left, r.done)
	r.startDone = r.done
	r.show()
	if r.loop(ctx, file, line) {
		r.finish(ctx)
	}
}

// write writes one batch, in its place (flow.go), with its checkpoint in
// one transaction: the rows the workers judged, the drops, and the rows
// whose key a row before them had (pending): a duplicate when that row was
// kept, else judged here. It answers the last row done (-1 = the job was
// lost) and whether it stopped for money.
//
// Paid lookups are charged row by row, in the rows' order, under the charge
// mark (bulk.ChargeMark): before the batch's first charge the mark is raised
// to the batch's last row; a row at or before the mark as it stood is not
// charged again (a bulk-prep that stopped after charging it and before its
// batch was written charged it). When the batch stops short (money, a
// fault) the mark comes back to the last row charged. The lookups charged
// are logged (hlr_, summary_lookup, under the campaign) and counted on the
// campaign before the batch is written.
func (r *run) write(ctx context.Context, w *work) (file, line int64, paused bool, err error) {
	p := r.p
	var rows []dal.BulkRow
	var from, drops []dal.BulkDrop
	var logs []dal.LookupRow
	file, line = -1, -1
	var lookups, lookupMicro int64
	last := w.items[len(w.items)-1].u
	batchMark := Checkpoint(last.FileID, last.LineNo)
	marked, lastCharged := false, r.mark
	var perr error
	// The pending rows: was their key kept by a batch written before (one
	// query), or by a row before them in this one (kept)?
	var ask []dal.BulkKey
	for _, it := range w.items {
		if it.pending {
			ask = append(ask, it.key)
		}
	}
	var before map[dal.BulkKey]bool
	if len(ask) > 0 {
		if before, err = p.store.SeenMany(ctx, r.c.ID, ask); err != nil {
			return 0, 0, false, fmt.Errorf("duplicates not read: %w", err)
		}
	}
	kept := map[dal.BulkKey]bool{}
	for i := range w.items {
		it := &w.items[i]
		if it.err != nil {
			perr = it.err
			break
		}
		row, drop, lk := it.row, it.drop, it.lk
		switch {
		case it.drop != nil:
		case it.pending && (kept[it.key] || before[it.key]):
			d := it.src
			d.Reason = bulk.DropDuplicate
			drop = &d
		case it.pending:
			// The row before it with this text was dropped: this one is
			// judged as any (rare: the writer's own dry run).
			var e error
			if row, drop, lk, e = r.judge(ctx, r.dry, it); e != nil {
				perr = e
			}
		case row == nil:
			perr = fmt.Errorf("line %d of file %d was not judged", it.u.LineNo, it.u.FileID)
		}
		if perr != nil {
			break
		}
		if cp := Checkpoint(it.u.FileID, it.u.LineNo); lk != nil && cp > r.mark {
			if !marked {
				if e := bulk.SetChargeMark(ctx, p.store, r.c.ID, batchMark); e != nil {
					perr = fmt.Errorf("the charge mark: %w", e)
					break
				}
				marked = true
			}
			charged, e := r.charge(ctx, lk)
			if errors.Is(e, errPaused) {
				paused = true
				break
			}
			if e != nil {
				perr = e
				break
			}
			lastCharged = cp
			if charged {
				lookups++
				lookupMicro += lk.fee
				logs = append(logs, lk.log)
			}
		}
		if drop != nil {
			drops = append(drops, *drop)
		} else {
			kept[it.key] = true
			r.seq++
			row.Seq = r.seq
			rows = append(rows, *row)
			from = append(from, it.src)
		}
		file, line = it.u.FileID, it.u.LineNo
	}
	if marked {
		r.mark = batchMark
		if paused || perr != nil {
			// Stopped short: the rows after the last one charged are
			// charged when they are prepared.
			if e := bulk.SetChargeMark(context.WithoutCancel(ctx), p.store, r.c.ID, lastCharged); e != nil {
				p.fault("campaign %d: the charge mark not brought back (%v): rows after %d will not be charged",
					r.c.ID, e, lastCharged)
			} else {
				r.mark = lastCharged
			}
		}
	}
	if lookups > 0 {
		// Counted now, with the charges: a stop before the batch is written
		// leaves them charged, logged and counted once.
		r.lookups += lookups
		r.lookupMicro += lookupMicro
		p.figs.lookups.Add(lookups)
		r.logLookups(ctx, logs)
		if err := p.camps.AddMoney(ctx, r.c.ID, dal.BulkMoney{HLRLookups: lookups, HLRChargedMicro: lookupMicro}); err != nil {
			p.fault("campaign %d: paid lookups not counted on its row: %v", r.c.ID, err)
		}
		p.event(ctx, r.c.ID, bulk.EvHLRCharged, lookupMicro, 0, map[string]any{"lookups": lookups})
	}
	if perr != nil {
		return 0, 0, false, perr
	}
	if file < 0 {
		// The batch's first row could not be charged: nothing done, the
		// checkpoint stands.
		f, l := FromCheckpoint(r.lastCheckpoint(ctx))
		return f, l, paused, nil
	}
	if p.crash != nil && p.crash("charged") {
		return -1, -1, false, nil // a test: the process "dies" before its batch is written
	}
	dups, ok, err := p.store.PutBatch(ctx, dal.BulkBatch{CampaignID: r.c.ID, Rows: rows, From: from, Drops: drops,
		Kind: bulk.JobPrep, Owner: p.owner, Checkpoint: Checkpoint(file, line), Until: p.now().Add(p.claimFor)})
	if err != nil {
		return 0, 0, false, err
	}
	if !ok {
		return -1, -1, false, nil
	}
	n := int64(len(rows) + len(drops))
	r.done += n
	r.show()
	p.figs.noteBatch(rows, drops, len(dups))
	return file, line, paused, nil
}

// logLookups files the paid lookups charged now: one hlr_ row each with its
// rate (msg_id NULL: the message that will carry the row has no id yet) and
// summary_lookup counted charged under the campaign. Best effort: the money
// moved.
func (r *run) logLookups(ctx context.Context, rows []dal.LookupRow) {
	p := r.p
	if len(rows) == 0 || p.lookupLog == nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	if many, ok := p.lookupLog.(interface {
		WriteLookups(ctx context.Context, rows []dal.LookupRow, once bool) error
	}); ok {
		if err := many.WriteLookups(ctx, rows, false); err != nil {
			p.fault("campaign %d: %d paid lookup(s) not logged: %v", r.c.ID, len(rows), err)
		}
		return
	}
	for _, x := range rows {
		if err := p.lookupLog.WriteLookup(ctx, x); err != nil {
			p.fault("campaign %d: a paid lookup not logged: %v", r.c.ID, err)
		}
	}
}

// lastCheckpoint is the checkpoint as the job has it (a batch that did
// nothing).
func (r *run) lastCheckpoint(ctx context.Context) int64 {
	j, err := r.p.store.Job(ctx, r.c.ID, bulk.JobPrep)
	if err != nil {
		return 0
	}
	return j.Checkpoint
}

// parse reads one uploaded row: its cells, its number and its final text,
// and its duplicate key; a bad number or a bad template is a drop now. No
// lookup is made (judge does).
func (r *run) parse(ctx context.Context, u dal.BulkUpload) item {
	it := item{u: u, src: dal.BulkDrop{CampaignID: r.c.ID, FileID: u.FileID, LineNo: u.LineNo}}
	drop := func(reason string) item {
		d := it.src
		d.Reason = reason
		it.drop = &d
		return it
	}
	cells, err := r.cells(ctx, u.Cells)
	if err != nil {
		it.err = err
		return it
	}
	raw := r.layout.NumberOf(cells)
	it.src.MSISDNRaw = raw
	number, ok := pipeline.CleanMSISDN(raw)
	if !ok {
		return drop(bulk.DropBadNumber)
	}
	text, err := r.layout.TextOf(r.c.Body, cells)
	if err != nil {
		return drop(bulk.DropBadTemplate)
	}
	it.cells, it.number, it.text = cells, number, text
	it.key = dal.BulkKey{MSISDN: number, TextHash: bulk.TextHash(text)}
	return it
}

// judge prepares one parsed row that is no duplicate: the dry run (dry: the
// batch's own, or the run's), its price, its text kept. A row ready to send,
// or a drop; lk is its paid lookup, charged by the writer.
func (r *run) judge(ctx context.Context, dry *pipeline.Pipeline, it *item) (*dal.BulkRow, *dal.BulkDrop, *paidLookup, error) {
	msg := &model.Message{ID: ulid.Make().String(), AccountID: r.a.ID, CompanyID: r.a.CompanyID, Username: r.a.Username,
		Sender: r.c.Sender, Destination: it.number, Body: it.text, Ingress: model.TransportHTTP, Direction: model.DirectionMT}
	env := &pipeline.Envelope{Msg: msg, Account: r.a}
	tr := dry.Trace(ctx, env)
	if tr.Reject != nil {
		d := it.src
		d.Reason = DropReason(tr.Reject.Reason)
		return nil, &d, nil, nil
	}
	quote, quoted, sellCard, buyCard := r.pricer.QuoteCards(ctx, env)
	row := &dal.BulkRow{CampaignID: r.c.ID, MSISDN: it.number, TextHash: it.key.TextHash, MCC: msg.MCC, MNC: msg.MNC,
		VendorID: msg.VendorID, SellCardID: sellCard, BuyCardID: buyCard, Parts: max(msg.Segments, 1),
		Encoding: msg.Encoding, State: bulk.RowReady}
	var lk *paidLookup
	if quoted {
		if quote.HLR != nil && quote.MT != nil {
			// A paid lookup: charged now (by the writer), from the balance,
			// as live traffic's is at acceptance, logged and counted now —
			// and never again when the row is sent (LookupApart).
			lk = r.lookupOf(msg, quote)
			quote.LookupApart = true
		}
		quote.HLR = nil
		quote.Cur = r.a.CompanyCurrency
		quote.Point = billing.PointAcceptance
		row.Quote = quote.String()
		if quote.MT != nil {
			row.CostMicro = bulk.MicroOf(quote.ChargeFor(row.Parts))
		}
	}
	row.Units = row.Parts
	if err := r.keepText(ctx, row, msg, it.cells); err != nil {
		return nil, nil, nil, err
	}
	return row, nil, lk, nil
}

// cells reads an uploaded row's cells, opening what is sealed
// (bulk.OpenCells: cell by cell, or the row sealed whole by the Admin API).
func (r *run) cells(ctx context.Context, raw string) ([]string, error) {
	var o bulk.Opener
	if r.p.cry != nil {
		o = r.p.cry
	}
	return bulk.OpenCells(ctx, o, raw)
}

// keepText puts the row's text, its values and its prepared message on the
// row, sealed when the company's text is sealed (fail closed).
func (r *run) keepText(ctx context.Context, row *dal.BulkRow, msg *model.Message, cells []string) error {
	seal := func(v string) (string, error) {
		if !r.sealed || v == "" {
			return v, nil
		}
		return r.p.cry.Encrypt(ctx, r.a.ID, r.a.CompanyID, v)
	}
	var err error
	if row.Text, err = seal(msg.Body); err != nil {
		return fmt.Errorf("the text cannot be sealed: %w", err)
	}
	if vars := r.layout.VarsOf(cells); len(vars) > 0 {
		b, _ := json.Marshal(vars)
		v := string(b)
		if r.sealed {
			ct, err := seal(v)
			if err != nil {
				return fmt.Errorf("the values cannot be sealed: %w", err)
			}
			b, _ = json.Marshal(ct) // a value sealed whole is a JSON string
			v = string(b)
		}
		row.Vars = v
	}
	m := *msg
	m.Body = ""
	if m.OrigBody, err = seal(m.OrigBody); err != nil {
		return fmt.Errorf("the text cannot be sealed: %w", err)
	}
	m.HLRCall = nil
	row.Msg = CompactMessage(m)
	return nil
}

// CompactMessage is a message as JSON with its empty fields left out.
func CompactMessage(m model.Message) string {
	b, err := json.Marshal(m)
	if err != nil {
		return ""
	}
	var all map[string]any
	if json.Unmarshal(b, &all) != nil {
		return string(b)
	}
	for k, v := range all {
		switch x := v.(type) {
		case nil:
			delete(all, k)
		case string:
			if x == "" || x == "0001-01-01T00:00:00Z" {
				delete(all, k)
			}
		case float64:
			if x == 0 {
				delete(all, k)
			}
		case bool:
			if !x {
				delete(all, k)
			}
		case []any:
			if len(x) == 0 {
				delete(all, k)
			}
		}
	}
	out, _ := json.Marshal(all)
	return string(out)
}

// lookupOf is a row's paid lookup: its events (the lookup alone, charged
// at once), its fee and its log row (under the campaign, with its price).
func (r *run) lookupOf(msg *model.Message, q billing.Quote) *paidLookup {
	q.Cur, q.Point = r.a.CompanyCurrency, billing.PointDelivery // the lookup alone
	modelOf := model.BillingPostpaid
	if r.a.Prepaid() {
		modelOf = model.BillingPrepaid
	}
	evs := billing.AcceptEvents(billing.Accepted{MsgID: msg.ID, Company: r.a.CompanyID, Account: r.a.ID,
		Sender: msg.Sender, MsgType: model.MsgTypeOf(msg.MsgType), Model: modelOf, Parts: max(msg.Segments, 1), Quote: q})
	priced := billing.Quote{V: billing.QuoteVersion, HLR: q.HLR, Cur: r.a.CompanyCurrency}
	return &paidLookup{evs: evs, fee: bulk.MicroOf(q.HLR.Charge), log: dal.LookupRow{CompanyID: r.a.CompanyID,
		AccountID: r.a.ID, Destination: msg.Destination, Source: msg.HLRSource, MCC: msg.MCC, MNC: msg.MNC,
		Ported: msg.HLRPorted, At: r.p.now(), OperatorName: msg.HLROperator, CCC: msg.HLRCCC, Call: msg.HLRCall,
		Quote: priced.String(), Sender: msg.Sender, MsgType: model.MsgTypeOf(msg.MsgType), BulkID: r.c.ID}}
}

// charge charges a paid lookup of a prepare: prepaid from the balance
// (refused when it does not cover it: errPaused), postpaid booked (a stop
// company at its credit limit: errPaused). charged=false: nothing books
// money in this process (not charged).
func (r *run) charge(ctx context.Context, lk *paidLookup) (bool, error) {
	eb, ok := r.p.money.Reserver.(pipeline.EventBooker)
	if !ok || r.a.CompanyID == 0 || len(lk.evs) == 0 {
		return false, nil
	}
	if r.a.Prepaid() {
		ok, _, err := eb.TakeEvents(ctx, r.a.CompanyID, lk.evs)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, errPaused
		}
		return true, nil
	}
	if r.p.money.Credit.Reached(ctx, r.a.CompanyID, r.a.CompanyCredit) {
		return false, errPaused
	}
	if err := eb.BookEvents(ctx, r.a.CompanyID, lk.evs); err != nil {
		return false, err
	}
	return true, nil
}

// DropReason is the drop reason of a dry run's refusal.
func DropReason(reason string) string {
	code, _, _ := strings.Cut(reason, ":")
	code = strings.TrimSpace(code)
	switch {
	case code == "DESTINATION_BLOCKED" || strings.Contains(code, "BLOCK"):
		return bulk.DropBlocked
	case code == "NO_ROUTE":
		return bulk.DropNoRoute
	case code == "MESSAGE_TOO_LONG":
		return bulk.DropTooLong
	case code == "INVALID_MSISDN":
		return bulk.DropBadNumber
	}
	out := bulk.DropRefusedPrefix + code
	if len(out) > 40 {
		out = out[:40]
	}
	return out
}

// expandGroups writes the contacts of the campaign's groups as uploaded
// rows of file 0, in the layout's columns, line by line in contact order (a
// second run writes the same lines; a line there already is kept). A blocked
// contact is dropped at once (blocked).
func (r *run) expandGroups(ctx context.Context) error {
	groups := groupIDs(r.c.GroupIDs)
	if len(groups) == 0 {
		return nil
	}
	var after, line int64
	for {
		cs, err := r.p.camps.GroupContacts(ctx, r.c.CompanyID, groups, after, 1000)
		if err != nil {
			return err
		}
		var ups []dal.BulkUpload
		var drops []dal.BulkDrop
		for _, ct := range cs {
			after = ct.ID
			line++
			if ct.Blocked {
				drops = append(drops, dal.BulkDrop{CampaignID: r.c.ID, FileID: 0, LineNo: line, MSISDNRaw: ct.MSISDN, Reason: bulk.DropBlocked})
				continue
			}
			cells, _ := r.layout.ContactCells(ct.MSISDN, ct.FirstName, ct.LastName, ct.Email, attrs(ct.Attributes))
			for i, v := range cells {
				if r.sealed && v != "" {
					ctext, err := r.p.cry.Encrypt(ctx, r.a.ID, r.a.CompanyID, v)
					if err != nil {
						return fmt.Errorf("a contact cannot be sealed: %w", err)
					}
					cells[i] = ctext
				}
			}
			b, _ := json.Marshal(cells)
			ups = append(ups, dal.BulkUpload{CampaignID: r.c.ID, FileID: 0, LineNo: line, Cells: string(b)})
		}
		if err := r.p.store.PutUploads(ctx, ups); err != nil {
			return err
		}
		if err := r.p.store.PutDrops(ctx, drops); err != nil {
			return err
		}
		if len(cs) < 1000 {
			return nil
		}
	}
}

// groupIDs reads group_ids: a JSON list of ids (numbers or texts).
func groupIDs(raw string) []int64 {
	var vs []any
	if json.Unmarshal([]byte(raw), &vs) != nil {
		return nil
	}
	var out []int64
	for _, v := range vs {
		switch x := v.(type) {
		case float64:
			if x > 0 {
				out = append(out, int64(x))
			}
		case string:
			if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil && n > 0 {
				out = append(out, n)
			}
		}
	}
	return out
}

// attrs reads a contact's attributes (a JSON object) as texts.
func attrs(raw string) map[string]string {
	var m map[string]any
	if json.Unmarshal([]byte(raw), &m) != nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		switch x := v.(type) {
		case string:
			out[k] = x
		case nil:
		default:
			b, _ := json.Marshal(x)
			out[k] = string(b)
		}
	}
	return out
}

// progress writes the rows done and the seconds left.
func (r *run) progress(ctx context.Context) {
	var eta int64
	if did := r.done - r.startDone; did > 0 {
		perSec := float64(did) / max(r.p.now().Sub(r.started).Seconds(), 0.001)
		if left := r.total - r.done; left > 0 && perSec > 0 {
			eta = int64(float64(left)/perSec) + 1
		}
	}
	if err := r.p.camps.SetPrep(ctx, r.c.ID, r.done, eta); err != nil {
		r.p.fault("campaign %d: progress not written: %v", r.c.ID, err)
	}
}

// pause stops a prepare that cannot charge a paid lookup: prep_paused,
// waiting for balance; it resumes by itself (judgePaused).
func (r *run) pause(ctx context.Context) {
	p := r.p
	wait := bulk.WaitBalance
	ok, err := p.camps.Move(context.WithoutCancel(ctx), r.c.ID, dal.BulkMove{From: []string{bulk.Preparing}, To: bulk.PrepPaused, Wait: &wait})
	p.store.Release(context.WithoutCancel(ctx), r.c.ID, bulk.JobPrep, p.owner)
	if err != nil || !ok {
		return
	}
	p.figs.paused.Add(1)
	p.event(ctx, r.c.ID, bulk.EvPrepPaused, 0, 0, map[string]any{"why": "a paid lookup could not be charged", "done": r.done})
	p.log.Printf("campaign %d: prepare paused for money after %d row(s)", r.c.ID, r.done)
}

// finish ends a prepare whose every row is done: the totals for both pay
// sources, the uploaded rows deleted, state prepared.
func (r *run) finish(ctx context.Context) {
	p := r.p
	ctx = context.WithoutCancel(ctx)
	kept, parts, cost, err := p.store.RowTotals(ctx, r.c.ID, bulk.RowReady)
	if err != nil {
		p.fault("campaign %d: totals not read: %v", r.c.ID, err)
		return
	}
	drops, err := p.store.DropCounts(ctx, r.c.ID)
	if err != nil {
		p.fault("campaign %d: drops not read: %v", r.c.ID, err)
		return
	}
	t := dal.BulkTotals{KeptRows: kept, DupRows: drops[bulk.DropDuplicate], EstParts: parts, EstCostMicro: cost, EstUnits: parts}
	for _, n := range drops {
		t.TotalRows += n
	}
	t.BadRows = t.TotalRows - t.DupRows
	t.TotalRows += kept
	if err := p.camps.SetTotals(ctx, r.c.ID, t); err != nil {
		p.fault("campaign %d: totals not written: %v", r.c.ID, err)
		return
	}
	if err := bulk.DeleteUploads(ctx, p.store, r.c.ID); err != nil {
		p.fault("campaign %d: uploaded rows not deleted: %v", r.c.ID, err)
	}
	p.camps.SetPrep(ctx, r.c.ID, t.TotalRows, 0)
	wait := bulk.WaitNone
	ok, err := p.camps.Move(ctx, r.c.ID, dal.BulkMove{From: []string{bulk.Preparing}, To: bulk.Prepared, Wait: &wait})
	if err != nil || !ok {
		p.store.Release(ctx, r.c.ID, bulk.JobPrep, p.owner)
		return
	}
	// The round is over: its jobs go (the prep checkpoint, the charge mark,
	// and a run job's position among rows numbered again), so the next
	// round of prepare starts from the beginning (19 Nov 2026).
	if err := p.store.DeleteJobs(ctx, r.c.ID); err != nil {
		p.fault("campaign %d: its jobs not deleted after prepare: %v", r.c.ID, err)
		p.store.Release(ctx, r.c.ID, bulk.JobPrep, p.owner)
	}
	p.figs.prepared.Add(1)
	p.event(ctx, r.c.ID, bulk.EvPrepared, cost, parts, map[string]any{"total": t.TotalRows, "kept": kept,
		"duplicates": t.DupRows, "bad": t.BadRows, "parts": parts, "cost_micro": cost, "units": parts,
		"drops": drops, "hlr_lookups": r.lookups})
	p.log.Printf("campaign %d prepared: %d kept of %d", r.c.ID, kept, t.TotalRows)
}

// ReprepareFile is the first file id of the rows a prepare takes again from
// the prepared rows (bulk_upload and bulk_drops file_id; line_no = the
// row's seq before): each new round of it the next id. An Admin API file id
// never reaches it.
const ReprepareFile = 9_000_000

// reprepare makes a campaign's ready rows uploaded rows again (19 Nov 2026,
// the ruling: the uploaded file is deleted after prepare, so a change of
// the text — body, template, sender — prepares again from bulk_rows, which
// keep each row's number and values). Each ready row becomes the line of
// its seq in a file of its own: the number in the number column, its values
// in their columns, its text in the message column when the layout names
// one (a text the file brought cannot be made again). The ready rows are
// then deleted and the file is prepared as any: duplicates, dry run, price,
// paid lookups, drops, totals. Rows in another state (sent, dropped,
// refunded) stay. Safe to run again: the job's checkpoint is the file's
// line 0 until the rows are gone (cp = that checkpoint when resuming).
// Answers the file.
func (r *run) reprepare(ctx context.Context, cp int64) (int64, error) {
	p := r.p
	file, _ := FromCheckpoint(cp)
	if cp == 0 {
		file = ReprepareFile
		files, err := p.store.DropFiles(ctx, r.c.ID)
		if err != nil {
			return 0, err
		}
		for f := range files {
			if f >= file {
				file = f + 1
			}
		}
		if ok, err := p.store.Renew(ctx, r.c.ID, bulk.JobPrep, p.owner, p.now().Add(p.claimFor), Checkpoint(file, 0)); err != nil || !ok {
			return 0, fmt.Errorf("the job's checkpoint not written (%v)", err)
		}
		n, _, _, _ := p.store.RowTotals(ctx, r.c.ID, bulk.RowReady)
		p.event(ctx, r.c.ID, bulk.EvReprepare, 0, 0, map[string]any{"rows": n, "file_id": file, "deployment": p.here})
	}
	var after, last int64
	for {
		rows, err := p.store.Rows(ctx, r.c.ID, bulk.RowReady, after, 1000)
		if err != nil {
			return 0, err
		}
		ups := make([]dal.BulkUpload, 0, len(rows))
		for _, x := range rows {
			after, last = x.Seq, x.Seq
			cells, err := r.cellsOfRow(ctx, x)
			if err != nil {
				return 0, fmt.Errorf("row %d: %w", x.Seq, err)
			}
			b, _ := json.Marshal(cells)
			ups = append(ups, dal.BulkUpload{CampaignID: r.c.ID, FileID: file, LineNo: x.Seq, Cells: string(b)})
		}
		if err := p.store.PutUploads(ctx, ups); err != nil {
			return 0, err
		}
		if len(rows) < 1000 {
			break
		}
	}
	for upTo := int64(bulk.ChunkRows); last > 0; upTo += bulk.ChunkRows {
		if _, err := p.store.DeleteRowsIn(ctx, r.c.ID, bulk.RowReady, upTo); err != nil {
			return 0, err
		}
		if upTo >= last {
			break
		}
	}
	return file, nil
}

// cellsOfRow is a prepared row as an uploaded row in the layout's columns:
// its number, its values, its text in the layout's message column; each
// cell sealed on its own when the company's text is sealed.
func (r *run) cellsOfRow(ctx context.Context, x dal.BulkRow) ([]string, error) {
	vars := map[string]string{}
	if raw := x.Vars; raw != "" {
		var whole string
		if json.Unmarshal([]byte(raw), &whole) == nil {
			plain, err := r.open(ctx, whole)
			if err != nil {
				return nil, err
			}
			raw = plain
		}
		if err := json.Unmarshal([]byte(raw), &vars); err != nil {
			return nil, fmt.Errorf("its values cannot be read: %w", err)
		}
	}
	numberCol := r.layout.Number
	if numberCol == "" {
		numberCol = "number"
	}
	cols := r.layout.Columns
	cells := make([]string, len(cols))
	for i, col := range cols {
		switch {
		case col == numberCol:
			cells[i] = x.MSISDN
		case r.layout.Message != nil && col == *r.layout.Message:
			text, err := r.open(ctx, x.Text)
			if err != nil {
				return nil, err
			}
			cells[i] = text
		default:
			for name, vc := range r.layout.Vars {
				if vc == col {
					cells[i] = vars[name]
				}
			}
		}
	}
	if r.sealed {
		for i, v := range cells {
			if v == "" {
				continue
			}
			ct, err := r.p.cry.Encrypt(ctx, r.a.ID, r.a.CompanyID, v)
			if err != nil {
				return nil, fmt.Errorf("a cell cannot be sealed: %w", err)
			}
			cells[i] = ct
		}
	}
	return cells, nil
}

// open opens a sealed text (fail closed).
func (r *run) open(ctx context.Context, v string) (string, error) {
	if !crypto.IsCiphertext(v) {
		return v, nil
	}
	if r.p.cry == nil {
		return "", bulk.ErrNoOpener
	}
	return r.p.cry.Decrypt(ctx, v)
}

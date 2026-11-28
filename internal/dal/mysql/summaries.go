package mysql

// Summaries written with the records (Saleem 2026-10-14, D-136: "all
// summaries, mo, mt, hlr, dlr, rejected, all are written by db worker if redis
// is there, else written by each process"; every dashboard reads them only).
//
// Until now the billing role REBUILT summary_mt, summary_mo and summary_lookup
// on each sweep: it found the buckets whose records had changed (by
// record_index.updated_at) and summed them again from the records. Now
// whoever writes a record adds what it changed, in the SAME transaction as
// the record itself:
//
//   - a new message row adds all of itself to its bucket;
//   - a message that becomes final adds its outcome (delivered, failed,
//     expired) to the bucket it is already in;
//   - a message that is priced moves all of itself from the unpriced row
//     (rate ids 0) to the priced one;
//   - a receipt, a refusal, an orphan adds one.
//
// Counted once (insert-only logs, issue 14): a writer reads which of its
// rows are on the log already and inserts — and counts — only the others; a
// receipt counts its message's outcome only when it is the one that closed it
// (dlr_.final_of). What a message contributes is worked out from the message
// as it is written (mtRowOf), and what a closing receipt adds from the
// message's row read back by its key (readMTRows), so the two are the same
// figures to the second.

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/billingstore"
	"github.com/yakugate/yakugate/internal/model"
)

// dbtx is a pool or a transaction: what a summary write runs on.
type dbtx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// bucketOf is the start of the 15-minute bucket of a Unix time, UTC.
func bucketOf(unix int64) int64 {
	b := unix - unix%900
	if unix < 0 && unix%900 != 0 {
		b -= 900
	}
	return b
}

// ---- outgoing (summary_mt) ----

type mtKey struct {
	bucket   int64
	account  int64
	vendor   int64
	mcc, mnc string
	sender   string
	// msgType is the message's transaction type as its mt_ row keeps it
	// (hot/0086, 18 Nov 2026): "T" | "P", "" on a row of an older engine.
	msgType string
	// bulk is the bulk campaign the message was sent for, as its mt_ row
	// keeps it (hot/0088, 19 Nov 2026); 0 = live traffic.
	bulk int64
	// bundle is the SMS bundle that paid for parts of the message, known
	// when a vendor took it (hot/0090, NEWA-F3, 24 Nov 2026): its mt_ row's
	// (paid at acceptance), else its accepted sub_ row's (paid at submit);
	// 0 = none then (pay as you go, or a bundle that pays at delivery).
	bundle    int64
	sell, buy int64
}

type mtCounts struct {
	submittedParts, deliveredParts, undelivParts, expiredParts int64
	vendorAcceptedParts, sumVendorAckSec, maxVendorAckSec      int64
	submittedMsgs, deliveredMsgs, failedMsgs, expiredMsgs      int64
	// accepted* are counted when the message's mt_ row is written, at
	// acceptance (hot/0071, the three-table design of 27 Oct 2026), on the
	// account's row with no vendor; submitted* when a vendor took it.
	acceptedParts, acceptedMsgs int64
	// bundleParts is the parts bundles paid for (hot/0090): counted with
	// submittedParts, or at the closing receipt for a bundle that pays at
	// delivery. Pay-as-you-go parts = submittedParts - bundleParts.
	bundleParts int64
}

// mtRow is what one message row contributes to summary_mt.
type mtRow struct {
	msgID  string
	key    mtKey
	segs   int64
	status string
	acked  bool
	ackSec int64
	// bundleParts is the parts its bundle (key.bundle) paid for (hot/0090).
	bundleParts int64
	// For summary_lookup: how its network was found, ported, and the lookup
	// price fixed at acceptance (quote).
	hlrSource string
	ported    bool
	quote     string
}

// mtRowCols reads what an mt row contributes to its summary row; scanMTRow
// is its pair. The bucket is the message's accept time (its id's), the sender
// its first 20 characters, the selling rate id the row's own (issue 16). Read
// for a receipt that closes the message: its outcome goes to the row the
// message was counted in when a vendor took it.
//
// mt_ holds nothing about the vendor (the three-table design, 27 Oct 2026):
// the vendor and its buying rate are those of the message's newest ACCEPTED
// submission in sub (its sub_ table, the same company and day). No accepted
// submission (refused, out of tries, validity over) = vendor 0 and buy 0, the
// row its acceptance was counted in. sub "" = no sub_ table to ask.
//
// The transaction type is read as the row keeps it (hot/0086), never made
// up: a message an older engine wrote has "", and its receipt is counted on
// the "" row its acceptance was. typed false reads "" for a day table made
// before hot/0086 and not brought up to its template yet. The bulk campaign
// the same way (hot/0088): bulked false reads 0.
func mtRowCols(sub string, typed, bulked bool) string {
	vendor, buy := "0", "0"
	// The bundle (hot/0090): the mt_ row's (paid at acceptance), else the
	// accepted sub_ row's (paid at submit). Read with the bulk_id column: a
	// day table that has bulk_id (hot/0088) has the bundle columns
	// (hot/0087) too.
	bundle, units := "0", "0"
	if bulked {
		bundle, units = "COALESCE(m.bundle_id,0)", "COALESCE(m.bundle_units,0)"
	}
	if sub != "" {
		pick := " FROM " + sub + " s WHERE s.msg_id = m.msg_id AND s.result = 'accepted' ORDER BY s.attempt DESC, s.part LIMIT 1)"
		vendor = "COALESCE((SELECT s.vendor_id" + pick + ",0)"
		buy = "COALESCE((SELECT s.buy_rate_id" + pick + ",0)"
		if bulked {
			bundle = "COALESCE(m.bundle_id,(SELECT s.bundle_id" + pick + ",0)"
			units = "CASE WHEN m.bundle_id IS NOT NULL THEN COALESCE(m.bundle_units,0) ELSE COALESCE((SELECT s.bundle_units" + pick + ",0) END"
		}
	}
	return `m.msg_id, UNIX_TIMESTAMP(COALESCE(m.accepted_at, m.created_at)), COALESCE(m.account_id,0), ` + vendor + `,
	COALESCE(m.mcc,''), COALESCE(m.mnc,''), LEFT(COALESCE(m.sender,''),20), ` + typeCol("m.msg_type", typed) + `,
	` + bulkCol("m.bulk_id", bulked) + `, COALESCE(m.sell_rate_id,0), ` + buy + `, COALESCE(m.segments,1), ` + bundle + `, ` + units
}

// typeCol reads a msg_type column as stored (hot/0086), "" when the table
// has none (typed false).
func typeCol(col string, typed bool) string {
	if !typed {
		return "''"
	}
	return "COALESCE(" + col + ",'')"
}

// noTypeColumn says err is a read that named a msg_type column its table
// does not have yet (a day table made before hot/0086, not synced).
func noTypeColumn(err error) bool {
	return isUnknownColumnErr(err) && strings.Contains(err.Error(), "msg_type")
}

// bulkCol reads a bulk_id column as stored (hot/0088), 0 when the table has
// none (bulked false).
func bulkCol(col string, bulked bool) string {
	if !bulked {
		return "0"
	}
	return "COALESCE(" + col + ",0)"
}

// noBulkColumn says err is a read that named a bulk_id column its table
// does not have yet (a day table made before hot/0088, not synced).
func noBulkColumn(err error) bool {
	return isUnknownColumnErr(err) && strings.Contains(err.Error(), "bulk_id")
}

// dropMissingCol turns off the read of the msg_type or bulk_id column an
// error says its table lacks (a day table made before hot/0086 or hot/0088,
// not brought up to its template yet), and says whether it turned one off.
func dropMissingCol(err error, typed, bulked *bool) bool {
	switch {
	case err == nil:
		return false
	case *typed && noTypeColumn(err):
		*typed = false
		return true
	case *bulked && noBulkColumn(err):
		*bulked = false
		return true
	}
	return false
}

// recMsgType is the transaction type a new record, summary row or queue row
// of m is written with: its stamp, "T" or "P" ("" read as "T"), for a
// message with an account; "" for one with none (refused before login).
func recMsgType(m model.Message) string {
	if m.AccountID == 0 {
		return ""
	}
	return model.MsgTypeOf(m.MsgType)
}

func scanMTRow(rows *sql.Rows) (mtRow, error) {
	var r mtRow
	var at float64
	err := rows.Scan(&r.msgID, &at, &r.key.account, &r.key.vendor, &r.key.mcc, &r.key.mnc, &r.key.sender,
		&r.key.msgType, &r.key.bulk, &r.key.sell, &r.key.buy, &r.segs, &r.key.bundle, &r.bundleParts)
	r.key.bucket = bucketOf(int64(at))
	if r.segs < 1 {
		r.segs = 1
	}
	r.bundleParts = bundlePartsOf(r.key.bundle, r.bundleParts, r.segs)
	return r, err
}

// bundlePartsOf is the parts a message's bundle paid for, as summary_mt
// counts them (hot/0090): its units, at most its parts; none without a
// bundle.
func bundlePartsOf(bundle, units, segs int64) int64 {
	if bundle <= 0 || units <= 0 {
		return 0
	}
	return min(units, max(segs, 1))
}

// summaryBundle is the bundle a message's summary row is keyed by, and its
// units (hot/0090): the units taken at acceptance (the mark, or the quote's
// bundles), else at submit (the mark the vendor's answer set); none for a
// bundle that pays at delivery (counted at the closing receipt, closeCounts).
func summaryBundle(m model.Message) (id, units int64) {
	if b := billing.AcceptMarkOf(m); b != nil {
		return b.ID, b.Units
	}
	if b := m.BundleOn(model.BundleAtSubmit); b != nil {
		return b.ID, b.Units
	}
	return 0, 0
}

// closeUnits is the units a closing receipt says a bundle paid at delivery
// (its bundle columns, as bundleArgs writes them): none without a bundle.
func closeUnits(id, units int64) int64 {
	if id == 0 || units <= 0 {
		return 0
	}
	return units
}

// closeCounts is what the receipt that closes a message adds to its summary
// row: its outcome, and, for a bundle that pays at delivery (the receipt
// carries units and the row has no bundle), the parts it paid for.
func (r mtRow) closeCounts(units int64) mtCounts {
	c := r.outcome()
	if r.key.bundle == 0 && units > 0 {
		c.bundleParts = min(units, r.segs)
	}
	return c
}

// readMTRows reads the summary keys of the rows of ids in table. lock reads
// them FOR SHARE: the row cannot go (retention) while its outcome is counted.
func readMTRows(ctx context.Context, x dbtx, table string, ids []string, lock bool) (map[string]mtRow, error) {
	out := map[string]mtRow{}
	sub := billingstore.SwapKind(table, billingstore.KindSub)
	for from := 0; from < len(ids); from += 500 {
		part := ids[from:min(from+500, len(ids))]
		args := make([]any, 0, len(part))
		for _, id := range part {
			args = append(args, id)
		}
		query := func(sub string, typed, bulked bool) (*sql.Rows, error) {
			q := "SELECT " + mtRowCols(sub, typed, bulked) + " FROM " + table + " m WHERE m.msg_id IN (" + placeholders(len(part)) + ")"
			if lock {
				q += " FOR SHARE OF m"
			}
			return x.QueryContext(ctx, q, args...)
		}
		typed, bulked, from := true, true, sub
		rows, err := query(from, typed, bulked)
		for try := 0; err != nil && try < 3; try++ {
			switch {
			case dropMissingCol(err, &typed, &bulked):
				// A day table made before hot/0086 or hot/0088: its rows
				// have no type, or no campaign.
			case from != "" && (isNoSuchTable(err) || isUnknownColumnErr(err)):
				// No sub_ table for that day yet (nothing was submitted), or
				// one made before hot/0070: the message as its acceptance
				// counted it.
				from = ""
			default:
				return nil, err
			}
			rows, err = query(from, typed, bulked)
		}
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			r, err := scanMTRow(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			out[r.msgID] = r
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// mtRowOf is what one message contributes to its summary row as it is
// written: the same figures readMTRows reads back from its row. ackAt is when
// the vendor took it (zero = none did); status is what the message is at
// that moment (sent, or final: delivered by the blackhole, failed or expired
// when it is rejected at submission).
func mtRowOf(m model.Message, rates billing.RecordRates, ackAt time.Time, status string, now time.Time) mtRow {
	acc := billingstore.IDTime(m.ID, now)
	r := mtRow{msgID: m.ID, segs: int64(m.Segments), status: status,
		hlrSource: m.HLRSource, ported: m.HLRPorted, quote: m.Quote,
		key: mtKey{bucket: bucketOf(acc.Unix()), account: m.AccountID, vendor: m.VendorID,
			mcc: m.MCC, mnc: m.MNC, sender: truncRunes(m.Sender, 20), msgType: recMsgType(m), bulk: m.BulkID,
			sell: rates.Sell, buy: rates.Buy}}
	if r.segs < 1 {
		r.segs = 1
	}
	if id, units := summaryBundle(m); id > 0 {
		r.key.bundle = id
		r.bundleParts = bundlePartsOf(id, units, r.segs)
	}
	if !ackAt.IsZero() {
		r.acked = true
		if d := ackAt.Sub(acc); d > 0 {
			r.ackSec = int64(d / time.Second)
		}
	}
	return r
}

// accepted is what a message adds when its mt_ row is written, at acceptance.
func (r mtRow) accepted() mtCounts {
	return mtCounts{acceptedParts: r.segs, acceptedMsgs: 1}
}

// submitted is what a message adds when a vendor took it: submitted, and the
// vendor's answer time.
func (r mtRow) submitted() mtCounts {
	q := r
	q.status = ""
	return q.whole()
}

// whole is everything a row contributes; outcome only what its final status
// adds (a row that becomes final).
func (r mtRow) whole() mtCounts {
	c := r.outcome()
	c.submittedParts, c.submittedMsgs = r.segs, 1
	c.bundleParts = r.bundleParts
	if r.acked {
		c.vendorAcceptedParts = r.segs
		c.sumVendorAckSec = r.ackSec * r.segs
		c.maxVendorAckSec = r.ackSec
	}
	return c
}

func (r mtRow) outcome() mtCounts {
	var c mtCounts
	switch r.status {
	case "delivered":
		c.deliveredParts, c.deliveredMsgs = r.segs, 1
	case "failed":
		c.undelivParts, c.failedMsgs = r.segs, 1
	case "expired":
		c.expiredParts, c.expiredMsgs = r.segs, 1
	}
	return c
}

func (c *mtCounts) add(o mtCounts, sign int64) {
	c.submittedParts += sign * o.submittedParts
	c.deliveredParts += sign * o.deliveredParts
	c.undelivParts += sign * o.undelivParts
	c.expiredParts += sign * o.expiredParts
	c.vendorAcceptedParts += sign * o.vendorAcceptedParts
	c.sumVendorAckSec += sign * o.sumVendorAckSec
	if sign > 0 && o.maxVendorAckSec > c.maxVendorAckSec {
		c.maxVendorAckSec = o.maxVendorAckSec // a max is only ever raised
	}
	c.submittedMsgs += sign * o.submittedMsgs
	c.deliveredMsgs += sign * o.deliveredMsgs
	c.failedMsgs += sign * o.failedMsgs
	c.expiredMsgs += sign * o.expiredMsgs
	c.acceptedParts += sign * o.acceptedParts
	c.acceptedMsgs += sign * o.acceptedMsgs
	c.bundleParts += sign * o.bundleParts
}

// ---- incoming (summary_mo) ----

type moKey struct {
	bucket   int64
	account  int64
	vendor   int64
	mcc, mnc string
	sender   string
	// msgType is the transaction type of the short code it came in on, as
	// its mo_ row keeps it (hot/0086).
	msgType string
	// bulk is always 0: an MO is never a campaign message. It is here so the
	// key has summary_mo's unique key's shape (hot/0088) and mtKey's.
	bulk      int64
	sell, buy int64
}

type moCounts struct {
	receivedParts, receivedMsgs, clientDeliveredParts, clientFailedParts int64
}

type moRow struct {
	msgID  string
	key    moKey
	segs   int64
	status string
}

// moRowCols reads an incoming record for its summary row. summary_mo.sender_id
// is the short code the MO arrived on (hot/0016): the record's DESTINATION.
// It was read from the record's sender — the subscriber's number — so the
// summary had a row for nearly every subscriber (go-live test of 18 Oct 2026,
// P6 F3: 8,843 rows for 9,446 MO).
//
// Its transaction type is read as stored (hot/0086; "" with typed false, a
// day table made before it).
func moRowCols(typed bool) string {
	return `msg_id, UNIX_TIMESTAMP(COALESCE(received_at, created_at)), COALESCE(account_id,0), COALESCE(vendor_id,0),
	COALESCE(mcc,''), COALESCE(mnc,''), LEFT(COALESCE(destination,''),20), ` + typeCol("msg_type", typed) + `,
	COALESCE(sell_rate_id,0), COALESCE(buy_rate_id,0), COALESCE(segments,1)`
}

// readMORows reads the summary keys of the incoming records of ids in table.
func readMORows(ctx context.Context, x dbtx, table string, ids []string, lock bool) (map[string]moRow, error) {
	out := map[string]moRow{}
	for from := 0; from < len(ids); from += 500 {
		part := ids[from:min(from+500, len(ids))]
		args := make([]any, 0, len(part))
		for _, id := range part {
			args = append(args, id)
		}
		query := func(typed bool) (*sql.Rows, error) {
			q := "SELECT " + moRowCols(typed) + " FROM " + table + " WHERE msg_id IN (" + placeholders(len(part)) + ")"
			if lock {
				q += " FOR SHARE"
			}
			return x.QueryContext(ctx, q, args...)
		}
		rows, err := query(true)
		if err != nil && noTypeColumn(err) {
			rows, err = query(false)
		}
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var r moRow
			var at float64
			if err := rows.Scan(&r.msgID, &at, &r.key.account, &r.key.vendor, &r.key.mcc, &r.key.mnc, &r.key.sender,
				&r.key.msgType, &r.key.sell, &r.key.buy, &r.segs); err != nil {
				rows.Close()
				return nil, err
			}
			r.key.bucket = bucketOf(int64(at))
			if r.segs < 1 {
				r.segs = 1
			}
			out[r.msgID] = r
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// moRowOf is what an incoming message contributes as it is written.
func moRowOf(m model.Message, rates billing.RecordRates, now time.Time) moRow {
	r := moRow{msgID: m.ID, segs: int64(m.Segments),
		key: moKey{bucket: bucketOf(now.Unix()), account: m.AccountID, vendor: m.VendorID,
			mcc: m.MCC, mnc: m.MNC, sender: truncRunes(m.Destination, 20), msgType: recMsgType(m), sell: rates.Sell, buy: rates.Buy}}
	if r.segs < 1 {
		r.segs = 1
	}
	return r
}

func (r moRow) whole() moCounts {
	c := r.outcome()
	c.receivedParts, c.receivedMsgs = r.segs, 1
	return c
}

func (r moRow) outcome() moCounts {
	var c moCounts
	switch r.status {
	case "delivered":
		c.clientDeliveredParts = r.segs
	case "failed", "expired":
		c.clientFailedParts = r.segs
	}
	return c
}

func (c *moCounts) add(o moCounts, sign int64) {
	c.receivedParts += sign * o.receivedParts
	c.receivedMsgs += sign * o.receivedMsgs
	c.clientDeliveredParts += sign * o.clientDeliveredParts
	c.clientFailedParts += sign * o.clientFailedParts
}

// ---- number lookups (summary_lookup) ----

type lookupKey struct {
	bucket   int64
	account  int64
	vendor   int64
	mcc, mnc string
	sender   string // the message's sender (hot/0085, 17 Nov 2026)
	msgType  string // the message's transaction type (hot/0086, 18 Nov 2026)
	bulk     int64  // the message's bulk campaign (hot/0088, 19 Nov 2026)
}

type lookupCounts struct {
	requests, cacheHits, found, notFound, ported, charged int64
	chargedAmount                                         float64
}

// lookupOf is what one new message row adds to summary_lookup: the same
// counting the summary was always rebuilt with (a lookup is 'db', 'dip',
// 'miss' or 'dip_miss'; an answer from the client, a range or the country
// is not one), and a charge when the quote priced its lookup.
func lookupOf(r mtRow) (lookupKey, lookupCounts, bool) {
	var c lookupCounts
	if lookupApart(r.quote) {
		// Counted when the campaign was prepared (LookupRow, charged).
		return lookupKey{}, c, false
	}
	switch r.hlrSource {
	case "db":
		c.requests, c.cacheHits, c.found = 1, 1, 1
	case "dip":
		c.requests, c.found = 1, 1
	case "miss", "dip_miss":
		c.requests, c.notFound = 1, 1
	}
	if r.ported && c.requests > 0 {
		c.ported = 1
	}
	if amt, _ := quoteLookup(r.quote); amt > 0 {
		c.charged, c.chargedAmount = 1, amt
	}
	if c.requests == 0 && c.charged == 0 {
		return lookupKey{}, c, false
	}
	return lookupKey{bucket: r.key.bucket, account: r.key.account, vendor: r.key.vendor,
		mcc: r.key.mcc, mnc: r.key.mnc, sender: truncRunes(r.key.sender, 20), msgType: r.key.msgType, bulk: r.key.bulk}, c, true
}

// ---- the rest: added one row at a time ----

// sender on dlrKey, rejectKey and lookupKey (hot/0085, 17 Nov 2026): the
// message's sender, its first 20 characters, as summary_mt keeps it — the
// summaries are split by master number, which is kept per (account, sender)
// and looked up when they are read.
//
// msgType on each (hot/0086, 18 Nov 2026): the message's transaction type,
// so a report splits every summary into its transactional and promotional
// rows. A receipt's is its message's as its mt_ (or rejects_) row keeps it.
//
// bulk on each (hot/0088, 19 Nov 2026): the message's bulk campaign, 0 =
// live traffic, so a campaign's receipts and refusals are counted on its own
// rows. A receipt's is its message's, as its mt_ (or rejects_) row keeps it.
//
// mcc, mnc on dlrKey and rejectKey (hot/0094, 25 Nov 2026, Saleem: "we need
// to add more search options in logs and summaries"): the message's network,
// its first 3 characters each, as summary_mt keeps it, so the receipts and
// refusals summaries can be searched and grouped by country and network. A
// receipt's is its message's (mt_, else rejects_); a refusal's the one the
// message had when refused ('' when it was refused before the network was
// known).
type dlrKey struct {
	bucket          int64
	account, vendor int64
	mcc, mnc        string
	sender          string
	msgType         string
	bulk            int64
	stat, errorCode string
}

type rejectKey struct {
	bucket     int64
	account    int64
	mcc, mnc   string
	sender     string
	msgType    string
	bulk       int64
	channel    string
	reasonCode string
}

type orphanKey struct {
	bucket            int64
	kind              string
	vendor            int64
	reason, shortcode string
}

// sums is what one write adds to the summaries.
type sums struct {
	mt      map[mtKey]*mtCounts
	mo      map[moKey]*moCounts
	lookup  map[lookupKey]*lookupCounts
	dlr     map[dlrKey]int64
	rejects map[rejectKey]*[2]int64 // msgs, parts
	orphans map[orphanKey]int64
}

func newSums() *sums {
	return &sums{mt: map[mtKey]*mtCounts{}, mo: map[moKey]*moCounts{}, lookup: map[lookupKey]*lookupCounts{},
		dlr: map[dlrKey]int64{}, rejects: map[rejectKey]*[2]int64{}, orphans: map[orphanKey]int64{}}
}

func (d *sums) addMT(k mtKey, c mtCounts, sign int64) {
	t := d.mt[k]
	if t == nil {
		t = &mtCounts{}
		d.mt[k] = t
	}
	t.add(c, sign)
}

func (d *sums) addMO(k moKey, c moCounts, sign int64) {
	t := d.mo[k]
	if t == nil {
		t = &moCounts{}
		d.mo[k] = t
	}
	t.add(c, sign)
}

func (d *sums) addLookup(r mtRow) {
	k, c, ok := lookupOf(r)
	if !ok {
		return
	}
	t := d.lookup[k]
	if t == nil {
		t = &lookupCounts{}
		d.lookup[k] = t
	}
	t.requests += c.requests
	t.cacheHits += c.cacheHits
	t.found += c.found
	t.notFound += c.notFound
	t.ported += c.ported
	t.charged += c.charged
	t.chargedAmount += c.chargedAmount
}

func (d *sums) addReceipt(at time.Time, account, vendor int64, mcc, mnc, sender, msgType string, bulk int64, stat, errorCode string) {
	d.dlr[dlrKey{bucket: bucketOf(at.Unix()), account: account, vendor: vendor, mcc: truncRunes(mcc, 3), mnc: truncRunes(mnc, 3),
		sender: truncRunes(sender, 20), msgType: msgType,
		bulk: bulk, stat: truncRunes(stat, 8), errorCode: truncRunes(errorCode, 32)}]++ // hot/0067: 32 (was 16)
}

func (d *sums) addReject(at time.Time, account int64, mcc, mnc, sender, msgType string, bulk int64, channel, reasonCode string, parts int64) {
	k := rejectKey{bucket: bucketOf(at.Unix()), account: account, mcc: truncRunes(mcc, 3), mnc: truncRunes(mnc, 3),
		sender: truncRunes(sender, 20), msgType: msgType, bulk: bulk,
		channel: channel, reasonCode: truncRunes(reasonCode, 191)}
	t := d.rejects[k]
	if t == nil {
		t = &[2]int64{}
		d.rejects[k] = t
	}
	t[0]++
	t[1] += parts
}

func (d *sums) addOrphan(at time.Time, kind string, vendor int64, reason, shortcode string) {
	d.orphans[orphanKey{bucket: bucketOf(at.Unix()), kind: kind, vendor: vendor,
		reason: truncRunes(reason, 64), shortcode: truncRunes(shortcode, 32)}]++
}

func (d *sums) empty() bool {
	return len(d.mt) == 0 && len(d.mo) == 0 && len(d.lookup) == 0 && len(d.dlr) == 0 &&
		len(d.rejects) == 0 && len(d.orphans) == 0
}

// truncRunes cuts s to n characters, as LEFT() does.
func truncRunes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

// flush writes d. Keys are written in one order by every writer, so two
// writes that touch the same summary rows wait for each other and never
// deadlock. Counts that go up are one upsert per table; counts that go down
// (a message moved to its priced row) are an UPDATE each, never below 0.
func (s *Store) flushSums(ctx context.Context, x dbtx, d *sums) error {
	if d == nil || d.empty() {
		return nil
	}
	if err := flushMT(ctx, x, d.mt); err != nil {
		return fmt.Errorf("summary_mt: %w", err)
	}
	if err := flushMO(ctx, x, d.mo); err != nil {
		return fmt.Errorf("summary_mo: %w", err)
	}
	if err := flushLookup(ctx, x, d.lookup); err != nil {
		return fmt.Errorf("summary_lookup: %w", err)
	}
	if err := flushDLR(ctx, x, d.dlr); err != nil {
		return fmt.Errorf("summary_dlr: %w", err)
	}
	if err := flushRejects(ctx, x, d.rejects); err != nil {
		return fmt.Errorf("summary_rejects: %w", err)
	}
	if err := flushOrphans(ctx, x, d.orphans); err != nil {
		return fmt.Errorf("summary_orphans: %w", err)
	}
	return nil
}

func mtKeyLess(a, b mtKey) bool {
	if a.bucket != b.bucket {
		return a.bucket < b.bucket
	}
	if a.account != b.account {
		return a.account < b.account
	}
	if a.vendor != b.vendor {
		return a.vendor < b.vendor
	}
	if a.mcc != b.mcc {
		return a.mcc < b.mcc
	}
	if a.mnc != b.mnc {
		return a.mnc < b.mnc
	}
	if a.sender != b.sender {
		return a.sender < b.sender
	}
	if a.msgType != b.msgType {
		return a.msgType < b.msgType
	}
	if a.bulk != b.bulk {
		return a.bulk < b.bulk
	}
	if a.bundle != b.bundle {
		return a.bundle < b.bundle
	}
	if a.sell != b.sell {
		return a.sell < b.sell
	}
	return a.buy < b.buy
}

// pos and neg split a signed count.
func pos(v int64) int64 {
	if v > 0 {
		return v
	}
	return 0
}
func neg(v int64) int64 {
	if v < 0 {
		return -v
	}
	return 0
}

var mtCountNames = []string{"submitted_parts", "delivered_parts", "undeliv_parts", "expired_parts",
	"vendor_accepted_parts", "sum_vendor_ack_sec", "submitted_msgs", "delivered_msgs", "failed_msgs", "expired_msgs",
	"accepted_parts", "accepted_msgs", "bundle_parts"}

func (c mtCounts) values() []int64 {
	return []int64{c.submittedParts, c.deliveredParts, c.undelivParts, c.expiredParts,
		c.vendorAcceptedParts, c.sumVendorAckSec, c.submittedMsgs, c.deliveredMsgs, c.failedMsgs, c.expiredMsgs,
		c.acceptedParts, c.acceptedMsgs, c.bundleParts}
}

func flushMT(ctx context.Context, x dbtx, m map[mtKey]*mtCounts) error {
	if len(m) == 0 {
		return nil
	}
	keys := make([]mtKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return mtKeyLess(keys[i], keys[j]) })
	var ups []mtKey
	for _, k := range keys {
		c := m[k]
		vals := c.values()
		has := c.maxVendorAckSec > 0
		for _, v := range vals {
			if v > 0 {
				has = true
			}
		}
		if has {
			ups = append(ups, k)
		}
	}
	for from := 0; from < len(ups); from += 200 {
		part := ups[from:min(from+200, len(ups))]
		var sb strings.Builder
		sb.WriteString("INSERT INTO summary_mt (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, bundle_id, sell_card_id, buy_card_id, " +
			strings.Join(mtCountNames, ", ") + ", max_vendor_ack_sec) VALUES ")
		args := make([]any, 0, len(part)*23)
		for i, k := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString("(FROM_UNIXTIME(?),?,?,?,?,?,?,?,?,?,?" + strings.Repeat(",?", len(mtCountNames)) + ",?)")
			args = append(args, k.bucket, k.account, k.vendor, k.mcc, k.mnc, k.sender, k.msgType, k.bulk, k.bundle, k.sell, k.buy)
			for _, v := range m[k].values() {
				args = append(args, pos(v))
			}
			args = append(args, m[k].maxVendorAckSec)
		}
		sb.WriteString(" ON DUPLICATE KEY UPDATE ")
		for i, n := range mtCountNames {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(n + "=COALESCE(" + n + ",0)+VALUES(" + n + ")")
		}
		sb.WriteString(", max_vendor_ack_sec=GREATEST(max_vendor_ack_sec, VALUES(max_vendor_ack_sec))")
		if _, err := x.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	for _, k := range keys {
		vals := m[k].values()
		down := false
		for _, v := range vals {
			if v < 0 {
				down = true
			}
		}
		if !down {
			continue
		}
		set := make([]string, 0, len(mtCountNames))
		args := make([]any, 0, len(mtCountNames)*2+10)
		for i, n := range mtCountNames {
			if v := neg(vals[i]); v > 0 {
				set = append(set, n+"=IF(COALESCE("+n+",0)>?, COALESCE("+n+",0)-?, 0)")
				args = append(args, v, v)
			}
		}
		keyArgs := []any{k.bucket, k.account, k.vendor, k.mcc, k.mnc, k.sender, k.msgType, k.bulk, k.bundle, k.sell, k.buy}
		args = append(args, keyArgs...)
		if _, err := x.ExecContext(ctx, "UPDATE summary_mt SET "+strings.Join(set, ", ")+
			" WHERE "+mtKeyWhere, args...); err != nil {
			return err
		}
		// A row a move emptied (its messages were priced and counted under
		// their rate ids) goes: kept, it showed on the screens as a second
		// line of zeros. Same key, same transaction — a writer adding to it
		// meanwhile waits for the lock and then makes the row again.
		if _, err := x.ExecContext(ctx, "DELETE FROM summary_mt WHERE "+mtKeyWhere+" AND "+allZero(mtCountNames), keyArgs...); err != nil {
			return err
		}
	}
	return nil
}

// summaryKeyWhere names one row of summary_mo by its key.
const summaryKeyWhere = "bucket_start=FROM_UNIXTIME(?) AND account_id=? AND vendor_id=? AND mcc=? AND mnc=? AND sender_id=? AND msg_type=? AND bulk_id=? AND sell_card_id=? AND buy_card_id=?"

// mtKeyWhere names one row of summary_mt by its key (bundle_id since
// hot/0090).
const mtKeyWhere = "bucket_start=FROM_UNIXTIME(?) AND account_id=? AND vendor_id=? AND mcc=? AND mnc=? AND sender_id=? AND msg_type=? AND bulk_id=? AND bundle_id=? AND sell_card_id=? AND buy_card_id=?"

// allZero is "every one of these counts is 0" (NULL read as 0).
func allZero(cols []string) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = "COALESCE(" + c + ",0)=0"
	}
	return strings.Join(parts, " AND ")
}

var moCountNames = []string{"received_parts", "received_msgs", "client_delivered_parts", "client_failed_parts"}

func (c moCounts) values() []int64 {
	return []int64{c.receivedParts, c.receivedMsgs, c.clientDeliveredParts, c.clientFailedParts}
}

func flushMO(ctx context.Context, x dbtx, m map[moKey]*moCounts) error {
	if len(m) == 0 {
		return nil
	}
	keys := make([]moKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		// moKey has mtKey's fields but the bundle (hot/0090): 0 here.
		a, b := keys[i], keys[j]
		return mtKeyLess(mtKey{bucket: a.bucket, account: a.account, vendor: a.vendor, mcc: a.mcc, mnc: a.mnc, sender: a.sender,
			msgType: a.msgType, bulk: a.bulk, sell: a.sell, buy: a.buy},
			mtKey{bucket: b.bucket, account: b.account, vendor: b.vendor, mcc: b.mcc, mnc: b.mnc, sender: b.sender,
				msgType: b.msgType, bulk: b.bulk, sell: b.sell, buy: b.buy})
	})
	for _, k := range keys {
		vals := m[k].values()
		up, down := false, false
		for _, v := range vals {
			up = up || v > 0
			down = down || v < 0
		}
		if up {
			args := []any{k.bucket, k.account, k.vendor, k.mcc, k.mnc, k.sender, k.msgType, k.bulk, k.sell, k.buy}
			for _, v := range vals {
				args = append(args, pos(v))
			}
			upd := make([]string, len(moCountNames))
			for i, n := range moCountNames {
				upd[i] = n + "=COALESCE(" + n + ",0)+VALUES(" + n + ")"
			}
			if _, err := x.ExecContext(ctx, "INSERT INTO summary_mo (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, sell_card_id, buy_card_id, "+
				strings.Join(moCountNames, ", ")+") VALUES (FROM_UNIXTIME(?),?,?,?,?,?,?,?,?,?"+strings.Repeat(",?", len(moCountNames))+
				") ON DUPLICATE KEY UPDATE "+strings.Join(upd, ", "), args...); err != nil {
				return err
			}
		}
		if down {
			set := []string{}
			args := []any{}
			for i, n := range moCountNames {
				if v := neg(vals[i]); v > 0 {
					set = append(set, n+"=IF(COALESCE("+n+",0)>?, COALESCE("+n+",0)-?, 0)")
					args = append(args, v, v)
				}
			}
			keyArgs := []any{k.bucket, k.account, k.vendor, k.mcc, k.mnc, k.sender, k.msgType, k.bulk, k.sell, k.buy}
			args = append(args, keyArgs...)
			if _, err := x.ExecContext(ctx, "UPDATE summary_mo SET "+strings.Join(set, ", ")+
				" WHERE "+summaryKeyWhere, args...); err != nil {
				return err
			}
			// A row a move emptied goes, as in summary_mt.
			if _, err := x.ExecContext(ctx, "DELETE FROM summary_mo WHERE "+summaryKeyWhere+" AND "+allZero(moCountNames), keyArgs...); err != nil {
				return err
			}
		}
	}
	return nil
}

func flushLookup(ctx context.Context, x dbtx, m map[lookupKey]*lookupCounts) error {
	if len(m) == 0 {
		return nil
	}
	keys := make([]lookupKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		return mtKeyLess(mtKey{bucket: a.bucket, account: a.account, vendor: a.vendor, mcc: a.mcc, mnc: a.mnc, sender: a.sender, msgType: a.msgType, bulk: a.bulk},
			mtKey{bucket: b.bucket, account: b.account, vendor: b.vendor, mcc: b.mcc, mnc: b.mnc, sender: b.sender, msgType: b.msgType, bulk: b.bulk})
	})
	var sb strings.Builder
	sb.WriteString(`INSERT INTO summary_lookup (bucket_start, service, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, sell_card_id, buy_card_id,
		requests, cache_hits, found, not_found, ported_parts, failed, charged_lookups, charged_amount) VALUES `)
	args := make([]any, 0, len(keys)*15)
	for i, k := range keys {
		c := m[k]
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(FROM_UNIXTIME(?),'hlr',?,?,?,?,?,?,?,0,0,?,?,?,?,?,0,?,?)")
		args = append(args, k.bucket, k.account, k.vendor, k.mcc, k.mnc, k.sender, k.msgType, k.bulk,
			c.requests, c.cacheHits, c.found, c.notFound, c.ported, c.charged, c.chargedAmount)
	}
	sb.WriteString(` ON DUPLICATE KEY UPDATE requests=requests+VALUES(requests), cache_hits=cache_hits+VALUES(cache_hits),
		found=found+VALUES(found), not_found=not_found+VALUES(not_found), ported_parts=ported_parts+VALUES(ported_parts),
		charged_lookups=charged_lookups+VALUES(charged_lookups), charged_amount=charged_amount+VALUES(charged_amount)`)
	_, err := x.ExecContext(ctx, sb.String(), args...)
	return err
}

func flushDLR(ctx context.Context, x dbtx, m map[dlrKey]int64) error {
	if len(m) == 0 {
		return nil
	}
	keys := make([]dlrKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.bucket != b.bucket {
			return a.bucket < b.bucket
		}
		if a.account != b.account {
			return a.account < b.account
		}
		if a.vendor != b.vendor {
			return a.vendor < b.vendor
		}
		if a.mcc != b.mcc {
			return a.mcc < b.mcc
		}
		if a.mnc != b.mnc {
			return a.mnc < b.mnc
		}
		if a.sender != b.sender {
			return a.sender < b.sender
		}
		if a.msgType != b.msgType {
			return a.msgType < b.msgType
		}
		if a.bulk != b.bulk {
			return a.bulk < b.bulk
		}
		if a.stat != b.stat {
			return a.stat < b.stat
		}
		return a.errorCode < b.errorCode
	})
	var sb strings.Builder
	sb.WriteString("INSERT INTO summary_dlr (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, stat, error_code, receipts) VALUES ")
	args := make([]any, 0, len(keys)*11)
	for i, k := range keys {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(FROM_UNIXTIME(?),?,?,?,?,?,?,?,?,?,?)")
		args = append(args, k.bucket, k.account, k.vendor, k.mcc, k.mnc, k.sender, k.msgType, k.bulk, k.stat, k.errorCode, m[k])
	}
	sb.WriteString(" ON DUPLICATE KEY UPDATE receipts=receipts+VALUES(receipts)")
	_, err := x.ExecContext(ctx, sb.String(), args...)
	return err
}

func flushRejects(ctx context.Context, x dbtx, m map[rejectKey]*[2]int64) error {
	if len(m) == 0 {
		return nil
	}
	keys := make([]rejectKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.bucket != b.bucket {
			return a.bucket < b.bucket
		}
		if a.account != b.account {
			return a.account < b.account
		}
		if a.mcc != b.mcc {
			return a.mcc < b.mcc
		}
		if a.mnc != b.mnc {
			return a.mnc < b.mnc
		}
		if a.sender != b.sender {
			return a.sender < b.sender
		}
		if a.msgType != b.msgType {
			return a.msgType < b.msgType
		}
		if a.bulk != b.bulk {
			return a.bulk < b.bulk
		}
		if a.channel != b.channel {
			return a.channel < b.channel
		}
		return a.reasonCode < b.reasonCode
	})
	var sb strings.Builder
	sb.WriteString("INSERT INTO summary_rejects (bucket_start, account_id, mcc, mnc, sender_id, msg_type, bulk_id, channel, reason_code, rejected_msgs, rejected_parts) VALUES ")
	args := make([]any, 0, len(keys)*11)
	for i, k := range keys {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(FROM_UNIXTIME(?),?,?,?,?,?,?,?,?,?,?)")
		args = append(args, k.bucket, k.account, k.mcc, k.mnc, k.sender, k.msgType, k.bulk, k.channel, k.reasonCode, m[k][0], m[k][1])
	}
	sb.WriteString(" ON DUPLICATE KEY UPDATE rejected_msgs=rejected_msgs+VALUES(rejected_msgs), rejected_parts=rejected_parts+VALUES(rejected_parts)")
	_, err := x.ExecContext(ctx, sb.String(), args...)
	return err
}

func flushOrphans(ctx context.Context, x dbtx, m map[orphanKey]int64) error {
	if len(m) == 0 {
		return nil
	}
	keys := make([]orphanKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.bucket != b.bucket {
			return a.bucket < b.bucket
		}
		if a.kind != b.kind {
			return a.kind < b.kind
		}
		if a.vendor != b.vendor {
			return a.vendor < b.vendor
		}
		if a.reason != b.reason {
			return a.reason < b.reason
		}
		return a.shortcode < b.shortcode
	})
	var sb strings.Builder
	sb.WriteString("INSERT INTO summary_orphans (bucket_start, kind, vendor_id, reason, shortcode, orphans) VALUES ")
	args := make([]any, 0, len(keys)*6)
	for i, k := range keys {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(FROM_UNIXTIME(?),?,?,?,?,?)")
		args = append(args, k.bucket, k.kind, k.vendor, k.reason, k.shortcode, m[k])
	}
	sb.WriteString(" ON DUPLICATE KEY UPDATE orphans=orphans+VALUES(orphans)")
	_, err := x.ExecContext(ctx, sb.String(), args...)
	return err
}

// sendOf is what a receipt is counted under of its message: its sender
// (first 20 characters, hot/0085) and its transaction type as stored
// (hot/0086), its bulk campaign (hot/0088), and its network (hot/0094).
type sendOf struct {
	sender, msgType string
	bulk            int64
	mcc, mnc        string
}

// sendersIn reads the senders of ids (their first 20 characters) and their
// transaction types from table, whose sender column is col (mt_: sender,
// rejects_: sender_id), by its primary key, 500 at a time: what a receipt is
// counted under in summary_dlr (hot/0085, hot/0086) when its message's row
// was not read for anything else. A table not there yet answers nothing; a
// day table made before hot/0086 answers "" for the type, one made before
// hot/0088 0 for the campaign.
func sendersIn(ctx context.Context, x dbtx, table, col string, ids []string) (map[string]sendOf, error) {
	out := map[string]sendOf{}
	typed, bulked := true, true
	for from := 0; from < len(ids); from += 500 {
		part := ids[from:min(from+500, len(ids))]
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = id
		}
		query := func() (*sql.Rows, error) {
			return x.QueryContext(ctx, "SELECT msg_id, LEFT(COALESCE("+col+",''),20), "+typeCol("msg_type", typed)+", "+
				bulkCol("bulk_id", bulked)+", COALESCE(mcc,''), COALESCE(mnc,'') FROM "+table+" WHERE msg_id IN ("+placeholders(len(part))+")", args...)
		}
		rows, err := query()
		for try := 0; try < 2 && dropMissingCol(err, &typed, &bulked); try++ {
			rows, err = query()
		}
		if err != nil {
			if isNoSuchTable(err) {
				return out, nil
			}
			return nil, err
		}
		for rows.Next() {
			var id string
			var v sendOf
			if err := rows.Scan(&id, &v.sender, &v.msgType, &v.bulk, &v.mcc, &v.mnc); err != nil {
				rows.Close()
				return nil, err
			}
			out[id] = v
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

package billing

import (
	"encoding/json"
	"strings"
)

// The rules of what is booked when (issues 3 and 18; Saleem, 26 Oct 2026).
// They were the billing role's, applied to a record minutes after the fact;
// they are now applied at the moment each fact is known, by the process that
// knows it — and they are one set, here, so every moment books by the same
// rules.

// An account's charge points (sms_service_config.charge_point, config/0114):
// when the SELL side of a message is booked.
const (
	PointAcceptance = "acceptance" // when we accepted it, whatever became of it (D-033)
	PointSubmit     = "submit"     // when a vendor took it
	PointDelivery   = "delivery"   // when it was delivered
)

// A vendor's charge points (vendors.charge_point, config/0150): when the BUY
// side is booked.
const (
	VendorSubmission = "submission" // every submit we send, even refused or timed out
	VendorAcceptance = "acceptance" // the vendor accepted it (the default)
	VendorDelivery   = "delivery"   // the vendor reports it delivered
)

// NormalPoint is an account charge point as the rules read it: one of the
// three, "acceptance" for anything else.
func NormalPoint(p string) string {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case PointSubmit:
		return PointSubmit
	case PointDelivery:
		return PointDelivery
	}
	return PointAcceptance
}

// NormalVendorPoint is a vendor charge point as the rules read it.
func NormalVendorPoint(p string) string {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case VendorSubmission:
		return VendorSubmission
	case VendorDelivery:
		return VendorDelivery
	}
	return VendorAcceptance
}

// CleanVendorPoint is the rule both doors keep for a vendor's charge point
// (the console's provision.UpdateVendor, the Admin API's
// services/vendorChargePoint.js): one of the three words, any case, trimmed;
// "" = the default. ok=false for anything else.
func CleanVendorPoint(v string) (string, bool) {
	switch p := strings.ToLower(strings.TrimSpace(v)); p {
	case "":
		return VendorAcceptance, true
	case VendorSubmission, VendorAcceptance, VendorDelivery:
		return p, true
	}
	return "", false
}

// ChargeDecision applies an account's charge point (PO 2026-09-17) to one MT
// message: charge says whether its sell price is taken; settle says whether
// that can be judged now at all. A message whose outcome is still open under
// the point (a sent message on a "delivery" account) is not decided yet.
//
//	acceptance  charge everything accepted, whatever became of it (D-033)
//	submit      charge once the vendor took it (it has a vendor id); a
//	            message the vendor never took (refused, expired in our
//	            queue) is not charged
//	delivery    charge a delivered message only; failed/expired are not
//	            charged; sent/partial wait for the receipt
func ChargeDecision(point, status, vendorMsgID string) (charge, settle bool) {
	switch NormalPoint(point) {
	case PointSubmit:
		if vendorMsgID != "" {
			return true, true
		}
		switch status {
		case "failed", "expired":
			return false, true // never taken, terminal: no charge
		}
		return false, false // queued/sent without a vendor id yet: wait
	case PointDelivery:
		switch status {
		case "delivered":
			return true, true
		case "failed", "expired":
			return false, true
		}
		return false, false // sent / partial: the receipt decides
	}
	return true, true // acceptance (default): every accepted message
}

// RateIDOf is the rate row that priced one side of a rating's audit JSON
// ({"sell":{"rate_id":…}} / {"buy":{…}}); 0 when it names none.
func RateIDOf(detail []byte, side string) int64 {
	if len(detail) == 0 {
		return 0
	}
	var m map[string]struct {
		RateID int64 `json:"rate_id"`
	}
	if json.Unmarshal(detail, &m) != nil {
		return 0
	}
	return m[side].RateID
}

// CardIDOf is the rate card that priced one side ("sell" | "buy") of a
// rating's audit JSON (Rated.Detail); 0 when none did.
func CardIDOf(detail string, side string) int64 {
	if detail == "" {
		return 0
	}
	var m map[string]struct {
		CardID int64 `json:"card_id"`
	}
	if json.Unmarshal([]byte(detail), &m) != nil {
		return 0
	}
	return m[side].CardID
}

// Terms of an account that a moment books by, from its quote or (a quote
// written before the billing queue) from the account as it stands now.
type AccountTerms struct {
	Company  int64
	Currency string // the company's
	Point    string // charge point
	DLRMode  string // all_receipts | delivered_only | all_levels
	Prepaid  bool   // the company pays before (the model of an incoming message)
	// The account's own cards, for what has no quote (incoming messages,
	// a message accepted with no prices wired).
	MOSellCard, MTSellCard, DLRSellCard int64
	// MTPromoSellCard and MOPromoSellCard price the account's Promotional
	// messages (config/0186); 0 = none: such a message is not charged.
	MTPromoSellCard, MOPromoSellCard int64
	// BundleUse is how the account pays (config/0192, bundleuse.go): read
	// by the moments that have no quote (an incoming message). "" = bundle
	// first.
	BundleUse string
	// SenderCards are the account's cards per short code
	// (sender_rate_cards, config/0194): sender -> {MT, MO} (0 = none).
	SenderCards map[string][2]int64
}

// MTSenderCard is the account's MT card for a short code (0 = none):
// RateOpts.SenderCard of an outgoing message.
func (a AccountTerms) MTSenderCard(sender string) int64 { return a.SenderCards[sender][0] }

// MOSenderCard is the account's MO card for a short code (an incoming
// message's destination; 0 = none).
func (a AccountTerms) MOSenderCard(sender string) int64 { return a.SenderCards[sender][1] }

// MTCardFor is the account's MT selling card for a message of msgType: the
// Promotional one for a Promotional message (0 = none, never the
// Transactional card), else its MT card.
func (a AccountTerms) MTCardFor(msgType string) int64 {
	if msgType == "P" {
		return a.MTPromoSellCard
	}
	return a.MTSellCard
}

// MOCardFor is MTCardFor for an incoming message.
func (a AccountTerms) MOCardFor(msgType string) int64 {
	if msgType == "P" {
		return a.MOPromoSellCard
	}
	return a.MOSellCard
}

// TermsOf fills what the quote leaves out from the account's terms.
func (q Quote) TermsOf(t AccountTerms) (cur, point, dlrMode string) {
	cur, point, dlrMode = q.Cur, q.Point, q.DLRMode
	if cur == "" {
		cur = t.Currency
	}
	if point == "" {
		point = t.Point
	}
	if dlrMode == "" {
		dlrMode = t.DLRMode
	}
	return cur, NormalPoint(point), dlrMode
}

// --- at acceptance ----------------------------------------------------------

// Accepted is a message at the moment it is accepted.
type Accepted struct {
	MsgID   string
	Company int64
	Account int64
	Vendor  int64  // the vendor the route chose
	Sender  string // the message's sender (Event.Sender)
	MsgType string // the message's transaction type (Event.MsgType)
	Model   string // prepaid | postpaid
	Parts   int    // the parts counted at acceptance
	Quote   Quote
	// Bundles is the parts SMS bundles paid for (Bundles.Cover, an account
	// charged at acceptance): the message's sell side is then the price of
	// the other parts only.
	Bundles []BundleUse
}

// AcceptEvents are what is booked when a message is accepted: its sell side
// when the account is charged at acceptance, and its number lookup whatever
// the charge point (Saleem, 26 Oct: the lookup fee is taken at acceptance).
// No price in the quote = no money, for the lookup too (D-130) — but the
// units SMS bundles paid for are booked all the same (Saleem, 19 Nov 2026:
// "if bundle is there and active use bundle limits first then consume
// balance"; a bundle covers a message whether or not a card prices it). The
// buy side is the vendor's to decide (VendorEvents).
func AcceptEvents(a Accepted) []Event {
	q := a.Quote
	if a.Company == 0 || (q.MT == nil && len(a.Bundles) == 0) {
		return nil
	}
	parts := a.Parts
	if parts < 1 {
		parts = 1
	}
	var out []Event
	if NormalPoint(q.Point) == PointAcceptance {
		e := NewEvent(EventMT, a.MsgID, a.Company, a.Account, a.Vendor)
		e.Sender, e.MsgType = SenderOf(a.Sender), a.MsgType
		e.Items, e.Parts = 1, int64(parts)
		e.Sell = SellSide(q.chargeOrZero(parts-int(UnitsOf(a.Bundles))), q.Cur, a.Model, q.sellRateID()).With(q.MT.Conv())
		e.Bundles = a.Bundles
		if !e.Empty() {
			out = append(out, e)
		}
	}
	if q.HLR != nil && q.MT != nil {
		e := NewEvent(EventHLR, a.MsgID, a.Company, a.Account, 0)
		e.Sender, e.MsgType = SenderOf(a.Sender), a.MsgType
		e.Items = 1
		e.Sell = SellSide(q.HLR.Charge, q.Cur, a.Model, RateIDOf(q.HLR.Detail, "sell")).With(q.HLR.Conv())
		if !e.Empty() {
			out = append(out, e)
		}
	}
	return out
}

// --- when a vendor answers --------------------------------------------------

// VendorAnswer is a message at the moment a vendor answered a submit of it
// (or the answer timed out).
type VendorAnswer struct {
	MsgID     string
	Company   int64
	Account   int64
	Vendor    int64
	Sender    string // the message's sender (Event.Sender)
	MsgType   string // the message's transaction type (Event.MsgType)
	Model     string
	Segments  int // the parts counted at acceptance
	SentParts int // the parts this vendor was sent (0 = Segments)
	Accepted  bool
	Quote     Quote
	Quoted    bool
	Terms     AccountTerms // for a quote written before the billing queue
	// VendorPoint is the vendor's charge point; Buy its price for the parts
	// sent (nil = no buying card priced it).
	VendorPoint string
	Buy         *Side
	// SubmitBundles is the parts SMS bundles paid for when the account is
	// charged on submit (Bundles.Cover at this answer); CorrBundles the
	// bundles' part of a difference in parts of a message charged at
	// acceptance (units taken for more parts, negative for fewer).
	SubmitBundles, CorrBundles []BundleUse
}

// Booking is events to book in one step. There are no once-only marks
// (Saleem, 29 Oct 2026): each moment happens once by itself — a message is
// queued once, taken by a vendor once (queues are taken, not leased), its
// receipt is handed once.
type Booking struct {
	Events []Event
}

// VendorEvents are what is booked when a vendor answers:
//   - the BUY side, at the vendor's charge point: every answer (submission)
//     or an accepted one (acceptance); delivery waits for the receipt;
//   - the SELL side of an account charged on submit, once per message, when
//     the vendor took it;
//   - for a message charged at acceptance, the difference when the vendor
//     was sent another number of parts than were counted then, once;
//   - for a message accepted before the billing queue (its quote not
//     booked), its acceptance events, once.
//
// When the sell and the buy side fall here together they are ONE event.
func VendorEvents(v VendorAnswer) []Booking {
	if v.Company == 0 {
		return nil
	}
	parts := v.SentParts
	if parts < 1 {
		parts = v.Segments
	}
	if parts < 1 {
		parts = 1
	}
	q := v.Quote
	var out []Booking
	cur, point, _ := q.TermsOf(v.Terms)
	if v.Quoted && !q.Booked && q.MT != nil {
		q.Cur, q.Point = cur, point
		if evs := AcceptEvents(Accepted{MsgID: v.MsgID, Company: v.Company, Account: v.Account, Vendor: v.Vendor,
			Sender: v.Sender, MsgType: v.MsgType, Model: v.Model, Parts: v.Segments, Quote: q}); len(evs) > 0 {
			out = append(out, Booking{Events: evs})
		}
	}
	mt := NewEvent(EventMT, v.MsgID, v.Company, v.Account, v.Vendor)
	mt.Sender, mt.MsgType = SenderOf(v.Sender), v.MsgType
	mt.Items, mt.Parts = 1, int64(parts)
	switch NormalVendorPoint(v.VendorPoint) {
	case VendorSubmission:
		mt.Buy = v.Buy
	case VendorAcceptance:
		if v.Accepted {
			mt.Buy = v.Buy
		}
	}
	// An unpriced message (no MT in its quote) books no money here, but the
	// units bundles paid for are booked all the same (19 Nov 2026).
	if v.Quoted && v.Accepted && (q.MT != nil || len(v.SubmitBundles) > 0 || len(v.CorrBundles) > 0) {
		switch point {
		case PointSubmit:
			mt.Sell = SellSide(q.chargeOrZero(parts-int(UnitsOf(v.SubmitBundles))), cur, v.Model, q.sellRateID()).With(q.MT.Conv())
			mt.Bundles = v.SubmitBundles
		case PointAcceptance:
			quoted := q.Parts
			if quoted < 1 {
				quoted = 1
			}
			if parts != quoted {
				d := NewEvent(EventMT, v.MsgID, v.Company, v.Account, v.Vendor)
				d.Sender, d.MsgType = mt.Sender, mt.MsgType
				d.Parts = int64(parts - quoted)
				// The parts paid as they go before and after: bundles paid
				// for some at acceptance (q.Bundles), and the difference's
				// own (v.CorrBundles). Without bundles, the price of the
				// parts sent less that of the parts quoted, as before.
				paidBefore := quoted - int(UnitsOf(q.Bundles))
				paidAfter := paidBefore + (parts - quoted) - int(UnitsOf(v.CorrBundles))
				if diff := RoundLedger(q.chargeOrZero(paidAfter) - q.chargeOrZero(paidBefore)); diff != 0 {
					d.Sell = &Side{Units: toUnits(diff), Currency: strings.ToUpper(cur), Model: v.Model, RateID: q.sellRateID(), Conv: q.MT.Conv()}
				}
				d.Bundles = v.CorrBundles
				if !d.Empty() {
					out = append(out, Booking{Events: []Event{d}})
				}
			}
		}
	}
	if !mt.Empty() {
		out = append(out, Booking{Events: []Event{mt}})
	}
	return out
}

// --- at a message's final -----------------------------------------------------

// BillNote is what a message's receipt still needs to book, worked out when
// the vendor took it and filed with the message's receipt facts (or read back
// from its record): only the amounts a later moment can book.
type BillNote struct {
	Model   string `json:"o,omitempty"`
	Cur     string `json:"c,omitempty"`
	Point   string `json:"pt,omitempty"`
	DLRMode string `json:"dm,omitempty"`
	Parts   int    `json:"p,omitempty"`
	// MT is the message's sell side for the parts sent (a delivery charge
	// point books it on delivery); DLR the fee of ONE receipt.
	MT     int64 `json:"mt,omitempty"`
	MTRate int64 `json:"mr,omitempty"`
	DLR    int64 `json:"d,omitempty"`
	DLRRt  int64 `json:"dr,omitempty"`
	// MTConv and DLRConv are how those two convert, fixed at acceptance
	// with their prices (27 Oct 2026); nil in a note made before.
	MTConv  *Conv `json:"mc,omitempty"`
	DLRConv *Conv `json:"dc,omitempty"`
	// Buy is the vendor's price for the parts sent, when the vendor charges
	// on delivery; DLRBuy its price of one receipt.
	VendorPoint string `json:"vp,omitempty"`
	Buy         *Side  `json:"b,omitempty"`
	DLRBuy      *Side  `json:"db,omitempty"`
	// Took says the vendor accepted it (a message charged on submit was
	// charged, so its receipt may be).
	Took bool `json:"t,omitempty"`
	// Sender is the message's sender (Event.Sender), so what its receipt
	// books is booked by it too (config/0182). "" in a note made before.
	Sender string `json:"sd,omitempty"`
	// MsgType is the message's transaction type (Event.MsgType), so what
	// its receipt books is booked by it too (config/0184). "" in a note
	// made before.
	MsgType string `json:"ty,omitempty"`
	// What a bundle looks at when a message charged on delivery is
	// delivered (SMS bundles, 18 Nov 2026): its account sender and its
	// network ("mcc:mnc"). "" in a note made before: such a message pays as
	// it goes.
	AcctSender string `json:"as,omitempty"`
	Net        string `json:"nw,omitempty"`
	// Cover says a message charged on delivery that no card priced (MT 0)
	// is still paid for by the bundles that cover it when it is delivered
	// (Saleem, 19 Nov 2026: a bundle covers a message whether or not a card
	// prices it). It keeps the note from being empty, so it is filed and its
	// final looks for a bundle. A note made before (or by an older engine)
	// has none: such a message uses no units.
	Cover bool `json:"cv,omitempty"`
	// NoBundle says the account pays from its balance only (bundle_use
	// balance_only, config/0192): no bundle pays for the message at its
	// delivery. A note made before (or by an older engine) has none.
	NoBundle bool `json:"nb,omitempty"`
}

// CoverOfNote is the cover request a note gives for its message's delivery.
func (n BillNote) CoverOfNote(company, account int64) CoverReq {
	mcc, mnc, _ := strings.Cut(n.Net, ":")
	return CoverReq{Company: company, Account: account, MsgType: n.MsgType, MCC: mcc, MNC: mnc,
		Sender: n.AcctSender, Parts: maxi(n.Parts, 1)}
}

// WithTerms fills what a note leaves out from the account's terms (a note
// made where the terms were not at hand).
func (n BillNote) WithTerms(t AccountTerms) BillNote {
	if n.Cur == "" {
		n.Cur = strings.ToUpper(t.Currency)
	}
	if n.Point == "" {
		n.Point = t.Point
	}
	n.Point = NormalPoint(n.Point)
	if n.DLRMode == "" {
		n.DLRMode = t.DLRMode
	}
	if n.Model == "" && t.Company != 0 {
		n.Model = t.ModelOf()
	}
	return n
}

// Empty reports a note with nothing left to book.
func (n BillNote) Empty() bool {
	return n.MT == 0 && n.DLR == 0 && n.Buy == nil && n.DLRBuy == nil && !n.Cover
}

// String is the note as it is filed; "" for an empty one.
func (n BillNote) String() string {
	if n.Empty() {
		return ""
	}
	b, err := json.Marshal(n)
	if err != nil {
		return ""
	}
	return string(b)
}

// ParseBillNote reads a filed note.
func ParseBillNote(s string) (BillNote, bool) {
	if s == "" {
		return BillNote{}, false
	}
	var n BillNote
	if json.Unmarshal([]byte(s), &n) != nil {
		return BillNote{}, false
	}
	return n, true
}

// NoteFor is the note of a message a vendor has taken: what its receipt may
// still book. buy and dlrBuy are the vendor's prices (nil = none).
func NoteFor(model string, q Quote, quoted bool, t AccountTerms, parts int, vendorPoint string, buy, dlrBuy *Side) BillNote {
	cur, point, dlrMode := q.TermsOf(t)
	n := BillNote{Model: model, Cur: strings.ToUpper(cur), Point: point, DLRMode: dlrMode, Parts: parts,
		VendorPoint: NormalVendorPoint(vendorPoint)}
	if quoted && q.BundleUse() == BalanceOnly {
		// The account pays from its balance only (config/0192): no bundle
		// pays for it at delivery, priced or not.
		n.NoBundle = true
	} else if quoted && q.MT == nil && point == PointDelivery {
		// No price: free as it goes, but a bundle that covers it when it
		// is delivered pays for it (19 Nov 2026).
		n.Cover = true
	}
	if quoted && q.MT != nil {
		if point == PointDelivery {
			n.MT, n.MTRate, n.MTConv = toUnits(q.ChargeFor(parts)), RateIDOf(q.MT.Detail, "sell"), q.MT.Conv()
		}
		if q.DLR != nil {
			n.DLR, n.DLRRt, n.DLRConv = toUnits(q.DLR.Charge), RateIDOf(q.DLR.Detail, "sell"), q.DLR.Conv()
		}
	}
	if n.VendorPoint == VendorDelivery {
		n.Buy = buy
	}
	n.DLRBuy = dlrBuy
	return n
}

// Final is a message's outcome at one of its final moments.
type Final struct {
	MsgID   string
	Company int64
	Account int64
	Vendor  int64
	// Sender is the message's sender (Event.Sender); "" = the note's.
	Sender string
	// MsgType is the message's transaction type (Event.MsgType); "" = the
	// note's.
	MsgType string
	Note    BillNote
	// Status is the final status at this moment (delivered, failed, expired).
	Status string
	// ToClient: this is the first final the client is given and it is sent
	// to the client (what decides the sell side and the receipt fee).
	ToClient bool
	// FromVendor: this is the vendor's own first final (what decides a buy
	// side charged on delivery, and the vendor's receipt).
	FromVendor bool
	// VendorTook says a vendor took the message (it carries a vendor id): a
	// message charged on submit was charged.
	VendorTook bool
	// Bundles is the parts SMS bundles paid for at delivery (an account
	// charged on delivery, Moments.CoverFinal): the sell side is then the
	// price of the other parts only.
	Bundles []BundleUse
}

// BundleDue says this final is the moment a bundle pays for its message: the
// client is told it was delivered and the account is charged on delivery —
// priced or not (Note.Cover, 19 Nov 2026) — unless the account pays from
// its balance only (Note.NoBundle, config/0192).
func (f Final) BundleDue() bool {
	return f.ToClient && f.Status == "delivered" && f.Note.Point == PointDelivery && (f.Note.MT != 0 || f.Note.Cover) &&
		!f.Note.NoBundle && f.Company != 0
}

// FinalEvents are what a message's final books:
//   - its sell side, charged on delivery, when the client is told delivered;
//   - the receipt fee (today's rule, Saleem 26 Oct): the first final the
//     client is given, when its message was charged, and only a delivered
//     one when the account says delivered_only;
//   - the vendor's side charged on delivery, when the vendor says delivered,
//     and the vendor's price of its receipt (assumption A1).
//
// The message's two sides are one event when they fall here together, and
// so are the receipt's.
func FinalEvents(f Final) []Booking {
	n := f.Note
	if f.Company == 0 {
		return nil
	}
	delivered := f.Status == "delivered"
	sender := f.Sender
	if sender == "" {
		sender = n.Sender
	}
	sender = SenderOf(sender)
	msgType := f.MsgType
	if msgType == "" {
		msgType = n.MsgType
	}
	var out []Booking
	mt := NewEvent(EventMT, f.MsgID, f.Company, f.Account, f.Vendor)
	mt.Sender, mt.MsgType = sender, msgType
	mt.Items, mt.Parts = 1, int64(maxi(n.Parts, 1))
	if f.ToClient && delivered && n.Point == PointDelivery && (n.MT != 0 || len(f.Bundles) > 0) {
		parts := int64(maxi(n.Parts, 1))
		payg := parts - UnitsOf(f.Bundles)
		switch {
		case n.MT == 0:
			// No price (Note.Cover): the bundles' units only, no money.
		case payg >= parts:
			mt.Sell = &Side{Units: n.MT, Currency: n.Cur, Model: n.Model, RateID: n.MTRate, Conv: n.MTConv}
		case payg > 0:
			// The price of the parts no bundle paid for: the note's price is
			// of every part, so it is shared out by parts.
			mt.Sell = &Side{Units: n.MT * payg / parts, Currency: n.Cur, Model: n.Model, RateID: n.MTRate, Conv: n.MTConv}
		}
		mt.Bundles = f.Bundles
	}
	if f.FromVendor && delivered && n.VendorPoint == VendorDelivery && n.Buy != nil {
		b := *n.Buy
		mt.Buy = &b
	}
	if !mt.Empty() {
		out = append(out, Booking{Events: []Event{mt}})
	}
	rc := NewEvent(EventDLR, f.MsgID, f.Company, f.Account, f.Vendor)
	rc.Sender, rc.MsgType = sender, msgType
	rc.Items = 1
	if f.ToClient && n.DLR != 0 && messageCharged(n.Point, f.Status, f.VendorTook || n.Took) &&
		!(n.DLRMode == "delivered_only" && !delivered) {
		rc.Sell = &Side{Units: n.DLR, Currency: n.Cur, Model: n.Model, RateID: n.DLRRt, Conv: n.DLRConv}
	}
	if f.FromVendor && n.DLRBuy != nil {
		b := *n.DLRBuy
		rc.Buy = &b
	}
	if !rc.Empty() {
		out = append(out, Booking{Events: []Event{rc}})
	}
	return out
}

// NoticeEvents is the fee of a progress receipt (the vendor's ENROUTE or
// ACCEPTD, or the gateway's own ACCEPTD) the client was sent: charged only
// when the account asked to be charged for every level (all_levels), for a
// message that was charged.
//
// A notice comes before the message's outcome is known: under a delivery
// charge point it is charged as the notice the client was sent; only a
// message charged on submit that no vendor took is known not to be charged.
func NoticeEvents(msgID string, company, account, vendor int64, n BillNote, vendorTook bool) []Booking {
	if company == 0 || n.DLRMode != "all_levels" || n.DLR == 0 || (n.Point == PointSubmit && !vendorTook) {
		return nil
	}
	e := NewEvent(EventDLR, msgID, company, account, vendor)
	e.Sender, e.MsgType = SenderOf(n.Sender), n.MsgType
	e.Items = 1
	e.Sell = &Side{Units: n.DLR, Currency: n.Cur, Model: n.Model, RateID: n.DLRRt, Conv: n.DLRConv}
	return []Booking{{Events: []Event{e}}}
}

// messageCharged says whether a message with this outcome was charged under
// its account's charge point: a receipt of a message that was not is free
// (go-live test 18 Oct, P9 C2/C3).
func messageCharged(point, status string, vendorTook bool) bool {
	switch NormalPoint(point) {
	case PointSubmit:
		return vendorTook
	case PointDelivery:
		return status == "delivered"
	}
	return true
}

func maxi(a, b int) int {
	if a > b {
		return a
	}
	return b
}

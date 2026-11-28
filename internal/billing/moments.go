package billing

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/monitor"
)

// Moments books the money of the moments a role sees away from the accept
// path (issues 3 and 18; Saleem, 26 Oct 2026): a vendor's answer, a
// message's final, a progress receipt the client was sent, an incoming
// message. It prices what is decided there (the vendor's side from the rate
// cards, the customer's from the message's quote), books it on the billing
// queue (Booker) and gives the record its price, so nothing is priced or
// charged after the fact. One per process; the vendor roles, the receipt
// path, retry, the re-route mover and the mo role share it.
type Moments struct {
	book  *Booker
	terms *Terms
	rater *Rater
	fx    *FXResolver
	logf  func(string, ...any)
	// bundles is the process's SMS bundles (SharedBundles); nil = none:
	// every message pays as it goes.
	bundles *Bundles

	mu       sync.Mutex
	kept     []keptBooking // refused by Redis before it ran: filed again
	keptFrom time.Time
	filing   bool

	booked atomic.Int64 // events booked
	lost   atomic.Int64 // bookings that failed in a way that cannot be retried safely

	// The bookers (bookAll): bookings handed over and not yet booked.
	in        chan handOver
	startOnce sync.Once
	waiting   atomic.Int64
}

// handOver is one moment's bookings handed to the bookers.
type handOver struct {
	company int64
	b       []Booking
}

// keptBooking is one booking that waits for Redis. moved: its balance step
// is done and only its events are left to queue.
type keptBooking struct {
	company int64
	b       Booking
	moved   bool
}

// keptMost is the most bookings kept in memory while Redis is away.
const keptMost = 200000

// NewMoments wires the moments of one process (b from dal.OpenBilling):
// balances on the live counters (the main Redis), the sell and buy queues on
// the deployment's queue, terms and rate cards from the store, read again
// while ctx lives. With no Redis, the balance of record and the queue of the
// SQL database (b.Book, one transaction a booking). No balances to book on
// or no store = no moments.
func NewMoments(ctx context.Context, b *dal.Billing, logf func(string, ...any)) *Moments {
	if !books(b) {
		return nil
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	m := newMoments(ctx, b, logf)
	m.rater, m.fx = NewRater(b.Store), NewFXResolver(b.Store).NoWait()
	m.rater.KeepHistory(RateHistory())
	go m.keepRates(ctx)
	return m
}

// NewMomentsBooking is NewMoments for a role that prices nothing itself — it
// books finals and messages no vendor took, from their quotes (the receipt
// role, retry, expiry, the re-route mover): no rate cards are read.
func NewMomentsBooking(ctx context.Context, b *dal.Billing, logf func(string, ...any)) *Moments {
	if !books(b) {
		return nil
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return newMoments(ctx, b, logf)
}

// books says b has somewhere to book on: the live balances (Redis), or the
// SQL database's balance book (no Redis), and the store.
func books(b *dal.Billing) bool {
	return b != nil && b.Store != nil && (b.Live != nil || (b.Book != nil && b.Queue != nil))
}

// bookerOf is the booker of b: on the live balances when it has them (Redis
// set), else on the SQL database's balance book.
//
// Either counts the process's postpaid credit limits (SharedCredit).
func bookerOf(b *dal.Billing) *Booker {
	var bk *Booker
	if b.Live != nil {
		bk = NewBooker(b.Live, b.Queue, b.Store, deployment.Owner(), LanesFromEnv())
	} else {
		bk = NewSQLBooker(b.Book, b.Queue, deployment.Owner(), LanesFromEnv())
	}
	bk.SetCredit(SharedCredit(b, nil))
	return bk
}

func newMoments(ctx context.Context, b *dal.Billing, logf func(string, ...any)) *Moments {
	m := &Moments{book: bookerOf(b), terms: NewTerms(b.Store), logf: logf, bundles: SharedBundles(b, logf)}
	allMu.Lock()
	all = append(all, m)
	allMu.Unlock()
	go m.terms.Run(ctx, logf)
	// On this process's status: what it booked, and what waits on the
	// deployment's billing queue — seen even when no db-worker reports.
	monitor.AddSection("billing_events", func() any {
		out := m.Section()
		c, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if n, oldest, err := m.book.Waiting(c); err == nil {
			out["waiting"], out["oldest_ms"] = n, oldest
		}
		return out
	})
	return m
}

// RateHistory is YAKU_RATE_HISTORY_HOURS (72): how long replaced rate
// versions are kept, so a message is priced by the rates of its accept time.
func RateHistory() time.Duration {
	h := 72
	if v, err := strconv.Atoi(os.Getenv("YAKU_RATE_HISTORY_HOURS")); err == nil && v >= 0 {
		h = v
	}
	return time.Duration(h) * time.Hour
}

// keepRates reads the rate cards now, again when they change (a small read
// every 30 s), and in full every 5 minutes.
func (m *Moments) keepRates(ctx context.Context) {
	if err := m.rater.Reload(ctx); err != nil {
		m.logf("rate cards for billing: %v (tried again every 2 s)", err)
		m.rater.KeepTrying(ctx, 2*time.Second, m.logf)
	}
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for n := 1; ; n++ {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		var err error
		if n%10 == 0 {
			err = m.rater.Reload(ctx)
		} else {
			_, err = m.rater.ReloadIfChanged(ctx)
		}
		if err != nil && ctx.Err() == nil {
			m.logf("rate cards for billing: %v (the last ones read are kept)", err)
		}
	}
}

// Terms is the terms this process books by.
func (m *Moments) Terms() *Terms {
	if m == nil {
		return nil
	}
	return m.terms
}

// VendorAnswered is the moment a vendor answered a submit of msg (accepted
// or not; a timeout is not accepted): the record gets its price
// (msg.Priced), the events decided here are booked (VendorEvents), and the
// note of what its receipt may still book is returned (for its receipt facts).
//
// A message with no quote (accepted by a gateway with no prices wired —
// none since 13 Oct 2026) is priced for its record and books nothing.
func (m *Moments) VendorAnswered(ctx context.Context, msg *model.Message, vendorID int64, accepted bool) BillNote {
	if m == nil || msg == nil || msg.Direction == model.DirectionMO {
		return BillNote{}
	}
	if m.rater == nil {
		return m.Unsent(ctx, msg) // a role that prices nothing (NewMomentsBooking)
	}
	return m.answered(ctx, msg, vendorID, accepted, true)
}

// PriceOnly is VendorAnswered without the booking: msg gets the price its
// record and its receipt facts carry, and nothing is booked. The parts of a
// long message sent as several PDUs have their receipt facts filed as each
// part is answered, before the message is decided (smppvendor
// onSubmitResp); without this their facts carried no note and the message's
// final booked no receipt fee (BUG-RR-01, 2 Nov 2026).
func (m *Moments) PriceOnly(ctx context.Context, msg *model.Message, vendorID int64, accepted bool) BillNote {
	if m == nil || msg == nil || msg.Direction == model.DirectionMO || m.rater == nil {
		return BillNote{}
	}
	return m.answered(ctx, msg, vendorID, accepted, false)
}

// answered prices msg as its vendor's answer does, and books what that
// answer decides when book is set.
func (m *Moments) answered(ctx context.Context, msg *model.Message, vendorID int64, accepted, book bool) BillNote {
	t := m.terms.Account(msg.AccountID)
	company := msg.CompanyID
	if company == 0 {
		company = t.Company
	}
	q, quoted := ParseQuote(msg.Quote)
	// A rule or card saved just before the message was accepted: the
	// accepting role read it (the Admin API nudged it), this role may not
	// have yet (NEWA-F5).
	m.rater.CatchUp(ctx, q.RV)
	cur, _, _ := q.TermsOf(t)
	parts := msg.SentParts
	if parts < 1 {
		parts = msg.Segments
	}
	if parts < 1 {
		parts = 1
	}
	mdl := msg.BillingModel
	if mdl == "" {
		mdl = t.ModelOf()
	}
	at := time.Time{}
	if RateHistory() > 0 {
		at = AcceptedAt(msg.ID)
	}
	rated := m.rater.RateFull(ctx, msg.RouteID, msg.Destination, msg.MCC, msg.MNC, parts, RateOpts{
		CompanyCurrency: cur, CompanyID: company, FX: m.fx, BuySegments: parts, VendorID: vendorID, At: at,
		DefaultSellCard: t.MTCardFor(msg.MsgType), MsgType: msg.MsgType, Sender: msg.AccountSender(),
		SenderCard: t.MTSenderCard(msg.AccountSender()), SentSender: msg.Sender})
	var buy *Side
	if rated.Buy != nil {
		buy = BuySide(*rated.Buy, rated.BuyCurrency, RateIDOf([]byte(rated.Detail), "buy")).With(BuyConvOf(rated))
	}
	var dlrBuy *Side
	if rc := m.rater.RateFull(ctx, msg.RouteID, msg.Destination, msg.MCC, msg.MNC, 1, RateOpts{
		CompanyCurrency: cur, CompanyID: company, FX: m.fx, BuySegments: 1, VendorID: vendorID, At: at, DLR: true,
		Sender: msg.AccountSender()}); rc.Buy != nil {
		dlrBuy = BuySide(*rc.Buy, rc.BuyCurrency, RateIDOf([]byte(rc.Detail), "buy")).With(BuyConvOf(rc))
	}
	vp := m.terms.VendorPoint(vendorID)
	rec := rated
	mark := ChargeMark{Model: mdl}
	// SMS bundles (18 Nov 2026): what bundles pay for at this answer — the
	// message of an account charged on submit, or the bundles' part of a
	// difference in parts of one charged at acceptance. Taken only when the
	// answer is booked.
	// A message no card priced is covered too (Saleem, 19 Nov 2026: "if
	// bundle is there and active use bundle limits first then consume
	// balance"): its units are booked with no money.
	var subUses, corrUses []BundleUse
	if book && quoted && accepted && company != 0 {
		_, point, _ := q.TermsOf(t)
		subUses, corrUses = m.answerBundles(ctx, msg, company, point, q, parts)
	}
	if quoted {
		rec = q.MT.OnRating(rated, parts, q.Parts)
		_, point, _ := q.TermsOf(t)
		var uses []BundleUse
		switch point {
		case PointAcceptance:
			uses = append(append(uses, q.Bundles...), corrUses...)
		case PointSubmit:
			uses = subUses
		}
		rec.Detail = withQuoteDetail(rated.Detail, q, point, parts, uses)
		if q.MT != nil {
			switch {
			case point == PointAcceptance:
				mark.MT, mark.Held = q.ChargeFor(parts), q.Held
				if len(q.Bundles) > 0 || len(corrUses) > 0 {
					mark.MT = q.chargeOrZero(parts - int(UnitsOf(q.Bundles)+UnitsOf(corrUses)))
				}
			case point == PointSubmit && accepted:
				mark.MT = q.chargeOrZero(parts - int(UnitsOf(subUses)))
			}
			if q.HLR != nil {
				mark.HLR = RoundLedger(q.HLR.Charge)
			}
		}
	}
	note := NoteFor(mdl, q, quoted, t, parts, vp, buy, dlrBuy)
	note.Took = accepted
	note.Sender = SenderOf(msg.Sender)
	note.MsgType = model.MsgTypeOf(msg.MsgType)
	note.AcctSender, note.Net = msg.AccountSender(), NetOf(msg.MCC, msg.MNC)
	if !note.Empty() {
		mark.Note = &note
	}
	msg.Priced = &model.Priced{Buy: rec.Buy, Sell: rec.Sell, Currency: rec.Currency, Detail: rec.Detail, Charge: mark.String()}
	if book && quoted && company != 0 {
		m.bookAll(ctx, company, VendorEvents(VendorAnswer{MsgID: msg.ID, Company: company, Account: msg.AccountID,
			Vendor: vendorID, Sender: msg.Sender, MsgType: model.MsgTypeOf(msg.MsgType), Model: mdl, Segments: msg.Segments, SentParts: parts, Accepted: accepted,
			Quote: q, Quoted: true, Terms: t, VendorPoint: vp, Buy: buy, SubmitBundles: subUses, CorrBundles: corrUses}))
	}
	return note
}

// NetOf is a network as a note keeps it ("mcc:mnc"; "" = not known).
func NetOf(mcc, mnc string) string {
	if mcc == "" {
		return ""
	}
	return mcc + ":" + mnc
}

// answerBundles is what bundles pay for at a vendor's accepted answer: the
// message's parts when its account is charged on submit (sub), or the
// bundles' part of a difference in parts of a message charged at acceptance
// (corr: units taken for parts sent above those counted, units given back —
// negative — for fewer: the parts paid as they go are given back first, then
// the bundles', the last bundle first). The record's mark is set for a
// message charged on submit.
//
// How the account pays (config/0192): balance_only uses no bundle here;
// bundle_only was covered whole at acceptance (its quote's point), so only
// a difference in parts moves units — more parts are covered as far as the
// bundles go and the rest is NOT charged (such an account never pays money
// for an MT; Claude's choice, 19 Nov 2026), fewer give units back.
func (m *Moments) answerBundles(ctx context.Context, msg *model.Message, company int64, point string, q Quote, parts int) (sub, corr []BundleUse) {
	if m.bundles == nil || q.BundleUse() == BalanceOnly {
		return nil, nil
	}
	switch point {
	case PointSubmit:
		sub, _ = m.bundles.Cover(ctx, CoverOf(msg, company, parts))
		msg.Bundle = MarkOf(sub, model.BundleAtSubmit)
		return sub, nil
	case PointAcceptance:
		quoted := q.Parts
		if quoted < 1 {
			quoted = 1
		}
		switch {
		case parts > quoted && len(q.Bundles) > 0:
			// More parts than counted: a bundle that paid for the message
			// pays for the rest as far as it goes (a message that paid as it
			// went keeps paying so).
			corr, _ = m.bundles.Cover(ctx, CoverOf(msg, company, parts-quoted))
		case parts < quoted && len(q.Bundles) > 0:
			back := int64(quoted-parts) - int64(quoted-int(UnitsOf(q.Bundles)))
			var give []BundleUse
			for i := len(q.Bundles) - 1; i >= 0 && back > 0; i-- {
				u := min(back, q.Bundles[i].Units)
				if u <= 0 {
					continue
				}
				give = append(give, BundleUse{ID: q.Bundles[i].ID, Units: u})
				corr = append(corr, BundleUse{ID: q.Bundles[i].ID, Units: -u})
				back -= u
			}
			m.bundles.Give(ctx, give)
		}
	}
	return nil, corr
}

// CoverFinal is what bundles pay for at a message's final when its account
// is charged on delivery and the client is told it was delivered (dlr's
// finalBill): f.Bundles is set from the bundles that cover it.
func (m *Moments) CoverFinal(ctx context.Context, f *Final) {
	if m == nil || m.bundles == nil || f == nil || !f.BundleDue() || len(f.Bundles) > 0 {
		return
	}
	f.Bundles, _ = m.bundles.Cover(ctx, f.Note.CoverOfNote(f.Company, f.Account))
}

// GiveBackUnbooked gives back the bundle units of bookings that were worked
// out and will not be booked (a receipt that did not close its message, an
// MO that could not be taken in).
func (m *Moments) GiveBackUnbooked(ctx context.Context, bs []Booking) {
	if m == nil || m.bundles == nil {
		return
	}
	var give []BundleUse
	for _, b := range bs {
		for _, e := range b.Events {
			for _, u := range e.Bundles {
				if u.Units > 0 {
					give = append(give, u)
				}
			}
		}
	}
	m.bundles.Give(ctx, give)
}

// Bundles is this process's SMS bundles (nil = none).
func (m *Moments) Bundles() *Bundles {
	if m == nil {
		return nil
	}
	return m.bundles
}

// NoteOf reads the note a record's charge carries ("" = none).
func NoteOf(charge string) (BillNote, bool) {
	m, ok := ParseChargeMark(charge)
	if !ok || m.Note == nil {
		return BillNote{}, false
	}
	return *m.Note, true
}

// Book books bookings of one company (the receipt path's, dlr.Biller): kept
// and filed again when Redis refused them before running them.
func (m *Moments) Book(ctx context.Context, company int64, bs []Booking) {
	if m == nil || company == 0 {
		return
	}
	m.bookAll(ctx, company, bs)
}

// Final is the moment a message's final is known: what FinalEvents decides
// is booked.
func (m *Moments) Final(ctx context.Context, f Final) {
	if m == nil || f.Company == 0 || f.Note.Empty() {
		return
	}
	m.bookAll(ctx, f.Company, FinalEvents(f))
}

// Notice is the moment a progress receipt was sent to the client.
func (m *Moments) Notice(ctx context.Context, msgID string, company, account, vendor int64, n BillNote) {
	if m == nil || company == 0 {
		return
	}
	m.bookAll(ctx, company, NoticeEvents(msgID, company, account, vendor, n, n.Took))
}

// MOIn is the moment an incoming message is taken: PriceMO, then its money
// booked at once.
func (m *Moments) MOIn(ctx context.Context, msg *model.Message) {
	company, bs := m.PriceMO(ctx, msg)
	m.Book(ctx, company, bs)
}

// PriceMO prices an incoming message by the account's incoming-message card
// at the rates of now and gives it its record's price (msg.Priced), and
// returns what it books — its sell side, and a buy side when a buying card
// prices it — for the caller to book once the message is taken in. An
// incoming message has no quote and no charge point. Priced BEFORE it is
// queued, so whichever writes its record — the intake, or its delivery when
// the client takes it first — writes the price.
func (m *Moments) PriceMO(ctx context.Context, msg *model.Message) (int64, []Booking) {
	if m == nil || msg == nil || m.rater == nil {
		return 0, nil
	}
	t := m.terms.Account(msg.AccountID)
	company := msg.CompanyID
	if company == 0 {
		company = t.Company
	}
	parts := msg.Segments
	if parts < 1 {
		parts = 1
	}
	rated := m.rater.RateFull(ctx, msg.RouteID, msg.Destination, msg.MCC, msg.MNC, parts, RateOpts{
		CompanyCurrency: t.Currency, CompanyID: company, FX: m.fx, VendorID: msg.VendorID,
		// Its short code's type (config/0183) and cards (config/0194): the
		// short code is the message's destination.
		DefaultSellCard: t.MOCardFor(msg.MsgType), MsgType: msg.MsgType, Sender: msg.Destination,
		SenderCard: t.MOSenderCard(msg.Destination), SentSender: msg.Destination})
	mdl := t.ModelOf()
	mark := ChargeMark{Model: mdl}
	e := NewEvent(EventMO, msg.ID, company, msg.AccountID, msg.VendorID)
	// An incoming message's sender is the short code it came in on (its
	// destination), as summary_mo.sender_id keeps it.
	e.Sender = SenderOf(msg.Destination)
	// Its transaction type is its short code's (mo.Service stamps it).
	e.MsgType = model.MsgTypeOf(msg.MsgType)
	e.Items, e.Parts = 1, int64(parts)
	// SMS bundles that cover incoming messages pay for its parts first —
	// priced by a card or not (Saleem, 19 Nov 2026): taken now; the caller
	// books it once it is taken in, or gives the units back
	// (GiveBackUnbooked).
	//
	// How the account pays (config/0192): balance_only uses no bundle;
	// bundle_only takes units only when its bundles cover every part, and
	// is never charged money — an incoming message no bundle covers in full
	// is delivered and not charged (the units of a part cover go back).
	use := NormalBundleUse(t.BundleUse)
	var uses []BundleUse
	payg := parts
	if company != 0 && m.bundles != nil && use != BalanceOnly {
		uses, payg = m.bundles.Cover(ctx, CoverOf(msg, company, parts))
		if use == BundleOnly && payg > 0 {
			m.bundles.Give(ctx, uses)
			uses, payg = nil, parts
		}
		if len(uses) > 0 {
			e.Bundles = uses
			msg.Bundle = MarkOf(uses, model.BundleAtAcceptance)
		}
	}
	if use == BundleOnly {
		rated = (*Price)(nil).OnRating(rated, parts, parts) // no money, whatever a card says
		rated.Detail = bundleOnlyDetail(rated.Detail, uses, parts)
	}
	if sc := rated.SellCharge; sc != nil && *sc > 0 {
		charge := *sc
		if len(uses) > 0 {
			charge = RoundLedger(charge * float64(payg) / float64(parts))
		}
		mark.MO = RoundLedger(charge)
		e.Sell = SellSide(charge, t.Currency, mdl, RateIDOf([]byte(rated.Detail), "sell")).With(SellConvOf(rated))
	}
	if rated.Buy != nil {
		e.Buy = BuySide(*rated.Buy, rated.BuyCurrency, RateIDOf([]byte(rated.Detail), "buy")).With(BuyConvOf(rated))
	}
	msg.Priced = &model.Priced{Buy: rated.Buy, Sell: rated.Sell, Currency: rated.Currency, Detail: rated.Detail, Charge: mark.String()}
	if company == 0 || e.Empty() {
		return company, nil
	}
	return company, []Booking{{Events: []Event{e}}}
}

// bookAll hands bookings to this process's bookers, off the caller's
// goroutine: a vendor role books on the goroutine that reads its vendor's
// answers, and a round trip to Redis there would slow the reading. Up to
// bookBatch waiting bookings go to Redis in one round trip (BookMany), each
// still one step of its own. A hand-over that is full books on the caller's
// goroutine.
func (m *Moments) bookAll(ctx context.Context, company int64, bs []Booking) {
	if len(bs) == 0 {
		return
	}
	m.startBookers()
	m.waiting.Add(1)
	select {
	case m.in <- handOver{company: company, b: bs}:
	default:
		m.bookNow([]handOver{{company: company, b: bs}})
		m.waiting.Add(-1)
	}
}

// The hand-over to the bookers.
const (
	bookHandOver = 100000 // bookings waiting for a booker
	bookBatch    = 256    // bookings sent to Redis in one round trip
	bookers      = 4
)

func (m *Moments) startBookers() {
	m.startOnce.Do(func() {
		m.in = make(chan handOver, bookHandOver)
		for i := 0; i < bookers; i++ {
			go func() {
				for first := range m.in {
					batch := []handOver{first}
				more:
					for len(batch) < bookBatch {
						select {
						case k := <-m.in:
							batch = append(batch, k)
						default:
							break more
						}
					}
					m.bookNow(batch)
					m.waiting.Add(-int64(len(batch)))
				}
			}()
		}
	})
}

// bookNow books a batch: the balances in one round trip to the main Redis,
// the events in one to the local Redis (BookMany). It keeps what Redis
// refused before running it and files it again until Redis takes it. Events
// left after their balance moved are always kept: queueing them again is
// safe. A balance deduction that may have run (a timeout once the command
// was sent) is not tried again — it could deduct twice — and is said loudly.
func (m *Moments) bookNow(batch []handOver) {
	m.mu.Lock()
	behind := len(m.kept) > 0
	m.mu.Unlock()
	if behind {
		// Redis was away a moment ago: behind what waits, in order.
		for _, k := range batch {
			for _, b := range k.b {
				m.keep(k.company, b, false)
			}
		}
		return
	}
	var items []Item
	var of []int // items[j] belongs to batch[of[j]]
	for i, k := range batch {
		for _, b := range k.b {
			items = append(items, Item{Company: k.company, Booking: b})
			of = append(of, i)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	errs := m.book.BookMany(ctx, items)
	cancel()
	for j, err := range errs {
		k := batch[of[j]]
		switch {
		case err == nil:
			m.booked.Add(int64(len(items[j].Booking.Events)))
		case balanceMoved(err):
			m.keep(k.company, items[j].Booking, true)
		case m.notSent(err):
			m.keep(k.company, items[j].Booking, false)
		default:
			m.lost.Add(1)
			m.logf("BILLING EVENTS MAY BE LOST (company %d, msg %s): %v — not tried again, it may have been booked",
				k.company, firstMsg(items[j].Booking), err)
		}
	}
}

func firstMsg(b Booking) string {
	if len(b.Events) > 0 {
		return b.Events[0].Msg
	}
	return ""
}

// Drain waits until every booking handed over in this process is booked or
// kept, at most d — for a role that is stopping.
func (m *Moments) Drain(d time.Duration) {
	if m == nil {
		return
	}
	until := time.Now().Add(d)
	for m.waiting.Load() > 0 && time.Now().Before(until) {
		time.Sleep(10 * time.Millisecond)
	}
}

func (m *Moments) keep(company int64, b Booking, moved bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.kept) >= keptMost {
		m.lost.Add(1)
		m.logf("BILLING EVENTS LOST (company %d): %d bookings already wait for Redis", company, len(m.kept))
		return
	}
	if len(m.kept) == 0 {
		m.keptFrom = time.Now()
		m.logf("billing events are kept in memory until Redis takes them")
	}
	m.kept = append(m.kept, keptBooking{company: company, b: b, moved: moved})
	if !m.filing {
		m.filing = true
		go m.fileKept()
	}
}

// fileKept files the kept bookings, in order, until none is left.
func (m *Moments) fileKept() {
	var lastSaid time.Time
	for {
		m.mu.Lock()
		if len(m.kept) == 0 {
			m.filing = false
			m.mu.Unlock()
			return
		}
		k := m.kept[0]
		m.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		var err error
		if k.moved {
			err = m.book.Queue(ctx, k.company, k.b.Events)
		} else {
			err = m.book.Book(ctx, k.company, k.b.Events)
		}
		cancel()
		if err != nil && balanceMoved(err) {
			// The balance moved on this try; only the events are left.
			m.mu.Lock()
			m.kept[0].moved = true
			m.mu.Unlock()
		}
		if err != nil && (k.moved || balanceMoved(err) || m.notSent(err)) {
			if time.Since(lastSaid) > 30*time.Second {
				lastSaid = time.Now()
				m.mu.Lock()
				n := len(m.kept)
				m.mu.Unlock()
				m.logf("billing events: %d booking(s) wait for Redis: %v", n, err)
			}
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if err != nil {
			m.lost.Add(1)
			m.logf("BILLING EVENTS MAY BE LOST (company %d): %v", k.company, err)
		} else {
			m.booked.Add(int64(len(k.b.Events)))
		}
		m.mu.Lock()
		m.kept = m.kept[1:]
		if len(m.kept) == 0 {
			m.logf("billing events: Redis took every kept booking (%s after the first)", time.Since(m.keptFrom).Round(time.Second))
		}
		m.mu.Unlock()
	}
}

// Every Moments of this process, for DrainAll.
var (
	allMu sync.Mutex
	all   []*Moments
)

// DrainAll waits until the bookings handed over in this process are booked
// (or kept), at most d in all: called when a role stops, so its last
// moments' money is not left in memory.
func DrainAll(d time.Duration) {
	allMu.Lock()
	ms := append([]*Moments(nil), all...)
	allMu.Unlock()
	until := time.Now().Add(d)
	for _, m := range ms {
		m.Drain(time.Until(until))
	}
}

// Section is this process's booking on its status (billing_events).
func (m *Moments) Section() map[string]any {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	kept := len(m.kept)
	m.mu.Unlock()
	out := map[string]any{"booked": m.booked.Load(), "kept": kept, "maybe_lost": m.lost.Load(),
		"handed_over": m.waiting.Load(), "terms_loaded": m.terms.Loaded()}
	if m.rater != nil {
		out["rates_loaded"] = m.rater.Loaded()
	}
	return out
}

// notSent says Redis certainly did not run the booking: it was refused
// before it was sent, or refused whole (the live store's own reading of the
// error, dal.LiveBalances.Unsent).
func (m *Moments) notSent(err error) bool {
	if err == nil {
		return false
	}
	return m.book.unsent(err)
}

// WithQuoteDetail puts the selling side that was fixed at acceptance into a
// record's audit JSON, in place of whatever the cards say now: the card and
// rate that priced it and the exchange rate used (summary_mt reads
// $.sell.rate_id), and a line saying where the price came from.
func WithQuoteDetail(detail string, q Quote) string {
	_, point, _ := q.TermsOf(AccountTerms{})
	return withQuoteDetail(detail, q, point, q.Parts, q.Bundles)
}

// withQuoteDetail is WithQuoteDetail with what bundles paid for at the
// message's charge point (uses; nil = none yet) and the parts sent: a
// message no card priced that a bundle covered says so, not "not charged"
// (19 Nov 2026).
func withQuoteDetail(detail string, q Quote, point string, parts int, uses []BundleUse) string {
	m := map[string]any{}
	if detail != "" {
		if json.Unmarshal([]byte(detail), &m) != nil {
			m = map[string]any{}
		}
	}
	delete(m, "sell")
	delete(m, "fx")
	delete(m, "not_priced")
	note := map[string]any{"at": "acceptance", "parts": q.Parts}
	units := UnitsOf(uses)
	if units > 0 {
		note["bundle_id"], note["bundle_units"] = uses[0].ID, units
	}
	if parts < 1 {
		parts = 1
	}
	if q.MT == nil && q.BundleUse() == BundleOnly {
		// A bundle_only account (config/0192): never money; the units were
		// taken at acceptance (and for parts sent above those counted, as
		// far as the bundles went).
		note["price"] = "none: the account pays with bundles only"
		if units >= int64(parts) {
			note["note"] = fmt.Sprintf("the account pays with bundles only: covered by %s (%d unit(s)), no money taken", bundleNames(uses), units)
		} else {
			note["note"] = fmt.Sprintf("the account pays with bundles only: %d of its %d part(s) covered by %s, the other part(s) are not charged",
				units, parts, bundleNames(uses))
		}
	} else if q.MT == nil {
		note["price"] = "none"
		switch {
		case units > 0 && units >= int64(parts):
			note["note"] = fmt.Sprintf("no rate priced this message when it was accepted; covered by %s (%d unit(s)), no money taken",
				bundleNames(uses), units)
		case units > 0:
			note["note"] = fmt.Sprintf("no rate priced this message when it was accepted; %d of its %d part(s) covered by %s, the other part(s) are not charged",
				units, parts, bundleNames(uses))
		case NormalPoint(point) == PointDelivery && q.BundleUse() != BalanceOnly:
			note["note"] = "no rate priced this message when it was accepted: a bundle that covers it when it is delivered pays for it, else it is not charged"
		default:
			note["note"] = "no rate priced this message when it was accepted, so it is not charged"
		}
	} else {
		var qd map[string]any
		if len(q.MT.Detail) > 0 && json.Unmarshal(q.MT.Detail, &qd) == nil {
			if v, ok := qd["sell"]; ok {
				m["sell"] = v
			}
			if v, ok := qd["fx"]; ok {
				m["fx"] = v
			}
		}
		if q.Held {
			note["price"] = "taken at acceptance"
		} else {
			note["price"] = "fixed at acceptance"
		}
	}
	m["quote"] = note
	b, err := json.Marshal(m)
	if err != nil {
		return detail
	}
	return string(b)
}

// bundleNames is the bundles of uses as a record's note names them
// ("bundle #12", "bundles #12, #14").
func bundleNames(uses []BundleUse) string {
	var ids []string
	seen := map[int64]bool{}
	for _, u := range uses {
		if u.Units > 0 && !seen[u.ID] {
			seen[u.ID] = true
			ids = append(ids, "#"+strconv.FormatInt(u.ID, 10))
		}
	}
	if len(ids) == 1 {
		return "bundle " + ids[0]
	}
	return "bundles " + strings.Join(ids, ", ")
}

// Unsent is the moment a message leaves without any vendor having taken it
// (it expired in our queue, ran out of tries, had no route left): its record
// gets its price (the customer's side, from its quote), a message accepted
// before the billing queue gets its acceptance events, and the note of what
// its final may still book is returned.
func (m *Moments) Unsent(ctx context.Context, msg *model.Message) BillNote {
	if m == nil || msg == nil || msg.Direction == model.DirectionMO {
		return BillNote{}
	}
	t := m.terms.Account(msg.AccountID)
	company := msg.CompanyID
	if company == 0 {
		company = t.Company
	}
	q, quoted := ParseQuote(msg.Quote)
	if !quoted {
		return BillNote{}
	}
	cur, point, _ := q.TermsOf(t)
	parts := msg.Segments
	if parts < 1 {
		parts = 1
	}
	mdl := msg.BillingModel
	if mdl == "" {
		mdl = t.ModelOf()
	}
	if !q.Booked && q.MT != nil && company != 0 {
		q2 := q
		q2.Cur, q2.Point = cur, point
		if evs := AcceptEvents(Accepted{MsgID: msg.ID, Company: company, Account: msg.AccountID, Vendor: msg.VendorID,
			Model: mdl, Parts: parts, Quote: q2}); len(evs) > 0 {
			m.bookAll(ctx, company, []Booking{{Events: evs}})
		}
	}
	rec := q.MT.OnRating(Rated{}, parts, q.Parts)
	var uses []BundleUse
	if point == PointAcceptance {
		uses = q.Bundles
	}
	rec.Detail = withQuoteDetail("", q, point, parts, uses)
	mark := ChargeMark{Model: mdl}
	if q.MT != nil {
		if point == PointAcceptance {
			mark.MT, mark.Held = q.ChargeFor(parts), q.Held
		}
		if q.HLR != nil {
			mark.HLR = RoundLedger(q.HLR.Charge)
		}
	}
	note := NoteFor(mdl, q, true, t, parts, "", nil, nil)
	if !note.Empty() {
		mark.Note = &note
	}
	msg.Priced = &model.Priced{Sell: rec.Sell, Currency: rec.Currency, Detail: rec.Detail, Charge: mark.String()}
	return note
}

// GiveBackRefused gives back what a message refused at submission was
// charged when it was accepted (issue 22: its validity ended, or its tries
// ran out, before any vendor took it — a refusal is not charged). Only the
// message's own price taken at acceptance: a lookup it had was made. Once per
// message (a message is refused once); nothing for a message charged later than
// acceptance, which was never charged. Call it after Unsent, which books the
// acceptance of a message accepted before the billing queue.
func (m *Moments) GiveBackRefused(ctx context.Context, msg model.Message) {
	if m == nil || msg.Direction == model.DirectionMO {
		return
	}
	t := m.terms.Account(msg.AccountID)
	company := msg.CompanyID
	if company == 0 {
		company = t.Company
	}
	q, quoted := ParseQuote(msg.Quote)
	// A message no card priced has nothing to give back but the units
	// bundles paid for (19 Nov 2026).
	if !quoted || (q.MT == nil && len(q.Bundles) == 0) || company == 0 {
		return
	}
	cur, point, _ := q.TermsOf(t)
	if NormalPoint(point) != PointAcceptance {
		return
	}
	parts := msg.Segments
	if parts < 1 {
		parts = 1
	}
	mdl := msg.BillingModel
	if mdl == "" {
		mdl = t.ModelOf()
	}
	q.Cur, q.Point = cur, point
	var back []Event
	for _, e := range AcceptEvents(Accepted{MsgID: msg.ID, Company: company, Account: msg.AccountID, Vendor: msg.VendorID,
		Sender: msg.Sender, MsgType: model.MsgTypeOf(msg.MsgType), Model: mdl, Parts: parts, Quote: q, Bundles: q.Bundles}) {
		if e.Kind == EventMT {
			back = append(back, e.Negated())
		}
	}
	if len(back) > 0 {
		m.bookAll(ctx, company, []Booking{{Events: back}})
	}
	// The bundle units it took at acceptance go back too (SMS bundles).
	if m.bundles != nil && len(q.Bundles) > 0 {
		m.bundles.Give(ctx, q.Bundles)
	}
}

// bundleOnlyDetail is the audit JSON of an incoming message of a bundle_only
// account (config/0192): no selling side, and a line saying what paid.
func bundleOnlyDetail(detail string, uses []BundleUse, parts int) string {
	m := map[string]any{}
	if detail != "" && json.Unmarshal([]byte(detail), &m) != nil {
		m = map[string]any{}
	}
	delete(m, "sell")
	delete(m, "fx")
	if UnitsOf(uses) > 0 {
		m["bundle"] = fmt.Sprintf("the account pays with bundles only: covered by %s (%d unit(s)), no money taken", bundleNames(uses), UnitsOf(uses))
	} else {
		m["bundle"] = fmt.Sprintf("the account pays with bundles only and no bundle covered its %d part(s): delivered and not charged", max(parts, 1))
	}
	b, err := json.Marshal(m)
	if err != nil {
		return detail
	}
	return string(b)
}

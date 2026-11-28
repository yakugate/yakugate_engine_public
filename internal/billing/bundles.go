package billing

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/netcode"
)

// SMS bundles (customer scope, the PO via Saleem 18 Nov 2026).
//
// A bundle is a quantity of SMS parts (plus bonus units) a company buys; it
// belongs to the company and is shared by its accounts, or is limited to one
// account. A message's parts are taken from the bundles that cover it at the
// moment its money would be taken — its account's charge point (acceptance,
// submission or delivery) — and only the parts no bundle covers are charged
// at the rate card (pay as you go). A message that never reaches its charge
// point uses nothing. Order: the account's own bundles first, then the
// company's; within each, the soonest expiry first.
//
// A bundle covers a message by its transaction type (any | transactional |
// promotional: the type stamped at acceptance), its direction (MT, MO or
// both), its network (any, or a list of MCC/MNC) and its sender (any, or a
// list: an MT's account sender, an MO's short code).
//
// A bundle covers a message whether or not a rate prices it (Saleem, 19 Nov
// 2026: "if bundle is there and active use bundle limits first then consume
// balance"; this replaced Claude's reading of 18 Nov that only a priced
// message used units). The parts no bundle covers are as before: priced by
// a card when one prices them, else sent and not charged (D-130, PF-01).
//
// The units left are a live counter per bundle on the main Redis (dal
// LiveBundles: bdl:<id>, one script a use), seeded from the config store
// (units_total - units_used) and booked back by the DB worker, which adds the
// events' units to bundles.units_used. Without Redis the row is the counter
// (BundleStore.TakeUnits, under its row lock) and the DB worker leaves
// units_used alone.

// BundleUse is the units one bundle paid for, on a money event (Event.Bundles)
// and a quote (Quote.Bundles): ID the bundle, Units the units it gave (a
// correction's are negative), Left what it had left right after.
type BundleUse struct {
	ID    int64 `json:"i"`
	Units int64 `json:"u"`
	Left  int64 `json:"l,omitempty"`
}

// UnitsOf is the units of every use.
func UnitsOf(us []BundleUse) int64 {
	var n int64
	for _, u := range us {
		n += u.Units
	}
	return n
}

// MarkOf is a record's bundle columns for the uses of one charge point (nil
// = none): the first bundle, every unit, what the last one used had left.
func MarkOf(us []BundleUse, at string) *model.BundleMark {
	if len(us) == 0 || UnitsOf(us) <= 0 {
		return nil
	}
	return &model.BundleMark{ID: us[0].ID, Units: UnitsOf(us), Left: us[len(us)-1].Left, At: at}
}

// AcceptMarkOf is a record's bundle columns at acceptance: the message's own
// mark, else its quote's bundles (a message read back from a queue row, which
// keeps the quote and not the mark).
func AcceptMarkOf(m model.Message) *model.BundleMark {
	if b := m.BundleOn(model.BundleAtAcceptance); b != nil {
		return b
	}
	if m.Quote == "" {
		return nil
	}
	q, ok := ParseQuote(m.Quote)
	if !ok {
		return nil
	}
	return MarkOf(q.Bundles, model.BundleAtAcceptance)
}

// CoverReq is a message as a bundle sees it.
type CoverReq struct {
	Company, Account int64
	// MsgType is the stamped type, model.MsgTransactional or MsgPromotional
	// ("" reads as transactional).
	MsgType string
	MO      bool
	MCC     string
	MNC     string
	// Sender is an MT's account sender (Message.AccountSender), an MO's
	// short code (its destination).
	Sender string
	Parts  int
}

// CoverOf is the cover request of a message.
func CoverOf(m *model.Message, company int64, parts int) CoverReq {
	r := CoverReq{Company: company, Account: m.AccountID, MsgType: model.MsgTypeOf(m.MsgType),
		MO: m.Direction == model.DirectionMO, MCC: m.MCC, MNC: m.MNC, Parts: parts}
	if r.MO {
		r.Sender = m.Destination
	} else {
		r.Sender = m.AccountSender()
	}
	if r.Company == 0 {
		r.Company = m.CompanyID
	}
	return r
}

// bundle is a usable bundle with its coverage read.
type bundle struct {
	dal.BundleRow
	nets    []string // MCC or MCC+MNC codes; nil = any
	senders map[string]bool
}

// Bundles is one process's view of the usable bundles and its door to their
// counters. One per process (SharedBundles); nil = no bundles.
type Bundles struct {
	store dal.BundleStore
	live  dal.LiveBundles // nil: the rows are the counters
	logf  func(string, ...any)
	now   func() time.Time

	mu        sync.RWMutex
	byCompany map[int64][]*bundle
	loaded    bool
	emptyAt   map[int64]time.Time // a bundle a use found empty: skipped a while

	maybeLost atomic.Int64 // uses that failed after Redis may have run them
	took      atomic.Int64 // units taken
	staleSeen map[int64]bool
	sweeps    atomic.Int64 // sweeps run (atomic: a test sweeps one value from two goroutines)

	// Renewals (19 Nov 2026): when each bundle was last nudged here, the
	// nudges running, and the renewals they made.
	nudgedAt map[int64]time.Time
	nudges   sync.WaitGroup
	renewals atomic.Int64
}

// emptyFor is how long a bundle found empty is not asked again.
const emptyFor = 10 * time.Second

// bundlesEvery is how often the usable bundles are read again.
const bundlesEvery = 15 * time.Second

// markEvery is how often a process asks the store for its newest bundle's
// id (dal.BundleMark): when it moved — a bundle bought or renewed through
// any gateway — the usable bundles are read again at once (NEWA-F7, 23 Nov
// 2026: a bundle bought through tw1 was not used on tw2 for up to 15 s; a
// bundle_only account was refused NO_BUNDLE_UNITS there). One primary-key
// read a second per process.
var markEvery = time.Second

// NewBundles is the bundles on store, their counters on live (nil without
// Redis). Read again every 15 s while ctx lives. nil store = no bundles.
func NewBundles(ctx context.Context, store dal.BundleStore, live dal.LiveBundles, logf func(string, ...any)) *Bundles {
	if store == nil {
		return nil
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	b := &Bundles{store: store, live: live, logf: logf, now: func() time.Time { return time.Now().UTC() },
		byCompany: map[int64][]*bundle{}, emptyAt: map[int64]time.Time{}}
	go b.keep(ctx, markEvery) // read here, before the loop starts: a test that changes it does not race the loop (REG2-F3)
	return b
}

var (
	sharedMu      sync.Mutex
	sharedBundles *Bundles
)

// SharedBundles is this process's bundles (made on the first call from b's
// store and counters): the accept path, Moments and the admin endpoints share
// one view. nil when b keeps no bundles.
func SharedBundles(b *dal.Billing, logf func(string, ...any)) *Bundles {
	if b == nil || b.Bundles == nil {
		return nil
	}
	sharedMu.Lock()
	defer sharedMu.Unlock()
	if sharedBundles == nil {
		sharedBundles = NewBundles(context.Background(), b.Bundles, b.LiveBundles, logf)
	}
	return sharedBundles
}

func (b *Bundles) keep(ctx context.Context, every time.Duration) {
	said := false
	mark, _ := b.store.(dal.BundleMark)
	seen := int64(-1)
	var next time.Time // the next full read
	for {
		last, lastOK := int64(0), false
		if mark != nil {
			c, cancel := context.WithTimeout(ctx, 2*time.Second)
			if v, err := mark.LastBundleID(c); err == nil {
				last, lastOK = v, true
			}
			cancel()
		}
		if now := time.Now(); !now.Before(next) || (lastOK && last != seen) {
			err := b.Refresh(ctx)
			if err != nil && !said && ctx.Err() == nil {
				// A store without config/0187 has no bundles: said once.
				b.logf("bundles: not read (%v); every message pays as it goes until they are", err)
				said = true
			} else if err == nil {
				said = false
			}
			if lastOK {
				seen = last // a failed read is tried again at the next full read, not every second
			}
			next = now.Add(bundlesEvery)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

// Refresh reads the usable bundles now.
func (b *Bundles) Refresh(ctx context.Context) error {
	if b == nil {
		return nil
	}
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := b.store.Usable(c, b.now())
	if err != nil {
		return err
	}
	by := map[int64][]*bundle{}
	for _, r := range rows {
		by[r.Company] = append(by[r.Company], readBundle(r))
	}
	for _, list := range by {
		sort.SliceStable(list, func(i, j int) bool { return before(list[i], list[j]) })
	}
	b.mu.Lock()
	b.byCompany, b.loaded = by, true
	b.mu.Unlock()
	return nil
}

// before is the order bundles are used in: an account's own before the
// company's, then the soonest expiry, then the oldest.
func before(x, y *bundle) bool {
	if (x.Account != 0) != (y.Account != 0) {
		return x.Account != 0
	}
	if !x.ExpiresAt.Equal(y.ExpiresAt) {
		return x.ExpiresAt.Before(y.ExpiresAt)
	}
	return x.ID < y.ID
}

func readBundle(r dal.BundleRow) *bundle {
	return &bundle{BundleRow: r, nets: NetsOf(r.Operators), senders: sendersOf(r.Senders)}
}

// NetsOf reads a bundle's operators: a JSON array of codes ("41001",
// "410-01", "410/01", "410:01", an MCC alone "410") or of objects
// {"mcc":"410","mnc":"01"}; nil = any network.
func NetsOf(js string) []string {
	js = strings.TrimSpace(js)
	if js == "" || js == "null" {
		return nil
	}
	var raw []json.RawMessage
	if json.Unmarshal([]byte(js), &raw) != nil {
		return nil
	}
	var out []string
	for _, x := range raw {
		var s string
		if json.Unmarshal(x, &s) == nil {
			if c := netCode(s); c != "" {
				out = append(out, c)
			}
			continue
		}
		var o struct {
			MCC any `json:"mcc"`
			MNC any `json:"mnc"`
		}
		if json.Unmarshal(x, &o) == nil {
			mcc, mnc := strings.TrimSpace(anyText(o.MCC)), strings.TrimSpace(anyText(o.MNC))
			if c := netCode(mcc + "-" + mnc); c != "" {
				out = append(out, c)
			}
		}
	}
	if len(out) == 0 {
		// A list that names nothing readable covers nothing rather than
		// everything: an operator list was meant.
		return []string{"-"}
	}
	return out
}

func anyText(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	}
	return ""
}

// netCode is a code as netcode.Matches reads it: MCC then MNC, digits only.
func netCode(s string) string {
	s = strings.TrimSpace(s)
	for _, sep := range []string{"-", "/", ":", " "} {
		if i := strings.Index(s, sep); i >= 0 {
			mcc, mnc := strings.TrimSpace(s[:i]), strings.TrimSpace(s[i+1:])
			if !digits(mcc) || (mnc != "" && !digits(mnc)) {
				return ""
			}
			return mcc + mnc
		}
	}
	if !digits(s) || len(s) < 3 {
		return ""
	}
	return s
}

func digits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func sendersOf(js string) map[string]bool {
	js = strings.TrimSpace(js)
	if js == "" || js == "null" {
		return nil
	}
	var list []string
	if json.Unmarshal([]byte(js), &list) != nil {
		return map[string]bool{"\x00": true} // unreadable: covers no sender
	}
	out := map[string]bool{}
	for _, s := range list {
		if s = senderKey(s); s != "" {
			out[s] = true
		}
	}
	if len(out) == 0 {
		return map[string]bool{"\x00": true}
	}
	return out
}

func senderKey(s string) string { return strings.ToLower(strings.TrimSpace(s)) }

// Covers says the bundle covers the message (its time, type, direction,
// network and sender); the units left are the counter's to say.
func (x *bundle) covers(r CoverReq, now time.Time) bool {
	if x.Account != 0 && x.Account != r.Account {
		return false
	}
	if now.Before(x.StartsAt) || !now.Before(x.ExpiresAt) {
		return false
	}
	return CoverageMatches(x.MsgType, x.Direction, x.nets, x.senders, r)
}

// CoverageMatches is the coverage rule alone: type, direction, networks (nil
// = any) and senders (nil = any).
func CoverageMatches(msgType, direction string, nets []string, senders map[string]bool, r CoverReq) bool {
	switch strings.ToLower(strings.TrimSpace(msgType)) {
	case model.MsgTypeTransactional:
		if model.MsgTypeOf(r.MsgType) != model.MsgTransactional {
			return false
		}
	case model.MsgTypePromotional:
		if model.MsgTypeOf(r.MsgType) != model.MsgPromotional {
			return false
		}
	}
	switch strings.ToLower(strings.TrimSpace(direction)) {
	case "mo":
		if !r.MO {
			return false
		}
	case "both":
	default: // mt
		if r.MO {
			return false
		}
	}
	if nets != nil {
		ok := false
		for _, n := range nets {
			if netcode.Matches(n, r.MCC, r.MNC) {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	if senders != nil && !senders[senderKey(r.Sender)] {
		return false
	}
	return true
}

// covering is the bundles that may cover r now, in the order they are used.
// A bundle of the company past its expiry whose renewal is due (queued, or
// auto renew) is nudged: its renewal starts now, not at the next sweep.
func (b *Bundles) covering(r CoverReq, now time.Time, skipEmpty bool) []*bundle {
	var out []*bundle
	var ended []int64
	b.mu.RLock()
	for _, x := range b.byCompany[r.Company] {
		if x.Status != dal.BundleActive {
			continue // used up: the sweep makes it active again when units come back
		}
		if !now.Before(x.ExpiresAt) && wantsAtEnd(x.BundleRow) {
			ended = append(ended, x.ID)
			continue
		}
		if skipEmpty {
			if at, ok := b.emptyAt[x.ID]; ok && now.Sub(at) < emptyFor {
				continue
			}
		}
		if x.covers(r, now) {
			out = append(out, x)
		}
	}
	b.mu.RUnlock()
	for _, id := range ended {
		b.nudge(id)
	}
	return out
}

func (b *Bundles) markEmpty(id int64, now time.Time) {
	b.mu.Lock()
	b.emptyAt[id] = now
	if len(b.emptyAt) > 10000 {
		for k, at := range b.emptyAt {
			if now.Sub(at) >= emptyFor {
				delete(b.emptyAt, k)
			}
		}
	}
	b.mu.Unlock()
}

// Cover takes r.Parts units from the bundles that cover the message, in
// their order, as far as they go: uses is what each gave, payg the parts left
// for the rate card. No bundles, none covering, or a counter that cannot be
// reached = every part pays as it goes.
func (b *Bundles) Cover(ctx context.Context, r CoverReq) (uses []BundleUse, payg int) {
	if b == nil || r.Parts <= 0 || r.Company == 0 {
		return nil, r.Parts
	}
	now := b.now()
	want := int64(r.Parts)
	for _, x := range b.covering(r, now, true) {
		taken, left, err := b.take(ctx, x.ID, want, now)
		if err != nil {
			continue
		}
		if taken <= 0 {
			b.markEmpty(x.ID, now)
			if wantsAtUseUp(x.BundleRow) {
				b.nudge(x.ID) // its renewal starts now (19 Nov 2026)
			}
			continue
		}
		uses = append(uses, BundleUse{ID: x.ID, Units: taken, Left: left})
		want -= taken
		if left <= 0 {
			b.markEmpty(x.ID, now)
			if wantsAtUseUp(x.BundleRow) {
				b.nudge(x.ID) // the last units: its renewal starts now (19 Nov 2026)
			}
		}
		if want <= 0 {
			break
		}
	}
	if n := UnitsOf(uses); n > 0 {
		b.took.Add(n)
	}
	return uses, int(want)
}

// take takes up to n units of one bundle: the live counter (seeded from the
// store when it is not there), else the row.
func (b *Bundles) take(ctx context.Context, id, n int64, now time.Time) (int64, int64, error) {
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if b.live == nil {
		taken, left, err := b.store.TakeUnits(c, id, n, now)
		if err != nil {
			b.logf("bundle %d: units not taken (%v); the message pays as it goes", id, err)
		}
		return taken, left, err
	}
	for try := 0; try < 2; try++ {
		taken, left, found, err := b.live.Take(c, id, n)
		if err != nil {
			if !b.live.Unsent(err) {
				b.maybeLost.Add(1)
				b.logf("BUNDLE UNITS MAY BE LOST (bundle %d, %d units): %v — the message pays as it goes", id, n, err)
			}
			return 0, 0, err
		}
		if found {
			return taken, left, nil
		}
		if try > 0 {
			break
		}
		// Not seeded (Redis lost it, or a bundle activated elsewhere before
		// its counter): seeded from its row, only while it may be used.
		seed, ok, err := b.store.LeftToSeed(c, id, now)
		if err != nil {
			return 0, 0, err
		}
		if !ok {
			return 0, 0, nil
		}
		if _, err := b.live.Seed(c, id, seed); err != nil {
			return 0, 0, err
		}
	}
	return 0, 0, nil
}

// Give gives units back to the bundles that gave them (a message that never
// reached its queue, fewer parts sent than taken): the live counter when it
// is there, else the row. A bundle that has ended keeps nothing back.
func (b *Bundles) Give(ctx context.Context, uses []BundleUse) {
	if b == nil {
		return
	}
	c, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for _, u := range uses {
		if u.Units <= 0 {
			continue
		}
		var err error
		if b.live != nil {
			_, err = b.live.Give(c, u.ID, u.Units)
		} else {
			_, err = b.store.GiveUnits(c, u.ID, u.Units)
		}
		if err != nil {
			b.logf("bundle %d: %d units not given back: %v", u.ID, u.Units, err)
			continue
		}
		b.mu.Lock()
		delete(b.emptyAt, u.ID)
		b.mu.Unlock()
	}
}

// Peek says the bundles that cover the message have at least r.Parts units
// left as far as can be told without taking them: the accept path's credit
// gate lets a prepaid company with nothing on its balance through when it
// does (the hold, or the charge point, takes the units). An unknown network
// counts as covered (the units are taken, or not, when the network is known).
func (b *Bundles) Peek(ctx context.Context, r CoverReq) bool {
	return r.Parts > 0 && b.PeekParts(ctx, r) >= r.Parts
}

// PeekParts is how many of r.Parts the bundles that cover the message have
// units left for, as far as can be told without taking them (Peek's rules;
// 0..r.Parts). The credit gate of a bundle_first account lets a message
// partly covered on to the enqueue stage, which knows its price (19 Nov
// 2026); the "Will this send?" check says it.
func (b *Bundles) PeekParts(ctx context.Context, r CoverReq) int {
	if b == nil || r.Parts <= 0 || r.Company == 0 {
		return 0
	}
	now := b.now()
	lenient := r
	var cands []*bundle
	b.mu.RLock()
	for _, x := range b.byCompany[r.Company] {
		if x.Status != dal.BundleActive {
			continue
		}
		if r.MCC == "" && x.nets != nil {
			// Not known yet: judged without its network.
			y := *x
			y.nets = nil
			if y.covers(lenient, now) {
				cands = append(cands, x)
			}
			continue
		}
		if x.covers(r, now) {
			cands = append(cands, x)
		}
	}
	b.mu.RUnlock()
	if len(cands) == 0 {
		return 0
	}
	var have int64
	if b.live == nil {
		for _, x := range cands {
			have += max(x.Left(), 0)
		}
		return int(min(have, int64(r.Parts)))
	}
	ids := make([]int64, len(cands))
	for i, x := range cands {
		ids[i] = x.ID
	}
	c, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	lefts, err := b.live.Lefts(c, ids)
	if err != nil {
		return 0
	}
	for _, x := range cands {
		l, ok := lefts[x.ID]
		if !ok {
			l = x.Left() // not seeded yet: its row's figure
		}
		have += max(l, 0)
	}
	return int(min(have, int64(r.Parts)))
}

// Section is the bundles on a role's status.
func (b *Bundles) Section() map[string]any {
	if b == nil {
		return nil
	}
	b.mu.RLock()
	n := 0
	for _, l := range b.byCompany {
		n += len(l)
	}
	loaded := b.loaded
	b.mu.RUnlock()
	return map[string]any{"usable": n, "loaded": loaded, "units_taken": b.took.Load(), "maybe_lost": b.maybeLost.Load(),
		"live": b.live != nil, "renewals_nudged": b.renewals.Load()}
}

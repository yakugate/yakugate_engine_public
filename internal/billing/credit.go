package billing

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

// Credit counts what a POSTPAID company with a credit limit is charged
// (bulk campaigns plan, Saleem 19 Nov 2026; config/0196): the selling side
// of its money events (Event.Postpaid), at the moments a prepaid company's
// balance moves, while companies.credit_limit_on is 1. Amounts in millionths
// of the company's currency (a ledger unit is 100 of them).
//
//   - With Redis the count is ONE INCRBY of cr:co:<company> on the main
//     Redis per booking (dal.LiveCredit), seeded on top from
//     credit_used_micro when Redis lost it, and copied back to that column
//     every 30 s (KeepWritingBack, the accept roles); without Redis the
//     column is the count (one UPDATE in a transaction).
//   - The accept path's credit stage refuses a stop company's message once
//     the count reaches the limit (402 CREDIT_LIMIT); a warn company is never
//     refused. Used answers it from what this process last counted or read
//     (at most a second old), so the gate costs no call per message.
//   - Operators are warned once per crossing: the one count that crossed
//     credit_warn_pct of the limit writes a credit_history row `warned`, the
//     one that reached the limit a row `reached`; the Admin API's
//     notification worker tells them (credit.warn, credit.reached).
//   - Reset (POST /admin/credit/reset) puts the count to 0 and writes a
//     `reset` row; the crossings start again.
//
// A count that fails is logged and never fails the booking: the message was
// priced and its money is booked; a lost count is a smaller wrong than a
// refused booking.
type Credit struct {
	store dal.CreditStore
	live  dal.LiveCredit
	logf  func(string, ...any)
	now   func() time.Time

	mu     sync.RWMutex
	limits map[int64]model.CreditLimit // the companies whose limit is on (postpaid)
	loaded time.Time
	used   map[int64]usedSeen // the counts last seen, per company

	wroteMu sync.Mutex
	wrote   map[int64]int64 // what the write-back last put in credit_used_micro
	wbOnce  sync.Once
}

type usedSeen struct {
	v  int64
	at time.Time
}

// creditEvery is how often the limits are read again; usedFresh how long a
// count read is used by the gate.
const (
	creditEvery = 30 * time.Second
	usedFresh   = time.Second
)

// MicroPerLedgerUnit is how many millionths one ledger unit (a ten-thousandth,
// toUnits) is: the credit limit and the campaigns' *_micro columns are
// millionths of the currency (build spec, 19 Nov 2026).
const MicroPerLedgerUnit = 100

// ReasonCreditLimit is the refusal of a stop company's message at its credit
// limit (402), and of a hold over it.
const ReasonCreditLimit = "CREDIT_LIMIT"

// ErrCreditLimit is a hold refused by a stop company's credit limit.
var ErrCreditLimit = errors.New(ReasonCreditLimit)

var (
	sharedCreditMu sync.Mutex
	sharedCredit   *Credit
)

// SharedCredit is this process's credit counts (made on the first call from
// b's store and counters): the bookers, the accept path's gate and the admin
// endpoints share one view. nil when b keeps no credit limits.
func SharedCredit(b *dal.Billing, logf func(string, ...any)) *Credit {
	if b == nil || b.Credit == nil {
		return nil
	}
	sharedCreditMu.Lock()
	defer sharedCreditMu.Unlock()
	if sharedCredit == nil {
		sharedCredit = NewCredit(context.Background(), b.Credit, b.LiveCredit, logf)
	}
	return sharedCredit
}

// NewCredit counts on live (nil = no Redis: the store's column is the count)
// and reads the limits from store now and every 30 s while ctx lives.
func NewCredit(ctx context.Context, store dal.CreditStore, live dal.LiveCredit, logf func(string, ...any)) *Credit {
	if store == nil {
		return nil
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	c := &Credit{store: store, live: live, logf: logf, now: time.Now,
		limits: map[int64]model.CreditLimit{}, used: map[int64]usedSeen{}, wrote: map[int64]int64{}}
	go c.keep(ctx)
	return c
}

// keep reads the limits now and every creditEvery.
func (c *Credit) keep(ctx context.Context) {
	said := false
	for {
		err := c.Reload(ctx)
		switch {
		case err != nil && !said && ctx.Err() == nil:
			// A store without config/0196 has no limits: said once.
			c.logf("credit limits: not read (%v); no company's credit is counted until they are", err)
			said = true
		case err == nil:
			said = false
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(creditEvery):
		}
	}
}

// Reload reads the companies whose credit limit is on.
func (c *Credit) Reload(ctx context.Context) error {
	if c == nil {
		return nil
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := c.store.CreditLimits(cctx)
	if err != nil && rows == nil {
		return err
	}
	m := map[int64]model.CreditLimit{}
	for _, r := range rows {
		if r.On && !r.Prepaid {
			m[r.Company] = limitOf(r)
		}
	}
	c.mu.Lock()
	c.limits, c.loaded = m, c.now()
	c.mu.Unlock()
	return err
}

func limitOf(r dal.CreditLimitRow) model.CreditLimit {
	return model.CreditLimit{On: r.On && !r.Prepaid, LimitMicro: r.LimitMicro,
		Stop: strings.EqualFold(r.OnLimit, model.CreditStop), WarnPct: r.WarnPct}
}

// On is the company's credit limit when it is on (as last read).
func (c *Credit) On(company int64) (model.CreditLimit, bool) {
	if c == nil || company == 0 {
		return model.CreditLimit{}, false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	l, ok := c.limits[company]
	return l, ok
}

// seen notes a count this process saw.
func (c *Credit) seen(company, v int64) {
	c.mu.Lock()
	c.used[company] = usedSeen{v: v, at: c.now()}
	c.mu.Unlock()
}

// Used is the company's count, as this process last counted or read it, at
// most usedFresh old (else read now: the live counter, or the column).
// ok=false when it cannot be read.
func (c *Credit) Used(ctx context.Context, company int64) (int64, bool) {
	if c == nil || company == 0 {
		return 0, false
	}
	c.mu.RLock()
	e, hit := c.used[company]
	c.mu.RUnlock()
	if hit && c.now().Sub(e.at) < usedFresh {
		return e.v, true
	}
	cctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	v, err := c.read(cctx, company)
	if err != nil {
		if hit {
			return e.v, true // the last known count, rather than none
		}
		return 0, false
	}
	c.seen(company, v)
	return v, true
}

// read is the count as it stands: the live counter (else the column, when
// Redis has none), or the column.
func (c *Credit) read(ctx context.Context, company int64) (int64, error) {
	if c.live != nil {
		v, found, err := c.live.Used(ctx, company)
		if err != nil {
			return 0, err
		}
		if found {
			return v, nil
		}
	}
	r, have, err := c.store.CreditOf(ctx, company)
	if err != nil {
		return 0, err
	}
	if !have {
		return 0, nil
	}
	return r.UsedMicro, nil
}

// Reached says a stop company has reached its limit (the credit stage's
// refusal); a warn company, or a company whose limit is off, never has.
func (c *Credit) Reached(ctx context.Context, company int64, l model.CreditLimit) bool {
	if c == nil || !l.On || !l.Stop || l.LimitMicro <= 0 {
		return false
	}
	used, ok := c.Used(ctx, company)
	return ok && used >= l.LimitMicro
}

// add counts micro for the company (negative = given back, never below 0)
// and answers the count after; the one call a counted booking is.
func (c *Credit) add(ctx context.Context, company, micro int64) (int64, error) {
	if c.live == nil {
		return c.store.AddCreditUsed(ctx, company, micro)
	}
	after, err := c.live.Add(ctx, company, micro)
	if err != nil {
		return 0, err
	}
	if after == micro && micro > 0 {
		// Was 0 — or not there, and the INCRBY just made it from nothing (a
		// Redis that lost its data). The index says which; a counter that
		// was never seeded gets credit_used_micro on top, once.
		if known, err := c.live.IsSeeded(ctx, company); err == nil && !known {
			return c.seedOnTop(ctx, company)
		}
	}
	return after, nil
}

// seedOnTop adds credit_used_micro to a counter not yet on the index.
func (c *Credit) seedOnTop(ctx context.Context, company int64) (int64, error) {
	r, have, err := c.store.CreditOf(ctx, company)
	if err != nil {
		return 0, err
	}
	var used int64
	if have {
		used = r.UsedMicro
	}
	return c.live.SeedOnTop(ctx, company, used)
}

// Count counts a booking's postpaid units (ledger units, Event.Postpaid) for
// a company whose limit is on, and warns on a crossing. Nothing for a
// company whose limit is off, or nothing to count. Never fails the booking:
// a count that fails is logged.
func (c *Credit) Count(ctx context.Context, company, units int64) {
	if c == nil || units == 0 {
		return
	}
	l, on := c.On(company)
	if !on {
		return
	}
	micro := units * MicroPerLedgerUnit
	after, err := c.add(ctx, company, micro)
	if err != nil {
		c.logf("credit limit: company %d's count of %d not added: %v", company, micro, err)
		return
	}
	c.counted(ctx, company, l, after-micro, after)
}

// counted notes a count and writes the warnings it crossed.
func (c *Credit) counted(ctx context.Context, company int64, l model.CreditLimit, before, after int64) {
	c.seen(company, after)
	// At most two rows a crossing, once each per reset: written here, in
	// order, so the notification worker reads them as they happened.
	for _, w := range crossings(l, before, after) {
		row := dal.CreditHistoryRow{Company: company, Kind: w, BeforeMicro: before, AfterMicro: after,
			Note: crossingNote(w, l), At: c.now().UTC()}
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		if err := c.store.InsertCreditHistory(wctx, row); err != nil {
			c.logf("credit limit: company %d %s at %d of %d, NOT written down: %v", company, row.Kind, after, l.LimitMicro, err)
		}
		cancel()
	}
}

// crossings are the warnings a count from before to after crosses: warned
// when it passes the warn share of the limit, reached when it reaches the
// limit (only reached when the two are one).
func crossings(l model.CreditLimit, before, after int64) []string {
	if l.LimitMicro <= 0 || after <= before {
		return nil
	}
	var out []string
	if warn := WarnAt(l); warn < l.LimitMicro && before < warn && after >= warn {
		out = append(out, dal.CreditWarned)
	}
	if before < l.LimitMicro && after >= l.LimitMicro {
		out = append(out, dal.CreditReached)
	}
	return out
}

// WarnAt is the count at which operators are warned: credit_warn_pct of the
// limit (rounded up; 80 when not set).
func WarnAt(l model.CreditLimit) int64 {
	pct := int64(l.WarnPct)
	if pct <= 0 || pct > 100 {
		pct = 80
	}
	return (l.LimitMicro*pct + 99) / 100
}

func crossingNote(kind string, l model.CreditLimit) string {
	mode := model.CreditWarn
	if l.Stop {
		mode = model.CreditStop
	}
	if kind == dal.CreditWarned {
		return fmt.Sprintf("count passed %d%% of the limit %d (%s)", l.WarnPct, l.LimitMicro, mode)
	}
	return fmt.Sprintf("count reached the limit %d (%s)", l.LimitMicro, mode)
}

// countMany counts many companies' postpaid units in one round trip (the
// live counters' pipeline; without Redis one statement each).
func (c *Credit) countMany(ctx context.Context, units map[int64]int64) {
	if c == nil || len(units) == 0 {
		return
	}
	type one struct {
		company, micro int64
		l              model.CreditLimit
	}
	var todo []one
	for co, u := range units {
		if u == 0 {
			continue
		}
		if l, on := c.On(co); on {
			todo = append(todo, one{co, u * MicroPerLedgerUnit, l})
		}
	}
	if len(todo) == 0 {
		return
	}
	if c.live == nil {
		for _, t := range todo {
			after, err := c.store.AddCreditUsed(ctx, t.company, t.micro)
			if err != nil {
				c.logf("credit limit: company %d's count of %d not added: %v", t.company, t.micro, err)
				continue
			}
			c.counted(ctx, t.company, t.l, after-t.micro, after)
		}
		return
	}
	adds := make([]dal.Deduction, len(todo))
	for i, t := range todo {
		adds[i] = dal.Deduction{Company: t.company, Units: t.micro}
	}
	for i, r := range c.live.AddMany(ctx, adds) {
		t := todo[i]
		if r.Err != nil {
			c.logf("credit limit: company %d's count of %d not added: %v", t.company, t.micro, r.Err)
			continue
		}
		after := r.Left
		if after == t.micro && t.micro > 0 {
			if known, err := c.live.IsSeeded(ctx, t.company); err == nil && !known {
				if v, err := c.seedOnTop(ctx, t.company); err == nil {
					after = v
				}
			}
		}
		c.counted(ctx, t.company, t.l, after-t.micro, after)
	}
}

// CreditState is a company's credit limit and count now.
type CreditState struct {
	On         bool   `json:"on"`
	LimitMicro int64  `json:"limit_micro"`
	UsedMicro  int64  `json:"used_micro"`
	OnLimit    string `json:"on_limit"`
	WarnPct    int    `json:"warn_pct"`
	Prepaid    bool   `json:"prepaid"`
}

// State reads the company's limit from the store and its count as it
// stands (the live counter, else the column). have=false on a store
// without config/0196; dal.ErrNoRows for no such company.
func (c *Credit) State(ctx context.Context, company int64) (CreditState, bool, error) {
	if c == nil {
		return CreditState{}, false, nil
	}
	r, have, err := c.store.CreditOf(ctx, company)
	if err != nil || !have {
		return CreditState{}, have, err
	}
	st := CreditState{On: r.On && !r.Prepaid, LimitMicro: r.LimitMicro, UsedMicro: r.UsedMicro,
		OnLimit: strings.ToLower(r.OnLimit), WarnPct: r.WarnPct, Prepaid: r.Prepaid}
	if st.OnLimit == "" {
		st.OnLimit = model.CreditWarn
	}
	if c.live != nil {
		v, found, err := c.live.Used(ctx, company)
		if err != nil {
			return st, true, err
		}
		if found {
			st.UsedMicro = v
		}
	}
	c.seen(company, st.UsedMicro)
	return st, true, nil
}

// Reset puts the company's count to 0 (the live counter and the column) and
// writes a credit_history `reset` row (by = the person's user id, 0 = none).
// It answers the count before.
func (c *Credit) Reset(ctx context.Context, company, by int64, note string) (int64, error) {
	if c == nil {
		return 0, fmt.Errorf("no credit limits on this gateway")
	}
	st, have, err := c.State(ctx, company)
	if err != nil {
		return 0, err
	}
	if !have {
		return 0, fmt.Errorf("this database has no credit limits yet (config/0196)")
	}
	before := st.UsedMicro
	if c.live != nil {
		was, err := c.live.Reset(ctx, company)
		if err != nil {
			return 0, err
		}
		if was > before {
			before = was
		}
	}
	if err := c.store.SetCreditUsed(ctx, company, 0); err != nil {
		return before, err
	}
	c.wroteMu.Lock()
	c.wrote[company] = 0
	c.wroteMu.Unlock()
	c.seen(company, 0)
	if strings.TrimSpace(note) == "" {
		note = "reset"
	}
	return before, c.store.InsertCreditHistory(ctx, dal.CreditHistoryRow{Company: company, Kind: dal.CreditReset,
		BeforeMicro: before, AfterMicro: 0, ByUser: by, Note: note, At: c.now().UTC()})
}

// CreditHold is what Hold counted.
type CreditHold struct {
	Added int64 // millionths counted (0: the company's limit is off — nothing held)
	State CreditState
}

// Hold counts micro for a campaign held at its approval (bulk campaigns,
// E-bulk's /admin/bulk/hold): a company whose limit is off counts nothing
// (Added 0); a warn company always counts (and warns on a crossing); a stop
// company is refused ErrCreditLimit when the count after would pass the
// limit (nothing counted). The limit is read from the store now, not the
// 30 s copy. Give back what was Added with GiveBack.
func (c *Credit) Hold(ctx context.Context, company, micro int64) (CreditHold, error) {
	if c == nil || micro <= 0 {
		return CreditHold{}, nil
	}
	st, have, err := c.State(ctx, company)
	if err != nil {
		return CreditHold{}, err
	}
	if !have || !st.On {
		return CreditHold{State: st}, nil
	}
	l := model.CreditLimit{On: true, LimitMicro: st.LimitMicro, Stop: st.OnLimit == model.CreditStop, WarnPct: st.WarnPct}
	after, err := c.add(ctx, company, micro)
	if err != nil {
		return CreditHold{State: st}, err
	}
	if l.Stop && after > l.LimitMicro {
		// Over the limit: given back at once, refused.
		back, gerr := c.add(context.WithoutCancel(ctx), company, -micro)
		if gerr != nil {
			return CreditHold{State: st}, fmt.Errorf("a refused credit hold of company %d could not be given back: %w", company, gerr)
		}
		st.UsedMicro = back
		c.seen(company, back)
		return CreditHold{State: st}, ErrCreditLimit
	}
	c.counted(ctx, company, l, after-micro, after)
	st.UsedMicro = after
	return CreditHold{Added: micro, State: st}, nil
}

// GiveBack takes micro off the company's count (a hold not spent; never
// below 0) and answers the count after. Given back whether the limit is on
// now or not: it gives back what a Hold added.
func (c *Credit) GiveBack(ctx context.Context, company, micro int64) (int64, error) {
	if c == nil || micro <= 0 {
		return 0, nil
	}
	after, err := c.add(ctx, company, -micro)
	if err != nil {
		return 0, err
	}
	c.seen(company, after)
	return after, nil
}

// Epoch is the company's count epoch: the id of its last reset (0 = never
// reset; 19 Nov 2026, review). A campaign keeps the epoch its credit was
// held in; held in an earlier epoch, it gives nothing back (GiveBackIn):
// the reset zeroed the count already, and a give-back would take newer
// usage off.
func (c *Credit) Epoch(ctx context.Context, company int64) (int64, error) {
	if c == nil || c.store == nil {
		return 0, nil
	}
	return c.store.LastReset(ctx, company)
}

// GiveBackIn is GiveBack of credit held in epoch: nothing moves (gone=true)
// when the count was reset since.
func (c *Credit) GiveBackIn(ctx context.Context, company, micro, epoch int64) (after int64, gone bool, err error) {
	now, err := c.Epoch(ctx, company)
	if err != nil {
		return 0, false, err
	}
	if now != epoch {
		return 0, true, nil
	}
	after, err = c.GiveBack(ctx, company, micro)
	return after, false, err
}

// KeepWritingBack copies the live counts to credit_used_micro every 30 s
// until ctx ends (with Redis only; the accept roles run it, as the balances'
// write-back). A count that did not move since this process last wrote it is
// not written again.
func (c *Credit) KeepWritingBack(ctx context.Context) {
	if c == nil || c.live == nil {
		return
	}
	c.wbOnce.Do(func() { go c.writeBackLoop(ctx) })
}

func (c *Credit) writeBackLoop(ctx context.Context) {
	t := time.NewTicker(creditEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n, err := c.WriteBack(ctx); err != nil && ctx.Err() == nil {
			c.logf("credit limit: write-back: %v (%d written)", err, n)
		}
	}
}

// WriteBack copies each seeded live count that moved to credit_used_micro.
func (c *Credit) WriteBack(ctx context.Context) (int, error) {
	if c == nil || c.live == nil {
		return 0, nil
	}
	ids, err := c.live.Seeded(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	var last error
	for _, id := range ids {
		// The epoch before the live count is read and again before it is
		// written: a reset between the two (which wrote 0 to both) is not
		// overwritten with the count from before it.
		e1, err := c.Epoch(ctx, id)
		if err != nil {
			last = err
			continue
		}
		v, found, err := c.live.Used(ctx, id)
		if err != nil {
			last = err
			continue
		}
		if !found {
			continue
		}
		c.wroteMu.Lock()
		was, ok := c.wrote[id]
		c.wroteMu.Unlock()
		if ok && was == v {
			continue
		}
		if e2, err := c.Epoch(ctx, id); err != nil || e2 != e1 {
			continue // reset meanwhile: written at the next pass
		}
		if err := c.store.SetCreditUsed(ctx, id, v); err != nil {
			last = err
			continue
		}
		c.wroteMu.Lock()
		c.wrote[id] = v
		c.wroteMu.Unlock()
		n++
	}
	return n, last
}

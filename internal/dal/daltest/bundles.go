package daltest

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// The SMS bundles (dal/bundles.go, 18 Nov 2026): an in-memory store and live
// counters with the SQL and Redis DALs' rules, for the tests of what uses
// them (internal/billing, the http server's admin endpoints), and the
// contract both SQL DALs and the Redis one run.

// MemBundles is dal.BundleStore in memory: one lock stands for the rows'.
type MemBundles struct {
	mu        sync.Mutex
	Rows      map[int64]*dal.BundleRow
	Plans     map[int64]dal.BundlePlan
	Companies map[int64]*dal.BundleCompany
	Accounts  map[int64]int64 // account -> company
	Ledger    []MemLedger
	next      int64
	// FailCommit makes the next InTx fail after fn ran (nothing kept).
	FailCommit bool
	// Held is units_held by bundle (config/0199).
	Held map[int64]int64
}

// MemLedger is a ledger row TakeBalance wrote.
type MemLedger struct {
	Company, Units, Before int64
	Reference, Reason, By  string
}

var (
	_ dal.BundleStore = (*MemBundles)(nil)
	_ dal.BundleMark  = (*MemBundles)(nil)
)

// NewMemBundles is an empty store.
func NewMemBundles() *MemBundles {
	return &MemBundles{Rows: map[int64]*dal.BundleRow{}, Plans: map[int64]dal.BundlePlan{},
		Companies: map[int64]*dal.BundleCompany{}, Accounts: map[int64]int64{}}
}

// Put adds a bundle row as it is (id given or the next).
func (s *MemBundles) Put(b dal.BundleRow) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b.ID == 0 {
		s.next++
		b.ID = s.next + 1000
	}
	if b.Status == "" {
		b.Status = dal.BundleActive
	}
	cp := b
	s.Rows[b.ID] = &cp
	return b.ID
}

// Get is a copy of one row.
func (s *MemBundles) Get(id int64) dal.BundleRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.Rows[id]; r != nil {
		return *r
	}
	return dal.BundleRow{}
}

func usableAt(r *dal.BundleRow, now time.Time) bool {
	return (r.Status == dal.BundleActive || r.Status == dal.BundleUsedUp) && r.ExpiresAt.After(now)
}

func (s *MemBundles) sorted(keep func(*dal.BundleRow) bool) []dal.BundleRow {
	var out []dal.BundleRow
	for _, r := range s.Rows {
		if keep(r) {
			out = append(out, *r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *MemBundles) Usable(_ context.Context, now time.Time) ([]dal.BundleRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sorted(func(r *dal.BundleRow) bool { return usableAt(r, now) }), nil
}

// LastBundleID is the newest bundle's id (dal.BundleMark).
func (s *MemBundles) LastBundleID(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last int64
	for id := range s.Rows {
		last = max(last, id)
	}
	return last, nil
}

func (s *MemBundles) Bundle(_ context.Context, id int64) (dal.BundleRow, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.Rows[id]; r != nil {
		return *r, true, nil
	}
	return dal.BundleRow{}, false, nil
}

func (s *MemBundles) OfCompany(_ context.Context, company int64, limit int) ([]dal.BundleRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.sorted(func(r *dal.BundleRow) bool { return r.Company == company })
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemBundles) Plan(_ context.Context, id int64) (dal.BundlePlan, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.Plans[id]
	return p, ok, nil
}

func (s *MemBundles) LeftToSeed(_ context.Context, id int64, now time.Time) (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.Rows[id]
	if r == nil || !usableAt(r, now) {
		return 0, false, nil
	}
	return max(r.Left()-s.Held[id], 0), true, nil
}

func (s *MemBundles) AddHeld(_ context.Context, id, n int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Held == nil {
		s.Held = map[int64]int64{}
	}
	s.Held[id] = max(s.Held[id]+n, 0)
	return nil
}

func (s *MemBundles) TakeUnits(_ context.Context, id, n int64, now time.Time) (int64, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.Rows[id]
	if r == nil || !usableAt(r, now) || now.Before(r.StartsAt) {
		return 0, 0, nil
	}
	left := r.Left()
	t := min(n, left)
	if t <= 0 {
		return 0, left, nil
	}
	r.UnitsUsed += t
	return t, left - t, nil
}

func (s *MemBundles) GiveUnits(_ context.Context, id, n int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.Rows[id]
	if r == nil || (r.Status != dal.BundleActive && r.Status != dal.BundleUsedUp) {
		return false, nil
	}
	r.UnitsUsed = max(r.UnitsUsed-n, 0)
	return true, nil
}

func (s *MemBundles) AddUsed(_ context.Context, used map[int64]int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, n := range used {
		if r := s.Rows[id]; r != nil {
			r.UnitsUsed += n
		}
	}
	return nil
}

func (s *MemBundles) Due(_ context.Context, now time.Time, limit int) ([]dal.BundleRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.sorted(func(r *dal.BundleRow) bool {
		return (r.Status == dal.BundleActive || r.Status == dal.BundleUsedUp) && !r.ExpiresAt.After(now)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemBundles) Queued(_ context.Context, limit int) ([]dal.BundleRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.sorted(func(r *dal.BundleRow) bool { return r.Status == dal.BundleQueued })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemBundles) PendingRolls(_ context.Context, now time.Time, limit int) ([]dal.BundleRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.sorted(func(r *dal.BundleRow) bool {
		return r.Status == dal.BundleExpired && r.Rollover == "next" && r.Ended && r.EndedLeft > 0 && r.RolledOut == 0 &&
			r.UnitsTotal > r.RolledIn && !r.ExpiresAt.AddDate(0, 0, r.RolloverDays).Before(now)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemBundles) UsedUpFlips(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, r := range s.Rows {
		switch {
		case r.Status == dal.BundleActive && r.UnitsUsed >= r.UnitsTotal:
			r.Status = dal.BundleUsedUp
			n++
		case r.Status == dal.BundleUsedUp && r.UnitsUsed < r.UnitsTotal:
			r.Status = dal.BundleActive
			n++
		}
	}
	return n, nil
}

func (s *MemBundles) SetStatus(_ context.Context, id int64, from, to string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.Rows[id]
	if r == nil || r.Status != from {
		return false, nil
	}
	r.Status = to
	return true, nil
}

// errMemCommit is a commit the test made fail.
var errMemCommit = errors.New("commit refused (test)")

// InTx runs fn on a copy of the rows and keeps the copy when fn succeeds.
func (s *MemBundles) InTx(ctx context.Context, fn func(dal.BundleTx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx := &memBundleTx{s: s, rows: map[int64]*dal.BundleRow{}, cos: map[int64]*dal.BundleCompany{}}
	for id, r := range s.Rows {
		c := *r
		tx.rows[id] = &c
	}
	for id, c := range s.Companies {
		cc := *c
		tx.cos[id] = &cc
	}
	tx.next = s.next
	if err := fn(tx); err != nil {
		return err
	}
	if s.FailCommit {
		s.FailCommit = false
		return errMemCommit
	}
	s.Rows, s.Companies, s.next = tx.rows, tx.cos, tx.next
	s.Ledger = append(s.Ledger, tx.ledger...)
	return nil
}

type memBundleTx struct {
	s      *MemBundles
	rows   map[int64]*dal.BundleRow
	cos    map[int64]*dal.BundleCompany
	ledger []MemLedger
	next   int64
}

func (t *memBundleTx) Company(_ context.Context, id int64) (dal.BundleCompany, bool, error) {
	if c := t.cos[id]; c != nil {
		return *c, true, nil
	}
	return dal.BundleCompany{}, false, nil
}

func (t *memBundleTx) Plan(_ context.Context, id int64) (dal.BundlePlan, bool, error) {
	p, ok := t.s.Plans[id]
	return p, ok, nil
}

func (t *memBundleTx) AccountCompany(_ context.Context, account int64) (int64, bool, error) {
	co, ok := t.s.Accounts[account]
	return co, ok, nil
}

func (t *memBundleTx) Bundle(_ context.Context, id int64) (dal.BundleRow, bool, error) {
	if r := t.rows[id]; r != nil {
		return *r, true, nil
	}
	return dal.BundleRow{}, false, nil
}

func (t *memBundleTx) SamePlan(_ context.Context, company, account, plan, not int64, now time.Time, match func(dal.BundleRow) bool) (dal.BundleRow, bool, error) {
	var best *dal.BundleRow
	for _, r := range t.rows {
		if r.Company != company || r.Account != account || r.PlanID != plan || r.ID == not || !usableAt(r, now) {
			continue
		}
		if match != nil && !match(*r) {
			continue
		}
		if best == nil || r.ExpiresAt.Before(best.ExpiresAt) || (r.ExpiresAt.Equal(best.ExpiresAt) && r.ID < best.ID) {
			best = r
		}
	}
	if best == nil {
		return dal.BundleRow{}, false, nil
	}
	return *best, true, nil
}

func (t *memBundleTx) OpenOfPlan(_ context.Context, company, account, plan int64) ([]dal.BundleRow, error) {
	var out []dal.BundleRow
	for _, r := range t.rows {
		if r.Company == company && r.Account == account && r.PlanID == plan &&
			(r.Status == dal.BundleActive || r.Status == dal.BundleUsedUp || r.Status == dal.BundleQueued) {
			out = append(out, *r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (t *memBundleTx) Insert(_ context.Context, b dal.BundleRow) (int64, error) {
	t.next++
	b.ID = t.next + 1000
	b.LowAlertPcts = dal.AlertPctsOf(b.LowAlertPcts, b.LowAlertPct)
	b.LowAlertPct = dal.FirstAlertPct(b.LowAlertPcts)
	b.AlertedPcts = nil
	if b.Status != dal.BundleQueued {
		b.Status = dal.BundleActive
	}
	b.RenewedBy, b.RenewFailedAt, b.RenewError = 0, time.Time{}, ""
	t.rows[b.ID] = &b
	return b.ID, nil
}

func (t *memBundleTx) End(_ context.Context, id int64, status string, left int64, reason string, at time.Time) (bool, error) {
	r := t.rows[id]
	if r == nil || (r.Status != dal.BundleActive && r.Status != dal.BundleUsedUp && r.Status != dal.BundleQueued) {
		return false, nil
	}
	r.Status, r.EndedLeft, r.Ended, r.EndedAt = status, left, true, at
	if reason != "" {
		r.CancelReason = reason
	}
	return true, nil
}

func (t *memBundleTx) Start(_ context.Context, id int64, starts, expires time.Time) (bool, error) {
	r := t.rows[id]
	if r == nil || r.Status != dal.BundleQueued {
		return false, nil
	}
	r.Status, r.StartsAt, r.ExpiresAt = dal.BundleActive, starts, expires
	return true, nil
}

func (t *memBundleTx) SetRenewedBy(_ context.Context, id, was, to int64) (bool, error) {
	r := t.rows[id]
	if r == nil || r.RenewedBy != was {
		return false, nil
	}
	r.RenewedBy = to
	return true, nil
}

func (t *memBundleTx) RenewFailed(_ context.Context, id int64, at time.Time, why string) error {
	if r := t.rows[id]; r != nil {
		r.RenewFailedAt, r.RenewError = at, why
	}
	return nil
}

func (t *memBundleTx) SetAutoRenew(_ context.Context, id int64, on bool) (bool, error) {
	r := t.rows[id]
	if r == nil {
		return false, nil
	}
	r.AutoRenew = on
	if on {
		r.RenewFailedAt, r.RenewError = time.Time{}, ""
	}
	return true, nil
}

func (t *memBundleTx) RollInto(_ context.Context, src, dst, units int64, expires time.Time) (bool, error) {
	s, d := t.rows[src], t.rows[dst]
	if s == nil || d == nil || s.RolledOut != 0 {
		return false, nil
	}
	s.RolledOut = units
	d.UnitsTotal += units
	d.RolledIn += units
	d.RolledFrom = src
	if expires.After(d.ExpiresAt) {
		d.ExpiresAt = expires
	}
	return true, nil
}

func (t *memBundleTx) TakeBalance(_ context.Context, company, units, before int64, reference, reason, by string) error {
	c := t.cos[company]
	if c == nil {
		return errors.New("no company")
	}
	c.Balance -= units
	t.ledger = append(t.ledger, MemLedger{Company: company, Units: units, Before: before, Reference: reference, Reason: reason, By: by})
	return nil
}

// MemLiveBundles is dal.LiveBundles in memory, with the Redis DAL's rules.
type MemLiveBundles struct {
	mu       sync.Mutex
	Counters map[int64]int64
	Index    map[int64]bool
	Balances map[int64]int64 // live balances (bal:co:<id>)
	// Fail makes every call fail with this error (a Redis that is away).
	Fail error
}

var _ dal.LiveBundles = (*MemLiveBundles)(nil)

// NewMemLiveBundles is empty counters.
func NewMemLiveBundles() *MemLiveBundles {
	return &MemLiveBundles{Counters: map[int64]int64{}, Index: map[int64]bool{}, Balances: map[int64]int64{}}
}

// Left is a counter (found=false when it is not there).
func (l *MemLiveBundles) Left(id int64) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	v, ok := l.Counters[id]
	return v, ok
}

func (l *MemLiveBundles) Take(_ context.Context, id, n int64) (int64, int64, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Fail != nil {
		return 0, 0, false, l.Fail
	}
	v, ok := l.Counters[id]
	if !ok {
		return 0, 0, false, nil
	}
	if v <= 0 || n <= 0 {
		return 0, v, true, nil
	}
	t := min(n, v)
	l.Counters[id] = v - t
	return t, v - t, true, nil
}

func (l *MemLiveBundles) Give(_ context.Context, id, n int64) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Fail != nil {
		return false, l.Fail
	}
	if _, ok := l.Counters[id]; !ok {
		return false, nil
	}
	l.Counters[id] += n
	return true, nil
}

func (l *MemLiveBundles) Seed(_ context.Context, id, left int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Fail != nil {
		return 0, l.Fail
	}
	if _, ok := l.Counters[id]; !ok {
		l.Counters[id] = left
	}
	l.Index[id] = true
	return l.Counters[id], nil
}

func (l *MemLiveBundles) Credit(_ context.Context, id, delta, newLeft int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Fail != nil {
		return l.Fail
	}
	l.Index[id] = true
	if _, ok := l.Counters[id]; ok {
		l.Counters[id] += delta
	} else {
		l.Counters[id] = newLeft
	}
	return nil
}

func (l *MemLiveBundles) End(_ context.Context, id int64) (int64, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Fail != nil {
		return 0, false, l.Fail
	}
	delete(l.Index, id)
	v, ok := l.Counters[id]
	delete(l.Counters, id)
	return v, ok, nil
}

func (l *MemLiveBundles) Lefts(_ context.Context, ids []int64) (map[int64]int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Fail != nil {
		return nil, l.Fail
	}
	out := map[int64]int64{}
	for _, id := range ids {
		if v, ok := l.Counters[id]; ok {
			out[id] = v
		}
	}
	return out, nil
}

func (l *MemLiveBundles) Seeded(context.Context) ([]int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []int64
	for id := range l.Index {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func (l *MemLiveBundles) Drop(_ context.Context, id int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.Counters, id)
	delete(l.Index, id)
	return nil
}

func (l *MemLiveBundles) DebitBalance(_ context.Context, company, units, before int64) (bool, int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Fail != nil {
		return false, 0, l.Fail
	}
	v, ok := l.Balances[company]
	if !ok {
		v = before
	}
	if v < units {
		return false, v, nil
	}
	l.Balances[company] = v - units
	return true, v - units, nil
}

func (l *MemLiveBundles) CreditBalance(_ context.Context, company, units int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Balances[company] += units
	return nil
}

func (l *MemLiveBundles) Unsent(err error) bool { return false }

// RunLiveBundles is the live counters' contract: a use never goes below zero
// nor makes a counter, a seed is made once, a credit adds to a counter that
// is there, an end takes it away with what it held, a balance debit refuses
// what the balance does not cover. ids are two bundle ids and company a
// company id the run may use; they are removed afterwards.
func RunLiveBundles(t *testing.T, l dal.LiveBundles, ids [2]int64, company int64) {
	t.Helper()
	ctx := context.Background()
	a, b := ids[0], ids[1]
	t.Cleanup(func() { _ = l.Drop(ctx, a); _ = l.Drop(ctx, b) })
	_ = l.Drop(ctx, a)
	_ = l.Drop(ctx, b)
	if _, _, found, err := l.Take(ctx, a, 3); err != nil || found {
		t.Fatalf("a take of no counter: found=%v err=%v (must not make it)", found, err)
	}
	if got, err := l.Seed(ctx, a, 5); err != nil || got != 5 {
		t.Fatalf("seed: %d %v", got, err)
	}
	if got, _ := l.Seed(ctx, a, 99); got != 5 {
		t.Fatalf("a second seed changed the counter: %d", got)
	}
	if n, left, found, err := l.Take(ctx, a, 3); err != nil || !found || n != 3 || left != 2 {
		t.Fatalf("take 3 of 5: %d %d %v %v", n, left, found, err)
	}
	if n, left, _, _ := l.Take(ctx, a, 4); n != 2 || left != 0 {
		t.Fatalf("take 4 of 2: took %d left %d (want 2, 0)", n, left)
	}
	if n, left, _, _ := l.Take(ctx, a, 1); n != 0 || left != 0 {
		t.Fatalf("take of an empty counter: %d %d", n, left)
	}
	if ok, err := l.Give(ctx, a, 2); err != nil || !ok {
		t.Fatalf("give: %v %v", ok, err)
	}
	if ok, _ := l.Give(ctx, b, 2); ok {
		t.Fatal("a give to no counter made one")
	}
	if err := l.Credit(ctx, a, 10, 777); err != nil {
		t.Fatal(err)
	}
	if err := l.Credit(ctx, b, 10, 7); err != nil {
		t.Fatal(err)
	}
	got, err := l.Lefts(ctx, []int64{a, b, a + b + 1000})
	if err != nil || got[a] != 12 || got[b] != 7 || len(got) != 2 {
		t.Fatalf("lefts after credits: %v %v (want a=12 b=7)", got, err)
	}
	seeded, _ := l.Seeded(ctx)
	have := map[int64]bool{}
	for _, id := range seeded {
		have[id] = true
	}
	if !have[a] || !have[b] {
		t.Fatalf("index %v lacks %d or %d", seeded, a, b)
	}
	if left, found, err := l.End(ctx, a); err != nil || !found || left != 12 {
		t.Fatalf("end: %d %v %v", left, found, err)
	}
	if _, found, _ := l.End(ctx, a); found {
		t.Fatal("ended twice")
	}
	// A company's live balance pays for a bundle only when it covers it.
	if ok, left, err := l.DebitBalance(ctx, company, 50_0000, 40_0000); err != nil || ok || left != 40_0000 {
		t.Fatalf("a debit the balance does not cover: ok=%v left=%d err=%v", ok, left, err)
	}
	if ok, left, err := l.DebitBalance(ctx, company, 30_0000, 40_0000); err != nil || !ok || left != 10_0000 {
		t.Fatalf("a debit made from the record: ok=%v left=%d err=%v", ok, left, err)
	}
	if ok, left, _ := l.DebitBalance(ctx, company, 20_0000, 999_0000); ok || left != 10_0000 {
		t.Fatalf("a debit read the record over the live counter: ok=%v left=%d", ok, left)
	}
	if err := l.CreditBalance(ctx, company, 30_0000); err != nil {
		t.Fatal(err)
	}
}

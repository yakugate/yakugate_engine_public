package daltest

import (
	"context"
	"sync"

	"github.com/yakugate/yakugate/internal/dal"
)

// MemCredit is dal.CreditStore in memory: the companies' credit limits
// (credit_used_micro is the count without Redis, its copy with it) and the
// credit_history rows written.
type MemCredit struct {
	mu      sync.Mutex
	Rows    map[int64]dal.CreditLimitRow
	History []dal.CreditHistoryRow
	// NoColumns answers have=false (a store without config/0196).
	NoColumns bool
}

var _ dal.CreditStore = (*MemCredit)(nil)

// LastReset is the position (1-based) of the company's newest reset row in
// History, 0 when none.
func (m *MemCredit) LastReset(_ context.Context, company int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := len(m.History) - 1; i >= 0; i-- {
		if m.History[i].Company == company && m.History[i].Kind == dal.CreditReset {
			return int64(i + 1), nil
		}
	}
	return 0, nil
}

// NewMemCredit is a store of these companies.
func NewMemCredit(rows ...dal.CreditLimitRow) *MemCredit {
	m := &MemCredit{Rows: map[int64]dal.CreditLimitRow{}}
	for _, r := range rows {
		m.Rows[r.Company] = r
	}
	return m
}

func (m *MemCredit) CreditLimits(context.Context) ([]dal.CreditLimitRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []dal.CreditLimitRow
	for _, r := range m.Rows {
		if r.On {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *MemCredit) CreditOf(_ context.Context, co int64) (dal.CreditLimitRow, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.NoColumns {
		return dal.CreditLimitRow{}, false, nil
	}
	r, ok := m.Rows[co]
	if !ok {
		return r, true, dal.ErrNoRows
	}
	return r, true, nil
}

func (m *MemCredit) AddCreditUsed(_ context.Context, co, micro int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.Rows[co]
	if !ok {
		return 0, dal.ErrNoRows
	}
	r.UsedMicro = max(0, r.UsedMicro+micro)
	m.Rows[co] = r
	return r.UsedMicro, nil
}

func (m *MemCredit) SetCreditUsed(_ context.Context, co, micro int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.Rows[co]
	r.UsedMicro = micro
	m.Rows[co] = r
	return nil
}

func (m *MemCredit) InsertCreditHistory(_ context.Context, h dal.CreditHistoryRow) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.History = append(m.History, h)
	return nil
}

// Used is a company's credit_used_micro.
func (m *MemCredit) Used(co int64) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Rows[co].UsedMicro
}

// Kinds is the kinds of the credit_history rows written, in order.
func (m *MemCredit) Kinds() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for _, h := range m.History {
		out = append(out, h.Kind)
	}
	return out
}

// MemLiveCredit is dal.LiveCredit in memory (the main Redis's cr:co: and
// cridx). Calls counts the round trips.
type MemLiveCredit struct {
	mu    sync.Mutex
	V     map[int64]int64
	Index map[int64]bool
	Calls int
	Fail  error
}

var _ dal.LiveCredit = (*MemLiveCredit)(nil)

// NewMemLiveCredit is no counters.
func NewMemLiveCredit() *MemLiveCredit {
	return &MemLiveCredit{V: map[int64]int64{}, Index: map[int64]bool{}}
}

func (l *MemLiveCredit) add(co, micro int64) (int64, error) {
	if l.Fail != nil {
		return 0, l.Fail
	}
	l.V[co] = max(0, l.V[co]+micro)
	return l.V[co], nil
}

func (l *MemLiveCredit) Add(_ context.Context, co, micro int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Calls++
	return l.add(co, micro)
}

func (l *MemLiveCredit) AddMany(_ context.Context, adds []dal.Deduction) []dal.Deducted {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Calls++
	out := make([]dal.Deducted, len(adds))
	for i, a := range adds {
		out[i].Left, out[i].Err = l.add(a.Company, a.Units)
	}
	return out
}

func (l *MemLiveCredit) IsSeeded(_ context.Context, co int64) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Calls++
	return l.Index[co], nil
}

func (l *MemLiveCredit) SeedOnTop(_ context.Context, co, micro int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Calls++
	if !l.Index[co] {
		l.Index[co] = true
		l.V[co] += micro
	}
	return l.V[co], nil
}

func (l *MemLiveCredit) Used(_ context.Context, co int64) (int64, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Calls++
	v, ok := l.V[co]
	return v, ok, l.Fail
}

func (l *MemLiveCredit) Reset(_ context.Context, co int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Calls++
	was := l.V[co]
	l.V[co], l.Index[co] = 0, true
	return was, nil
}

func (l *MemLiveCredit) Seeded(context.Context) ([]int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Calls++
	var out []int64
	for id := range l.Index {
		out = append(out, id)
	}
	return out, nil
}

// Count is a company's live count (found=false: no counter).
func (l *MemLiveCredit) Count(co int64) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	v, ok := l.V[co]
	return v, ok
}

// CallsMade is the round trips made so far.
func (l *MemLiveCredit) CallsMade() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.Calls
}

// CreditContract runs the contract every dal.LiveCredit keeps on a live
// one (company: a company id whose counter the caller may change; the
// counter is reset first and left at 0).
func CreditContract(t interface {
	Helper()
	Fatalf(string, ...any)
}, l dal.LiveCredit, company int64) {
	t.Helper()
	ctx := context.Background()
	if _, err := l.Reset(ctx, company); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if v, found, err := l.Used(ctx, company); err != nil || !found || v != 0 {
		t.Fatalf("after a reset: %d %v %v", v, found, err)
	}
	if ok, _ := l.IsSeeded(ctx, company); !ok {
		t.Fatalf("a reset puts the counter on the index")
	}
	if v, err := l.Add(ctx, company, 700); err != nil || v != 700 {
		t.Fatalf("add: %d %v", v, err)
	}
	if v, err := l.Add(ctx, company, -1000); err != nil || v != 0 {
		t.Fatalf("a give-back never goes below 0: %d %v", v, err)
	}
	res := l.AddMany(ctx, []dal.Deduction{{Company: company, Units: 50}, {Company: company, Units: -20}, {Company: company, Units: -100}})
	if res[0].Left != 50 || res[1].Left != 30 || res[2].Left != 0 || res[0].Err != nil || res[2].Err != nil {
		t.Fatalf("add many: %+v", res)
	}
	if v, err := l.SeedOnTop(ctx, company, 999); err != nil || v != 0 {
		t.Fatalf("a seeded counter is not seeded again: %d %v", v, err)
	}
	ids, err := l.Seeded(ctx)
	found := false
	for _, id := range ids {
		found = found || id == company
	}
	if err != nil || !found {
		t.Fatalf("seeded %v %v", ids, err)
	}
	if was, err := l.Reset(ctx, company); err != nil || was != 0 {
		t.Fatalf("reset %d %v", was, err)
	}
}

package dal

import (
	"context"
	"fmt"

	"github.com/yakugate/yakugate/internal/platform/config"
)

// The credit limit of a postpaid company (bulk campaigns plan, Saleem 19 Nov
// 2026; config/0196): its charges are counted, in millionths of its
// currency, while companies.credit_limit_on is 1. With Redis the live count
// is one counter on the main Redis, cr:co:<company> (LiveCredit), copied back
// to companies.credit_used_micro like the balance; without Redis that column
// is the count (CreditStore.AddCreditUsed). billing.Credit is the one user.

// CreditLimitRow is one company's credit limit as stored.
type CreditLimitRow struct {
	Company    int64
	On         bool
	Prepaid    bool
	LimitMicro int64
	UsedMicro  int64  // credit_used_micro: the count (no Redis) or its copy
	OnLimit    string // stop | warn
	WarnPct    int
}

// CreditStore is the credit limit's rows in the config store.
type CreditStore interface {
	// CreditLimits is every company whose credit limit is on. A store
	// without config/0196 answers its error.
	CreditLimits(ctx context.Context) ([]CreditLimitRow, error)
	// CreditOf is one company's credit limit; have=false (and no error) on
	// a store without the columns. ErrNoRows: no such company.
	CreditOf(ctx context.Context, company int64) (r CreditLimitRow, have bool, err error)
	// AddCreditUsed adds micro (negative = given back, never below 0) to
	// credit_used_micro and answers it after, in one transaction (the count
	// of a gateway with no Redis). updated_at is kept.
	AddCreditUsed(ctx context.Context, company, micro int64) (after int64, err error)
	// SetCreditUsed writes credit_used_micro (the live count's copy, or a
	// reset). updated_at is kept: the copy is not a change of settings.
	SetCreditUsed(ctx context.Context, company, micro int64) error
	// InsertCreditHistory appends one credit_history row.
	InsertCreditHistory(ctx context.Context, r CreditHistoryRow) error
	// LastReset is the id of the company's newest credit_history row of kind
	// reset (0 = never reset): the count's epoch. A campaign's credit held
	// before a reset is not given back after it (the reset zeroed it).
	LastReset(ctx context.Context, company int64) (int64, error)
}

// LiveCredit is the live credit counts on the main Redis: cr:co:<company>,
// and the index cridx of the counters seeded from credit_used_micro.
type LiveCredit interface {
	// Add adds micro to the company's count and answers it after: ONE
	// INCRBY, the one call a counted message is. A negative micro (a
	// give-back) never takes the count below 0.
	Add(ctx context.Context, company, micro int64) (after int64, err error)
	// AddMany is Add for many companies in one round trip; each answer is
	// in the order asked.
	AddMany(ctx context.Context, adds []Deduction) []Deducted
	// IsSeeded says the company's counter was seeded from
	// credit_used_micro (it is on the index).
	IsSeeded(ctx context.Context, company int64) (bool, error)
	// SeedOnTop adds micro (credit_used_micro) to a counter not yet on the
	// index and puts it there — once, whoever asks. Answers the count after.
	SeedOnTop(ctx context.Context, company, micro int64) (int64, error)
	// Used is the count as it stands; found=false when there is no counter.
	Used(ctx context.Context, company int64) (micro int64, found bool, err error)
	// Reset puts the count to 0 (and on the index) and answers what it was.
	Reset(ctx context.Context, company int64) (before int64, err error)
	// Seeded is every company on the index.
	Seeded(ctx context.Context) ([]int64, error)
}

// OpenCredit opens the credit limit's rows (the install's SQL database) and,
// when Redis is set, its live counts. A DAL that keeps none answers nil, nil:
// no credit limits on this gateway.
func OpenCredit(cfg config.Config) (CreditStore, LiveCredit, error) {
	sqlOn := SQL(cfg)
	d, ok := Lookup(sqlOn)
	if !ok {
		return nil, nil, fmt.Errorf("dal: no %s DAL in this binary (have %v)", sqlOn, Registered())
	}
	if d.CreditStore == nil {
		return nil, nil, nil
	}
	s, err := d.CreditStore(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("dal: credit limits on %s: %w", sqlOn, err)
	}
	if !cfg.RedisEnabled() {
		return s, nil, nil
	}
	r, ok := Lookup(config.BackendRedis)
	if !ok || r.LiveCredit == nil {
		return nil, nil, fmt.Errorf("dal: live credit on redis: %w", ErrNotServed)
	}
	l, err := r.LiveCredit(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("dal: live credit on redis: %w", err)
	}
	return s, l, nil
}

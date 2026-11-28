package pipeline

import (
	"context"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/model"
)

// --- stage 13/18: credit / balance --- [SCOPE P1-12]
type creditStage struct {
	// fresh reads the balance as it stands now, asked only when the
	// reference cache's copy says nothing is left. nil = the copy decides.
	fresh *freshBalance
	// bundles lets through a message SMS bundles cover (peek only: the units
	// are taken at the account's charge point). nil = no bundles.
	bundles BundleCoverer
	// credit says a postpaid company's credit limit is reached (config/0196,
	// bulk campaigns plan). nil = no credit limits on this gateway.
	credit CreditGate
}

// CreditGate says a stop company's credit limit is reached, from the count
// the process last saw (at most a second old): no call per message. Both
// billing reservers are one (billing.Credit.Reached).
type CreditGate interface {
	CreditReached(ctx context.Context, company int64, l model.CreditLimit) bool
}

// creditGateOf is r's credit gate, nil when it has none.
func creditGateOf(r any) CreditGate {
	if g, ok := r.(CreditGate); ok && g != nil {
		return g
	}
	return nil
}

// bundleCovererOf is r's door to the SMS bundles, nil when it has none.
func bundleCovererOf(r any) BundleCoverer {
	if b, ok := r.(BundleCoverer); ok && b != nil {
		return b
	}
	return nil
}

func (creditStage) Name() string { return "credit" }

// Settles against the TENANT balance — the only balance there is now
// (2026-07-28, migration 0044/0045 removed the per-account fallback). An
// account with no company link can never be Prepaid()==true, so it always
// passes this gate (treated as postpaid, not free of charge — P9 still rates
// and invoices it). Charging itself is P9's job (D-033) — this is only the gate.
//
// The reference cache's copy of the balance is up to 30 s old. A refusal is
// checked against the balance as it stands (fresh) before it is given:
// after a top-up from 0 every send was refused 402 for 12–30 s, the customer
// having just paid (go-live test 18 Oct, P1 C3, P9 C3). A send the copy lets
// through is not read again: the hold at acceptance reads the live balance
// itself, and a balance may go below zero by what billing takes later.
//
// How the account pays (bundle_use, config/0192; Saleem 19 Nov 2026):
//   - bundle_only: the balance never matters (no money is taken); refused
//     NO_BUNDLE_UNITS when the bundles cannot cover every part, as far as
//     can be told now (the network may not be known yet: the enqueue
//     stage's take decides);
//   - balance_only: the balance alone, as before bundles;
//   - bundle_first: nothing on the balance, but bundles that cover every
//     part — through; bundles that cover part — through too, marked
//     CreditShort: the price is not known here, and parts no card prices
//     are free (the enqueue stage refuses when they have a price).
func (s creditStage) Run(ctx context.Context, e *Envelope) *Reject {
	use := billing.NormalBundleUse(e.Account.BundleUse)
	if use == billing.BundleOnly {
		if e.Msg == nil {
			return nil
		}
		parts := maxInt(e.Msg.Segments, 1)
		if s.bundles == nil || s.bundles.PeekBundles(ctx, billing.CoverOf(e.Msg, e.Account.CompanyID, parts)) < parts {
			return noBundleUnits()
		}
		return nil
	}
	// A postpaid company at its credit limit in stop mode (config/0196;
	// Saleem 19 Nov 2026): refused, unless bundles cover every part (no
	// money is counted for those). Warn mode is never refused here.
	if l := e.Account.CompanyCredit; l.On && l.Stop && !e.Account.Prepaid() && s.credit != nil &&
		s.credit.CreditReached(ctx, e.Account.CompanyID, l) {
		if use == billing.BundleFirst && s.bundles != nil && e.Msg != nil {
			parts := maxInt(e.Msg.Segments, 1)
			if s.bundles.PeekBundles(ctx, billing.CoverOf(e.Msg, e.Account.CompanyID, parts)) >= parts {
				return nil
			}
		}
		return creditLimitReached()
	}
	if !e.Account.Prepaid() || e.Account.EffectiveBalance() > 0 {
		return nil
	}
	if b, ok := s.fresh.balance(ctx, e.Account.CompanyID); ok && b > 0 {
		return nil
	}
	// Nothing on the balance, but bundles that cover every part of it (18
	// Nov 2026): no money is needed for it. Its lookup fee, or parts no
	// bundle has left by its charge point, are still refused at the hold or
	// booked into the negative later, as any charge after acceptance is.
	if use == billing.BundleFirst && s.bundles != nil && e.Msg != nil {
		parts := maxInt(e.Msg.Segments, 1)
		n := s.bundles.PeekBundles(ctx, billing.CoverOf(e.Msg, e.Account.CompanyID, parts))
		if n >= parts {
			return nil
		}
		if n > 0 {
			e.CreditShort = true
			return nil
		}
	}
	return reject(402, "INSUFFICIENT_BALANCE")
}

// noBundleUnits is the refusal of a bundle_only account's message no active
// bundle covers in full: 402 as an insufficient balance, its own reason.
func noBundleUnits() *Reject {
	return reject(402, billing.ReasonNoBundleUnits+": the account pays with bundles only and no active bundle has units for every part of this message")
}

// creditLimitReached is the refusal of a stop company's message at its
// credit limit: 402 as an insufficient balance, its own reason.
func creditLimitReached() *Reject {
	return reject(402, billing.ReasonCreditLimit+": the company has reached its credit limit")
}

// BalanceReader says a company's balance as it stands now. Both billing
// reservers do: the live Redis counter when there is one, else
// companies.balance.
type BalanceReader interface {
	Balance(ctx context.Context, companyID int64) (float64, error)
}

// freshBalance asks a BalanceReader, at most once a second per company: a
// customer at 0 that keeps sending must not cost a read per refusal.
type freshBalance struct {
	r   BalanceReader
	ttl time.Duration

	mu sync.Mutex
	m  map[int64]freshEntry
}

type freshEntry struct {
	v  float64
	at time.Time
}

// freshBalanceEvery is how long one answer of the balance is used.
const freshBalanceEvery = time.Second

// newFreshBalance is a freshBalance over r when r can say a balance, else nil.
func newFreshBalance(r any) *freshBalance {
	br, ok := r.(BalanceReader)
	if !ok || br == nil {
		return nil
	}
	return &freshBalance{r: br, ttl: freshBalanceEvery, m: map[int64]freshEntry{}}
}

// balance is the company's balance now, or within the last ttl. ok=false
// when it cannot be read (the cached copy then decides, as before).
func (f *freshBalance) balance(ctx context.Context, companyID int64) (float64, bool) {
	if f == nil || companyID == 0 {
		return 0, false
	}
	f.mu.Lock()
	if e, hit := f.m[companyID]; hit && time.Since(e.at) < f.ttl {
		f.mu.Unlock()
		return e.v, true
	}
	f.mu.Unlock()
	cctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	v, err := f.r.Balance(cctx, companyID)
	if err != nil {
		return 0, false
	}
	f.mu.Lock()
	f.m[companyID] = freshEntry{v: v, at: time.Now()}
	f.mu.Unlock()
	return v, true
}

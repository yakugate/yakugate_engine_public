package dal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/platform/config"
)

// SMS bundles (customer scope, the PO via Saleem 18 Nov 2026; config/0187): a
// quantity of SMS parts a company buys, used by its messages before they are
// charged at the rate card. The rows are in the config store (BundleStore);
// with Redis set, each bundle's units left are a live counter on the main
// Redis (LiveBundles: bdl:<id>), as a prepaid balance is; without Redis the
// row itself is the counter (BundleStore.TakeUnits). What a bundle covers
// and in which order bundles are used is internal/billing's (bundles.go).

// The states of a bundle (bundles.status).
const (
	BundleActive    = "active"
	BundleUsedUp    = "used_up"
	BundleExpired   = "expired"
	BundleCancelled = "cancelled"
	// BundleQueued is a renewal bought before its bundle ended (19 Nov
	// 2026, config/0191): never drawn from, no live counter; it starts
	// (active, its dates set again) when the bundle it renews expires, is
	// used up or ends.
	BundleQueued = "queued"
)

// BundleRow is one bundles row.
type BundleRow struct {
	ID, PlanID, Company int64
	Account             int64 // 0 = the company's, shared by its accounts
	Name                string
	// Coverage: MsgType any | transactional | promotional and Direction
	// mt | mo | both copied from the plan at activation; Operators and
	// Senders their JSON arrays, "" = any, given when the bundle is bought
	// (19 Nov 2026; before, copied from the plan).
	MsgType, Direction string
	Operators, Senders string
	// UnitsTotal = units + bonus + rolled in; UnitsUsed as the store holds it.
	UnitsTotal, UnitsUsed, BonusUnits int64
	RolledIn, RolledOut, RolledFrom   int64
	EndedLeft                         int64
	Ended                             bool // ended_left is set (expired or cancelled)
	StartsAt, ExpiresAt, EndedAt      time.Time
	Status                            string
	Rollover                          string // lost | next | extend
	RolloverDays, LowAlertPct         int
	Payment, PaymentRef, Model        string
	Price                             int64 // ledger units (DECIMAL(14,4) x 10000)
	Currency                          string
	CancelReason, CreatedBy           string
	CreatedAt                         time.Time
	// Renewing (19 Nov 2026, config/0191). AutoRenew: the bundle buys its
	// own renewal when it expires or is used up (paid from the balance).
	// RenewOf: on a renewal, the bundle it renews (0 = a purchase).
	// RenewedBy: on a renewed bundle, its renewal, queued or started (0 =
	// none; at most one). RenewFailedAt / RenewError: the last auto renewal
	// that could not be made, and why (zero / "" = none).
	AutoRenew          bool
	RenewOf, RenewedBy int64
	RenewFailedAt      time.Time
	RenewError         string
	// LowAlertPcts (19 Nov 2026, config/0193): the "% left" thresholds the
	// Admin API tells, copied from the plan when the bundle is bought (a
	// renewal takes the plan's list then); nil on a row bought before =
	// [LowAlertPct] (AlertPctsOf). AlertedPcts: those the Admin API has told
	// already (written by it only; the engine never writes it).
	LowAlertPcts, AlertedPcts []int
}

// Left is the units the row says are left (total - used, never below 0).
func (b BundleRow) Left() int64 {
	if l := b.UnitsTotal - b.UnitsUsed; l > 0 {
		return l
	}
	return 0
}

// BundlePlan is one bundle_plans row.
type BundlePlan struct {
	ID                        int64
	Name                      string
	Units, BonusUnits         int64
	ValidityDays              int
	MsgType, Direction        string
	Operators, Senders        string
	Price                     int64 // ledger units
	Currency                  string
	Rollover                  string
	RolloverDays, LowAlertPct int
	Disabled                  bool
	// LowAlertPcts (19 Nov 2026, config/0193): the plan's "% left"
	// thresholds, highest first; nil on a plan saved before = [LowAlertPct]
	// (0 = none). AlertPcts reads either.
	LowAlertPcts []int
}

// AlertPcts is the plan's "% left" thresholds: its list, else its one old
// value (0 = none).
func (p BundlePlan) AlertPcts() []int { return AlertPctsOf(p.LowAlertPcts, p.LowAlertPct) }

// AlertPctsOf is a list of "% left" thresholds as it is kept (several, since
// 19 Nov 2026), else the one old value: nil list = [single] (0 = none); an
// empty list stays empty (no alerts). Whole percentages 1-99, each once,
// highest first.
func AlertPctsOf(list []int, single int) []int {
	if list == nil {
		if single > 0 && single < 100 {
			return []int{single}
		}
		return []int{}
	}
	seen := map[int]bool{}
	out := make([]int, 0, len(list))
	for _, v := range list {
		if v >= 1 && v <= 99 && !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Sort(sort.Reverse(sort.IntSlice(out)))
	return out
}

// ParseAlertPcts reads a JSON list of percentages as a column holds it; ""
// (NULL) or text that is not a list = nil (not set).
func ParseAlertPcts(js string) []int {
	if strings.TrimSpace(js) == "" {
		return nil
	}
	var raw []float64
	if json.Unmarshal([]byte(js), &raw) != nil {
		return nil
	}
	out := make([]int, 0, len(raw))
	for _, v := range raw {
		out = append(out, int(v))
	}
	return out
}

// AlertPctsJSON is a list of percentages as a column holds it ([] for none).
func AlertPctsJSON(list []int) string {
	if list == nil {
		list = []int{}
	}
	js, _ := json.Marshal(list)
	return string(js)
}

// FirstAlertPct is the old single column's value for a list: its highest (0
// for none), so an older reader still warns once.
func FirstAlertPct(list []int) int {
	if len(list) == 0 {
		return 0
	}
	return list[0]
}

// BundleCompany is a company as a bundle's activation reads it, under its
// row lock.
type BundleCompany struct {
	ID       int64
	Balance  int64 // ledger units, companies.balance
	Prepaid  bool
	Currency string
}

// ErrBundleShort is a balance that does not cover a bundle's price (a
// prepaid company paying from its balance).
var ErrBundleShort = errors.New("the balance does not cover the bundle's price")

// BundleMark is a BundleStore that answers its newest bundle's id at once
// (MAX(id), the primary key; 0 = none). Every process reads it each second
// and reads its usable bundles again when it moved, so a bundle bought (or
// renewed) through one gateway is used by every process within about a
// second, not at its next 15 s read (NEWA-F7, 23 Nov 2026).
type BundleMark interface {
	LastBundleID(ctx context.Context) (int64, error)
}

// BundleStore is the bundles in the config store.
type BundleStore interface {
	// Usable is every bundle that may still be used or have units given
	// back: active or used up, not yet expired (expires_at after now).
	Usable(ctx context.Context, now time.Time) ([]BundleRow, error)
	// Bundle reads one bundle; found=false when there is none.
	Bundle(ctx context.Context, id int64) (BundleRow, bool, error)
	// OfCompany is up to limit bundles of a company, newest first (the
	// engine's /admin/bundles/state).
	OfCompany(ctx context.Context, company int64, limit int) ([]BundleRow, error)
	// Plan reads one plan; found=false when there is none.
	Plan(ctx context.Context, id int64) (BundlePlan, bool, error)
	// LeftToSeed is what a live counter is seeded from: units_total -
	// units_used of a bundle that may be used now (active or used up,
	// started, not expired), read under its row lock so a bundle being
	// ended is waited for; ok=false for any other.
	LeftToSeed(ctx context.Context, id int64, now time.Time) (left int64, ok bool, err error)
	// TakeUnits takes up to n units of a usable bundle under its row lock
	// (no Redis: the row is the counter): taken may be less than n, 0 when
	// none is left or the bundle cannot be used now; left is after.
	TakeUnits(ctx context.Context, id, n int64, now time.Time) (taken, left int64, err error)
	// AddHeld moves units_held by n (config/0199; negative = spent or given
	// back, never below 0): the units campaigns hold on the bundle, which
	// LeftToSeed leaves out (19 Nov 2026).
	AddHeld(ctx context.Context, id, n int64) error
	// GiveUnits gives n units back to a bundle that is not ended (no Redis);
	// false = it has ended, nothing given.
	GiveUnits(ctx context.Context, id, n int64) (bool, error)
	// AddUsed moves units_used by n (negative = given back), many bundles,
	// one transaction: the DB worker's, with Redis.
	AddUsed(ctx context.Context, used map[int64]int64) error
	// Due is up to limit bundles not ended whose expiry is at or before now.
	Due(ctx context.Context, now time.Time, limit int) ([]BundleRow, error)
	// Queued is up to limit renewals waiting to start (status queued), oldest
	// first: the sweep starts one whose bundle has ended.
	Queued(ctx context.Context, limit int) ([]BundleRow, error)
	// PendingRolls is up to limit bundles ended with units left that roll to
	// the next one of their plan ('next') and whose rollover days have not
	// passed: ended_left > 0, nothing rolled out yet, units of their own left.
	PendingRolls(ctx context.Context, now time.Time, limit int) ([]BundleRow, error)
	// UsedUpFlips (no Redis) marks active bundles with nothing left used up,
	// and used-up ones given units back active again; answers how many.
	UsedUpFlips(ctx context.Context) (int64, error)
	// SetStatus moves a bundle from one state to another; false = it was
	// not in that state.
	SetStatus(ctx context.Context, id int64, from, to string) (bool, error)
	// InTx runs fn in one transaction of the config store: committed when fn
	// returns nil, rolled back otherwise.
	InTx(ctx context.Context, fn func(BundleTx) error) error
}

// BundleTx is the steps of one bundle transaction (activation, cancel,
// expiry, rollover), each row it reads locked until the end.
type BundleTx interface {
	// Company reads a company under its row lock.
	Company(ctx context.Context, id int64) (BundleCompany, bool, error)
	// Plan reads a plan (no lock): an auto renewal's terms, read in its
	// transaction.
	Plan(ctx context.Context, id int64) (BundlePlan, bool, error)
	// AccountCompany is the company an account belongs to (0 = none).
	AccountCompany(ctx context.Context, account int64) (int64, bool, error)
	// Bundle reads a bundle under its row lock.
	Bundle(ctx context.Context, id int64) (BundleRow, bool, error)
	// SamePlan is the usable bundle (active or used up, not expired at now)
	// of one company, account scope (0 = the company's) and plan, other
	// than not, that expires first and that match accepts (nil = any), under
	// its row lock. match is the same coverage since 19 Nov 2026 (a
	// bundle's operators and senders are set when it is bought); the rows
	// of the plan it reads are locked, up to 200 of them.
	SamePlan(ctx context.Context, company, account, plan, not int64, now time.Time, match func(BundleRow) bool) (BundleRow, bool, error)
	// OpenOfPlan is every bundle of one owner (company, and account: 0 = the
	// company's own) and plan that is still open — active, used up or a
	// queued renewal, whatever its expiry — under the rows' locks (19 Nov
	// 2026: one open subscription per plan per owner). Called after the
	// company row is locked, so two purchases at once see each other.
	OpenOfPlan(ctx context.Context, company, account, plan int64) ([]BundleRow, error)
	// Insert writes a new bundle; its id. Status is b.Status when it is
	// BundleQueued, else active; auto_renew, renew_of_id and low_alert_pcts
	// (AlertPctsOf(b.LowAlertPcts, b.LowAlertPct)) are b's.
	Insert(ctx context.Context, b BundleRow) (int64, error)
	// End ends a bundle that is not ended — active, used up or queued —
	// (status to expired or cancelled, ended_left, ended_at, a cancel's
	// reason); false = it had ended.
	End(ctx context.Context, id int64, status string, left int64, reason string, at time.Time) (bool, error)
	// Start starts a queued renewal: active, starting and expiring at the
	// times given; false = it was not queued.
	Start(ctx context.Context, id int64, starts, expires time.Time) (bool, error)
	// SetRenewedBy sets a bundle's renewal (renewed_by_id) to to, only when
	// it is was now (0 = none); false = it was not. The guard against two
	// renewals of one bundle.
	SetRenewedBy(ctx context.Context, id, was, to int64) (bool, error)
	// RenewFailed records an auto renewal that could not be made.
	RenewFailed(ctx context.Context, id int64, at time.Time, why string) error
	// SetAutoRenew turns a bundle's auto renew on or off; turning it on
	// clears the failure recorded (renew_failed_at, renew_error). false =
	// no such bundle.
	SetAutoRenew(ctx context.Context, id int64, on bool) (bool, error)
	// RollInto moves units from src into dst: dst's units_total and
	// rolled_in_units grow by units, its rolled_from_id is src and its expiry
	// moves to expires when that is later (zero = unchanged); src's
	// rolled_out_units becomes units. false = src had rolled already.
	RollInto(ctx context.Context, src, dst, units int64, expires time.Time) (bool, error)
	// TakeBalance moves a company's balance of record down by units
	// (companies.balance) and writes its ledger row (balance_history, type
	// adjust, the amount negative, reference "bundle:<id>").
	TakeBalance(ctx context.Context, company, units, before int64, reference, reason, by string) error
}

// LiveBundles is the bundles' live counters on the main Redis: bdl:<id>, the
// units left, and the index of the counters seeded (bdlidx). Each method is
// one script or one pipeline.
type LiveBundles interface {
	// Take takes up to n units: taken may be less than n (0 when none is
	// left); found=false when the counter is not there (seed it first).
	// Never makes a counter, never goes below zero.
	Take(ctx context.Context, id, n int64) (taken, left int64, found bool, err error)
	// Give gives n units back to a counter that is there; false = none
	// (ended, or not seeded: the store's units_used gives it back then).
	Give(ctx context.Context, id, n int64) (bool, error)
	// Seed makes the counter at left when it is not there (SET NX) and puts
	// it on the index; answers the counter after.
	Seed(ctx context.Context, id, left int64) (int64, error)
	// Credit adds delta to a counter that is there, else makes it at
	// newLeft; on the index either way. Called under the bundle's row lock
	// before the commit, as a balance credit is (dal/redis CreditLive).
	Credit(ctx context.Context, id, delta, newLeft int64) error
	// End removes a counter and answers what it held; found=false when it
	// was not there.
	End(ctx context.Context, id int64) (left int64, found bool, err error)
	// Lefts reads many counters; a counter not there is missing from the
	// answer.
	Lefts(ctx context.Context, ids []int64) (map[int64]int64, error)
	// Seeded is the ids on the index.
	Seeded(ctx context.Context) ([]int64, error)
	// Drop removes a counter and its index entry (the sweep's remover).
	Drop(ctx context.Context, id int64) error
	// DebitBalance takes units from a company's live balance (bal:co:<id>)
	// for a bundle's price, only when it covers them: the counter when it is
	// there, else the balance of record given (before, made into the counter
	// less units). Called under the company's row lock before the commit.
	DebitBalance(ctx context.Context, company, units, before int64) (ok bool, left int64, err error)
	// CreditBalance gives units back to the live balance (an activation
	// whose commit failed).
	CreditBalance(ctx context.Context, company, units int64) error
	// Unsent says Redis certainly did not run a call.
	Unsent(err error) bool
}

// OpenBundles opens the bundles' rows on the install's SQL database (nil
// with no error when its DAL keeps none) and, with Redis set, their live
// counters on the main Redis.
func OpenBundles(cfg config.Config) (BundleStore, LiveBundles, error) {
	sqlOn := SQL(cfg)
	d, ok := Lookup(sqlOn)
	if !ok {
		return nil, nil, fmt.Errorf("dal: no %s DAL in this binary (have %v)", sqlOn, Registered())
	}
	if d.Bundles == nil {
		return nil, nil, nil
	}
	s, err := d.Bundles(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("dal: bundles on %s: %w", sqlOn, err)
	}
	if !cfg.RedisEnabled() {
		return s, nil, nil
	}
	r, ok := Lookup(config.BackendRedis)
	if !ok || r.LiveBundles == nil {
		return nil, nil, fmt.Errorf("dal: live bundles on redis: %w", ErrNotServed)
	}
	l, err := r.LiveBundles(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("dal: live bundles on redis: %w", err)
	}
	return s, l, nil
}

package billing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

// Activating, cancelling and ending bundles (18 Nov 2026): the engine's
// /admin/bundles/* (httpserver) and the bundle sweep (the DB worker, each
// minute). Each change is one transaction of the config store, its rows
// locked; a live counter it moves (the bundle's, the company's balance) is
// moved under those locks before the commit, as a balance credit is
// (dal/redis CreditLive), and moved back when the commit fails.

// Payment of a bundle.
const (
	PayBalance  = "balance"  // the company's balance: a prepaid company is debited once, a postpaid one gets an invoice line
	PayExternal = "external" // paid to a third party: a reference, nothing deducted
)

// Rollover at expiry.
const (
	RollLost   = "lost"
	RollNext   = "next"
	RollExtend = "extend"
)

// BundleError is a refusal with the HTTP status the admin endpoint answers;
// Field names the input it is about ("" = none named).
type BundleError struct {
	Status int
	Code   string
	Msg    string
	Field  string
	// Latest is, on a CANCEL_LATEST refusal, the entry of the subscription
	// to cancel instead (0 = none).
	Latest int64
	// BundleID is, on an ALREADY_SUBSCRIBED refusal, the latest entry of the
	// subscription the owner holds (0 = none).
	BundleID int64
}

func (e *BundleError) Error() string { return e.Msg }

func bundleErr(status int, code, format string, a ...any) error {
	return &BundleError{Status: status, Code: code, Msg: fmt.Sprintf(format, a...)}
}

func fieldErr(field, code, format string, a ...any) error {
	return &BundleError{Status: 400, Code: code, Msg: fmt.Sprintf(format, a...), Field: field}
}

// BundleListMax is the most operators, and the most senders, a bundle is
// bought with (the Admin API's LIST_MAX).
const BundleListMax = 500

// CleanBundleOperators reads the networks a bundle is bought for (PO via
// Saleem, 19 Nov 2026: set when it is bought, as they differ per customer):
// each an MCC alone ("410", every network of the country) or an MCC and its
// MNC ("41001", "410-01", "410/01"), as the Admin API's cleanOperators takes
// them and NetsOf reads them. Each network once (by its code), the text as
// given, trimmed. The JSON text the row holds; "" = any network (nil or
// empty). 400 BAD_OPERATORS naming operators[i].
func CleanBundleOperators(list []string) (string, error) {
	if len(list) == 0 {
		return "", nil
	}
	if len(list) > BundleListMax {
		return "", fieldErr("operators", "BAD_OPERATORS", "operators: at most %d networks", BundleListMax)
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(list))
	for i, s := range list {
		s = strings.TrimSpace(s)
		code := boughtNet(s)
		if code == "" {
			return "", fieldErr(fmt.Sprintf("operators[%d]", i), "BAD_OPERATORS",
				"%q is not a network: write MCC and MNC (41001, 410-01, 410/01) or a country's MCC alone (410)", s)
		}
		if !seen[code] {
			seen[code] = true
			out = append(out, s)
		}
	}
	js, _ := json.Marshal(out)
	return string(js), nil
}

// boughtNet is the code of a network as a bundle is bought with it: three
// digits of MCC, then nothing or two or three digits of MNC, together or
// split by '-' or '/'; "" when it is not one.
func boughtNet(s string) string {
	mcc, mnc := s, ""
	if i := strings.IndexAny(s, "-/"); i >= 0 {
		mcc, mnc = s[:i], s[i+1:]
		if mnc == "" {
			return ""
		}
	} else if len(s) > 3 {
		mcc, mnc = s[:3], s[3:]
	}
	if len(mcc) != 3 || !digits(mcc) {
		return ""
	}
	if mnc != "" && (len(mnc) < 2 || len(mnc) > 3 || !digits(mnc)) {
		return ""
	}
	return netCode(mcc + "-" + mnc)
}

// CleanBundleSenders reads the senders (short codes) a bundle is bought for:
// each trimmed, not empty, and one ok accepts (the gateway's sender rule,
// senderid.WellFormed, which the admin endpoint gives; nil = any text); each
// once, case not counted (as sendersOf matches). The JSON text the row
// holds; "" = any sender. 400 BAD_SENDERS naming senders[i]. Whether the
// owner holds the sender is the Admin API's to judge (the accounts' senders).
func CleanBundleSenders(list []string, ok func(string) bool) (string, error) {
	if len(list) == 0 {
		return "", nil
	}
	if len(list) > BundleListMax {
		return "", fieldErr("senders", "BAD_SENDERS", "senders: at most %d senders", BundleListMax)
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(list))
	for i, s := range list {
		s = strings.TrimSpace(s)
		if s == "" || (ok != nil && !ok(s)) {
			return "", fieldErr(fmt.Sprintf("senders[%d]", i), "BAD_SENDERS",
				"%q is not a sender the gateway accepts (digits up to 15, or a name of up to 11 letters, digits, spaces and . - _)", s)
		}
		if k := senderKey(s); !seen[k] {
			seen[k] = true
			out = append(out, s)
		}
	}
	js, _ := json.Marshal(out)
	return string(js), nil
}

// sameCoverage says two bundles cover the same messages: the same type and
// direction, the same set of networks and the same set of senders (order
// and spelling not counted; any is the same as any only). Rollover extend
// and next move units only between bundles that cover the same (19 Nov
// 2026: each bundle's operators and senders are set when it is bought).
func sameCoverage(a, b dal.BundleRow) bool {
	if typeWord(a.MsgType) != typeWord(b.MsgType) || directionWord(a.Direction) != directionWord(b.Direction) {
		return false
	}
	return sameSet(setOf(NetsOf(a.Operators)), setOf(NetsOf(b.Operators))) &&
		sameSet(sendersOf(a.Senders), sendersOf(b.Senders))
}

// typeWord and directionWord are a bundle's type and direction as
// CoverageMatches reads them (anything else is any, and mt).
func typeWord(t string) string {
	switch w := strings.ToLower(strings.TrimSpace(t)); w {
	case model.MsgTypeTransactional, model.MsgTypePromotional:
		return w
	}
	return "any"
}

func directionWord(d string) string {
	switch w := strings.ToLower(strings.TrimSpace(d)); w {
	case "mo", "both":
		return w
	}
	return "mt"
}

func setOf(list []string) map[string]bool {
	if list == nil {
		return nil
	}
	m := make(map[string]bool, len(list))
	for _, x := range list {
		m[x] = true
	}
	return m
}

// sameSet compares two sets; nil (any) equals nil only.
func sameSet(a, b map[string]bool) bool {
	if (a == nil) != (b == nil) || len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

// Activation is an admin's purchase of a bundle.
type Activation struct {
	PlanID     int64
	Company    int64
	Account    int64  // 0 = the company's, shared by its accounts
	Payment    string // PayBalance | PayExternal
	PaymentRef string // required for PayExternal
	StartsAt   time.Time
	// Rollover and RolloverDays override the plan's ("" / nil = the plan's).
	Rollover     string
	RolloverDays *int
	By           string
	// Operators and Senders are the bundle's coverage, given when it is
	// bought (PO via Saleem, 19 Nov 2026: they differ per customer, so a
	// plan no longer holds them): networks and short codes as
	// CleanBundleOperators / CleanBundleSenders read them; nil or empty =
	// any. An Admin API before 19 Nov sends neither: the bundle covers any.
	Operators, Senders []string
	// SenderOK is the sender rule the senders are judged by (nil = any text).
	SenderOK func(string) bool
	// AutoRenew: the bundle renews itself when it expires or is used up
	// (19 Nov 2026); a balance payment only.
	AutoRenew bool
}

// Activated is what an activation did.
type Activated struct {
	Bundle dal.BundleRow
	// ExtendedFrom / Moved: a purchase topped up from the owner's bundle of
	// the same plan (rollover extend) until 19 Nov 2026. Always 0 now —
	// buying again is refused while the plan is held open, and extend carries
	// units into the renewal at expiry — kept for the answer's shape.
	ExtendedFrom, Moved int64
	// Debited is the price taken from a prepaid balance (ledger units);
	// BalanceAfter the balance then (nil = nothing taken).
	Debited      int64
	BalanceAfter *int64
}

// RolloverOK says a rollover word is one of the three.
func RolloverOK(r string) bool { return r == RollLost || r == RollNext || r == RollExtend }

// Activate buys a bundle of a plan for a company (or one of its accounts):
// its row written, its counter made, and for a balance payment of a prepaid
// company the price taken from the live balance (refused when it does not
// cover it). The networks and senders are the purchase's (a.Operators,
// a.Senders), not the plan's.
//
// ONE OPEN SUBSCRIPTION PER PLAN PER OWNER (Saleem, 19 Nov 2026): the owner
// is the whole company (account 0) or one account; a plan the owner holds
// open — any bundle of it active, used up or queued — is refused 409
// ALREADY_SUBSCRIBED (field plan_id, BundleError.BundleID = the latest entry
// of that subscription): it is renewed instead, or bought again once it is
// cancelled or has expired. The check runs inside the transaction, after the
// company row is locked, so two purchases at once cannot both pass. A
// company-wide bundle and an account's own of the same plan are two owners.
// An entry still open only because the sweep has not reached it yet (past
// its expiry, or left by a cancelled subscription) is settled first and the
// purchase tried once more.
//
// Buying no longer tops anything up: rollover "extend" carries units into
// the next bundle of the same subscription (its renewal) when the bundle
// expires (expire). Auto renew is a prepaid company's only (400
// AUTO_RENEW_POSTPAID, field auto_renew).
func (b *Bundles) Activate(ctx context.Context, a Activation) (Activated, error) {
	var out Activated
	if b == nil {
		return out, bundleErr(503, "NO_BUNDLES", "this gateway keeps no bundles")
	}
	if a.PlanID <= 0 || a.Company <= 0 {
		return out, bundleErr(400, "BAD_REQUEST", "plan_id and company_id are required")
	}
	a.Payment = strings.ToLower(strings.TrimSpace(a.Payment))
	if a.Payment == "" {
		a.Payment = PayBalance
	}
	var err error
	if a.Payment, a.PaymentRef, err = cleanPayment(a.Payment, a.PaymentRef, a.AutoRenew); err != nil {
		return out, err
	}
	plan, found, err := b.store.Plan(ctx, a.PlanID)
	if err != nil {
		return out, err
	}
	if err := planUsable(plan, found, a.PlanID); err != nil {
		return out, err
	}
	roll := strings.ToLower(strings.TrimSpace(a.Rollover))
	if roll == "" {
		roll = strings.ToLower(strings.TrimSpace(plan.Rollover))
	}
	if roll == "" {
		roll = RollLost
	}
	if !RolloverOK(roll) {
		return out, bundleErr(400, "BAD_ROLLOVER", "rollover must be lost, next or extend")
	}
	days := plan.RolloverDays
	if a.RolloverDays != nil {
		days = *a.RolloverDays
	}
	if days < 0 || days > 3650 {
		return out, bundleErr(400, "BAD_ROLLOVER_DAYS", "rollover_days must be 0 to 3650")
	}
	ops, err := CleanBundleOperators(a.Operators)
	if err != nil {
		return out, err
	}
	senders, err := CleanBundleSenders(a.Senders, a.SenderOK)
	if err != nil {
		return out, err
	}
	now := b.now().Truncate(time.Second)
	start := now
	if !a.StartsAt.IsZero() {
		start = a.StartsAt.UTC().Truncate(time.Second)
	}
	expires := start.AddDate(0, 0, plan.ValidityDays)
	if !expires.After(now) {
		return out, bundleErr(400, "ALREADY_EXPIRED", "a bundle starting %s would have expired already", start.Format(time.RFC3339))
	}
	pcts := plan.AlertPcts()
	row := dal.BundleRow{PlanID: plan.ID, Company: a.Company, Account: a.Account, Name: plan.Name,
		MsgType: plan.MsgType, Direction: plan.Direction, Operators: ops, Senders: senders,
		UnitsTotal: plan.Units + plan.BonusUnits, BonusUnits: plan.BonusUnits, StartsAt: start, ExpiresAt: expires,
		Status: dal.BundleActive, Rollover: roll, RolloverDays: days, LowAlertPct: dal.FirstAlertPct(pcts), LowAlertPcts: pcts,
		Payment: a.Payment, PaymentRef: a.PaymentRef, Price: plan.Price, Currency: strings.ToUpper(plan.Currency),
		CreatedBy: a.By, AutoRenew: a.AutoRenew,
		// The row's created_at is the database's default; the answer states
		// the same second (NEWA-F1, 23 Nov 2026: the activation's answer
		// carried none).
		CreatedAt: now}
	var undo []func()
	var open []dal.BundleRow
	try := func() error {
		mine := row
		return b.store.InTx(ctx, func(tx dal.BundleTx) error {
			undo, open, mine = undo[:0], nil, row
			co, found, err := tx.Company(ctx, a.Company)
			if err != nil {
				return err
			}
			if !found {
				return bundleErr(404, "COMPANY_NOT_FOUND", "no company %d", a.Company)
			}
			if a.Account != 0 {
				ac, found, err := tx.AccountCompany(ctx, a.Account)
				if err != nil {
					return err
				}
				if !found || ac != a.Company {
					return bundleErr(400, "ACCOUNT_NOT_OF_COMPANY", "account %d is not an account of company %d", a.Account, a.Company)
				}
			}
			if a.AutoRenew && !co.Prepaid {
				return autoRenewPostpaid()
			}
			// One open subscription per plan per owner: read under the
			// company's lock (taken above), so a purchase at the same moment
			// waits and then sees this one.
			if open, err = tx.OpenOfPlan(ctx, a.Company, a.Account, plan.ID); err != nil {
				return err
			}
			if len(open) > 0 {
				return alreadySubscribed(a, plan, open)
			}
			debited, after, err := b.buy(ctx, tx, co, &mine, "bundle "+plan.Name, a.By, &undo)
			if err != nil {
				return err
			}
			out.Debited, out.BalanceAfter = debited, after
			if b.live != nil {
				id := mine.ID
				if err := b.live.Credit(ctx, id, mine.UnitsTotal, mine.UnitsTotal); err != nil {
					return fmt.Errorf("bundle counter: %w", err)
				}
				undo = append(undo, func() { _ = b.live.Drop(context.WithoutCancel(ctx), id) })
			}
			row = mine
			return nil
		})
	}
	err = try()
	if be, ok := IsBundleError(err); ok && be.Code == "ALREADY_SUBSCRIBED" && b.settle(ctx, open, now) {
		err = try() // what held it open was only waiting for the sweep
	}
	if err != nil {
		for i := len(undo) - 1; i >= 0; i-- {
			undo[i]()
		}
		return Activated{}, err
	}
	out.Bundle = row
	_ = b.Refresh(ctx)
	return out, nil
}

// autoRenewPostpaid is the refusal of auto renew for a postpaid company
// (Saleem, 19 Nov 2026): it renews by hand, on its invoice.
func autoRenewPostpaid() error {
	return fieldErr("auto_renew", "AUTO_RENEW_POSTPAID",
		"Automatic renewal is for prepaid companies only: a postpaid company renews by hand, on its invoice")
}

// alreadySubscribed is the refusal of a purchase whose owner holds the plan
// open: it names the latest entry of what is open (the newest that is not a
// queued renewal; a queued one only when nothing else is).
func alreadySubscribed(a Activation, plan dal.BundlePlan, open []dal.BundleRow) error {
	var latest int64
	for _, x := range open {
		if x.Status != dal.BundleQueued && x.ID > latest {
			latest = x.ID
		}
	}
	if latest == 0 {
		for _, x := range open {
			latest = max(latest, x.ID)
		}
	}
	owner := fmt.Sprintf("Company %d", a.Company)
	if a.Account != 0 {
		owner = fmt.Sprintf("Account %d", a.Account)
	}
	return &BundleError{Status: 409, Code: "ALREADY_SUBSCRIBED", Field: "plan_id", BundleID: latest,
		Msg: fmt.Sprintf("%s already has %s (#%d). Renew it instead, or buy again after it is cancelled or expires.",
			owner, plan.Name, latest)}
}

// settle ends what holds a subscription open only because the sweep has not
// come to it yet: an entry past its expiry (expire: ended, its renewal
// started or bought), or an entry left open by a subscription whose latest
// entry was cancelled (endCancelledLeftovers). Answers whether anything was
// done (the purchase is then tried once more).
func (b *Bundles) settle(ctx context.Context, open []dal.BundleRow, now time.Time) bool {
	did, leftovers := false, false
	for _, x := range open {
		if (x.Status == dal.BundleActive || x.Status == dal.BundleUsedUp) && !x.ExpiresAt.After(now) {
			if d, err := b.expire(ctx, x, now); err == nil && d.ended {
				did = true
			}
			continue
		}
		if x.RenewedBy != 0 && x.Status != dal.BundleQueued {
			if nx, found, err := b.store.Bundle(ctx, x.RenewedBy); err == nil && found && nx.Status == dal.BundleCancelled {
				leftovers = true
			}
		}
	}
	if leftovers {
		if n, err := b.endCancelledLeftovers(ctx, now); err == nil && n > 0 {
			did = true
		}
	}
	return did
}

// endLive ends a bundle's live counter: what it held (the row's figure when
// there is none), and how to put it back if the transaction does not commit.
func (b *Bundles) endLive(ctx context.Context, x dal.BundleRow) (int64, func(), error) {
	if b.live == nil {
		return x.Left(), nil, nil
	}
	left, found, err := b.live.End(ctx, x.ID)
	if err != nil {
		return 0, nil, fmt.Errorf("bundle counter %d: %w", x.ID, err)
	}
	if !found {
		left = x.Left()
	}
	if left < 0 {
		left = 0
	}
	id, l := x.ID, left
	return left, func() { _, _ = b.live.Seed(context.WithoutCancel(ctx), id, l) }, nil
}

// A bundle and its renewals (renew_of_id / renewed_by_id) are ONE
// subscription (Saleem, 19 Nov 2026). Its LATEST entry is the last one that
// is not a queued renewal; a renewal queued on it waits after it. Earlier
// entries (each followed by a renewal that started) carry no actions: the
// latest does. Cancel is the latest's only, when it is active or used up,
// and cancels the whole subscription.

// maxChain is the most entries one subscription is read with (a guard
// against a loop in the links; real chains are a few).
const maxChain = 1000

// chainRoot is the first entry of the subscription x is part of: back by
// renew_of_id while the bundle renewed names x as its renewal (a renewal
// cancelled before 19 Nov 2026 was unhooked: renewed_by_id cleared, so it
// is a subscription of its own). Unlocked reads: renew_of_id never changes,
// and the links behind the latest entry are fixed once a renewal started.
func (b *Bundles) chainRoot(ctx context.Context, x dal.BundleRow) (int64, error) {
	cur := x
	for i := 0; i < maxChain && cur.RenewOf != 0; i++ {
		prev, found, err := b.store.Bundle(ctx, cur.RenewOf)
		if err != nil {
			return 0, err
		}
		if !found || prev.RenewedBy != cur.ID {
			break
		}
		cur = prev
	}
	return cur.ID, nil
}

// lockChain reads a subscription from its first entry forward by
// renewed_by_id, each row under its lock (oldest first: the order expiry and
// renewal lock a bundle, then its renewal).
func lockChain(ctx context.Context, tx dal.BundleTx, root int64) ([]dal.BundleRow, error) {
	var out []dal.BundleRow
	seen := map[int64]bool{}
	for id := root; id != 0 && !seen[id] && len(out) < maxChain; {
		seen[id] = true
		x, found, err := tx.Bundle(ctx, id)
		if err != nil {
			return nil, err
		}
		if !found {
			break
		}
		out = append(out, x)
		id = x.RenewedBy
	}
	return out, nil
}

// chainLatest is the index of a subscription's latest entry: the last one
// that is not queued (-1 = none; only a queued renewal whose bundle is gone).
func chainLatest(chain []dal.BundleRow) int {
	for i := len(chain) - 1; i >= 0; i-- {
		if chain[i].Status != dal.BundleQueued {
			return i
		}
	}
	return -1
}

// bundleOpen: not ended (active, used up or a queued renewal).
func bundleOpen(x dal.BundleRow) bool {
	return x.Status == dal.BundleActive || x.Status == dal.BundleUsedUp || x.Status == dal.BundleQueued
}

// Cancelled is what Cancel ended: the latest entry (Bundle) and every entry
// of its subscription ended with it, oldest first (Bundle among them).
type Cancelled struct {
	Bundle dal.BundleRow
	Rows   []dal.BundleRow
}

// IDs is the ids cancelled, oldest first.
func (c Cancelled) IDs() []int64 {
	out := make([]int64, len(c.Rows))
	for i, r := range c.Rows {
		out[i] = r.ID
	}
	return out
}

// cancelOpen ends every open entry of a subscription (read under its locks)
// as cancelled: an active or used-up one with what its live counter held
// (the counter removed), a queued renewal with all its units; auto renew
// turned off on each. reason(x) is each one's cancel_reason. The rows after.
func (b *Bundles) cancelOpen(ctx context.Context, tx dal.BundleTx, chain []dal.BundleRow, reason func(dal.BundleRow) string, now time.Time, undo *[]func()) ([]dal.BundleRow, error) {
	var out []dal.BundleRow
	for _, x := range chain {
		if !bundleOpen(x) {
			continue
		}
		left := x.UnitsTotal // a queued renewal: never used
		if x.Status != dal.BundleQueued {
			l, back, err := b.endLive(ctx, x)
			if err != nil {
				return nil, err
			}
			if back != nil {
				*undo = append(*undo, back)
			}
			left = l
		}
		if x.AutoRenew {
			if _, err := tx.SetAutoRenew(ctx, x.ID, false); err != nil {
				return nil, err
			}
			x.AutoRenew = false
		}
		why := clip255(reason(x))
		ok, err := tx.End(ctx, x.ID, dal.BundleCancelled, left, why, now)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		x.Status, x.EndedLeft, x.Ended, x.EndedAt, x.CancelReason = dal.BundleCancelled, left, true, now, why
		out = append(out, x)
	}
	return out, nil
}

func clip255(s string) string {
	if r := []rune(s); len(r) > 255 {
		return string(r[:255])
	}
	return s
}

// Cancel cancels a subscription (Saleem, 19 Nov 2026): id must be its
// LATEST entry, active or used up. Every entry of it still open ends as
// cancelled — earlier ones a renewal followed, the latest, and a renewal
// queued on it — their units left lost, their counters removed, auto renew
// off; nothing is refunded (the cancel rule as it stands). Nothing starts.
// Any other entry is refused 409 CANCEL_LATEST (field bundle_id) naming the
// one to cancel instead (BundleError.Latest); an ended one 409 BUNDLE_ENDED.
// A cancelled subscription is over: none of it may be renewed again (buying
// again is a new purchase).
func (b *Bundles) Cancel(ctx context.Context, id int64, reason, by string) (Cancelled, error) {
	var out Cancelled
	if b == nil {
		return out, bundleErr(503, "NO_BUNDLES", "this gateway keeps no bundles")
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "cancelled"
	}
	if by != "" {
		reason += " (by " + by + ")"
	}
	x, found, err := b.store.Bundle(ctx, id)
	if err != nil {
		return out, err
	}
	if !found {
		return out, bundleErr(404, "BUNDLE_NOT_FOUND", "no bundle %d", id)
	}
	if !bundleOpen(x) {
		return out, bundleErr(409, "BUNDLE_ENDED", "bundle %d is %s already", id, x.Status)
	}
	root, err := b.chainRoot(ctx, x)
	if err != nil {
		return out, err
	}
	var undo []func()
	err = b.store.InTx(ctx, func(tx dal.BundleTx) error {
		undo, out = undo[:0], Cancelled{}
		chain, err := lockChain(ctx, tx, root)
		if err != nil {
			return err
		}
		at := -1
		for i, c := range chain {
			if c.ID == id {
				at = i
			}
		}
		if at < 0 {
			// Not on its subscription's line any more (changed meanwhile):
			// read alone.
			c, found, err := tx.Bundle(ctx, id)
			if err != nil {
				return err
			}
			if !found {
				return bundleErr(404, "BUNDLE_NOT_FOUND", "no bundle %d", id)
			}
			chain, at = []dal.BundleRow{c}, 0
		}
		me := chain[at]
		if !bundleOpen(me) {
			return bundleErr(409, "BUNDLE_ENDED", "bundle %d is %s already", id, me.Status)
		}
		li := chainLatest(chain)
		if li < 0 {
			return bundleErr(409, "BUNDLE_ENDED", "bundle %d waits on a bundle that is gone: nothing to cancel", id)
		}
		latest := chain[li]
		if latest.Status != dal.BundleActive && latest.Status != dal.BundleUsedUp {
			return bundleErr(409, "BUNDLE_ENDED", "bundle %d's subscription ended with #%d (%s)", id, latest.ID, latest.Status)
		}
		if latest.ID != id {
			what := "this bundle"
			if me.Status == dal.BundleQueued {
				what = "this renewal"
			}
			return &BundleError{Status: 409, Code: "CANCEL_LATEST", Field: "bundle_id", Latest: latest.ID,
				Msg: fmt.Sprintf("Cancel #%d: it cancels the whole subscription, %s included", latest.ID, what)}
		}
		now := b.now()
		rows, err := b.cancelOpen(ctx, tx, chain, func(c dal.BundleRow) string {
			if c.ID == id {
				return reason
			}
			return fmt.Sprintf("%s; one subscription with #%d", reason, id)
		}, now, &undo)
		if err != nil {
			return err
		}
		out.Rows = rows
		for _, r := range rows {
			if r.ID == id {
				out.Bundle = r
			}
		}
		return nil
	})
	if err != nil {
		for i := len(undo) - 1; i >= 0; i-- {
			undo[i]()
		}
		return Cancelled{}, err
	}
	_ = b.Refresh(ctx)
	return out, nil
}

// endCancelledLeftovers is the sweep's repair (19 Nov 2026): an entry still
// open (active or used up) whose subscription's latest entry was cancelled
// — left so by a cancel before the subscription rule (or by an older
// engine's) — is cancelled too, its units left lost, as Cancel would have.
// Answers how many entries it ended.
func (b *Bundles) endCancelledLeftovers(ctx context.Context, now time.Time) (int, error) {
	rows, err := b.store.Usable(ctx, now)
	if err != nil {
		return 0, err
	}
	usable := make(map[int64]bool, len(rows))
	for _, r := range rows {
		usable[r.ID] = true
	}
	n := 0
	done := map[int64]bool{}
	for _, r := range rows {
		if r.RenewedBy == 0 || usable[r.RenewedBy] || done[r.ID] {
			continue
		}
		next, found, err := b.store.Bundle(ctx, r.RenewedBy)
		if err != nil {
			return n, err
		}
		if !found || (next.Status != dal.BundleCancelled && next.RenewedBy == 0) {
			continue // not cancelled, and nothing after it
		}
		root, err := b.chainRoot(ctx, r)
		if err != nil {
			return n, err
		}
		var undo []func()
		var ended []dal.BundleRow
		err = b.store.InTx(ctx, func(tx dal.BundleTx) error {
			undo, ended = undo[:0], nil
			chain, err := lockChain(ctx, tx, root)
			if err != nil {
				return err
			}
			li := chainLatest(chain)
			if li < 0 || chain[li].Status != dal.BundleCancelled {
				return nil
			}
			latest := chain[li]
			ended, err = b.cancelOpen(ctx, tx, chain, func(dal.BundleRow) string {
				return fmt.Sprintf("subscription cancelled with #%d", latest.ID)
			}, now, &undo)
			return err
		})
		if err != nil {
			for i := len(undo) - 1; i >= 0; i-- {
				undo[i]()
			}
			b.logf("bundle sweep: what is left of bundle %d's cancelled subscription not ended: %v", r.ID, err)
			continue
		}
		for _, e := range ended {
			done[e.ID] = true
		}
		n += len(ended)
	}
	return n, nil
}

// BundleState is a bundle with its units left as they stand.
type BundleState struct {
	dal.BundleRow
	LeftNow int64 `json:"left"`
	Live    bool  `json:"live"` // LeftNow is the live counter's
}

// State is a company's bundles (newest first, up to 200) with the units left
// now: the live counter of a usable one, the row's figure otherwise.
func (b *Bundles) State(ctx context.Context, company int64) ([]BundleState, error) {
	if b == nil {
		return nil, bundleErr(503, "NO_BUNDLES", "this gateway keeps no bundles")
	}
	rows, err := b.store.OfCompany(ctx, company, 200)
	if err != nil {
		return nil, err
	}
	out := make([]BundleState, len(rows))
	var ids []int64
	for i, r := range rows {
		out[i] = BundleState{BundleRow: r, LeftNow: r.Left()}
		if r.Ended {
			out[i].LeftNow = r.EndedLeft
		}
		if r.Status == dal.BundleActive || r.Status == dal.BundleUsedUp {
			ids = append(ids, r.ID)
		}
	}
	if b.live != nil && len(ids) > 0 {
		lefts, err := b.live.Lefts(ctx, ids)
		if err != nil {
			return nil, err
		}
		for i := range out {
			if l, ok := lefts[out[i].ID]; ok {
				out[i].LeftNow, out[i].Live = max(l, 0), true
			}
		}
	}
	return out, nil
}

// SweepResult is what one sweep did.
type SweepResult struct {
	Expired, Rolled, Flipped, Dropped int
	RolledUnits                       int64
	// Renewed: auto renewals bought; Started: queued renewals started;
	// RenewFailed: auto renewals that could not be made (19 Nov 2026).
	Renewed, Started, RenewFailed int
	// Leftovers: entries still open of a subscription whose latest entry
	// was cancelled, cancelled now (19 Nov 2026).
	Leftovers int
}

func (res *SweepResult) count(d renewDone) {
	switch {
	case d.renewal != 0 && d.queued:
		res.Started++
	case d.renewal != 0:
		res.Renewed++
	case d.failed != "":
		res.RenewFailed++
	}
}

// Sweep is the bundle sweep (each minute, in every DB worker; each step is
// guarded by its row's state, so two sweeps at once do each thing once):
// bundles past their expiry end (their counters too) and their renewal
// starts or is bought, the units left of a 'next' bundle roll into the
// company's next bundle of the same plan (bought before, or within its
// rollover days after), queued renewals whose bundle ended start, a bundle
// with nothing left is marked used up (and active again when units come
// back) and its renewal started or bought, entries left open of a
// subscription whose latest entry was cancelled are cancelled, and counters
// of bundles no longer usable are removed.
func (b *Bundles) Sweep(ctx context.Context) (SweepResult, error) {
	var res SweepResult
	if b == nil {
		return res, nil
	}
	now := b.now()
	for round := 0; round < 10; round++ {
		due, err := b.store.Due(ctx, now, 200)
		if err != nil {
			return res, err
		}
		for _, x := range due {
			d, err := b.expire(ctx, x, now)
			if err != nil {
				b.logf("bundle sweep: bundle %d not ended: %v", x.ID, err)
				continue
			}
			if d.ended {
				res.Expired++
			}
			if d.rolled > 0 {
				res.Rolled++
				res.RolledUnits += d.rolled
			}
			res.count(d)
		}
		if len(due) < 200 {
			break
		}
	}
	if n, err := b.startOrphans(ctx, now); err != nil {
		b.logf("bundle sweep: queued renewals not read: %v", err)
	} else {
		res.Started += n
	}
	pend, err := b.store.PendingRolls(ctx, now, 500)
	if err != nil {
		return res, err
	}
	for _, x := range pend {
		u, err := b.roll(ctx, x.ID, now)
		if err != nil {
			b.logf("bundle sweep: units of bundle %d not rolled: %v", x.ID, err)
			continue
		}
		if u > 0 {
			res.Rolled++
			res.RolledUnits += u
		}
	}
	if n, err := b.endCancelledLeftovers(ctx, now); err != nil {
		b.logf("bundle sweep: cancelled subscriptions not read: %v", err)
	} else {
		res.Leftovers = n
	}
	n, usedUp, err := b.flip(ctx, now)
	res.Flipped = n
	if err != nil {
		return res, err
	}
	for _, id := range usedUp {
		d, err := b.renewNow(ctx, id)
		if err != nil {
			b.logf("bundle sweep: bundle %d used up, its renewal not started: %v", id, err)
			continue
		}
		res.count(d)
	}
	if n := b.sweeps.Add(1); b.live != nil && n%10 == 1 {
		res.Dropped = b.dropStale(ctx, now)
	}
	_ = b.Refresh(ctx)
	return res, nil
}

// expire ends one bundle past its expiry (due: its row as the sweep read
// it) and, in the same transaction, starts its queued renewal or buys its
// auto renewal (at the expiry); 'extend' carries the units left into the
// next bundle of the same subscription (the renewal; none = lost); a 'next'
// bundle's units are rolled at once when the next one is there (else the
// sweep tries again within its rollover days).
func (b *Bundles) expire(ctx context.Context, due dal.BundleRow, now time.Time) (renewDone, error) {
	var undo []func()
	var done renewDone
	rollNow := false
	err := b.store.InTx(ctx, func(tx dal.BundleTx) error {
		undo, done, rollNow = undo[:0], renewDone{}, false
		var co *dal.BundleCompany
		if due.RenewedBy == 0 && due.AutoRenew && due.Payment == PayBalance {
			c, found, err := tx.Company(ctx, due.Company) // the company first, as an activation locks
			if err != nil {
				return err
			}
			if found {
				co = &c
			}
		}
		x, found, err := tx.Bundle(ctx, due.ID)
		if err != nil || !found {
			return err
		}
		if (x.Status != dal.BundleActive && x.Status != dal.BundleUsedUp) || x.ExpiresAt.After(now) {
			return nil
		}
		left, back, err := b.endLive(ctx, x)
		if err != nil {
			return err
		}
		if back != nil {
			undo = append(undo, back)
		}
		ok, err := tx.End(ctx, x.ID, dal.BundleExpired, left, "", now)
		if err != nil || !ok {
			return err
		}
		done.ended, rollNow = true, x.Rollover == RollNext && left > 0
		r, why, err := b.takeOver(ctx, tx, x, co, x.ExpiresAt, now, true, &undo)
		if err != nil {
			return err
		}
		done.renewal, done.queued, done.failed = r.ID, x.RenewedBy != 0 && r.ID != 0, why
		if x.Rollover != RollExtend || left <= 0 {
			return nil
		}
		// extend (Saleem, 19 Nov 2026): the units left carry into the next
		// bundle of the SAME subscription — the renewal started or bought
		// just now, or one that started already (at use-up) and is still
		// usable. With no renewal they are lost.
		into := r
		if into.ID == 0 && x.RenewedBy != 0 {
			nx, found, err := tx.Bundle(ctx, x.RenewedBy)
			if err != nil {
				return err
			}
			if found && (nx.Status == dal.BundleActive || nx.Status == dal.BundleUsedUp) && nx.ExpiresAt.After(now) {
				into = nx
			}
		}
		if into.ID == 0 {
			return nil
		}
		moved, err := tx.RollInto(ctx, x.ID, into.ID, left, x.ExpiresAt)
		if err != nil {
			return err
		}
		if moved && b.live != nil {
			if err := b.live.Credit(ctx, into.ID, left, into.Left()+left); err != nil {
				return fmt.Errorf("bundle counter %d: %w", into.ID, err)
			}
			id, u := into.ID, left
			undo = append(undo, func() { _, _ = b.live.Give(context.WithoutCancel(ctx), id, -u) })
		}
		if moved {
			done.rolled = left
		}
		return nil
	})
	if err != nil {
		for i := len(undo) - 1; i >= 0; i-- {
			undo[i]()
		}
		return renewDone{}, err
	}
	if rollNow {
		rolled, err := b.roll(ctx, due.ID, now)
		if err != nil {
			b.logf("bundle sweep: units of bundle %d not rolled yet: %v", due.ID, err)
		}
		done.rolled += rolled
	}
	return done, nil
}

// roll moves the units an ended 'next' bundle can still give into the
// company's next usable bundle of its plan, owner and coverage (the same
// networks and senders, 19 Nov 2026): what it had left, less what was
// rolled into it (rolled units do not roll again). Once: its
// rolled_out_units says it has. Answers the units moved (0 = no bundle to
// take them yet, or nothing to give).
func (b *Bundles) roll(ctx context.Context, id int64, now time.Time) (int64, error) {
	var moved int64
	var back func()
	err := b.store.InTx(ctx, func(tx dal.BundleTx) error {
		moved, back = 0, nil
		src, found, err := tx.Bundle(ctx, id)
		if err != nil || !found {
			return err
		}
		if src.Status != dal.BundleExpired || src.Rollover != RollNext || !src.Ended || src.RolledOut != 0 {
			return nil
		}
		units := min(src.EndedLeft, src.UnitsTotal-src.RolledIn)
		if units <= 0 {
			return nil
		}
		dst, found, err := tx.SamePlan(ctx, src.Company, src.Account, src.PlanID, src.ID, now,
			func(x dal.BundleRow) bool { return sameCoverage(x, src) })
		if err != nil || !found {
			return err
		}
		// A bundle bought (started) before the expiry takes the units
		// whenever the sweep gets to it; one bought after, only within the
		// rollover days.
		if dst.StartsAt.After(src.ExpiresAt) && src.ExpiresAt.AddDate(0, 0, src.RolloverDays).Before(now) {
			return nil // the window has passed: the units are lost
		}
		ok, err := tx.RollInto(ctx, src.ID, dst.ID, units, time.Time{})
		if err != nil || !ok {
			return err
		}
		if b.live != nil {
			if err := b.live.Credit(ctx, dst.ID, units, dst.Left()+units); err != nil {
				return fmt.Errorf("bundle counter %d: %w", dst.ID, err)
			}
			d, u := dst.ID, units
			back = func() { _, _ = b.live.Give(context.WithoutCancel(ctx), d, -u) }
		}
		moved = units
		return nil
	})
	if err != nil {
		if back != nil {
			back()
		}
		return 0, err
	}
	return moved, nil
}

// flip marks bundles with nothing left used up, and used-up ones that got
// units back active again: by the live counters with Redis, by the rows
// without. It answers too the bundles with nothing left whose renewal is
// due (wantsAtUseUp) and not started yet.
func (b *Bundles) flip(ctx context.Context, now time.Time) (int, []int64, error) {
	rows, err := b.store.Usable(ctx, now)
	if err != nil {
		return 0, nil, err
	}
	usable := make(map[int64]bool, len(rows))
	for _, r := range rows {
		usable[r.ID] = true
	}
	due := func(r dal.BundleRow, left int64) bool {
		return left <= 0 && !now.Before(r.StartsAt) && wantsAtUseUp(r) && !(r.RenewedBy != 0 && usable[r.RenewedBy])
	}
	var renew []int64
	if b.live == nil {
		for _, r := range rows {
			if due(r, r.Left()) {
				renew = append(renew, r.ID)
			}
		}
		n, err := b.store.UsedUpFlips(ctx)
		return int(n), renew, err
	}
	ids := make([]int64, len(rows))
	for i, r := range rows {
		ids[i] = r.ID
	}
	lefts, err := b.live.Lefts(ctx, ids)
	if err != nil {
		return 0, nil, err
	}
	n := 0
	for _, r := range rows {
		l, ok := lefts[r.ID]
		if !ok {
			continue
		}
		if due(r, l) {
			renew = append(renew, r.ID)
		}
		from, to := "", ""
		switch {
		case r.Status == dal.BundleActive && l <= 0:
			from, to = dal.BundleActive, dal.BundleUsedUp
		case r.Status == dal.BundleUsedUp && l > 0:
			from, to = dal.BundleUsedUp, dal.BundleActive
		default:
			continue
		}
		if ok, err := b.store.SetStatus(ctx, r.ID, from, to); err == nil && ok {
			n++
		}
	}
	return n, renew, nil
}

// dropStale removes the counters of bundles that are no longer usable — the
// remover of the bdl: family — when two passes in a row find them so (a
// bundle being activated has its counter before its row is committed).
func (b *Bundles) dropStale(ctx context.Context, now time.Time) int {
	ids, err := b.live.Seeded(ctx)
	if err != nil {
		return 0
	}
	rows, err := b.store.Usable(ctx, now)
	if err != nil {
		return 0
	}
	usable := map[int64]bool{}
	for _, r := range rows {
		usable[r.ID] = true
	}
	seen := map[int64]bool{}
	n := 0
	for _, id := range ids {
		if usable[id] {
			continue
		}
		if !b.staleSeen[id] {
			seen[id] = true
			continue
		}
		if err := b.live.Drop(ctx, id); err == nil {
			n++
		}
	}
	b.staleSeen = seen
	return n
}

// unitsText is ledger units as a decimal.
func unitsText(u int64) string {
	sign := ""
	if u < 0 {
		sign, u = "-", -u
	}
	return fmt.Sprintf("%s%d.%04d", sign, u/moneyScale, u%moneyScale)
}

// IsBundleError reads a refusal's status and code.
func IsBundleError(err error) (*BundleError, bool) {
	var be *BundleError
	if errors.As(err, &be) {
		return be, true
	}
	return nil, false
}

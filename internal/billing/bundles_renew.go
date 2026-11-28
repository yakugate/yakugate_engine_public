package billing

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// Renewing bundles (the PO via Saleem, 19 Nov 2026; config/0191).
//
// AUTO RENEW: a bundle with auto_renew on buys its own renewal when it
// expires or its units are used up, whichever comes first. The renewal is the
// same plan on its CURRENT terms (units, bonus, validity, price, currency),
// the same owner (company, account), networks, short codes, type, direction
// and rollover; it is paid from the balance only, as an activation is: a
// prepaid company is debited under its row lock (refused when short: the
// renewal is skipped and recorded on the bundle, renew_failed_at and
// renew_error, which the Admin API tells as bundle.renew_failed), a postpaid
// one gets an invoice line (the row: payment balance, billing_model
// postpaid). A bundle paid to a third party cannot renew itself. The renewal
// is written by "system" and names the bundle it renews (renew_of_id); the
// bundle renewed names it (renewed_by_id), the guard that nothing renews
// twice.
//
// MANUAL RENEW (Renew): an admin buys the renewal of an active or used-up
// bundle before it ends, paid now; it waits as status queued (never drawn
// from, no live counter) and starts when the bundle expires, is used up or
// ends otherwise — its starts_at / expires_at set again then, validity
// counted from that moment. At most one renewal per bundle. A bundle with a
// renewal queued buys none of its own; auto renew goes on from the renewal
// when that has auto_renew on.
//
// PREPAID ONLY (Saleem, 19 Nov 2026): auto renew is for prepaid companies.
// A postpaid company's bundle may not have it (activation, renew and the
// auto-renew switch refuse 400 AUTO_RENEW_POSTPAID); one that has it from
// before (or whose company became postpaid) is never auto renewed: when its
// renewal would be bought, auto renew is switched off and the note recorded
// as a failed renewal (renew_failed_at, renew_error), which the Admin API
// tells. A manual renewal of a postpaid company's bundle stays allowed (an
// invoice line).
//
// WHEN: at expiry, the sweep's expire step (or the first message that finds
// the bundle expired, below); at use-up, the process whose message takes the
// last units starts it at once in the background (nudge), the sweep each
// minute catching what a nudge missed. Leftover units of the bundle that ends
// follow its own rollover: next rolls them into the renewal (the sweep's
// roll, the same plan and coverage), extend carries them into it (Saleem, 19
// Nov 2026: the next bundle of the same subscription; with no renewal they
// are lost), lost loses them.

// SystemBy is who the engine's own renewals are written by (created_by).
const SystemBy = "system"

// PostpaidAutoRenewNote is what a postpaid company's bundle that had auto
// renew on records when its renewal would have been bought (19 Nov 2026).
const PostpaidAutoRenewNote = "automatic renewal is for prepaid companies only: auto renew was switched off; " +
	"a postpaid company renews by hand, on its invoice"

// nudgeEvery is how often one process asks again for the renewal of one
// bundle (a message finding it empty or expired).
const nudgeEvery = 30 * time.Second

// cleanPayment reads a purchase's payment: balance (the default) or external
// (its reference required); auto renew is the balance's only.
func cleanPayment(payment, ref string, autoRenew bool) (string, string, error) {
	payment = strings.ToLower(strings.TrimSpace(payment))
	if payment == "" {
		payment = PayBalance
	}
	ref = strings.TrimSpace(ref)
	switch payment {
	case PayBalance:
	case PayExternal:
		if ref == "" {
			return "", "", bundleErr(400, "PAYMENT_REF_REQUIRED", "a third-party payment needs its reference (payment_ref)")
		}
		if autoRenew {
			return "", "", fieldErr("auto_renew", "AUTO_RENEW_EXTERNAL",
				"a bundle paid to a third party cannot renew itself (auto renew is paid from the balance)")
		}
	default:
		return "", "", bundleErr(400, "BAD_PAYMENT", "payment must be balance or external")
	}
	if len([]rune(ref)) > 191 {
		return "", "", bundleErr(400, "BAD_PAYMENT_REF", "payment_ref is at most 191 characters")
	}
	return payment, ref, nil
}

// planUsable says a plan may be bought: there, enabled, with units and
// validity.
func planUsable(plan dal.BundlePlan, found bool, id int64) error {
	if !found {
		return bundleErr(404, "PLAN_NOT_FOUND", "no bundle plan %d", id)
	}
	if plan.Disabled {
		return &BundleError{Status: 409, Code: "PLAN_DISABLED", Msg: fmt.Sprintf("bundle plan %d is disabled", id), Field: "plan_id"}
	}
	if plan.Units+plan.BonusUnits <= 0 || plan.ValidityDays <= 0 {
		return &BundleError{Status: 409, Code: "PLAN_EMPTY", Msg: fmt.Sprintf("bundle plan %d has no units or no validity", id), Field: "plan_id"}
	}
	return nil
}

// buy writes a bought bundle (row: its terms, owner and coverage set) under
// the company's row lock (co, read in tx): the billing model is the
// company's now, and a balance payment of a prepaid company takes the price
// from the live balance (the counter, else the record) before the commit —
// 402 INSUFFICIENT_BALANCE when it does not cover it, 409 CURRENCY_MISMATCH
// when the plan is priced in another currency — with its ledger row
// (balance_history adjust, reference bundle:<id>). undo gets what puts the
// live balance back if the transaction does not commit. Activation, manual
// renewal and auto renewal pay alike.
func (b *Bundles) buy(ctx context.Context, tx dal.BundleTx, co dal.BundleCompany, row *dal.BundleRow, reason, by string, undo *[]func()) (int64, *int64, error) {
	row.Model = ModelPostpaid
	if co.Prepaid {
		row.Model = ModelPrepaid
	}
	debit := row.Payment == PayBalance && co.Prepaid && row.Price > 0
	if debit && row.Currency != "" && co.Currency != "" && !strings.EqualFold(row.Currency, co.Currency) {
		return 0, nil, bundleErr(409, "CURRENCY_MISMATCH", "the plan is priced in %s and company %d keeps its balance in %s",
			row.Currency, co.ID, co.Currency)
	}
	var before int64
	if debit {
		before = co.Balance
		if b.live != nil {
			ok, left, err := b.live.DebitBalance(ctx, co.ID, row.Price, co.Balance)
			if err != nil {
				return 0, nil, fmt.Errorf("live balance: %w", err)
			}
			if !ok {
				return 0, nil, bundleErr(402, "INSUFFICIENT_BALANCE", "the balance (%s) does not cover the bundle's price (%s)",
					unitsText(left), unitsText(row.Price))
			}
			before = left + row.Price
			company, price := co.ID, row.Price
			*undo = append(*undo, func() {
				if err := b.live.CreditBalance(context.WithoutCancel(ctx), company, price); err != nil {
					b.logf("BUNDLE PURCHASE NOT UNDONE: company %d's live balance is %s too low (the purchase did not commit): %v",
						company, unitsText(price), err)
				}
			})
		} else if co.Balance < row.Price {
			return 0, nil, bundleErr(402, "INSUFFICIENT_BALANCE", "the balance (%s) does not cover the bundle's price (%s)",
				unitsText(co.Balance), unitsText(row.Price))
		}
	}
	id, err := tx.Insert(ctx, *row)
	if err != nil {
		return 0, nil, err
	}
	row.ID = id
	if !debit {
		return 0, nil, nil
	}
	if err := tx.TakeBalance(ctx, co.ID, row.Price, before, "bundle:"+strconv.FormatInt(id, 10), reason, by); err != nil {
		return 0, nil, err
	}
	after := before - row.Price
	return row.Price, &after, nil
}

// renewalRow is the renewal of cur on plan's terms now: cur's owner,
// coverage and rollover; starting at at (validity counted from then; now
// when that would have expired already).
func renewalRow(cur dal.BundleRow, plan dal.BundlePlan, at, now time.Time) dal.BundleRow {
	start := at.UTC().Truncate(time.Second)
	expires := start.AddDate(0, 0, plan.ValidityDays)
	if !expires.After(now) {
		start = now.UTC().Truncate(time.Second)
		expires = start.AddDate(0, 0, plan.ValidityDays)
	}
	pcts := plan.AlertPcts() // the plan's thresholds now (19 Nov 2026)
	return dal.BundleRow{PlanID: plan.ID, Company: cur.Company, Account: cur.Account, Name: plan.Name,
		MsgType: cur.MsgType, Direction: cur.Direction, Operators: cur.Operators, Senders: cur.Senders,
		UnitsTotal: plan.Units + plan.BonusUnits, BonusUnits: plan.BonusUnits, StartsAt: start, ExpiresAt: expires,
		Status: dal.BundleActive, Rollover: cur.Rollover, RolloverDays: cur.RolloverDays,
		LowAlertPct: dal.FirstAlertPct(pcts), LowAlertPcts: pcts,
		Price: plan.Price, Currency: strings.ToUpper(strings.TrimSpace(plan.Currency)), RenewOf: cur.ID,
		CreatedAt: now.UTC().Truncate(time.Second)} // as the database's default (NEWA-F1)
}

// startQueued starts a queued renewal (q, read under its lock) at at: its
// validity (the queued row's own span) counted from then, now when it would
// have run out already; its live counter made. false = it was not queued.
func (b *Bundles) startQueued(ctx context.Context, tx dal.BundleTx, q dal.BundleRow, at, now time.Time, undo *[]func()) (dal.BundleRow, bool, error) {
	span := q.ExpiresAt.Sub(q.StartsAt)
	if span <= 0 {
		span = 24 * time.Hour
	}
	starts := at.UTC().Truncate(time.Second)
	if !starts.Add(span).After(now) {
		starts = now.UTC().Truncate(time.Second)
	}
	expires := starts.Add(span)
	ok, err := tx.Start(ctx, q.ID, starts, expires)
	if err != nil || !ok {
		return q, false, err
	}
	if b.live != nil {
		if _, err := b.live.Seed(ctx, q.ID, q.Left()); err != nil {
			return q, false, fmt.Errorf("bundle counter %d: %w", q.ID, err)
		}
		id := q.ID
		*undo = append(*undo, func() { _ = b.live.Drop(context.WithoutCancel(ctx), id) })
	}
	q.Status, q.StartsAt, q.ExpiresAt = dal.BundleActive, starts, expires
	return q, true, nil
}

// takeOver starts what follows a bundle that ends or is used up (cur, read
// under its row lock): its queued renewal; else, when buy is set and cur
// renews itself, a renewal bought now from the balance (co: the company,
// locked before cur; nil = locked here). at is the moment: the expiry, or
// now. Answers the renewal (ID 0 = none) and why an auto renewal could not
// be made ("" = it was, or none was due); a failure is recorded on cur.
func (b *Bundles) takeOver(ctx context.Context, tx dal.BundleTx, cur dal.BundleRow, co *dal.BundleCompany, at, now time.Time, buy bool, undo *[]func()) (dal.BundleRow, string, error) {
	if cur.RenewedBy != 0 {
		q, found, err := tx.Bundle(ctx, cur.RenewedBy)
		if err != nil || !found || q.Status != dal.BundleQueued {
			return dal.BundleRow{}, "", err // started already: nothing more
		}
		q, ok, err := b.startQueued(ctx, tx, q, at, now, undo)
		if err != nil || !ok {
			return dal.BundleRow{}, "", err
		}
		return q, "", nil
	}
	if !buy || !cur.AutoRenew || cur.Payment != PayBalance {
		return dal.BundleRow{}, "", nil
	}
	if co == nil {
		c, found, err := tx.Company(ctx, cur.Company)
		if err != nil {
			return dal.BundleRow{}, "", err
		}
		if !found {
			return dal.BundleRow{}, "", b.renewFailed(ctx, tx, cur.ID, now, fmt.Sprintf("company %d is gone", cur.Company))
		}
		co = &c
	}
	if !co.Prepaid {
		// Auto renew is a prepaid company's only (19 Nov 2026): a postpaid
		// company's bundle that has it (from before, or the company changed)
		// is not renewed; auto renew is switched off and the note recorded.
		if _, err := tx.SetAutoRenew(ctx, cur.ID, false); err != nil {
			return dal.BundleRow{}, "", err
		}
		why := PostpaidAutoRenewNote
		return dal.BundleRow{}, why, b.renewFailed(ctx, tx, cur.ID, now, why)
	}
	plan, found, err := tx.Plan(ctx, cur.PlanID)
	if err != nil {
		return dal.BundleRow{}, "", err
	}
	if err := planUsable(plan, found, cur.PlanID); err != nil {
		why := err.Error()
		return dal.BundleRow{}, why, b.renewFailed(ctx, tx, cur.ID, now, why)
	}
	row := renewalRow(cur, plan, at, now)
	row.Payment, row.AutoRenew, row.CreatedBy = PayBalance, true, SystemBy
	mark := len(*undo)
	if _, _, err := b.buy(ctx, tx, *co, &row, "bundle renewal "+plan.Name, SystemBy, undo); err != nil {
		be, ok := IsBundleError(err)
		if !ok {
			return dal.BundleRow{}, "", err
		}
		*undo = (*undo)[:mark] // nothing was taken
		return dal.BundleRow{}, be.Msg, b.renewFailed(ctx, tx, cur.ID, now, be.Msg)
	}
	ok, err := tx.SetRenewedBy(ctx, cur.ID, 0, row.ID)
	if err != nil {
		return dal.BundleRow{}, "", err
	}
	if !ok {
		return dal.BundleRow{}, "", fmt.Errorf("bundle %d was renewed meanwhile", cur.ID)
	}
	if b.live != nil {
		if err := b.live.Credit(ctx, row.ID, row.UnitsTotal, row.UnitsTotal); err != nil {
			return dal.BundleRow{}, "", fmt.Errorf("bundle counter: %w", err)
		}
		id := row.ID
		*undo = append(*undo, func() { _ = b.live.Drop(context.WithoutCancel(ctx), id) })
	}
	return row, "", nil
}

func (b *Bundles) renewFailed(ctx context.Context, tx dal.BundleTx, id int64, now time.Time, why string) error {
	b.logf("bundle %d: not renewed: %s", id, why)
	return tx.RenewFailed(ctx, id, now, why)
}

// wantsAtEnd says a bundle has something to start when it ends: a renewal
// queued, or auto renew on (paid from the balance).
func wantsAtEnd(x dal.BundleRow) bool {
	return x.RenewedBy != 0 || (x.AutoRenew && x.Payment == PayBalance)
}

// wantsAtUseUp is wantsAtEnd for a bundle used up before its expiry: an
// auto renewal that failed is not tried again until the expiry (or until
// auto renew is turned on again).
func wantsAtUseUp(x dal.BundleRow) bool {
	return x.RenewedBy != 0 || (x.AutoRenew && x.Payment == PayBalance && x.RenewFailedAt.IsZero())
}

// leftNow is a bundle's units left: its live counter, else the row's.
func (b *Bundles) leftNow(ctx context.Context, x dal.BundleRow) (int64, error) {
	if b.live != nil {
		lefts, err := b.live.Lefts(ctx, []int64{x.ID})
		if err != nil {
			return 0, err
		}
		if l, ok := lefts[x.ID]; ok {
			return l, nil
		}
	}
	return x.Left(), nil
}

// Renewal is an admin's renewal of a bundle before it ends (POST
// /admin/bundles/renew).
type Renewal struct {
	Bundle     int64
	Payment    string // PayBalance | PayExternal
	PaymentRef string
	// AutoRenew of the renewal; nil = the bundle's own when paid from the
	// balance, else off.
	AutoRenew *bool
	By        string
}

// Renew buys the renewal of an active or used-up bundle now (paid as an
// activation is) and queues it: it starts when the bundle expires, is used
// up or ends. A bundle used up already has it started at once. At most one
// renewal a bundle (409 ALREADY_RENEWED).
func (b *Bundles) Renew(ctx context.Context, r Renewal) (Activated, error) {
	var out Activated
	if b == nil {
		return out, bundleErr(503, "NO_BUNDLES", "this gateway keeps no bundles")
	}
	if r.Bundle <= 0 {
		return out, bundleErr(400, "BAD_REQUEST", "bundle_id is required")
	}
	auto := r.AutoRenew != nil && *r.AutoRenew
	payment, ref, err := cleanPayment(r.Payment, r.PaymentRef, auto)
	if err != nil {
		return out, err
	}
	x, found, err := b.store.Bundle(ctx, r.Bundle)
	if err != nil {
		return out, err
	}
	if !found {
		return out, bundleErr(404, "BUNDLE_NOT_FOUND", "no bundle %d", r.Bundle)
	}
	now := b.now().Truncate(time.Second)
	var undo []func()
	err = b.store.InTx(ctx, func(tx dal.BundleTx) error {
		undo = undo[:0]
		co, found, err := tx.Company(ctx, x.Company)
		if err != nil {
			return err
		}
		if !found {
			return bundleErr(404, "COMPANY_NOT_FOUND", "no company %d", x.Company)
		}
		cur, found, err := tx.Bundle(ctx, r.Bundle)
		if err != nil {
			return err
		}
		if !found {
			return bundleErr(404, "BUNDLE_NOT_FOUND", "no bundle %d", r.Bundle)
		}
		if (cur.Status != dal.BundleActive && cur.Status != dal.BundleUsedUp) || !cur.ExpiresAt.After(now) {
			st := cur.Status
			if st == dal.BundleActive || st == dal.BundleUsedUp {
				st = "past its expiry"
			}
			return bundleErr(409, "BUNDLE_NOT_RENEWABLE", "bundle %d is %s: only an active or used-up bundle is renewed", r.Bundle, st)
		}
		if cur.RenewedBy != 0 {
			return bundleErr(409, "ALREADY_RENEWED", "bundle %d has its renewal already (bundle %d)", r.Bundle, cur.RenewedBy)
		}
		plan, found, err := tx.Plan(ctx, cur.PlanID)
		if err != nil {
			return err
		}
		if err := planUsable(plan, found, cur.PlanID); err != nil {
			return err
		}
		if auto && !co.Prepaid {
			return autoRenewPostpaid()
		}
		row := renewalRow(cur, plan, cur.ExpiresAt, now)
		row.Status, row.Payment, row.PaymentRef, row.CreatedBy = dal.BundleQueued, payment, ref, r.By
		// Left out: the bundle's own, when paid from the balance by a prepaid
		// company (a postpaid company's renewal never renews itself).
		row.AutoRenew = cur.AutoRenew && payment == PayBalance && co.Prepaid
		if r.AutoRenew != nil {
			row.AutoRenew = *r.AutoRenew
		}
		debited, after, err := b.buy(ctx, tx, co, &row, "bundle renewal "+plan.Name, r.By, &undo)
		if err != nil {
			return err
		}
		out.Debited, out.BalanceAfter = debited, after
		ok, err := tx.SetRenewedBy(ctx, cur.ID, 0, row.ID)
		if err != nil {
			return err
		}
		if !ok {
			return bundleErr(409, "ALREADY_RENEWED", "bundle %d has its renewal already", r.Bundle)
		}
		// Used up already: the renewal starts now.
		left, err := b.leftNow(ctx, cur)
		if err != nil {
			return fmt.Errorf("bundle counter %d: %w", cur.ID, err)
		}
		if left <= 0 {
			started, ok, err := b.startQueued(ctx, tx, row, now, now, &undo)
			if err != nil {
				return err
			}
			if ok {
				row = started
			}
		}
		out.Bundle = row
		return nil
	})
	if err != nil {
		for i := len(undo) - 1; i >= 0; i-- {
			undo[i]()
		}
		return Activated{}, err
	}
	_ = b.Refresh(ctx)
	return out, nil
}

// SetAutoRenew turns a bundle's auto renew on or off (POST
// /admin/bundles/auto-renew): an active, used-up or queued bundle paid from
// the balance (a third party's: 400 field auto_renew) of a prepaid company
// (a postpaid one's: 400 AUTO_RENEW_POSTPAID, field auto_renew). Turning it on clears
// a failure recorded and, for a bundle used up already, renews it now.
func (b *Bundles) SetAutoRenew(ctx context.Context, id int64, on bool) (dal.BundleRow, error) {
	if b == nil {
		return dal.BundleRow{}, bundleErr(503, "NO_BUNDLES", "this gateway keeps no bundles")
	}
	if id <= 0 {
		return dal.BundleRow{}, bundleErr(400, "BAD_REQUEST", "bundle_id is required")
	}
	seen, found, err := b.store.Bundle(ctx, id)
	if err != nil {
		return dal.BundleRow{}, err
	}
	if !found {
		return dal.BundleRow{}, bundleErr(404, "BUNDLE_NOT_FOUND", "no bundle %d", id)
	}
	err = b.store.InTx(ctx, func(tx dal.BundleTx) error {
		var co dal.BundleCompany
		coFound := false
		if on {
			// The company first, as an activation locks: auto renew is a
			// prepaid company's only (19 Nov 2026).
			c, found, err := tx.Company(ctx, seen.Company)
			if err != nil {
				return err
			}
			co, coFound = c, found
		}
		x, found, err := tx.Bundle(ctx, id)
		if err != nil {
			return err
		}
		if !found {
			return bundleErr(404, "BUNDLE_NOT_FOUND", "no bundle %d", id)
		}
		if x.Status != dal.BundleActive && x.Status != dal.BundleUsedUp && x.Status != dal.BundleQueued {
			return bundleErr(409, "BUNDLE_ENDED", "bundle %d is %s already", id, x.Status)
		}
		if on && x.Payment != PayBalance {
			return fieldErr("auto_renew", "AUTO_RENEW_EXTERNAL",
				"bundle %d was paid to a third party: it cannot renew itself (auto renew is paid from the balance)", id)
		}
		if on && (!coFound || !co.Prepaid) {
			return autoRenewPostpaid()
		}
		_, err = tx.SetAutoRenew(ctx, id, on)
		return err
	})
	if err != nil {
		return dal.BundleRow{}, err
	}
	if on {
		if _, err := b.renewNow(ctx, id); err != nil {
			b.logf("bundle %d: auto renew on, the renewal not made yet (the sweep tries again): %v", id, err)
		}
	}
	row, _, err := b.store.Bundle(ctx, id)
	_ = b.Refresh(ctx)
	return row, err
}

// renewDone is what one renewal step did.
type renewDone struct {
	ended   bool   // the bundle expired
	renewal int64  // the renewal started or bought (0 = none)
	queued  bool   // it was a queued one started
	failed  string // why an auto renewal was not made
	rolled  int64
}

// renewNow does what is due for one bundle now: past its expiry, the
// sweep's expire step (which starts or buys its renewal); used up before
// it, its queued renewal started or its auto renewal bought. Nothing when
// neither is due. Each step is guarded by the rows' locks: two processes at
// once do it once.
func (b *Bundles) renewNow(ctx context.Context, id int64) (renewDone, error) {
	var done renewDone
	x, found, err := b.store.Bundle(ctx, id)
	if err != nil || !found || (x.Status != dal.BundleActive && x.Status != dal.BundleUsedUp) {
		return done, err
	}
	now := b.now()
	if !x.ExpiresAt.After(now) {
		return b.expire(ctx, x, now)
	}
	if !wantsAtUseUp(x) {
		return done, nil
	}
	if x.RenewedBy != 0 {
		// Started already (the usual case once renewed): no transaction.
		q, found, err := b.store.Bundle(ctx, x.RenewedBy)
		if err != nil || !found || q.Status != dal.BundleQueued {
			return done, err
		}
	}
	if left, err := b.leftNow(ctx, x); err != nil || left > 0 {
		return done, err
	}
	var undo []func()
	err = b.store.InTx(ctx, func(tx dal.BundleTx) error {
		undo, done = undo[:0], renewDone{}
		var co *dal.BundleCompany
		if x.RenewedBy == 0 {
			c, found, err := tx.Company(ctx, x.Company) // the company first, as an activation locks
			if err != nil {
				return err
			}
			if found {
				co = &c
			}
		}
		cur, found, err := tx.Bundle(ctx, id)
		if err != nil || !found {
			return err
		}
		if (cur.Status != dal.BundleActive && cur.Status != dal.BundleUsedUp) || !cur.ExpiresAt.After(now) || !wantsAtUseUp(cur) {
			return nil
		}
		if left, err := b.leftNow(ctx, cur); err != nil || left > 0 {
			return err
		}
		r, why, err := b.takeOver(ctx, tx, cur, co, now, now, true, &undo)
		if err != nil {
			return err
		}
		done.renewal, done.queued, done.failed = r.ID, cur.RenewedBy != 0 && r.ID != 0, why
		return nil
	})
	if err != nil {
		for i := len(undo) - 1; i >= 0; i-- {
			undo[i]()
		}
		return renewDone{}, err
	}
	return done, nil
}

// nudge does what is due for bundle id now (renewNow), in the background,
// once in nudgeEvery per bundle in this process, and reads the bundles again
// after: a message that took a bundle's last units, or found it expired,
// has its renewal started without waiting for the sweep.
func (b *Bundles) nudge(id int64) {
	now := b.now()
	b.mu.Lock()
	if b.nudgedAt == nil {
		b.nudgedAt = map[int64]time.Time{}
	}
	if at, ok := b.nudgedAt[id]; ok && now.Sub(at) < nudgeEvery {
		b.mu.Unlock()
		return
	}
	b.nudgedAt[id] = now
	if len(b.nudgedAt) > 10000 {
		for k, at := range b.nudgedAt {
			if now.Sub(at) >= nudgeEvery {
				delete(b.nudgedAt, k)
			}
		}
	}
	b.mu.Unlock()
	b.nudges.Add(1)
	go func() {
		defer b.nudges.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		done, err := b.renewNow(ctx, id)
		if err != nil {
			b.logf("bundle %d: renewal not started yet (the sweep tries again): %v", id, err)
			return
		}
		if done.renewal != 0 || done.ended {
			b.renewals.Add(1)
			_ = b.Refresh(ctx)
		}
	}()
}

// cancelOrphan cancels a queued renewal whose bundle was cancelled (one
// subscription, Saleem 19 Nov 2026): its units lost, auto renew off, its
// price not given back (the cancel rule).
func (b *Bundles) cancelOrphan(ctx context.Context, id, of int64, now time.Time) error {
	return b.store.InTx(ctx, func(tx dal.BundleTx) error {
		if _, _, err := tx.Bundle(ctx, of); err != nil { // the bundle first, as a renewal is locked after it
			return err
		}
		q, found, err := tx.Bundle(ctx, id)
		if err != nil || !found || q.Status != dal.BundleQueued {
			return err
		}
		var undo []func()
		_, err = b.cancelOpen(ctx, tx, []dal.BundleRow{q}, func(dal.BundleRow) string {
			return fmt.Sprintf("subscription cancelled with #%d", of)
		}, now, &undo)
		return err
	})
}

// startOrphans starts queued renewals whose bundle ended without starting
// them (a crash between, a bundle gone): the sweep's safety net. A renewal
// whose bundle was cancelled is cancelled with it (one subscription).
func (b *Bundles) startOrphans(ctx context.Context, now time.Time) (int, error) {
	qs, err := b.store.Queued(ctx, 500)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, q := range qs {
		at := now
		if q.RenewOf != 0 {
			old, found, err := b.store.Bundle(ctx, q.RenewOf)
			if err != nil {
				return n, err
			}
			if found {
				switch old.Status {
				case dal.BundleExpired:
					at = old.ExpiresAt
				case dal.BundleCancelled:
					// Its subscription was cancelled (by an engine before
					// 19 Nov 2026, which cancelled the bundle alone): the
					// renewal is cancelled too, never started.
					if old.RenewedBy == q.ID {
						if err := b.cancelOrphan(ctx, q.ID, old.ID, now); err != nil {
							b.logf("bundle sweep: queued renewal %d of cancelled bundle %d not cancelled: %v", q.ID, old.ID, err)
						}
						continue
					}
					at = old.EndedAt
				default:
					continue // still running: its end (or use-up) starts it
				}
			}
		}
		var undo []func()
		started := false
		err := b.store.InTx(ctx, func(tx dal.BundleTx) error {
			undo, started = undo[:0], false
			cur, found, err := tx.Bundle(ctx, q.ID)
			if err != nil || !found || cur.Status != dal.BundleQueued {
				return err
			}
			_, ok, err := b.startQueued(ctx, tx, cur, at, now, &undo)
			started = ok
			return err
		})
		if err != nil {
			for i := len(undo) - 1; i >= 0; i-- {
				undo[i]()
			}
			b.logf("bundle sweep: queued renewal %d not started: %v", q.ID, err)
			continue
		}
		if started {
			n++
		}
	}
	return n, nil
}

package bulk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

// A campaign's money (build-spec.md section 5; Saleem's rulings of 19 Nov
// 2026): held when it is approved, by its pay source —
//
//   - balance, prepaid: the whole estimated cost taken from the balance in
//     one guarded take (the live counter bal:co:, else the balance of
//     record), refused INSUFFICIENT_BALANCE when it does not cover it;
//   - bundle: the units from the campaign's bundle (or the account's first
//     usable one), the rows they do not cover from the balance; refused
//     BUNDLE_SHORT when the two together are short;
//   - postpaid: counted on the company's credit limit (billing.Credit), a
//     stop company refused CREDIT_LIMIT over it; a company whose limit is
//     off holds nothing;
//
// spent row by row as the campaign is sent (no money moves then), and what is
// left given back when it ends, is cancelled, or its approval expires. Every
// hold and give-back is a bulk_events row; money given back to a balance is
// a balance_history refund row too (and money taken an adjust row).
//
// Amounts are millionths of the company's currency (the *_micro columns, as
// credit_limit_micro); a balance moves in ledger units (ten-thousandths),
// so a campaign's money is always a whole number of ledger units.

// MicroPerLedger is how many millionths one ledger unit is.
const MicroPerLedger = billing.MicroPerLedgerUnit

// MicroOf is a price in the company's currency as millionths, rounded to a
// whole ledger unit as the balance takes it.
func MicroOf(amount float64) int64 {
	return int64(billing.RoundLedger(amount)*float64(billing.MicroFactor)+0.5*sign(amount)) * MicroPerLedger
}

func sign(v float64) float64 {
	if v < 0 {
		return -1
	}
	return 1
}

// The refusals of a hold (402).
const (
	RefuseBalance = "INSUFFICIENT_BALANCE"
	RefuseBundle  = "BUNDLE_SHORT"
	RefuseCredit  = "CREDIT_LIMIT"
)

// Balance is a prepaid company's balance, in ledger units.
type Balance interface {
	// Take takes units when the balance covers them: ok=false (and nothing
	// taken) when it does not. left is the balance after (when known).
	Take(ctx context.Context, company, units int64) (ok bool, left int64, err error)
	// Give gives units back; left is the balance after (when known).
	Give(ctx context.Context, company, units int64) (left int64, err error)
}

// Payer is who a campaign's money is held for, as the account stands.
type Payer struct {
	Company, Account int64
	Prepaid          bool
	// MsgType and Sender pick the bundle of a bundle campaign.
	MsgType, Sender string
	// BundleOnly: the account pays by bundle units only (bundle_use
	// bundle_only, config/0192): what a bundle campaign's bundle does not
	// cover is never taken from a balance (20 Nov 2026).
	BundleOnly bool
	// BundleExpiry is the account's Campaigns tab bundle_expiry (keep |
	// pause | refuse): refuse = a hold is refused (BUNDLE_EXPIRES) when the
	// campaign's last slot is not before its bundle's expiry.
	BundleExpiry string
}

// Wallet holds, spends and gives back campaigns' money.
type Wallet struct {
	Camps   dal.BulkCampaigns
	Store   dal.CampaignStore
	Balance Balance          // nil = no prepaid balance can be taken (refused)
	Bundles *billing.Bundles // nil = no bundles
	Credit  *billing.Credit  // nil = no credit limits
	// Locks takes bulk_hold_<id> (Lock) around every hold and give-back a
	// role makes (the endpoints take it themselves); nil = no lock, the
	// guarded refund alone.
	Locks dal.Locks
	Logf  func(string, ...any)
}

// HoldLock names the lease one campaign's money moves under.
func HoldLock(id int64) string { return "bulk_hold_" + strconv.FormatInt(id, 10) }

// Lock takes the campaign's money lease: ok=false (another holds it, or it
// could not be asked) = do not move its money now, try later. done ends it.
func (w *Wallet) Lock(ctx context.Context, id int64) (done func(), ok bool) {
	if w.Locks == nil {
		return func() {}, true
	}
	l, ans, err := w.Locks.TryLock(ctx, HoldLock(id))
	if err != nil || ans != dal.LockTaken {
		return nil, false
	}
	return l.Release, true
}

// HoldResult is what a hold did.
type HoldResult struct {
	HeldMicro, HeldUnits, HeldCredit int64
	BundleID                         int64
	// Refused is the refusal's code ("" = held); Again says the hold was
	// there already (nothing taken now).
	Refused string
	Again   bool
	epoch   int64 // the credit count's epoch the credit was held in
}

// Outstanding is what a campaign holds and has not spent or given back:
// money (balance or credit) and units.
func Outstanding(c dal.BulkCampaign) (money, units int64) {
	money = c.HeldMicro + c.HeldCreditMicro - c.SpentMicro - c.RefundedMicro
	units = c.HeldUnits - c.SpentUnits - c.RefundedUnits
	return max(money, 0), max(units, 0)
}

// OnCredit says the campaign's money is held on the credit limit (postpaid).
func OnCredit(c dal.BulkCampaign) bool { return c.HeldCreditMicro > 0 && c.HeldMicro == 0 }

func (w *Wallet) logf(f string, a ...any) {
	if w.Logf != nil {
		w.Logf(f, a...)
	}
}

// event writes a campaign's event; a failure is logged (the money moved).
func (w *Wallet) event(ctx context.Context, e dal.BulkEvent) {
	if err := w.Camps.Event(context.WithoutCancel(ctx), e); err != nil {
		w.logf("campaign %d: event %s not written: %v", e.CampaignID, e.Kind, err)
	}
}

// Detail is an event's detail as JSON.
func Detail(kv map[string]any) string {
	if len(kv) == 0 {
		return ""
	}
	b, _ := json.Marshal(kv)
	return string(b)
}

// held says the campaign's last money event is a hold (a second call of the
// hold answers it again): one query for the newest of those events.
func (w *Wallet) held(ctx context.Context, id int64) bool {
	e, found, err := w.Camps.LastEvent(ctx, id, []string{EvHeld, EvRefunded, EvHoldRefused})
	return err == nil && found && e.Kind == EvHeld
}

// moneyNeeds is the money the campaign's ready rows need once units bundle
// units have covered them in seq order (one sum query).
func (w *Wallet) moneyNeeds(ctx context.Context, id, units int64) (int64, error) {
	return w.Store.MoneyAfterUnits(ctx, id, units)
}

// creditEpoch is the credit count's epoch the campaign's credit was last
// held in (its newest held event's credit_epoch); -1 = not known (held
// before epochs were kept): given back as before.
func (w *Wallet) creditEpoch(ctx context.Context, id int64) int64 {
	e, found, err := w.Camps.LastEvent(ctx, id, []string{EvHeld})
	if err != nil || !found {
		return -1
	}
	var d struct {
		Epoch *int64 `json:"credit_epoch"`
	}
	if json.Unmarshal([]byte(e.Detail), &d) != nil || d.Epoch == nil {
		return -1
	}
	return *d.Epoch
}

// Hold takes the hold of an approved campaign c (POST /admin/bulk/hold). A
// second call while it holds answers what it holds (Again).
func (w *Wallet) Hold(ctx context.Context, c dal.BulkCampaign, p Payer, by int64) (HoldResult, error) {
	if money, units := Outstanding(c); money > 0 || units > 0 || w.held(ctx, c.ID) {
		return HoldResult{HeldMicro: c.HeldMicro, HeldUnits: c.HeldUnits, HeldCredit: c.HeldCreditMicro,
			BundleID: c.BundleID, Again: true}, nil
	}
	var res HoldResult
	money, units, rows := c.EstCostMicro, c.EstUnits, c.KeptRows
	if c.SentRows+c.DroppedRows > 0 && w.Store != nil {
		// Held again after part of it was sent (it went back to prepared
		// when its bundle expired): only the rows still to send.
		n, parts, cost, err := w.Store.RowTotals(ctx, c.ID, RowReady)
		if err != nil {
			return HoldResult{}, err
		}
		money, units, rows = cost, parts, n
	}
	refuse := func(code, why string) (HoldResult, error) {
		w.event(ctx, dal.BulkEvent{CampaignID: c.ID, Kind: EvHoldRefused, AmountMicro: money,
			Units: res.HeldUnits, Detail: Detail(map[string]any{"error": code, "why": why}), ByUser: by})
		return HoldResult{Refused: code}, nil
	}
	if c.PaySource == PayBundle && units > 0 {
		res.BundleID = c.BundleID
		if res.BundleID != 0 && !w.Bundles.UsableNow(p.Company, res.BundleID) {
			res.BundleID = 0 // the bundle named before cannot be used now (expired): another
		}
		if res.BundleID == 0 {
			res.BundleID = w.Bundles.CampaignBundle(p.Company, p.Account, p.MsgType, p.Sender)
		}
		if res.BundleID != 0 && p.BundleExpiry == model.CampaignBundleRefuse {
			// bundle_expiry refuse (19 Nov 2026): no campaign whose last
			// message is due at or after its bundle's expiry.
			b, found, err := w.Bundles.HeldBundle(ctx, res.BundleID)
			if err != nil {
				return HoldResult{}, err
			}
			start := c.ScheduleAt
			if start.IsZero() {
				start = time.Now() // started from the portal: at the earliest, now
			}
			if last := LastSlot(start, rows, c.PerHour, c.SpreadMinutes); found && !last.Before(b.ExpiresAt) {
				return refuse(RefuseBundleExpires, "the campaign's last message ("+last.UTC().Format(time.RFC3339)+
					") is due after its bundle expires ("+b.ExpiresAt.UTC().Format(time.RFC3339)+")")
			}
		}
		if res.BundleID != 0 {
			taken, _, err := w.Bundles.TakeHeld(ctx, res.BundleID, units)
			if err != nil {
				return HoldResult{}, fmt.Errorf("bundle %d: %w", res.BundleID, err)
			}
			res.HeldUnits = taken
		}
		need, err := w.moneyNeeds(ctx, c.ID, res.HeldUnits)
		if err != nil {
			w.Bundles.GiveHeld(context.WithoutCancel(ctx), res.BundleID, res.HeldUnits)
			return HoldResult{}, err
		}
		money = need
		if res.HeldUnits < units && (!p.Prepaid || p.BundleOnly) {
			// Paid by a bundle, and the rest cannot come from a balance: a
			// postpaid company has none, a bundle-only account may not use it
			// (Saleem 20 Nov 2026: a postpaid campaign "set to bill from the
			// bundle" with no bundle at all was approved and sent).
			w.Bundles.GiveHeld(context.WithoutCancel(ctx), res.BundleID, res.HeldUnits)
			who := "the company is postpaid: it has no balance to take the rest from"
			if p.BundleOnly {
				who = "the account pays by bundle units only"
			}
			return refuse(RefuseBundle, fmt.Sprintf("the bundle covers %d of %d parts, and %s", res.HeldUnits, units, who))
		}
		if res.HeldUnits < units {
			// A prepaid company: the rows the units do not cover are paid from
			// the balance at their price. A row with no selling price cannot
			// be paid: the campaign is short, whatever the balance (Saleem
			// 20 Nov 2026 — 2 units held for 134,851 parts, the rest priced at
			// nothing, was approved and sent free).
			free, err := w.Store.UnpricedAfterUnits(ctx, c.ID, res.HeldUnits)
			if err != nil {
				w.Bundles.GiveHeld(context.WithoutCancel(ctx), res.BundleID, res.HeldUnits)
				return HoldResult{}, err
			}
			if free > 0 {
				w.Bundles.GiveHeld(context.WithoutCancel(ctx), res.BundleID, res.HeldUnits)
				return refuse(RefuseBundle, fmt.Sprintf("the bundle covers %d of %d parts; %d messages past it have no selling price, so the balance cannot pay for them",
					res.HeldUnits, units, free))
			}
		}
	}
	giveUnits := func() { w.Bundles.GiveHeld(context.WithoutCancel(ctx), res.BundleID, res.HeldUnits) }
	short := RefuseBalance
	if c.PaySource == PayBundle {
		short = RefuseBundle
	}
	if money > 0 {
		switch {
		case p.Prepaid:
			if w.Balance == nil {
				giveUnits()
				return HoldResult{}, errors.New("no balance to take from in this process")
			}
			units := (money + MicroPerLedger - 1) / MicroPerLedger
			ok, left, err := w.Balance.Take(ctx, p.Company, units)
			if err != nil {
				giveUnits()
				return HoldResult{}, err
			}
			if !ok {
				giveUnits()
				return refuse(short, "the balance does not cover the campaign")
			}
			res.HeldMicro = units * MicroPerLedger
			if err := w.Camps.BalanceRow(ctx, dal.BulkBalanceRow{AccountID: p.Account, CompanyID: p.Company, Type: "adjust",
				Units: -units, Prev: left + units, After: left, Reference: Ref(c.ID),
				Reason: "campaign #" + strconv.FormatInt(c.ID, 10) + ": held at approval"}); err != nil {
				w.logf("campaign %d: balance row of the hold not written: %v", c.ID, err)
			}
		default:
			epoch, eerr := w.Credit.Epoch(ctx, p.Company)
			if eerr != nil {
				giveUnits()
				return HoldResult{}, eerr
			}
			res.epoch = epoch
			h, err := w.Credit.Hold(ctx, p.Company, money)
			switch {
			case errors.Is(err, billing.ErrCreditLimit):
				giveUnits()
				return refuse(RefuseCredit, "the credit limit would be passed")
			case err != nil:
				giveUnits()
				return HoldResult{}, err
			}
			res.HeldCredit = h.Added
		}
	}
	ok, err := true, error(nil)
	if res.HeldMicro != 0 || res.HeldUnits != 0 || res.HeldCredit != 0 || res.BundleID != c.BundleID {
		// Nothing held (a postpaid company with no credit limit, a campaign
		// priced at nothing) leaves the row as it is.
		ok, err = w.Camps.SetHold(ctx, c.ID, res.HeldMicro, res.HeldUnits, res.HeldCredit, res.BundleID)
	}
	if err != nil || !ok {
		// Another hold won (or the row is gone): ours goes back.
		w.giveBack(context.WithoutCancel(ctx), c.ID, p, res.HeldMicro, res.HeldCredit, res.BundleID, res.HeldUnits, res.epoch)
		if err == nil {
			err = fmt.Errorf("campaign %d holds already", c.ID)
		}
		return HoldResult{}, err
	}
	w.event(ctx, dal.BulkEvent{CampaignID: c.ID, Kind: EvHeld, AmountMicro: res.HeldMicro + res.HeldCredit,
		Units: res.HeldUnits, ByUser: by, Detail: Detail(map[string]any{"balance_micro": res.HeldMicro,
			"credit_micro": res.HeldCredit, "units": res.HeldUnits, "bundle_id": res.BundleID, "pay_source": c.PaySource,
			"credit_epoch": res.epoch})})
	return res, nil
}

// InFlight says rows of the campaign may still be on their way to a queue
// (19 Nov 2026, review): a bulk-run holds its run job (claim_until not
// passed), or rows are left sending. Its hold is not given back then: what
// those rows cost is counted spent only once they are settled, and a
// give-back now would return the money of messages that go out. The
// bulk-run gives it back itself once its runner lets go (settleFinal for a
// campaign that ended).
func InFlight(ctx context.Context, s CampaignRows, id int64, now time.Time) (bool, error) {
	j, err := s.Job(ctx, id, JobRun)
	switch {
	case errors.Is(err, dal.ErrNoRows):
	case err != nil:
		return false, err
	case j.Owner != "" && j.ClaimUntil.After(now):
		return true, nil
	}
	n, _, _, err := s.RowTotals(ctx, id, RowSending)
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// CampaignRows is what InFlight reads of the campaign database.
type CampaignRows interface {
	Job(ctx context.Context, campaignID int64, kind string) (dal.BulkJob, error)
	RowTotals(ctx context.Context, campaignID int64, state string) (rows, parts, cost int64, err error)
}

// Ref is the reference of a campaign's balance_history rows.
func Ref(id int64) string { return "bulk:" + strconv.FormatInt(id, 10) }

// giveBack gives money (balance or credit) and units back, best effort,
// writing the balance row.
// creditEpoch is the epoch the credit was held in (-1 = not known: given
// back as before); held in an earlier epoch than now, nothing moves.
func (w *Wallet) giveBack(ctx context.Context, id int64, p Payer, balanceMicro, creditMicro, bundleID, units, creditEpoch int64) error {
	var errs []error
	if balanceMicro > 0 && w.Balance != nil {
		lu := balanceMicro / MicroPerLedger
		left, err := w.Balance.Give(ctx, p.Company, lu)
		if err != nil {
			errs = append(errs, err)
		} else if err := w.Camps.BalanceRow(ctx, dal.BulkBalanceRow{AccountID: p.Account, CompanyID: p.Company, Type: "refund",
			Units: lu, Prev: left - lu, After: left, Reference: Ref(id),
			Reason: "campaign #" + strconv.FormatInt(id, 10) + ": money not used given back"}); err != nil {
			w.logf("campaign %d: balance row of the give-back not written: %v", id, err)
		}
	}
	if creditMicro > 0 && w.Credit != nil {
		if creditEpoch < 0 {
			if _, err := w.Credit.GiveBack(ctx, p.Company, creditMicro); err != nil {
				errs = append(errs, err)
			}
		} else if _, gone, err := w.Credit.GiveBackIn(ctx, p.Company, creditMicro, creditEpoch); err != nil {
			errs = append(errs, err)
		} else if gone {
			w.logf("campaign %d: %d millionths of credit held before the count was reset: nothing to give back", id, creditMicro)
		}
	}
	if units > 0 && bundleID > 0 {
		w.Bundles.GiveHeld(ctx, bundleID, units)
	}
	return errors.Join(errs...)
}

// Release gives back what the campaign holds and has not spent (POST
// /admin/bulk/release, and a campaign that ends): refunded_* grow by it and
// an event says why. Read from the campaign row as it is now, and counted
// by one guarded update: two releases at once give back once. Nothing
// outstanding = nothing done (idempotent).
func (w *Wallet) Release(ctx context.Context, c dal.BulkCampaign, p Payer, reason string, by int64) (money, units int64, err error) {
	return w.refund(ctx, c, p, -1, -1, EvRefunded, reason, by)
}

// GiveBackRows gives back the money and units of rows that will not be sent
// (past their validity, refused, lost): refunded_* grow by them (at most what
// is outstanding) and the event is kind. It answers what was given back:
// nothing when the campaign holds nothing (a postpaid company with no credit
// limit; no event is written then).
func (w *Wallet) GiveBackRows(ctx context.Context, c dal.BulkCampaign, p Payer, money, units int64, kind, reason string) (int64, int64, error) {
	if money <= 0 && units <= 0 {
		return 0, 0, nil
	}
	return w.refund(ctx, c, p, max(money, 0), max(units, 0), kind, reason, 0)
}

// refund gives back money and units (-1 = all outstanding) of campaign c,
// read again first. The refunded columns move by ONE guarded update (only
// while the campaign still holds that much); the money goes back only when
// that update changed the row, so two give-backs at once never give twice.
// A process with no balance to give money to marks nothing.
func (w *Wallet) refund(ctx context.Context, c dal.BulkCampaign, p Payer, money, units int64, kind, reason string, by int64) (int64, int64, error) {
	if cur, err := w.Camps.Campaign(ctx, c.ID); err == nil {
		c = cur
	} else {
		return 0, 0, err
	}
	om, ou := Outstanding(c)
	if money < 0 {
		money = om
	}
	if units < 0 {
		units = ou
	}
	money, units = min(money, om), min(units, ou)
	if money <= 0 && units <= 0 {
		return 0, 0, nil
	}
	var bal, cred int64
	if OnCredit(c) {
		cred = money
	} else {
		bal = money
	}
	if bal > 0 && w.Balance == nil {
		return 0, 0, errors.New("no balance to give money back to in this process: nothing marked")
	}
	ok, err := w.Camps.Refund(ctx, c.ID, money, units)
	if err != nil {
		return 0, 0, err
	}
	if !ok {
		// Another give-back came first: what it gave is gone from what is
		// held; this one gives nothing.
		return 0, 0, nil
	}
	epoch := int64(-1)
	if cred > 0 {
		epoch = w.creditEpoch(ctx, c.ID)
	}
	if gerr := w.giveBack(context.WithoutCancel(ctx), c.ID, p, bal, cred, c.BundleID, units, epoch); gerr != nil {
		w.logf("campaign %d: %d millionths and %d units marked given back, but: %v — needs manual reconciliation",
			c.ID, money, units, gerr)
	}
	w.event(ctx, dal.BulkEvent{CampaignID: c.ID, Kind: kind, AmountMicro: money, Units: units, ByUser: by,
		Detail: Detail(map[string]any{"reason": reason, "credit": cred > 0})})
	return money, units, nil
}

// TopUp takes more money for a running campaign whose hold is used up (a
// row paid with money once the held units ran out): from the balance
// (prepaid) or the credit limit (postpaid). ok=false: not covered (the
// campaign waits for balance).
func (w *Wallet) TopUp(ctx context.Context, c dal.BulkCampaign, p Payer, money int64) (bool, error) {
	if money <= 0 {
		return true, nil
	}
	if c.PaySource == PayBundle && (!p.Prepaid || p.BundleOnly) {
		// A bundle campaign whose rest may not come from a balance (postpaid,
		// or a bundle-only account): it waits for units, never takes money.
		return false, nil
	}
	var m dal.BulkMoney
	if p.Prepaid {
		if w.Balance == nil {
			return false, nil
		}
		units := (money + MicroPerLedger - 1) / MicroPerLedger
		ok, left, err := w.Balance.Take(ctx, p.Company, units)
		if err != nil || !ok {
			return false, err
		}
		m.HeldMicro = units * MicroPerLedger
		if err := w.Camps.BalanceRow(ctx, dal.BulkBalanceRow{AccountID: p.Account, CompanyID: p.Company, Type: "adjust",
			Units: -units, Prev: left + units, After: left, Reference: Ref(c.ID),
			Reason: "campaign #" + strconv.FormatInt(c.ID, 10) + ": more held while sending"}); err != nil {
			w.logf("campaign %d: balance row not written: %v", c.ID, err)
		}
	} else {
		epoch, err := w.Credit.Epoch(ctx, p.Company)
		if err != nil {
			return false, err
		}
		if was := w.creditEpoch(ctx, c.ID); was >= 0 && was != epoch {
			// The count was reset since the credit was held: what is left of
			// that hold is not on the count any more. It is closed (marked
			// given back, nothing moved) so a later give-back never takes it
			// off the new count.
			if cur, err := w.Camps.Campaign(ctx, c.ID); err == nil {
				if left, _ := Outstanding(cur); left > 0 && OnCredit(cur) {
					if ok, err := w.Camps.Refund(ctx, c.ID, left, 0); err == nil && ok {
						w.event(ctx, dal.BulkEvent{CampaignID: c.ID, Kind: EvRefunded, AmountMicro: left,
							Detail: Detail(map[string]any{"reason": "the credit count was reset: the hold before it is closed", "credit": true})})
					}
				}
			}
		}
		h, err := w.Credit.Hold(ctx, p.Company, money)
		if errors.Is(err, billing.ErrCreditLimit) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if h.Added == 0 {
			return true, nil // no credit limit on: nothing is held for a postpaid company
		}
		m.HeldCredit = h.Added
	}
	if err := w.Camps.AddMoney(ctx, c.ID, m); err != nil {
		w.giveBack(context.WithoutCancel(ctx), c.ID, p, m.HeldMicro, m.HeldCredit, 0, 0, -1)
		return false, err
	}
	detail := map[string]any{"top_up": true}
	if m.HeldCredit > 0 {
		if e, err := w.Credit.Epoch(ctx, p.Company); err == nil {
			detail["credit_epoch"] = e
		}
	}
	w.event(ctx, dal.BulkEvent{CampaignID: c.ID, Kind: EvHeld, AmountMicro: m.HeldMicro + m.HeldCredit, Detail: Detail(detail)})
	return true, nil
}

// RedisBalance is Balance on the live counters (billing.RedisReserver).
type RedisBalance struct{ R *billing.RedisReserver }

func (b RedisBalance) Take(ctx context.Context, company, units int64) (bool, int64, error) {
	ok, err := b.R.Reserve(ctx, 0, company, float64(units)/billing.MicroFactor)
	if err != nil || !ok {
		return ok, 0, err
	}
	bal, _ := b.R.Balance(ctx, company)
	return true, ledger(bal), nil
}

func (b RedisBalance) Give(ctx context.Context, company, units int64) (int64, error) {
	if err := b.R.Refund(ctx, 0, company, float64(units)/billing.MicroFactor); err != nil {
		return 0, err
	}
	bal, _ := b.R.Balance(ctx, company)
	return ledger(bal), nil
}

// SQLBalance is Balance on the balance of record (no Redis): one
// transaction under the company's row lock each.
type SQLBalance struct{ DB dal.CompanyBalances }

func (b SQLBalance) Take(ctx context.Context, company, units int64) (bool, int64, error) {
	return b.DB.HoldUnits(ctx, dal.Hold{Company: company, Units: units}, false)
}

func (b SQLBalance) Give(ctx context.Context, company, units int64) (int64, error) {
	if err := b.DB.GiveBackUnits(ctx, dal.Hold{Company: company, Units: units}, false); err != nil {
		return 0, err
	}
	bal, err := b.DB.Balance(ctx, company)
	if err != nil {
		return 0, nil
	}
	return ledger(bal), nil
}

func ledger(v float64) int64 { return int64(billing.RoundLedger(v)*billing.MicroFactor + 0.5*sign(v)) }

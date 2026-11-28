package mysql

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/dal/stmt"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/dbpool"
)

// The SMS bundles' rows in the config store (config/0187, 18 Nov 2026):
// dal.BundleStore on MySQL; the twin of mssql/bundles.go. Times are written
// and read as UTC text (daybackup.go's helpers), so the DSN's parseTime and
// the session's time zone do not matter; every "now" is the caller's.

// BundleStmts is every statement of the bundles on MySQL, by name.
var BundleStmts = stmt.New("mysql")

const bundleCols = `id, plan_id, company_id, COALESCE(account_id,0), name, msg_type, direction,
	COALESCE(CAST(operators AS CHAR),''), COALESCE(CAST(senders AS CHAR),''),
	units_total, units_used, bonus_units, rolled_in_units, rolled_out_units, COALESCE(rolled_from_id,0),
	COALESCE(ended_left,0), ended_left IS NOT NULL,
	DATE_FORMAT(starts_at,'%Y-%m-%d %H:%i:%s'), DATE_FORMAT(expires_at,'%Y-%m-%d %H:%i:%s'),
	COALESCE(DATE_FORMAT(ended_at,'%Y-%m-%d %H:%i:%s'),''), status, rollover, rollover_days, low_alert_pct,
	payment, COALESCE(payment_ref,''), billing_model, CAST(ROUND(price*10000) AS SIGNED), currency,
	COALESCE(cancel_reason,''), COALESCE(created_by,''), COALESCE(DATE_FORMAT(created_at,'%Y-%m-%d %H:%i:%s'),''),
	auto_renew = 1, COALESCE(renew_of_id,0), COALESCE(renewed_by_id,0),
	COALESCE(DATE_FORMAT(renew_failed_at,'%Y-%m-%d %H:%i:%s'),''), COALESCE(renew_error,''),
	COALESCE(CAST(low_alert_pcts AS CHAR),''), COALESCE(CAST(alerted_pcts AS CHAR),'')`

var (
	stBdlUsable = BundleStmts.Add("bundles.usable", `SELECT `+bundleCols+` FROM bundles
		WHERE status IN ('active','used_up') AND expires_at > ? ORDER BY id LIMIT 100000`, false)
	stBdlLastID    = BundleStmts.Add("bundles.last_id", `SELECT MAX(id) FROM bundles`, false)
	stBdlOne       = BundleStmts.Add("bundles.one", `SELECT `+bundleCols+` FROM bundles WHERE id=?`, false)
	stBdlOneLocked = BundleStmts.Add("bundles.one_locked", `SELECT `+bundleCols+` FROM bundles WHERE id=? FOR UPDATE`, true)
	stBdlCompany   = BundleStmts.Add("bundles.of_company", `SELECT `+bundleCols+` FROM bundles
		WHERE company_id=? ORDER BY id DESC LIMIT ?`, false)
	stBdlPlan = BundleStmts.Add("bundles.plan", `SELECT id, name, units, bonus_units, validity_days, msg_type, direction,
		COALESCE(CAST(operators AS CHAR),''), COALESCE(CAST(senders AS CHAR),''), CAST(ROUND(price*10000) AS SIGNED),
		currency, rollover, rollover_days, low_alert_pct, is_disabled, COALESCE(CAST(low_alert_pcts AS CHAR),'')
		FROM bundle_plans WHERE id=?`, false)
	stBdlSeedLeft = BundleStmts.Add("bundles.seed_left", `SELECT units_total, units_used + units_held FROM bundles
		WHERE id=? AND status IN ('active','used_up') AND expires_at > ? FOR UPDATE`, true)
	stBdlTakeRow = BundleStmts.Add("bundles.take_row", `SELECT units_total, units_used FROM bundles
		WHERE id=? AND status IN ('active','used_up') AND starts_at <= ? AND expires_at > ? FOR UPDATE`, true)
	stBdlTake = BundleStmts.Add("bundles.take", `UPDATE bundles SET units_used = units_used + ? WHERE id=?`, true)
	stBdlGive = BundleStmts.Add("bundles.give", `UPDATE bundles SET units_used = GREATEST(units_used - ?, 0)
		WHERE id=? AND status IN ('active','used_up')`, true)
	stBdlAddUsed = BundleStmts.Add("bundles.add_used", `UPDATE bundles SET units_used = units_used + ? WHERE id=?`, true)
	stBdlAddHeld = BundleStmts.Add("bundles.add_held", `UPDATE bundles SET units_held = GREATEST(units_held + ?, 0) WHERE id=?`, true)
	stBdlDue     = BundleStmts.Add("bundles.due", `SELECT `+bundleCols+` FROM bundles
		WHERE status IN ('active','used_up') AND expires_at <= ? ORDER BY expires_at, id LIMIT ?`, false)
	stBdlQueued = BundleStmts.Add("bundles.queued", `SELECT `+bundleCols+` FROM bundles
		WHERE status='queued' ORDER BY id LIMIT ?`, false)
	stBdlPending = BundleStmts.Add("bundles.pending_rolls", `SELECT `+bundleCols+` FROM bundles
		WHERE status='expired' AND rollover='next' AND ended_left > 0 AND rolled_out_units = 0
		  AND units_total > rolled_in_units AND DATE_ADD(expires_at, INTERVAL rollover_days DAY) >= ?
		ORDER BY expires_at, id LIMIT ?`, false)
	stBdlUsedUp = BundleStmts.Add("bundles.used_up", `UPDATE bundles SET status='used_up'
		WHERE status='active' AND units_used >= units_total`, true)
	stBdlActiveAgain = BundleStmts.Add("bundles.active_again", `UPDATE bundles SET status='active'
		WHERE status='used_up' AND units_used < units_total`, true)
	stBdlSetStatus = BundleStmts.Add("bundles.set_status", `UPDATE bundles SET status=? WHERE id=? AND status=?`, true)

	stBdlCompanyLocked = BundleStmts.Add("bundles.company_locked", `SELECT id, CAST(ROUND(balance*10000) AS SIGNED),
		COALESCE(JSON_EXTRACT(billing_config,'$.prepaid'),0) = 1, COALESCE(currency,'')
		FROM companies WHERE id=? FOR UPDATE`, true)
	stBdlAccountCompany = BundleStmts.Add("bundles.account_company", `SELECT COALESCE(company_id,0) FROM sms_service_config WHERE id=?`, false)
	stBdlSamePlan       = BundleStmts.Add("bundles.same_plan", `SELECT `+bundleCols+` FROM bundles
		WHERE company_id=? AND COALESCE(account_id,0)=? AND plan_id=? AND id<>?
		  AND status IN ('active','used_up') AND expires_at > ?
		ORDER BY expires_at, id LIMIT 200 FOR UPDATE`, true)
	stBdlOpenOfPlan = BundleStmts.Add("bundles.open_of_plan", `SELECT `+bundleCols+` FROM bundles
		WHERE company_id=? AND COALESCE(account_id,0)=? AND plan_id=? AND status IN ('active','used_up','queued')
		ORDER BY id LIMIT 200 FOR UPDATE`, true)
	stBdlInsert = BundleStmts.Add("bundles.insert", `INSERT INTO bundles (plan_id, company_id, account_id, name, msg_type, direction,
		operators, senders, units_total, bonus_units, starts_at, expires_at, status, rollover, rollover_days, low_alert_pct,
		payment, payment_ref, billing_model, price, currency, created_by, auto_renew, renew_of_id, low_alert_pcts)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, true)
	stBdlEnd = BundleStmts.Add("bundles.end", `UPDATE bundles SET status=?, ended_left=?, ended_at=?,
		cancel_reason=COALESCE(?, cancel_reason) WHERE id=? AND status IN ('active','used_up','queued')`, true)
	stBdlStart = BundleStmts.Add("bundles.start", `UPDATE bundles SET status='active', starts_at=?, expires_at=?
		WHERE id=? AND status='queued'`, true)
	stBdlRenewedBy = BundleStmts.Add("bundles.renewed_by", `UPDATE bundles SET renewed_by_id=?
		WHERE id=? AND COALESCE(renewed_by_id,0)=?`, true)
	stBdlRenewFailed = BundleStmts.Add("bundles.renew_failed", `UPDATE bundles SET renew_failed_at=?, renew_error=? WHERE id=?`, true)
	stBdlAutoRenew   = BundleStmts.Add("bundles.auto_renew", `UPDATE bundles SET auto_renew=?,
		renew_failed_at = CASE WHEN ?=1 THEN NULL ELSE renew_failed_at END,
		renew_error = CASE WHEN ?=1 THEN NULL ELSE renew_error END WHERE id=?`, true)
	stBdlRolledOut = BundleStmts.Add("bundles.rolled_out", `UPDATE bundles SET rolled_out_units=? WHERE id=? AND rolled_out_units=0`, true)
	stBdlRolledIn  = BundleStmts.Add("bundles.rolled_in", `UPDATE bundles
		SET units_total = units_total + ?, rolled_in_units = rolled_in_units + ?, rolled_from_id = ?,
		    expires_at = GREATEST(expires_at, COALESCE(?, expires_at))
		WHERE id=?`, true)
	stBdlTakeBalance = BundleStmts.Add("bundles.take_balance", `UPDATE companies SET balance = balance - ? WHERE id=?`, true)
	stBdlLedger      = BundleStmts.Add("bundles.ledger_row",
		`INSERT INTO balance_history (account_id, company_id, type, amount, previous_balance, new_balance, reference, reason, created_by_user_id)
		 VALUES (0, ?, 'adjust', ?, ?, ?, ?, ?, ?)`, true)
)

var _ = serves(func(d *dal.Driver) { d.Bundles = openBundles })

// openBundles opens the bundles on the config store's one pool.
func openBundles(cfg config.Config) (dal.BundleStore, error) {
	db, err := dbpool.Get(cfg.ConfigDSN)
	if err != nil {
		return nil, err
	}
	return NewBundles(db), nil
}

// Bundles is dal.BundleStore on the MySQL config store.
type Bundles struct{ db *sql.DB }

var _ dal.BundleStore = (*Bundles)(nil)

// NewBundles is Bundles on a handle.
func NewBundles(db *sql.DB) *Bundles { return &Bundles{db: db} }

type scanner interface{ Scan(dest ...any) error }

func scanBundle(r scanner) (dal.BundleRow, error) {
	var b dal.BundleRow
	var starts, expires, ended, created, failed, pcts, alerted string
	err := r.Scan(&b.ID, &b.PlanID, &b.Company, &b.Account, &b.Name, &b.MsgType, &b.Direction, &b.Operators, &b.Senders,
		&b.UnitsTotal, &b.UnitsUsed, &b.BonusUnits, &b.RolledIn, &b.RolledOut, &b.RolledFrom, &b.EndedLeft, &b.Ended,
		&starts, &expires, &ended, &b.Status, &b.Rollover, &b.RolloverDays, &b.LowAlertPct,
		&b.Payment, &b.PaymentRef, &b.Model, &b.Price, &b.Currency, &b.CancelReason, &b.CreatedBy, &created,
		&b.AutoRenew, &b.RenewOf, &b.RenewedBy, &failed, &b.RenewError, &pcts, &alerted)
	if err != nil {
		return b, err
	}
	b.LowAlertPcts, b.AlertedPcts = dal.ParseAlertPcts(pcts), dal.ParseAlertPcts(alerted)
	b.StartsAt, b.ExpiresAt = parseUTC(sqlTime, starts), parseUTC(sqlTime, expires)
	b.EndedAt, b.CreatedAt = parseUTC(sqlTime, ended), parseUTC(sqlTime, created)
	b.RenewFailedAt = parseUTC(sqlTime, failed)
	return b, nil
}

type queryer interface {
	QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error)
}

func bundleRows(ctx context.Context, q queryer, sqlText string, args ...any) ([]dal.BundleRow, error) {
	rows, err := q.QueryContext(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BundleRow
	for rows.Next() {
		b, err := scanBundle(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Bundles) Usable(ctx context.Context, now time.Time) ([]dal.BundleRow, error) {
	return bundleRows(ctx, s.db, stBdlUsable.SQL, timeArg(now))
}

var _ dal.BundleMark = (*Bundles)(nil)

// LastBundleID is the newest bundle's id (dal.BundleMark; 0 = none).
func (s *Bundles) LastBundleID(ctx context.Context) (int64, error) {
	var id dal.NullInt64
	err := s.db.QueryRowContext(ctx, stBdlLastID.SQL).Scan(&id)
	return id.Int64, err
}

func (s *Bundles) Bundle(ctx context.Context, id int64) (dal.BundleRow, bool, error) {
	b, err := scanBundle(s.db.QueryRowContext(ctx, stBdlOne.SQL, id))
	if errors.Is(err, sql.ErrNoRows) {
		return b, false, nil
	}
	return b, err == nil, err
}

func (s *Bundles) OfCompany(ctx context.Context, company int64, limit int) ([]dal.BundleRow, error) {
	if limit <= 0 {
		limit = 200
	}
	return bundleRows(ctx, s.db, stBdlCompany.SQL, company, limit)
}

func (s *Bundles) Plan(ctx context.Context, id int64) (dal.BundlePlan, bool, error) {
	return planOf(s.db.QueryRowContext(ctx, stBdlPlan.SQL, id))
}

func planOf(row scanner) (dal.BundlePlan, bool, error) {
	var p dal.BundlePlan
	var pcts string
	err := row.Scan(&p.ID, &p.Name, &p.Units, &p.BonusUnits, &p.ValidityDays,
		&p.MsgType, &p.Direction, &p.Operators, &p.Senders, &p.Price, &p.Currency, &p.Rollover, &p.RolloverDays,
		&p.LowAlertPct, &p.Disabled, &pcts)
	if errors.Is(err, sql.ErrNoRows) {
		return p, false, nil
	}
	p.LowAlertPcts = dal.ParseAlertPcts(pcts)
	return p, err == nil, err
}

// AddHeld moves units_held (config/0199).
func (s *Bundles) AddHeld(ctx context.Context, id, n int64) error {
	if n == 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx, stBdlAddHeld.SQL, n, id)
	return err
}

func (s *Bundles) LeftToSeed(ctx context.Context, id int64, now time.Time) (int64, bool, error) {
	var left int64
	var ok bool
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		var total, used int64
		err := tx.QueryRowContext(ctx, stBdlSeedLeft.SQL, id, timeArg(now)).Scan(&total, &used)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		left, ok = max(total-used, 0), true
		return nil
	})
	return left, ok, err
}

func (s *Bundles) TakeUnits(ctx context.Context, id, n int64, now time.Time) (int64, int64, error) {
	var taken, left int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		var total, used int64
		err := tx.QueryRowContext(ctx, stBdlTakeRow.SQL, id, timeArg(now), timeArg(now)).Scan(&total, &used)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		left = max(total-used, 0)
		taken = min(n, left)
		if taken <= 0 {
			taken = 0
			return nil
		}
		if _, err := tx.ExecContext(ctx, stBdlTake.SQL, taken, id); err != nil {
			return err
		}
		left -= taken
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return taken, left, nil
}

func (s *Bundles) GiveUnits(ctx context.Context, id, n int64) (bool, error) {
	r, err := s.db.ExecContext(ctx, stBdlGive.SQL, n, id)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (s *Bundles) AddUsed(ctx context.Context, used map[int64]int64) error {
	if len(used) == 0 {
		return nil
	}
	return s.inTx(ctx, func(tx *sql.Tx) error { return addUsedTx(ctx, tx, used) })
}

// addUsedTx moves units_used of each bundle in id order (the same order on
// every worker: no deadlock between two).
func addUsedTx(ctx context.Context, tx *sql.Tx, used map[int64]int64) error {
	for _, id := range sortedIDs(used) {
		if used[id] == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, stBdlAddUsed.SQL, used[id], id); err != nil {
			return err
		}
	}
	return nil
}

func sortedIDs(m map[int64]int64) []int64 {
	ids := make([]int64, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	for i := 1; i < len(ids); i++ {
		for j := i; j > 0 && ids[j] < ids[j-1]; j-- {
			ids[j], ids[j-1] = ids[j-1], ids[j]
		}
	}
	return ids
}

func (s *Bundles) Due(ctx context.Context, now time.Time, limit int) ([]dal.BundleRow, error) {
	return bundleRows(ctx, s.db, stBdlDue.SQL, timeArg(now), limit)
}

func (s *Bundles) Queued(ctx context.Context, limit int) ([]dal.BundleRow, error) {
	if limit <= 0 {
		limit = 500
	}
	return bundleRows(ctx, s.db, stBdlQueued.SQL, limit)
}

func (s *Bundles) PendingRolls(ctx context.Context, now time.Time, limit int) ([]dal.BundleRow, error) {
	return bundleRows(ctx, s.db, stBdlPending.SQL, timeArg(now), limit)
}

func (s *Bundles) UsedUpFlips(ctx context.Context) (int64, error) {
	var n int64
	for _, st := range []*stmt.Stmt{stBdlUsedUp, stBdlActiveAgain} {
		r, err := s.db.ExecContext(ctx, st.SQL)
		if err != nil {
			return n, err
		}
		k, _ := r.RowsAffected()
		n += k
	}
	return n, nil
}

func (s *Bundles) SetStatus(ctx context.Context, id int64, from, to string) (bool, error) {
	r, err := s.db.ExecContext(ctx, stBdlSetStatus.SQL, to, id, from)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (s *Bundles) inTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Bundles) InTx(ctx context.Context, fn func(dal.BundleTx) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error { return fn(&bundleTx{tx: tx}) })
}

// bundleTx is dal.BundleTx on one MySQL transaction.
type bundleTx struct{ tx *sql.Tx }

func (t *bundleTx) Company(ctx context.Context, id int64) (dal.BundleCompany, bool, error) {
	var c dal.BundleCompany
	err := t.tx.QueryRowContext(ctx, stBdlCompanyLocked.SQL, id).Scan(&c.ID, &c.Balance, &c.Prepaid, &c.Currency)
	if errors.Is(err, sql.ErrNoRows) {
		return c, false, nil
	}
	return c, err == nil, err
}

func (t *bundleTx) Plan(ctx context.Context, id int64) (dal.BundlePlan, bool, error) {
	return planOf(t.tx.QueryRowContext(ctx, stBdlPlan.SQL, id))
}

func (t *bundleTx) AccountCompany(ctx context.Context, account int64) (int64, bool, error) {
	var co int64
	err := t.tx.QueryRowContext(ctx, stBdlAccountCompany.SQL, account).Scan(&co)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return co, err == nil, err
}

func (t *bundleTx) Bundle(ctx context.Context, id int64) (dal.BundleRow, bool, error) {
	b, err := scanBundle(t.tx.QueryRowContext(ctx, stBdlOneLocked.SQL, id))
	if errors.Is(err, sql.ErrNoRows) {
		return b, false, nil
	}
	return b, err == nil, err
}

func (t *bundleTx) SamePlan(ctx context.Context, company, account, plan, not int64, now time.Time, match func(dal.BundleRow) bool) (dal.BundleRow, bool, error) {
	rows, err := bundleRows(ctx, t.tx, stBdlSamePlan.SQL, company, account, plan, not, timeArg(now))
	if err != nil {
		return dal.BundleRow{}, false, err
	}
	for _, b := range rows {
		if match == nil || match(b) {
			return b, true, nil
		}
	}
	return dal.BundleRow{}, false, nil
}

func (t *bundleTx) OpenOfPlan(ctx context.Context, company, account, plan int64) ([]dal.BundleRow, error) {
	return bundleRows(ctx, t.tx, stBdlOpenOfPlan.SQL, company, account, plan)
}

func (t *bundleTx) Insert(ctx context.Context, b dal.BundleRow) (int64, error) {
	var account any
	if b.Account != 0 {
		account = b.Account
	}
	status := dal.BundleActive
	if b.Status == dal.BundleQueued {
		status = dal.BundleQueued
	}
	var renewOf any
	if b.RenewOf != 0 {
		renewOf = b.RenewOf
	}
	pcts := dal.AlertPctsOf(b.LowAlertPcts, b.LowAlertPct)
	r, err := t.tx.ExecContext(ctx, stBdlInsert.SQL, b.PlanID, b.Company, account, b.Name, b.MsgType, b.Direction,
		jsonArg(b.Operators), jsonArg(b.Senders), b.UnitsTotal, b.BonusUnits, timeArg(b.StartsAt), timeArg(b.ExpiresAt),
		status, b.Rollover, b.RolloverDays, dal.FirstAlertPct(pcts), b.Payment, textArg(b.PaymentRef), b.Model, unitsStr(b.Price),
		b.Currency, textArg(b.CreatedBy), boolInt(b.AutoRenew), renewOf, dal.AlertPctsJSON(pcts))
	if err != nil {
		return 0, err
	}
	return r.LastInsertId()
}

func jsonArg(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func (t *bundleTx) End(ctx context.Context, id int64, status string, left int64, reason string, at time.Time) (bool, error) {
	r, err := t.tx.ExecContext(ctx, stBdlEnd.SQL, status, left, timeArg(at), textArg(reason), id)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (t *bundleTx) Start(ctx context.Context, id int64, starts, expires time.Time) (bool, error) {
	r, err := t.tx.ExecContext(ctx, stBdlStart.SQL, timeArg(starts), timeArg(expires), id)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (t *bundleTx) SetRenewedBy(ctx context.Context, id, was, to int64) (bool, error) {
	var v any
	if to != 0 {
		v = to
	}
	r, err := t.tx.ExecContext(ctx, stBdlRenewedBy.SQL, v, id, was)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (t *bundleTx) RenewFailed(ctx context.Context, id int64, at time.Time, why string) error {
	_, err := t.tx.ExecContext(ctx, stBdlRenewFailed.SQL, timeArg(at), textArg(cutTo(why, 255)), id)
	return err
}

func (t *bundleTx) SetAutoRenew(ctx context.Context, id int64, on bool) (bool, error) {
	v := boolInt(on)
	r, err := t.tx.ExecContext(ctx, stBdlAutoRenew.SQL, v, v, v, id)
	if err != nil {
		return false, err
	}
	// MySQL counts a row changed only: a row already so is 0. Asked again
	// by its lock, it is there.
	if k, _ := r.RowsAffected(); k > 0 {
		return true, nil
	}
	_, found, err := t.Bundle(ctx, id)
	return found, err
}

func (t *bundleTx) RollInto(ctx context.Context, src, dst, units int64, expires time.Time) (bool, error) {
	r, err := t.tx.ExecContext(ctx, stBdlRolledOut.SQL, units, src)
	if err != nil {
		return false, err
	}
	if k, _ := r.RowsAffected(); k == 0 {
		return false, nil
	}
	if _, err := t.tx.ExecContext(ctx, stBdlRolledIn.SQL, units, units, src, timeArg(expires), dst); err != nil {
		return false, err
	}
	return true, nil
}

func (t *bundleTx) TakeBalance(ctx context.Context, company, units, before int64, reference, reason, by string) error {
	if _, err := t.tx.ExecContext(ctx, stBdlTakeBalance.SQL, unitsStr(units), company); err != nil {
		return err
	}
	_, err := t.tx.ExecContext(ctx, stBdlLedger.SQL, company, unitsStr(-units), unitsStr(before), unitsStr(before-units),
		reference, cutTo(reason, 190), textArg(cutTo(by, 64)))
	return err
}

// cutTo keeps s inside a VARCHAR(n).
func cutTo(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}

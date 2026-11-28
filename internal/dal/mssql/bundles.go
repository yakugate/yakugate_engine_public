package mssql

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// The SMS bundles' rows in the config store (config/0187, 18 Nov 2026):
// dal.BundleStore on SQL Server, the twin of mysql/bundles.go (the same
// statement names). updated_at is set here (no ON UPDATE); every "now" is the
// caller's, in UTC.

// BundleStmts is every statement of the bundles on SQL Server, by name.
var BundleStmts = newRegistry()

const mssqlBundleCols = `id, plan_id, company_id, COALESCE(account_id, 0), name, msg_type, direction,
	COALESCE(operators, N''), COALESCE(senders, N''),
	units_total, units_used, bonus_units, rolled_in_units, rolled_out_units, COALESCE(rolled_from_id, 0),
	COALESCE(ended_left, 0), CAST(CASE WHEN ended_left IS NULL THEN 0 ELSE 1 END AS BIT),
	starts_at, expires_at, ended_at, status, rollover, rollover_days, low_alert_pct,
	payment, COALESCE(payment_ref, N''), billing_model, CAST(ROUND(price * 10000, 0) AS BIGINT), RTRIM(currency),
	COALESCE(cancel_reason, N''), COALESCE(created_by, N''), created_at,
	CAST(CASE WHEN auto_renew = 1 THEN 1 ELSE 0 END AS BIT), COALESCE(renew_of_id, 0), COALESCE(renewed_by_id, 0),
	renew_failed_at, COALESCE(renew_error, N''),
	COALESCE(low_alert_pcts, N''), COALESCE(alerted_pcts, N'')`

var (
	stMBdlUsable = BundleStmts.Add("bundles.usable", `SELECT TOP (100000) `+mssqlBundleCols+` FROM bundles
		WHERE status IN (N'active', N'used_up') AND expires_at > @p1 ORDER BY id`, false)
	stMBdlLastID    = BundleStmts.Add("bundles.last_id", `SELECT MAX(id) FROM bundles`, false)
	stMBdlOne       = BundleStmts.Add("bundles.one", `SELECT `+mssqlBundleCols+` FROM bundles WHERE id = @p1`, false)
	stMBdlOneLocked = BundleStmts.Add("bundles.one_locked", `SELECT `+mssqlBundleCols+` FROM bundles WITH (UPDLOCK, ROWLOCK) WHERE id = @p1`, true)
	stMBdlCompany   = BundleStmts.Add("bundles.of_company", `SELECT TOP (@p2) `+mssqlBundleCols+` FROM bundles
		WHERE company_id = @p1 ORDER BY id DESC`, false)
	stMBdlPlan = BundleStmts.Add("bundles.plan", `SELECT id, name, units, bonus_units, validity_days, msg_type, direction,
		COALESCE(operators, N''), COALESCE(senders, N''), CAST(ROUND(price * 10000, 0) AS BIGINT),
		RTRIM(currency), rollover, rollover_days, low_alert_pct, CAST(is_disabled AS BIT), COALESCE(low_alert_pcts, N'')
		FROM bundle_plans WHERE id = @p1`, false)
	stMBdlSeedLeft = BundleStmts.Add("bundles.seed_left", `SELECT units_total, units_used + units_held FROM bundles WITH (UPDLOCK, ROWLOCK)
		WHERE id = @p1 AND status IN (N'active', N'used_up') AND expires_at > @p2`, true)
	stMBdlTakeRow = BundleStmts.Add("bundles.take_row", `SELECT units_total, units_used FROM bundles WITH (UPDLOCK, ROWLOCK)
		WHERE id = @p1 AND status IN (N'active', N'used_up') AND starts_at <= @p2 AND expires_at > @p3`, true)
	stMBdlTake = BundleStmts.Add("bundles.take", `UPDATE bundles SET units_used = units_used + @p1, updated_at = SYSUTCDATETIME()
		WHERE id = @p2`, true)
	stMBdlGive = BundleStmts.Add("bundles.give", `UPDATE bundles SET units_used = GREATEST(units_used - @p1, 0), updated_at = SYSUTCDATETIME()
		WHERE id = @p2 AND status IN (N'active', N'used_up')`, true)
	stMBdlAddUsed = BundleStmts.Add("bundles.add_used", `UPDATE bundles SET units_used = units_used + @p1, updated_at = SYSUTCDATETIME()
		WHERE id = @p2`, true)
	stMBdlAddHeld = BundleStmts.Add("bundles.add_held", `UPDATE bundles SET units_held = GREATEST(units_held + @p1, 0)
		WHERE id = @p2`, true)
	stMBdlDue = BundleStmts.Add("bundles.due", `SELECT TOP (@p2) `+mssqlBundleCols+` FROM bundles
		WHERE status IN (N'active', N'used_up') AND expires_at <= @p1 ORDER BY expires_at, id`, false)
	stMBdlQueued = BundleStmts.Add("bundles.queued", `SELECT TOP (@p1) `+mssqlBundleCols+` FROM bundles
		WHERE status = N'queued' ORDER BY id`, false)
	stMBdlPending = BundleStmts.Add("bundles.pending_rolls", `SELECT TOP (@p2) `+mssqlBundleCols+` FROM bundles
		WHERE status = N'expired' AND rollover = N'next' AND ended_left > 0 AND rolled_out_units = 0
		  AND units_total > rolled_in_units AND DATEADD(day, rollover_days, expires_at) >= @p1
		ORDER BY expires_at, id`, false)
	stMBdlUsedUp = BundleStmts.Add("bundles.used_up", `UPDATE bundles SET status = N'used_up', updated_at = SYSUTCDATETIME()
		WHERE status = N'active' AND units_used >= units_total`, true)
	stMBdlActiveAgain = BundleStmts.Add("bundles.active_again", `UPDATE bundles SET status = N'active', updated_at = SYSUTCDATETIME()
		WHERE status = N'used_up' AND units_used < units_total`, true)
	stMBdlSetStatus = BundleStmts.Add("bundles.set_status", `UPDATE bundles SET status = @p1, updated_at = SYSUTCDATETIME()
		WHERE id = @p2 AND status = @p3`, true)

	stMBdlCompanyLocked = BundleStmts.Add("bundles.company_locked", `SELECT id, CAST(ROUND(balance * 10000, 0) AS BIGINT),
		CAST(CASE WHEN `+billPrepaid("billing_config")+` THEN 1 ELSE 0 END AS BIT), COALESCE(RTRIM(currency), N'')
		FROM companies WITH (UPDLOCK, ROWLOCK) WHERE id = @p1`, true)
	stMBdlAccountCompany = BundleStmts.Add("bundles.account_company", `SELECT COALESCE(company_id, 0) FROM sms_service_config WHERE id = @p1`, false)
	stMBdlSamePlan       = BundleStmts.Add("bundles.same_plan", `SELECT TOP (200) `+mssqlBundleCols+` FROM bundles WITH (UPDLOCK, ROWLOCK)
		WHERE company_id = @p1 AND COALESCE(account_id, 0) = @p2 AND plan_id = @p3 AND id <> @p4
		  AND status IN (N'active', N'used_up') AND expires_at > @p5
		ORDER BY expires_at, id`, true)
	stMBdlOpenOfPlan = BundleStmts.Add("bundles.open_of_plan", `SELECT TOP (200) `+mssqlBundleCols+` FROM bundles WITH (UPDLOCK, ROWLOCK)
		WHERE company_id = @p1 AND COALESCE(account_id, 0) = @p2 AND plan_id = @p3
		  AND status IN (N'active', N'used_up', N'queued')
		ORDER BY id`, true)
	stMBdlInsert = BundleStmts.Add("bundles.insert", `INSERT INTO bundles (plan_id, company_id, account_id, name, msg_type, direction,
		operators, senders, units_total, bonus_units, starts_at, expires_at, status, rollover, rollover_days, low_alert_pct,
		payment, payment_ref, billing_model, price, currency, created_by, auto_renew, renew_of_id, low_alert_pcts)
		OUTPUT inserted.id
		VALUES (@p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8, @p9, @p10, @p11, @p12, @p13, @p14, @p15, @p16,
		        @p17, @p18, @p19, `+billDec("@p20")+`, @p21, @p22, @p23, @p24, @p25)`, true)
	stMBdlEnd = BundleStmts.Add("bundles.end", `UPDATE bundles SET status = @p1, ended_left = @p2, ended_at = @p3,
		cancel_reason = COALESCE(@p4, cancel_reason), updated_at = SYSUTCDATETIME()
		WHERE id = @p5 AND status IN (N'active', N'used_up', N'queued')`, true)
	stMBdlStart = BundleStmts.Add("bundles.start", `UPDATE bundles SET status = N'active', starts_at = @p1, expires_at = @p2,
		updated_at = SYSUTCDATETIME() WHERE id = @p3 AND status = N'queued'`, true)
	stMBdlRenewedBy = BundleStmts.Add("bundles.renewed_by", `UPDATE bundles SET renewed_by_id = @p1, updated_at = SYSUTCDATETIME()
		WHERE id = @p2 AND COALESCE(renewed_by_id, 0) = @p3`, true)
	stMBdlRenewFailed = BundleStmts.Add("bundles.renew_failed", `UPDATE bundles SET renew_failed_at = @p1, renew_error = @p2,
		updated_at = SYSUTCDATETIME() WHERE id = @p3`, true)
	stMBdlAutoRenew = BundleStmts.Add("bundles.auto_renew", `UPDATE bundles SET auto_renew = @p1,
		renew_failed_at = CASE WHEN @p1 = 1 THEN NULL ELSE renew_failed_at END,
		renew_error = CASE WHEN @p1 = 1 THEN NULL ELSE renew_error END, updated_at = SYSUTCDATETIME() WHERE id = @p2`, true)
	stMBdlRolledOut = BundleStmts.Add("bundles.rolled_out", `UPDATE bundles SET rolled_out_units = @p1, updated_at = SYSUTCDATETIME()
		WHERE id = @p2 AND rolled_out_units = 0`, true)
	stMBdlRolledIn = BundleStmts.Add("bundles.rolled_in", `UPDATE bundles
		SET units_total = units_total + @p1, rolled_in_units = rolled_in_units + @p2, rolled_from_id = @p3,
		    expires_at = GREATEST(expires_at, COALESCE(@p4, expires_at)), updated_at = SYSUTCDATETIME()
		WHERE id = @p5`, true)
	stMBdlTakeBalance = BundleStmts.Add("bundles.take_balance", `UPDATE companies SET balance = balance - `+billDec("@p1")+`,
		updated_at = SYSUTCDATETIME() WHERE id = @p2`, true)
	stMBdlLedger = BundleStmts.Add("bundles.ledger_row",
		`INSERT INTO balance_history (account_id, company_id, type, amount, previous_balance, new_balance, reference, reason, created_by_user_id)
		 VALUES (0, @p1, 'adjust', `+billDec("@p2")+`, `+billDec("@p3")+`, `+billDec("@p4")+`, @p5, @p6, @p7)`, true)
)

var _ = serves(func(d *dal.Driver) {
	d.Bundles = func(cfg config.Config) (dal.BundleStore, error) {
		db, err := Get(cfg.ConfigDSN)
		if err != nil {
			return nil, err
		}
		return NewBundles(db), nil
	}
})

// Bundles is dal.BundleStore on the SQL Server config store.
type Bundles struct{ db *sql.DB }

var _ dal.BundleStore = (*Bundles)(nil)

// NewBundles is Bundles on a handle.
func NewBundles(db *sql.DB) *Bundles { return &Bundles{db: db} }

type bundleScanner interface{ Scan(dest ...any) error }

func scanMBundle(r bundleScanner) (dal.BundleRow, error) {
	var b dal.BundleRow
	var starts, expires, ended, created, failed sql.NullTime
	var pcts, alerted string
	err := r.Scan(&b.ID, &b.PlanID, &b.Company, &b.Account, &b.Name, &b.MsgType, &b.Direction, &b.Operators, &b.Senders,
		&b.UnitsTotal, &b.UnitsUsed, &b.BonusUnits, &b.RolledIn, &b.RolledOut, &b.RolledFrom, &b.EndedLeft, &b.Ended,
		&starts, &expires, &ended, &b.Status, &b.Rollover, &b.RolloverDays, &b.LowAlertPct,
		&b.Payment, &b.PaymentRef, &b.Model, &b.Price, &b.Currency, &b.CancelReason, &b.CreatedBy, &created,
		&b.AutoRenew, &b.RenewOf, &b.RenewedBy, &failed, &b.RenewError, &pcts, &alerted)
	if err != nil {
		return b, err
	}
	b.LowAlertPcts, b.AlertedPcts = dal.ParseAlertPcts(pcts), dal.ParseAlertPcts(alerted)
	b.StartsAt, b.ExpiresAt, b.EndedAt, b.CreatedAt = utcOf(starts), utcOf(expires), utcOf(ended), utcOf(created)
	b.RenewFailedAt = utcOf(failed)
	return b, nil
}

type bundleQueryer interface {
	QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error)
}

func mBundleRows(ctx context.Context, q bundleQueryer, text string, args ...any) ([]dal.BundleRow, error) {
	rows, err := q.QueryContext(ctx, text, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BundleRow
	for rows.Next() {
		b, err := scanMBundle(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Bundles) Usable(ctx context.Context, now time.Time) ([]dal.BundleRow, error) {
	return mBundleRows(ctx, s.db, stMBdlUsable.SQL, Time(now))
}

var _ dal.BundleMark = (*Bundles)(nil)

// LastBundleID is the newest bundle's id (dal.BundleMark; 0 = none).
func (s *Bundles) LastBundleID(ctx context.Context) (int64, error) {
	var id dal.NullInt64
	err := s.db.QueryRowContext(ctx, stMBdlLastID.SQL).Scan(&id)
	return id.Int64, err
}

func (s *Bundles) Bundle(ctx context.Context, id int64) (dal.BundleRow, bool, error) {
	b, err := scanMBundle(s.db.QueryRowContext(ctx, stMBdlOne.SQL, id))
	if errors.Is(err, sql.ErrNoRows) {
		return b, false, nil
	}
	return b, err == nil, err
}

func (s *Bundles) OfCompany(ctx context.Context, company int64, limit int) ([]dal.BundleRow, error) {
	if limit <= 0 {
		limit = 200
	}
	return mBundleRows(ctx, s.db, stMBdlCompany.SQL, company, limit)
}

func (s *Bundles) Plan(ctx context.Context, id int64) (dal.BundlePlan, bool, error) {
	return mPlanOf(s.db.QueryRowContext(ctx, stMBdlPlan.SQL, id))
}

func mPlanOf(row bundleScanner) (dal.BundlePlan, bool, error) {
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
	_, err := s.db.ExecContext(ctx, stMBdlAddHeld.SQL, n, id)
	return err
}

func (s *Bundles) LeftToSeed(ctx context.Context, id int64, now time.Time) (int64, bool, error) {
	var left int64
	var ok bool
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		var total, used int64
		err := tx.QueryRowContext(ctx, stMBdlSeedLeft.SQL, id, Time(now)).Scan(&total, &used)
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
		err := tx.QueryRowContext(ctx, stMBdlTakeRow.SQL, id, Time(now), Time(now)).Scan(&total, &used)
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
		if _, err := tx.ExecContext(ctx, stMBdlTake.SQL, taken, id); err != nil {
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
	r, err := s.db.ExecContext(ctx, stMBdlGive.SQL, n, id)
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
	return s.inTx(ctx, func(tx *sql.Tx) error { return mAddUsedTx(ctx, tx, used) })
}

// mAddUsedTx moves units_used of each bundle in id order (no deadlock
// between two workers).
func mAddUsedTx(ctx context.Context, tx *sql.Tx, used map[int64]int64) error {
	ids := make([]int64, 0, len(used))
	for id := range used {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if used[id] == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, stMBdlAddUsed.SQL, used[id], id); err != nil {
			return err
		}
	}
	return nil
}

func (s *Bundles) Due(ctx context.Context, now time.Time, limit int) ([]dal.BundleRow, error) {
	return mBundleRows(ctx, s.db, stMBdlDue.SQL, Time(now), limit)
}

func (s *Bundles) Queued(ctx context.Context, limit int) ([]dal.BundleRow, error) {
	if limit <= 0 {
		limit = 500
	}
	return mBundleRows(ctx, s.db, stMBdlQueued.SQL, limit)
}

func (s *Bundles) PendingRolls(ctx context.Context, now time.Time, limit int) ([]dal.BundleRow, error) {
	return mBundleRows(ctx, s.db, stMBdlPending.SQL, Time(now), limit)
}

func (s *Bundles) UsedUpFlips(ctx context.Context) (int64, error) {
	var n int64
	for _, q := range []string{stMBdlUsedUp.SQL, stMBdlActiveAgain.SQL} {
		r, err := s.db.ExecContext(ctx, q)
		if err != nil {
			return n, err
		}
		k, _ := r.RowsAffected()
		n += k
	}
	return n, nil
}

func (s *Bundles) SetStatus(ctx context.Context, id int64, from, to string) (bool, error) {
	r, err := s.db.ExecContext(ctx, stMBdlSetStatus.SQL, to, id, from)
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
	return s.inTx(ctx, func(tx *sql.Tx) error { return fn(&mBundleTx{tx: tx}) })
}

// mBundleTx is dal.BundleTx on one SQL Server transaction.
type mBundleTx struct{ tx *sql.Tx }

func (t *mBundleTx) Company(ctx context.Context, id int64) (dal.BundleCompany, bool, error) {
	var c dal.BundleCompany
	err := t.tx.QueryRowContext(ctx, stMBdlCompanyLocked.SQL, id).Scan(&c.ID, &c.Balance, &c.Prepaid, &c.Currency)
	if errors.Is(err, sql.ErrNoRows) {
		return c, false, nil
	}
	return c, err == nil, err
}

func (t *mBundleTx) Plan(ctx context.Context, id int64) (dal.BundlePlan, bool, error) {
	return mPlanOf(t.tx.QueryRowContext(ctx, stMBdlPlan.SQL, id))
}

func (t *mBundleTx) AccountCompany(ctx context.Context, account int64) (int64, bool, error) {
	var co int64
	err := t.tx.QueryRowContext(ctx, stMBdlAccountCompany.SQL, account).Scan(&co)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return co, err == nil, err
}

func (t *mBundleTx) Bundle(ctx context.Context, id int64) (dal.BundleRow, bool, error) {
	b, err := scanMBundle(t.tx.QueryRowContext(ctx, stMBdlOneLocked.SQL, id))
	if errors.Is(err, sql.ErrNoRows) {
		return b, false, nil
	}
	return b, err == nil, err
}

func (t *mBundleTx) SamePlan(ctx context.Context, company, account, plan, not int64, now time.Time, match func(dal.BundleRow) bool) (dal.BundleRow, bool, error) {
	rows, err := mBundleRows(ctx, t.tx, stMBdlSamePlan.SQL, company, account, plan, not, Time(now))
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

func (t *mBundleTx) OpenOfPlan(ctx context.Context, company, account, plan int64) ([]dal.BundleRow, error) {
	return mBundleRows(ctx, t.tx, stMBdlOpenOfPlan.SQL, company, account, plan)
}

func (t *mBundleTx) Insert(ctx context.Context, b dal.BundleRow) (int64, error) {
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
	autoRenew := 0
	if b.AutoRenew {
		autoRenew = 1
	}
	var id int64
	pcts := dal.AlertPctsOf(b.LowAlertPcts, b.LowAlertPct)
	err := t.tx.QueryRowContext(ctx, stMBdlInsert.SQL, b.PlanID, b.Company, account, b.Name, b.MsgType, b.Direction,
		cfgStr(b.Operators), cfgStr(b.Senders), b.UnitsTotal, b.BonusUnits, Time(b.StartsAt), Time(b.ExpiresAt),
		status, b.Rollover, b.RolloverDays, dal.FirstAlertPct(pcts), b.Payment, cfgStr(b.PaymentRef), b.Model, unitsStr(b.Price),
		b.Currency, cfgStr(b.CreatedBy), autoRenew, renewOf, dal.AlertPctsJSON(pcts)).Scan(&id)
	return id, err
}

func (t *mBundleTx) End(ctx context.Context, id int64, status string, left int64, reason string, at time.Time) (bool, error) {
	r, err := t.tx.ExecContext(ctx, stMBdlEnd.SQL, status, left, Time(at), cfgStr(reason), id)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (t *mBundleTx) Start(ctx context.Context, id int64, starts, expires time.Time) (bool, error) {
	r, err := t.tx.ExecContext(ctx, stMBdlStart.SQL, Time(starts), Time(expires), id)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (t *mBundleTx) SetRenewedBy(ctx context.Context, id, was, to int64) (bool, error) {
	var v any
	if to != 0 {
		v = to
	}
	r, err := t.tx.ExecContext(ctx, stMBdlRenewedBy.SQL, v, id, was)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (t *mBundleTx) RenewFailed(ctx context.Context, id int64, at time.Time, why string) error {
	if r := []rune(why); len(r) > 255 {
		why = string(r[:255])
	}
	_, err := t.tx.ExecContext(ctx, stMBdlRenewFailed.SQL, Time(at), cfgStr(why), id)
	return err
}

func (t *mBundleTx) SetAutoRenew(ctx context.Context, id int64, on bool) (bool, error) {
	v := 0
	if on {
		v = 1
	}
	r, err := t.tx.ExecContext(ctx, stMBdlAutoRenew.SQL, v, id)
	if err != nil {
		return false, err
	}
	k, _ := r.RowsAffected()
	return k > 0, nil
}

func (t *mBundleTx) RollInto(ctx context.Context, src, dst, units int64, expires time.Time) (bool, error) {
	r, err := t.tx.ExecContext(ctx, stMBdlRolledOut.SQL, units, src)
	if err != nil {
		return false, err
	}
	if k, _ := r.RowsAffected(); k == 0 {
		return false, nil
	}
	if _, err := t.tx.ExecContext(ctx, stMBdlRolledIn.SQL, units, units, src, nullTime(expires), dst); err != nil {
		return false, err
	}
	return true, nil
}

func (t *mBundleTx) TakeBalance(ctx context.Context, company, units, before int64, reference, reason, by string) error {
	if _, err := t.tx.ExecContext(ctx, stMBdlTakeBalance.SQL, unitsStr(units), company); err != nil {
		return err
	}
	if r := []rune(reason); len(r) > 190 {
		reason = string(r[:190])
	}
	if r := []rune(by); len(r) > 64 {
		by = string(r[:64])
	}
	_, err := t.tx.ExecContext(ctx, stMBdlLedger.SQL, company, unitsStr(-units), unitsStr(before), unitsStr(before-units),
		reference, reason, cfgStr(by))
	return err
}

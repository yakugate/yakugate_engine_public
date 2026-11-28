package mssql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// The bulk campaigns' rows in the config store (config/0197, 19 Nov 2026):
// dal.BulkCampaigns on SQL Server, the twin of mysql/bulk.go (the same
// statement names). updated_at is set here (no ON UPDATE); every time is
// UTC.

// BulkStmts is every statement of the bulk campaigns on SQL Server (the
// config store's and the campaign store's).
var BulkStmts = newRegistry()

var _ = serves(func(d *dal.Driver) {
	d.BulkCampaigns = openBulkCampaigns
	d.CampaignStore = openCampaignStore
})

func openBulkCampaigns(cfg config.Config) (dal.BulkCampaigns, error) {
	if !config.IsSQLServerDSN(cfg.ConfigDSN) {
		return nil, fmt.Errorf("no SQL Server config store (YAKU_CONFIG_DSN) to keep bulk campaigns in")
	}
	db, err := Get(cfg.ConfigDSN)
	if err != nil {
		return nil, err
	}
	return NewBulkCampaigns(db), nil
}

// BulkCampaigns is dal.BulkCampaigns on the config store's pool.
type BulkCampaigns struct{ db *sql.DB }

var _ dal.BulkCampaigns = (*BulkCampaigns)(nil)

// NewBulkCampaigns keeps the campaign rows on db (the config store).
func NewBulkCampaigns(db *sql.DB) *BulkCampaigns { return &BulkCampaigns{db: db} }

const mssqlBulkCols = `id, company_id, account_id, name, state, waiting_reason, sender, COALESCE(body, N''),
	COALESCE(template_id, 0), COALESCE(layout, N''), COALESCE(group_ids, N''), pay_source, schedule_at, per_hour, spread_minutes,
	total_rows, kept_rows, dup_rows, bad_rows, est_parts, est_cost_micro, est_units, hlr_lookups, hlr_charged_micro,
	held_micro, held_units, held_credit_micro, COALESCE(bundle_id, 0), spent_micro, spent_units, refunded_micro,
	refunded_units, sent_rows, dropped_rows, prep_done, prep_eta_sec, run_seq, approval_level, approval_status,
	approved_at, approval_expires_at, COALESCE(created_by_user_id, 0), created_at, updated_at, started_at,
	finished_at, owner_deployment, error`

var (
	stMBulkOne      = BulkStmts.Add("bulk.one", `SELECT `+mssqlBulkCols+` FROM bulk_campaigns WHERE id = @p1`, false)
	stMBulkInStates = BulkStmts.Add("bulk.in_states", `SELECT TOP (@p3) `+mssqlBulkCols+` FROM bulk_campaigns
		WHERE state IN (@p1) AND id > @p2 ORDER BY id`, false)
	stMBulkPrep = BulkStmts.Add("bulk.set_prep", `UPDATE bulk_campaigns SET prep_done = @p1, prep_eta_sec = @p2,
		updated_at = SYSUTCDATETIME() WHERE id = @p3`, false)
	stMBulkTotals = BulkStmts.Add("bulk.set_totals", `UPDATE bulk_campaigns SET total_rows = @p1, kept_rows = @p2,
		dup_rows = @p3, bad_rows = @p4, est_parts = @p5, est_cost_micro = @p6, est_units = @p7,
		updated_at = SYSUTCDATETIME() WHERE id = @p8`, false)
	stMBulkRun = BulkStmts.Add("bulk.set_run", `UPDATE bulk_campaigns SET run_seq = @p1, waiting_reason = @p2,
		updated_at = SYSUTCDATETIME() WHERE id = @p3`, false)
	stMBulkWait = BulkStmts.Add("bulk.set_waiting", `UPDATE bulk_campaigns SET waiting_reason = @p1,
		updated_at = SYSUTCDATETIME() WHERE id = @p2 AND waiting_reason <> @p1`, false)
	stMBulkOwner = BulkStmts.Add("bulk.set_owner", `UPDATE bulk_campaigns SET owner_deployment = @p1,
		updated_at = SYSUTCDATETIME() WHERE id = @p2 AND owner_deployment <> @p1`, false)
	stMBulkMoney = BulkStmts.Add("bulk.add_money", `UPDATE bulk_campaigns SET held_micro = held_micro + @p1,
		held_units = held_units + @p2, held_credit_micro = held_credit_micro + @p3, spent_micro = spent_micro + @p4,
		spent_units = spent_units + @p5, refunded_micro = refunded_micro + @p6, refunded_units = refunded_units + @p7,
		hlr_lookups = hlr_lookups + @p8, hlr_charged_micro = hlr_charged_micro + @p9, sent_rows = sent_rows + @p10,
		dropped_rows = dropped_rows + @p11, updated_at = SYSUTCDATETIME() WHERE id = @p12`, false)
	stMBulkHold = BulkStmts.Add("bulk.set_hold", `UPDATE bulk_campaigns SET held_micro = held_micro + @p1,
		held_units = held_units + @p2, held_credit_micro = held_credit_micro + @p3, bundle_id = COALESCE(@p4, bundle_id),
		updated_at = SYSUTCDATETIME()
		WHERE id = @p5 AND held_micro + held_credit_micro - spent_micro - refunded_micro <= 0
		  AND held_units - spent_units - refunded_units <= 0`, false)
	stMBulkEvent = BulkStmts.Add("bulk.event", `INSERT INTO bulk_events (campaign_id, kind, amount_micro, units,
		detail, by_user_id, created_at) VALUES (@p1, @p2, @p3, @p4, @p5, @p6, @p7)`, false)
	stMBulkEvents = BulkStmts.Add("bulk.events", `SELECT TOP (@p2) id, campaign_id, kind, amount_micro, units,
		COALESCE(detail, N''), COALESCE(by_user_id, 0), created_at FROM bulk_events
		WHERE campaign_id = @p1 ORDER BY id`, false)
	stMBulkSwitches = BulkStmts.Add("bulk.switches", `SELECT TOP (100000) scope, ref_id,
		CAST(CASE WHEN is_on = 1 THEN 1 ELSE 0 END AS BIT), reason FROM bulk_switches ORDER BY id`, false)
	stMBulkNetPauses = BulkStmts.Add("bulk.net_pauses", `SELECT TOP (10000) campaign_id, mcc, mnc FROM bulk_net_pauses
		WHERE campaign_id = @p1`, false)
	stMBulkRunning = BulkStmts.Add("bulk.running", `SELECT COUNT(*) FROM bulk_campaigns
		WHERE account_id = @p1 AND state = N'running'`, false)
	stMBulkTests = BulkStmts.Add("bulk.queued_tests", `SELECT TOP (@p1) id, campaign_id, msisdn, state,
		COALESCE(message_id, ''), error, COALESCE(by_user_id, 0) FROM bulk_tests
		WHERE state = N'queued' ORDER BY id`, false)
	stMBulkTestDone = BulkStmts.Add("bulk.finish_test", `UPDATE bulk_tests SET state = @p1, message_id = COALESCE(@p2, message_id),
		error = @p3, done_at = SYSUTCDATETIME() WHERE id = @p4 AND state IN (N'queued', N'sending')`, false)
	stMBulkClaimTest = BulkStmts.Add("bulk.claim_test", `UPDATE bulk_tests SET state = N'sending', message_id = @p1,
		done_at = SYSUTCDATETIME() WHERE id = @p2 AND state = N'queued'`, false)
	stMBulkSendingTests = BulkStmts.Add("bulk.sending_tests", `SELECT TOP (@p2) id, campaign_id, msisdn, state,
		COALESCE(message_id, ''), error, COALESCE(by_user_id, 0), done_at FROM bulk_tests
		WHERE state = N'sending' AND done_at < @p1 ORDER BY id`, false)
	stMBulkRefund = BulkStmts.Add("bulk.refund", `UPDATE bulk_campaigns SET refunded_micro = refunded_micro + @p1,
		refunded_units = refunded_units + @p2, updated_at = SYSUTCDATETIME() WHERE id = @p3
		AND held_micro + held_credit_micro - spent_micro - refunded_micro >= @p1 AND held_units - spent_units - refunded_units >= @p2`, false)
	stMBulkContacts = BulkStmts.Add("bulk.group_contacts", `SELECT DISTINCT TOP (@p5) c.id, c.msisdn,
		COALESCE(c.first_name, N''), COALESCE(c.last_name, N''), COALESCE(c.email, N''),
		COALESCE(c.attributes, N''), CAST(CASE WHEN c.is_blocked = 1 THEN 1 ELSE 0 END AS BIT)
		FROM portal_group_contacts gc JOIN portal_contacts c ON c.id = gc.contact_id
		JOIN portal_groups g ON g.id = gc.group_id
		WHERE g.company_id = @p1 AND c.company_id = @p2 AND gc.group_id IN (@p3) AND c.id > @p4 ORDER BY c.id`, false)
	stMBulkBalanceRow = BulkStmts.Add("bulk.balance_row", `INSERT INTO balance_history (account_id, company_id, type,
		amount, previous_balance, new_balance, reference, reason) VALUES (@p1, @p2, @p3, `+billDec("@p4")+`, `+billDec("@p5")+`,
		`+billDec("@p6")+`, @p7, @p8)`, false)
)

// paramList is "@pA, @pA+1, …" for n parameters starting at first.
func paramList(first, n int) string {
	if n <= 0 {
		return "NULL"
	}
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf("@p%d", first+i)
	}
	return strings.Join(parts, ", ")
}

func scanMBulk(scan func(dest ...any) error) (dal.BulkCampaign, error) {
	var c dal.BulkCampaign
	var sched, appr, expires, created, updated, started, finished sql.NullTime
	err := scan(&c.ID, &c.CompanyID, &c.AccountID, &c.Name, &c.State, &c.WaitingReason, &c.Sender, &c.Body,
		&c.TemplateID, &c.Layout, &c.GroupIDs, &c.PaySource, &sched, &c.PerHour, &c.SpreadMinutes,
		&c.TotalRows, &c.KeptRows, &c.DupRows, &c.BadRows, &c.EstParts, &c.EstCostMicro, &c.EstUnits,
		&c.HLRLookups, &c.HLRChargedMicro, &c.HeldMicro, &c.HeldUnits, &c.HeldCreditMicro, &c.BundleID,
		&c.SpentMicro, &c.SpentUnits, &c.RefundedMicro, &c.RefundedUnits, &c.SentRows, &c.DroppedRows,
		&c.PrepDone, &c.PrepETASec, &c.RunSeq, &c.ApprovalLevel, &c.ApprovalStatus, &appr, &expires,
		&c.CreatedBy, &created, &updated, &started, &finished, &c.OwnerDeployment, &c.Error)
	if err != nil {
		return c, err
	}
	c.ScheduleAt, c.ApprovedAt, c.ApprovalExpiresAt = utcOf(sched), utcOf(appr), utcOf(expires)
	c.CreatedAt, c.UpdatedAt, c.StartedAt, c.FinishedAt = utcOf(created), utcOf(updated), utcOf(started), utcOf(finished)
	return c, nil
}

var (
	stMBulkOfAccount = BulkStmts.Add("bulk.of_account", `SELECT TOP (1000) `+mssqlBulkCols+` FROM bulk_campaigns
		WHERE account_id = @p1 AND state IN (@p2) ORDER BY id`, false)
	stMBulkFinalHolding = BulkStmts.Add("bulk.final_holding", `SELECT TOP (@p2) `+mssqlBulkCols+` FROM bulk_campaigns
		WHERE state IN (N'completed', N'terminated', N'cancelled', N'failed') AND id > @p1
		  AND (held_micro + held_credit_micro - spent_micro - refunded_micro > 0 OR held_units - spent_units - refunded_units > 0)
		ORDER BY id`, false)
)

func (b *BulkCampaigns) OfAccount(ctx context.Context, accountID int64, states []string) ([]dal.BulkCampaign, error) {
	if len(states) == 0 {
		return nil, nil
	}
	q := `SELECT TOP (1000) ` + mssqlBulkCols + ` FROM bulk_campaigns WHERE account_id = @p1 AND state IN (` +
		paramList(2, len(states)) + `) ORDER BY id`
	args := []any{accountID}
	for _, s := range states {
		args = append(args, s)
	}
	start := time.Now()
	out, err := b.list(ctx, q, args...)
	observe(stMBulkOfAccount, start, int64(len(out)))
	return out, err
}

func (b *BulkCampaigns) FinalHolding(ctx context.Context, after int64, limit int) ([]dal.BulkCampaign, error) {
	return b.list(ctx, stMBulkFinalHolding.SQL, after, int64(limit))
}

func (b *BulkCampaigns) list(ctx context.Context, q string, args ...any) ([]dal.BulkCampaign, error) {
	rows, err := b.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkCampaign
	for rows.Next() {
		c, err := scanMBulk(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) Campaign(ctx context.Context, id int64) (dal.BulkCampaign, error) {
	return scanMBulk(b.db.QueryRowContext(ctx, stMBulkOne.SQL, id).Scan)
}

func (b *BulkCampaigns) InStates(ctx context.Context, states []string, after int64, limit int) ([]dal.BulkCampaign, error) {
	if len(states) == 0 || limit <= 0 {
		return nil, nil
	}
	// @p1 = TOP, @p2 = after, then the states.
	q := `SELECT TOP (@p1) ` + mssqlBulkCols + ` FROM bulk_campaigns WHERE state IN (` + paramList(3, len(states)) +
		`) AND id > @p2 ORDER BY id`
	args := []any{int64(limit), after}
	for _, s := range states {
		args = append(args, s)
	}
	start := time.Now()
	rows, err := b.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkCampaign
	for rows.Next() {
		c, err := scanMBulk(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	observe(stMBulkInStates, start, int64(len(out)))
	return out, rows.Err()
}

func (b *BulkCampaigns) Move(ctx context.Context, id int64, m dal.BulkMove) (bool, error) {
	if len(m.From) == 0 || m.To == "" {
		return false, nil
	}
	at := m.At
	if at.IsZero() {
		at = time.Now()
	}
	args := []any{m.To, Time(at), id}
	set := []string{"state = @p1", "updated_at = @p2"}
	n := 4
	if m.Started {
		set = append(set, "started_at = COALESCE(started_at, @p2)")
	}
	if m.Finished {
		set = append(set, "finished_at = @p2")
	}
	if m.Error != nil {
		set = append(set, fmt.Sprintf("error = @p%d", n))
		args = append(args, cutText(*m.Error, 400))
		n++
	}
	if m.Wait != nil {
		set = append(set, fmt.Sprintf("waiting_reason = @p%d", n))
		args = append(args, *m.Wait)
		n++
	}
	if m.ClearApproval {
		set = append(set, "approval_status = N''", "approved_at = NULL", "approval_expires_at = NULL")
	}
	if m.ClearStarted {
		set = append(set, "started_at = NULL")
	}
	for _, s := range m.From {
		args = append(args, s)
	}
	q := "UPDATE bulk_campaigns SET " + strings.Join(set, ", ") + " WHERE id = @p3 AND state IN (" +
		paramList(n, len(m.From)) + ")"
	res, err := b.db.ExecContext(ctx, q, args...)
	if err != nil {
		return false, err
	}
	k, err := res.RowsAffected()
	return k == 1, err
}

// cutText keeps a text inside a column of n characters.
func cutText(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-3]) + "..."
	}
	return s
}

func (b *BulkCampaigns) SetPrep(ctx context.Context, id, done, etaSec int64) error {
	_, err := b.db.ExecContext(ctx, stMBulkPrep.SQL, done, etaSec, id)
	return err
}

func (b *BulkCampaigns) SetTotals(ctx context.Context, id int64, t dal.BulkTotals) error {
	_, err := b.db.ExecContext(ctx, stMBulkTotals.SQL, t.TotalRows, t.KeptRows, t.DupRows, t.BadRows, t.EstParts,
		t.EstCostMicro, t.EstUnits, id)
	return err
}

func (b *BulkCampaigns) SetRun(ctx context.Context, id, seq int64, waiting string) error {
	_, err := b.db.ExecContext(ctx, stMBulkRun.SQL, seq, waiting, id)
	return err
}

func (b *BulkCampaigns) SetWaiting(ctx context.Context, id int64, waiting string) error {
	_, err := b.db.ExecContext(ctx, stMBulkWait.SQL, waiting, id)
	return err
}

func (b *BulkCampaigns) SetOwner(ctx context.Context, id int64, owner string) error {
	_, err := b.db.ExecContext(ctx, stMBulkOwner.SQL, owner, id)
	return err
}

func (b *BulkCampaigns) AddMoney(ctx context.Context, id int64, m dal.BulkMoney) error {
	if m.Zero() {
		return nil
	}
	_, err := b.db.ExecContext(ctx, stMBulkMoney.SQL, m.HeldMicro, m.HeldUnits, m.HeldCredit, m.SpentMicro,
		m.SpentUnits, m.RefundedMicro, m.RefundedUnits, m.HLRLookups, m.HLRChargedMicro, m.SentRows, m.DroppedRows, id)
	return err
}

func (b *BulkCampaigns) Refund(ctx context.Context, id, money, units int64) (bool, error) {
	if money <= 0 && units <= 0 {
		return true, nil
	}
	res, err := b.db.ExecContext(ctx, stMBulkRefund.SQL, max(money, 0), max(units, 0), id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (b *BulkCampaigns) LastEvent(ctx context.Context, id int64, kinds []string) (dal.BulkEvent, bool, error) {
	if len(kinds) == 0 {
		return dal.BulkEvent{}, false, nil
	}
	// @p1 = the campaign, then the kinds.
	q := `SELECT TOP (1) id, campaign_id, kind, amount_micro, units, COALESCE(detail, N''), COALESCE(by_user_id, 0),
		created_at FROM bulk_events WHERE campaign_id = @p1 AND kind IN (` + paramList(2, len(kinds)) + `) ORDER BY id DESC`
	args := []any{id}
	for _, k := range kinds {
		args = append(args, k)
	}
	var e dal.BulkEvent
	var at sql.NullTime
	err := b.db.QueryRowContext(ctx, q, args...).Scan(&e.ID, &e.CampaignID, &e.Kind, &e.AmountMicro, &e.Units, &e.Detail, &e.ByUser, &at)
	if err == sql.ErrNoRows {
		return e, false, nil
	}
	if err != nil {
		return e, false, err
	}
	e.CreatedAt = utcOf(at)
	return e, true, nil
}

func (b *BulkCampaigns) ClaimTest(ctx context.Context, id int64, messageID string) (bool, error) {
	res, err := b.db.ExecContext(ctx, stMBulkClaimTest.SQL, Varchar(messageID), id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (b *BulkCampaigns) SendingTests(ctx context.Context, before time.Time, limit int) ([]dal.BulkTest, error) {
	rows, err := b.db.QueryContext(ctx, stMBulkSendingTests.SQL, Time(before), int64(limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkTest
	for rows.Next() {
		var t dal.BulkTest
		var at sql.NullTime
		if err := rows.Scan(&t.ID, &t.CampaignID, &t.MSISDN, &t.State, &t.MessageID, &t.Error, &t.ByUser, &at); err != nil {
			return nil, err
		}
		t.MessageID = strings.TrimSpace(t.MessageID)
		t.TakenAt = utcOf(at)
		out = append(out, t)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) SetHold(ctx context.Context, id, heldMicro, heldUnits, heldCredit, bundleID int64) (bool, error) {
	var bundle any
	if bundleID > 0 {
		bundle = bundleID
	}
	res, err := b.db.ExecContext(ctx, stMBulkHold.SQL, heldMicro, heldUnits, heldCredit, bundle, id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (b *BulkCampaigns) Event(ctx context.Context, e dal.BulkEvent) error {
	at := e.CreatedAt
	if at.IsZero() {
		at = time.Now()
	}
	var detail, by any
	if e.Detail != "" {
		detail = e.Detail
	}
	if e.ByUser > 0 {
		by = e.ByUser
	}
	_, err := b.db.ExecContext(ctx, stMBulkEvent.SQL, e.CampaignID, e.Kind, e.AmountMicro, e.Units, detail, by, Time(at))
	return err
}

func (b *BulkCampaigns) Events(ctx context.Context, campaignID int64, limit int) ([]dal.BulkEvent, error) {
	rows, err := b.db.QueryContext(ctx, stMBulkEvents.SQL, campaignID, int64(limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkEvent
	for rows.Next() {
		var e dal.BulkEvent
		var at sql.NullTime
		if err := rows.Scan(&e.ID, &e.CampaignID, &e.Kind, &e.AmountMicro, &e.Units, &e.Detail, &e.ByUser, &at); err != nil {
			return nil, err
		}
		e.CreatedAt = utcOf(at)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) Switches(ctx context.Context) ([]dal.BulkSwitch, error) {
	rows, err := b.db.QueryContext(ctx, stMBulkSwitches.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkSwitch
	for rows.Next() {
		var s dal.BulkSwitch
		if err := rows.Scan(&s.Scope, &s.RefID, &s.On, &s.Reason); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) NetPauses(ctx context.Context, campaignID int64) ([]dal.BulkNetPause, error) {
	rows, err := b.db.QueryContext(ctx, stMBulkNetPauses.SQL, campaignID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkNetPause
	for rows.Next() {
		var p dal.BulkNetPause
		if err := rows.Scan(&p.CampaignID, &p.MCC, &p.MNC); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) Running(ctx context.Context, accountID int64) (int, error) {
	var n int
	err := b.db.QueryRowContext(ctx, stMBulkRunning.SQL, accountID).Scan(&n)
	return n, err
}

func (b *BulkCampaigns) QueuedTests(ctx context.Context, limit int) ([]dal.BulkTest, error) {
	rows, err := b.db.QueryContext(ctx, stMBulkTests.SQL, int64(limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkTest
	for rows.Next() {
		var t dal.BulkTest
		if err := rows.Scan(&t.ID, &t.CampaignID, &t.MSISDN, &t.State, &t.MessageID, &t.Error, &t.ByUser); err != nil {
			return nil, err
		}
		t.MessageID = strings.TrimSpace(t.MessageID)
		out = append(out, t)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) FinishTest(ctx context.Context, id int64, state, messageID, errText string) (bool, error) {
	var mid any
	if messageID != "" {
		mid = Varchar(messageID)
	}
	res, err := b.db.ExecContext(ctx, stMBulkTestDone.SQL, state, mid, cutText(errText, 200), id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (b *BulkCampaigns) GroupContacts(ctx context.Context, companyID int64, groups []int64, after int64, limit int) ([]dal.BulkContact, error) {
	if len(groups) == 0 || limit <= 0 {
		return nil, nil
	}
	q := `SELECT DISTINCT TOP (@p4) c.id, c.msisdn, COALESCE(c.first_name, N''), COALESCE(c.last_name, N''),
		COALESCE(c.email, N''), COALESCE(c.attributes, N''), CAST(CASE WHEN c.is_blocked = 1 THEN 1 ELSE 0 END AS BIT)
		FROM portal_group_contacts gc JOIN portal_contacts c ON c.id = gc.contact_id
		JOIN portal_groups g ON g.id = gc.group_id
		WHERE g.company_id = @p1 AND c.company_id = @p2 AND c.id > @p3 AND gc.group_id IN (` +
		paramList(5, len(groups)) + `) ORDER BY c.id`
	args := []any{companyID, companyID, after, int64(limit)}
	for _, g := range groups {
		args = append(args, g)
	}
	start := time.Now()
	rows, err := b.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkContact
	for rows.Next() {
		var c dal.BulkContact
		if err := rows.Scan(&c.ID, &c.MSISDN, &c.FirstName, &c.LastName, &c.Email, &c.Attributes, &c.Blocked); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	observe(stMBulkContacts, start, int64(len(out)))
	return out, rows.Err()
}

func (b *BulkCampaigns) BalanceRow(ctx context.Context, r dal.BulkBalanceRow) error {
	_, err := b.db.ExecContext(ctx, stMBulkBalanceRow.SQL, r.AccountID, r.CompanyID, Varchar(r.Type), bulkUnits(r.Units),
		bulkUnits(r.Prev), bulkUnits(r.After), r.Reference, cutText(r.Reason, 190))
	return err
}

// bulkUnits is ledger units as an exact DECIMAL(14,4) literal.
func bulkUnits(u int64) string {
	sign := ""
	if u < 0 {
		sign, u = "-", -u
	}
	return fmt.Sprintf("%s%d.%04d", sign, u/10000, u%10000)
}

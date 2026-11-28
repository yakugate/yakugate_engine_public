package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/dal/stmt"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/dbpool"
)

// The bulk campaigns' rows in the config store (config/0197, 19 Nov 2026):
// dal.BulkCampaigns on MySQL; the twin of mssql/bulk.go. Times are written
// and read as UTC text (daybackup.go's helpers), so the DSN's parseTime and
// the session's time zone do not matter; every "now" is the caller's.

// BulkStmts is every statement of the bulk campaigns on MySQL, by name (the
// config store's and the campaign store's).
var BulkStmts = stmt.New("mysql")

var _ = serves(func(d *dal.Driver) {
	d.BulkCampaigns = openBulkCampaigns
	d.CampaignStore = openCampaignStore
})

func openBulkCampaigns(cfg config.Config) (dal.BulkCampaigns, error) {
	if cfg.ConfigDSN == "" {
		return nil, fmt.Errorf("no config store (YAKU_CONFIG_DSN) to keep bulk campaigns in")
	}
	db, err := dbpool.Get(cfg.ConfigDSN)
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

const bulkTime = `'%Y-%m-%d %H:%i:%s'`

const bulkCols = `id, company_id, account_id, name, state, waiting_reason, sender, COALESCE(body,''),
	COALESCE(template_id,0), COALESCE(CAST(layout AS CHAR),''), COALESCE(CAST(group_ids AS CHAR),''), pay_source,
	COALESCE(DATE_FORMAT(schedule_at,` + bulkTime + `),''), per_hour, spread_minutes,
	total_rows, kept_rows, dup_rows, bad_rows, est_parts, est_cost_micro, est_units, hlr_lookups, hlr_charged_micro,
	held_micro, held_units, held_credit_micro, COALESCE(bundle_id,0), spent_micro, spent_units, refunded_micro,
	refunded_units, sent_rows, dropped_rows, prep_done, prep_eta_sec, run_seq, approval_level, approval_status,
	COALESCE(DATE_FORMAT(approved_at,` + bulkTime + `),''), COALESCE(DATE_FORMAT(approval_expires_at,` + bulkTime + `),''),
	COALESCE(created_by_user_id,0), DATE_FORMAT(created_at,` + bulkTime + `), DATE_FORMAT(updated_at,` + bulkTime + `),
	COALESCE(DATE_FORMAT(started_at,` + bulkTime + `),''), COALESCE(DATE_FORMAT(finished_at,` + bulkTime + `),''),
	owner_deployment, error`

var (
	stBulkOne = BulkStmts.Add("bulk.one", `SELECT `+bulkCols+` FROM bulk_campaigns WHERE id=?`, false)
	// bulk.in_states is built per call for the number of states (a list of
	// ? marks); this is the form with one, registered for the lint.
	stBulkInStates1 = BulkStmts.Add("bulk.in_states", `SELECT `+bulkCols+` FROM bulk_campaigns
		WHERE state IN (?) AND id > ? ORDER BY id LIMIT ?`, false)
	stBulkPrep = BulkStmts.Add("bulk.set_prep", `UPDATE bulk_campaigns SET prep_done=?, prep_eta_sec=?, updated_at=?
		WHERE id=?`, false)
	stBulkTotals = BulkStmts.Add("bulk.set_totals", `UPDATE bulk_campaigns SET total_rows=?, kept_rows=?, dup_rows=?,
		bad_rows=?, est_parts=?, est_cost_micro=?, est_units=?, updated_at=? WHERE id=?`, false)
	stBulkRun = BulkStmts.Add("bulk.set_run", `UPDATE bulk_campaigns SET run_seq=?, waiting_reason=?, updated_at=?
		WHERE id=?`, false)
	stBulkWait = BulkStmts.Add("bulk.set_waiting", `UPDATE bulk_campaigns SET waiting_reason=?, updated_at=?
		WHERE id=? AND waiting_reason<>?`, false)
	stBulkOwner = BulkStmts.Add("bulk.set_owner", `UPDATE bulk_campaigns SET owner_deployment=?, updated_at=?
		WHERE id=? AND owner_deployment<>?`, false)
	stBulkMoney = BulkStmts.Add("bulk.add_money", `UPDATE bulk_campaigns SET held_micro=held_micro+?,
		held_units=held_units+?, held_credit_micro=held_credit_micro+?, spent_micro=spent_micro+?,
		spent_units=spent_units+?, refunded_micro=refunded_micro+?, refunded_units=refunded_units+?,
		hlr_lookups=hlr_lookups+?, hlr_charged_micro=hlr_charged_micro+?, sent_rows=sent_rows+?,
		dropped_rows=dropped_rows+?, updated_at=? WHERE id=?`, false)
	stBulkHold = BulkStmts.Add("bulk.set_hold", `UPDATE bulk_campaigns SET held_micro=held_micro+?,
		held_units=held_units+?, held_credit_micro=held_credit_micro+?, bundle_id=COALESCE(?, bundle_id), updated_at=?
		WHERE id=? AND held_micro+held_credit_micro-spent_micro-refunded_micro <= 0
		  AND held_units-spent_units-refunded_units <= 0`, false)
	stBulkEvent = BulkStmts.Add("bulk.event", `INSERT INTO bulk_events (campaign_id, kind, amount_micro, units,
		detail, by_user_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`, false)
	stBulkEvents = BulkStmts.Add("bulk.events", `SELECT id, campaign_id, kind, amount_micro, units,
		COALESCE(CAST(detail AS CHAR),''), COALESCE(by_user_id,0), DATE_FORMAT(created_at,`+bulkTime+`)
		FROM bulk_events WHERE campaign_id=? ORDER BY id LIMIT ?`, false)
	stBulkSwitches = BulkStmts.Add("bulk.switches", `SELECT scope, ref_id, is_on, reason FROM bulk_switches
		ORDER BY id LIMIT 100000`, false)
	stBulkNetPauses = BulkStmts.Add("bulk.net_pauses", `SELECT campaign_id, mcc, mnc FROM bulk_net_pauses
		WHERE campaign_id=? LIMIT 10000`, false)
	stBulkRunning = BulkStmts.Add("bulk.running", `SELECT COUNT(*) FROM bulk_campaigns
		WHERE account_id=? AND state='running'`, false)
	stBulkTests = BulkStmts.Add("bulk.queued_tests", `SELECT id, campaign_id, msisdn, state,
		COALESCE(message_id,''), error, COALESCE(by_user_id,0) FROM bulk_tests
		WHERE state='queued' ORDER BY id LIMIT ?`, false)
	stBulkTestDone = BulkStmts.Add("bulk.finish_test", `UPDATE bulk_tests SET state=?, message_id=COALESCE(?, message_id),
		error=?, done_at=? WHERE id=? AND state IN ('queued','sending')`, false)
	stBulkClaimTest = BulkStmts.Add("bulk.claim_test", `UPDATE bulk_tests SET state='sending', message_id=?, done_at=?
		WHERE id=? AND state='queued'`, false)
	stBulkSendingTests = BulkStmts.Add("bulk.sending_tests", `SELECT id, campaign_id, msisdn, state,
		COALESCE(message_id,''), error, COALESCE(by_user_id,0), COALESCE(DATE_FORMAT(done_at,`+bulkTime+`),'')
		FROM bulk_tests WHERE state='sending' AND done_at < ? ORDER BY id LIMIT ?`, false)
	stBulkRefund = BulkStmts.Add("bulk.refund", `UPDATE bulk_campaigns SET refunded_micro=refunded_micro+?,
		refunded_units=refunded_units+?, updated_at=? WHERE id=?
		AND held_micro+held_credit_micro-spent_micro-refunded_micro >= ? AND held_units-spent_units-refunded_units >= ?`, false)
	// bulk.last_event is built per call for the number of kinds; this is the
	// form with one.
	stBulkLastEvent1 = BulkStmts.Add("bulk.last_event", `SELECT id, campaign_id, kind, amount_micro, units,
		COALESCE(CAST(detail AS CHAR),''), COALESCE(by_user_id,0), DATE_FORMAT(created_at,`+bulkTime+`)
		FROM bulk_events WHERE campaign_id=? AND kind IN (?) ORDER BY id DESC LIMIT 1`, false)
	// bulk.group_contacts is built per call for the number of groups; this
	// is the form with one.
	stBulkContacts1 = BulkStmts.Add("bulk.group_contacts", `SELECT DISTINCT c.id, c.msisdn,
		COALESCE(c.first_name,''), COALESCE(c.last_name,''), COALESCE(c.email,''),
		COALESCE(CAST(c.attributes AS CHAR),''), c.is_blocked
		FROM portal_group_contacts gc JOIN portal_contacts c ON c.id = gc.contact_id
		JOIN portal_groups g ON g.id = gc.group_id
		WHERE g.company_id=? AND c.company_id=? AND gc.group_id IN (?) AND c.id > ? ORDER BY c.id LIMIT ?`, false)
	stBulkBalanceRow = BulkStmts.Add("bulk.balance_row", `INSERT INTO balance_history (account_id, company_id, type,
		amount, previous_balance, new_balance, reference, reason) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, false)
)

// marks is "?, ?, …" for n values.
func marks(n int) string {
	if n <= 0 {
		return "NULL"
	}
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

// scanBulk reads one row of bulkCols.
func scanBulk(scan func(dest ...any) error) (dal.BulkCampaign, error) {
	var c dal.BulkCampaign
	var sched, appr, expires, created, updated, started, finished string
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
	c.ScheduleAt, c.ApprovedAt = parseUTC(sqlTime, sched), parseUTC(sqlTime, appr)
	c.ApprovalExpiresAt, c.CreatedAt = parseUTC(sqlTime, expires), parseUTC(sqlTime, created)
	c.UpdatedAt, c.StartedAt, c.FinishedAt = parseUTC(sqlTime, updated), parseUTC(sqlTime, started), parseUTC(sqlTime, finished)
	return c, nil
}

var (
	stBulkOfAccount1 = BulkStmts.Add("bulk.of_account", `SELECT `+bulkCols+` FROM bulk_campaigns
		WHERE account_id=? AND state IN (?) ORDER BY id LIMIT 1000`, false)
	stBulkFinalHolding = BulkStmts.Add("bulk.final_holding", `SELECT `+bulkCols+` FROM bulk_campaigns
		WHERE state IN ('completed','terminated','cancelled','failed') AND id > ?
		  AND (held_micro+held_credit_micro-spent_micro-refunded_micro > 0 OR held_units-spent_units-refunded_units > 0)
		ORDER BY id LIMIT ?`, false)
)

func (b *BulkCampaigns) OfAccount(ctx context.Context, accountID int64, states []string) ([]dal.BulkCampaign, error) {
	if len(states) == 0 {
		return nil, nil
	}
	q := strings.Replace(stBulkOfAccount1.SQL, "IN (?)", "IN ("+marks(len(states))+")", 1)
	args := []any{accountID}
	for _, s := range states {
		args = append(args, s)
	}
	return b.list(ctx, q, args...)
}

func (b *BulkCampaigns) FinalHolding(ctx context.Context, after int64, limit int) ([]dal.BulkCampaign, error) {
	return b.list(ctx, stBulkFinalHolding.SQL, after, limit)
}

func (b *BulkCampaigns) list(ctx context.Context, q string, args ...any) ([]dal.BulkCampaign, error) {
	rows, err := b.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkCampaign
	for rows.Next() {
		c, err := scanBulk(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) Campaign(ctx context.Context, id int64) (dal.BulkCampaign, error) {
	return scanBulk(b.db.QueryRowContext(ctx, stBulkOne.SQL, id).Scan)
}

func (b *BulkCampaigns) InStates(ctx context.Context, states []string, after int64, limit int) ([]dal.BulkCampaign, error) {
	if len(states) == 0 || limit <= 0 {
		return nil, nil
	}
	q := strings.Replace(stBulkInStates1.SQL, "IN (?)", "IN ("+marks(len(states))+")", 1)
	args := make([]any, 0, len(states)+2)
	for _, s := range states {
		args = append(args, s)
	}
	args = append(args, after, limit)
	rows, err := b.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkCampaign
	for rows.Next() {
		c, err := scanBulk(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Move is built per call: the states it moves from, and the stamps asked.
func (b *BulkCampaigns) Move(ctx context.Context, id int64, m dal.BulkMove) (bool, error) {
	if len(m.From) == 0 || m.To == "" {
		return false, nil
	}
	at := m.At
	if at.IsZero() {
		at = time.Now()
	}
	set := []string{"state=?", "updated_at=?"}
	args := []any{m.To, timeArg(at)}
	if m.Started {
		set = append(set, "started_at=COALESCE(started_at, ?)")
		args = append(args, timeArg(at))
	}
	if m.Finished {
		set = append(set, "finished_at=?")
		args = append(args, timeArg(at))
	}
	if m.Error != nil {
		set = append(set, "error=?")
		args = append(args, cutRunes(*m.Error, 400))
	}
	if m.Wait != nil {
		set = append(set, "waiting_reason=?")
		args = append(args, *m.Wait)
	}
	if m.ClearApproval {
		set = append(set, "approval_status=''", "approved_at=NULL", "approval_expires_at=NULL")
	}
	if m.ClearStarted {
		set = append(set, "started_at=NULL")
	}
	args = append(args, id)
	for _, s := range m.From {
		args = append(args, s)
	}
	q := "UPDATE bulk_campaigns SET " + strings.Join(set, ", ") + " WHERE id=? AND state IN (" + marks(len(m.From)) + ")"
	res, err := b.db.ExecContext(ctx, q, args...)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// cutRunes keeps a text inside a column of n characters.
func cutRunes(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-3]) + "..."
	}
	return s
}

func (b *BulkCampaigns) SetPrep(ctx context.Context, id, done, etaSec int64) error {
	_, err := b.db.ExecContext(ctx, stBulkPrep.SQL, done, etaSec, timeArg(time.Now()), id)
	return err
}

func (b *BulkCampaigns) SetTotals(ctx context.Context, id int64, t dal.BulkTotals) error {
	_, err := b.db.ExecContext(ctx, stBulkTotals.SQL, t.TotalRows, t.KeptRows, t.DupRows, t.BadRows,
		t.EstParts, t.EstCostMicro, t.EstUnits, timeArg(time.Now()), id)
	return err
}

func (b *BulkCampaigns) SetRun(ctx context.Context, id, seq int64, waiting string) error {
	_, err := b.db.ExecContext(ctx, stBulkRun.SQL, seq, waiting, timeArg(time.Now()), id)
	return err
}

func (b *BulkCampaigns) SetWaiting(ctx context.Context, id int64, waiting string) error {
	_, err := b.db.ExecContext(ctx, stBulkWait.SQL, waiting, timeArg(time.Now()), id, waiting)
	return err
}

func (b *BulkCampaigns) SetOwner(ctx context.Context, id int64, owner string) error {
	_, err := b.db.ExecContext(ctx, stBulkOwner.SQL, owner, timeArg(time.Now()), id, owner)
	return err
}

func (b *BulkCampaigns) AddMoney(ctx context.Context, id int64, m dal.BulkMoney) error {
	if m.Zero() {
		return nil
	}
	_, err := b.db.ExecContext(ctx, stBulkMoney.SQL, m.HeldMicro, m.HeldUnits, m.HeldCredit, m.SpentMicro,
		m.SpentUnits, m.RefundedMicro, m.RefundedUnits, m.HLRLookups, m.HLRChargedMicro, m.SentRows, m.DroppedRows,
		timeArg(time.Now()), id)
	return err
}

func (b *BulkCampaigns) Refund(ctx context.Context, id, money, units int64) (bool, error) {
	if money <= 0 && units <= 0 {
		return true, nil
	}
	money, units = max(money, 0), max(units, 0)
	res, err := b.db.ExecContext(ctx, stBulkRefund.SQL, money, units, timeArg(time.Now()), id, money, units)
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
	q := strings.Replace(stBulkLastEvent1.SQL, "IN (?)", "IN ("+marks(len(kinds))+")", 1)
	args := []any{id}
	for _, k := range kinds {
		args = append(args, k)
	}
	var e dal.BulkEvent
	var at string
	err := b.db.QueryRowContext(ctx, q, args...).Scan(&e.ID, &e.CampaignID, &e.Kind, &e.AmountMicro, &e.Units, &e.Detail, &e.ByUser, &at)
	if err == sql.ErrNoRows {
		return e, false, nil
	}
	if err != nil {
		return e, false, err
	}
	e.CreatedAt = parseUTC(sqlTime, at)
	return e, true, nil
}

func (b *BulkCampaigns) ClaimTest(ctx context.Context, id int64, messageID string) (bool, error) {
	res, err := b.db.ExecContext(ctx, stBulkClaimTest.SQL, messageID, timeArg(time.Now()), id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (b *BulkCampaigns) SendingTests(ctx context.Context, before time.Time, limit int) ([]dal.BulkTest, error) {
	rows, err := b.db.QueryContext(ctx, stBulkSendingTests.SQL, timeArg(before), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkTest
	for rows.Next() {
		var t dal.BulkTest
		var at string
		if err := rows.Scan(&t.ID, &t.CampaignID, &t.MSISDN, &t.State, &t.MessageID, &t.Error, &t.ByUser, &at); err != nil {
			return nil, err
		}
		t.TakenAt = parseUTC(sqlTime, at)
		out = append(out, t)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) SetHold(ctx context.Context, id, heldMicro, heldUnits, heldCredit, bundleID int64) (bool, error) {
	var bundle any
	if bundleID > 0 {
		bundle = bundleID
	}
	res, err := b.db.ExecContext(ctx, stBulkHold.SQL, heldMicro, heldUnits, heldCredit, bundle, timeArg(time.Now()), id)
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
	_, err := b.db.ExecContext(ctx, stBulkEvent.SQL, e.CampaignID, e.Kind, e.AmountMicro, e.Units, detail, by,
		at.UTC().Format("2006-01-02 15:04:05.000"))
	return err
}

func (b *BulkCampaigns) Events(ctx context.Context, campaignID int64, limit int) ([]dal.BulkEvent, error) {
	rows, err := b.db.QueryContext(ctx, stBulkEvents.SQL, campaignID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkEvent
	for rows.Next() {
		var e dal.BulkEvent
		var at string
		if err := rows.Scan(&e.ID, &e.CampaignID, &e.Kind, &e.AmountMicro, &e.Units, &e.Detail, &e.ByUser, &at); err != nil {
			return nil, err
		}
		e.CreatedAt = parseUTC(sqlTime, at)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) Switches(ctx context.Context) ([]dal.BulkSwitch, error) {
	rows, err := b.db.QueryContext(ctx, stBulkSwitches.SQL)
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
	rows, err := b.db.QueryContext(ctx, stBulkNetPauses.SQL, campaignID)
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
	err := b.db.QueryRowContext(ctx, stBulkRunning.SQL, accountID).Scan(&n)
	return n, err
}

func (b *BulkCampaigns) QueuedTests(ctx context.Context, limit int) ([]dal.BulkTest, error) {
	rows, err := b.db.QueryContext(ctx, stBulkTests.SQL, limit)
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
		out = append(out, t)
	}
	return out, rows.Err()
}

func (b *BulkCampaigns) FinishTest(ctx context.Context, id int64, state, messageID, errText string) (bool, error) {
	var mid any
	if messageID != "" {
		mid = messageID
	}
	res, err := b.db.ExecContext(ctx, stBulkTestDone.SQL, state, mid, cutRunes(errText, 200), timeArg(time.Now()), id)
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
	q := strings.Replace(stBulkContacts1.SQL, "IN (?)", "IN ("+marks(len(groups))+")", 1)
	args := []any{companyID, companyID}
	for _, g := range groups {
		args = append(args, g)
	}
	args = append(args, after, limit)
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
	return out, rows.Err()
}

func (b *BulkCampaigns) BalanceRow(ctx context.Context, r dal.BulkBalanceRow) error {
	_, err := b.db.ExecContext(ctx, stBulkBalanceRow.SQL, r.AccountID, r.CompanyID, r.Type, unitsText(r.Units),
		unitsText(r.Prev), unitsText(r.After), r.Reference, cutRunes(r.Reason, 190))
	return err
}

// unitsText is ledger units as an exact DECIMAL(14,4) literal.
func unitsText(u int64) string {
	sign := ""
	if u < 0 {
		sign, u = "-", -u
	}
	return fmt.Sprintf("%s%d.%04d", sign, u/10000, u%10000)
}

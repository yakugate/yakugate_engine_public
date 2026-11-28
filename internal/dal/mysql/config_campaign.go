package mysql

import (
	"context"
	"database/sql"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// Bulk campaigns, the settings of an account and of a company (config/0195,
// config/0196; dal.AccountCampaigns). A store without the columns answers
// have=false.

var (
	stAccountCampaign = ConfigStmts.Add("config.accounts.campaign",
		"SELECT campaign_config, opt_out_company FROM sms_service_config WHERE id = ?", false)
	stAccountSetCampaignConfig = ConfigStmts.Add("config.accounts.set_campaign_config",
		"UPDATE sms_service_config SET campaign_config = ? WHERE id = ?", false)
	stAccountSetOptOutCompany = ConfigStmts.Add("config.accounts.set_opt_out_company",
		"UPDATE sms_service_config SET opt_out_company = ? WHERE id = ?", false)
	stCompanyCampaignCredit = ConfigStmts.Add("config.companies.campaign_credit",
		`SELECT campaign_approval, credit_limit_on, credit_limit_micro, credit_used_micro, credit_on_limit, credit_warn_pct
		FROM companies WHERE id = ?`, false)
	stCreditHistoryInsert = ConfigStmts.Add("config.credit_history.insert",
		`INSERT INTO credit_history (company_id, kind, before_micro, after_micro, by_user_id, note, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`, false)
)

// AccountCampaign reads campaign_config and opt_out_company (config/0195).
func (c configQ) AccountCampaign(ctx context.Context, id int64) (dal.NullString, bool, bool, error) {
	var cfg sql.NullString
	var opt int
	err := c.q.QueryRowContext(ctx, stAccountCampaign.SQL, id).Scan(&cfg, &opt)
	if isUnknownColumn(err, "campaign_config") || isUnknownColumn(err, "opt_out_company") {
		return dal.NullString{}, false, false, nil
	}
	if err == sql.ErrNoRows {
		return dal.NullString{}, false, true, dal.ErrNoRows
	}
	if err != nil {
		return dal.NullString{}, false, false, err
	}
	return dal.NullString{String: cfg.String, Valid: cfg.Valid}, opt != 0, true, nil
}

// SetAccountCampaignConfig writes campaign_config (NULL when not Valid).
func (c configQ) SetAccountCampaignConfig(ctx context.Context, id int64, cfg dal.NullString) error {
	var v any
	if cfg.Valid {
		v = cfg.String
	}
	_, err := c.q.ExecContext(ctx, stAccountSetCampaignConfig.SQL, v, id)
	return err
}

// SetAccountOptOutCompany writes opt_out_company.
func (c configQ) SetAccountOptOutCompany(ctx context.Context, id int64, on int) error {
	_, err := c.q.ExecContext(ctx, stAccountSetOptOutCompany.SQL, on, id)
	return err
}

// CompanyCampaignCredit reads the company's campaign approval and credit
// limit (config/0196).
func (c configQ) CompanyCampaignCredit(ctx context.Context, id int64) (dal.CompanyCreditRow, bool, error) {
	var r dal.CompanyCreditRow
	var on int
	err := c.q.QueryRowContext(ctx, stCompanyCampaignCredit.SQL, id).
		Scan(&r.CampaignApproval, &on, &r.LimitMicro, &r.UsedMicro, &r.OnLimit, &r.WarnPct)
	if isUnknownColumnErr(err) {
		return dal.CompanyCreditRow{}, false, nil
	}
	if err == sql.ErrNoRows {
		return r, true, dal.ErrNoRows
	}
	if err != nil {
		return r, false, err
	}
	r.LimitOn = on != 0
	return r, true, nil
}

// InsertCreditHistory appends one credit_history row.
func (c configQ) InsertCreditHistory(ctx context.Context, r dal.CreditHistoryRow) error {
	_, err := c.q.ExecContext(ctx, stCreditHistoryInsert.SQL, creditHistoryArgs(r)...)
	return err
}

// creditHistoryArgs is a credit_history row's values in the INSERT's order:
// by_user_id NULL for 0, created_at now (UTC) when not given.
func creditHistoryArgs(r dal.CreditHistoryRow) []any {
	var by any
	if r.ByUser > 0 {
		by = r.ByUser
	}
	at := r.At
	if at.IsZero() {
		at = time.Now()
	}
	note := r.Note
	if n := []rune(note); len(n) > 190 {
		note = string(n[:190])
	}
	return []any{r.Company, r.Kind, r.BeforeMicro, r.AfterMicro, by, note, at.UTC()}
}

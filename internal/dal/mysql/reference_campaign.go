package mysql

import (
	"context"
	"database/sql"

	"github.com/yakugate/yakugate/internal/dal"
)

// Bulk campaigns in the reference cache (config/0195, config/0196): read
// apart from the accounts and companies, so a store without the columns
// loses only these.

var (
	stRefAccountCampaigns = ConfigStmts.Add("reference.account_campaigns",
		`SELECT id, campaign_config, opt_out_company FROM sms_service_config
		WHERE campaign_config IS NOT NULL OR opt_out_company <> 0`, false)
	stRefCompanyCampaigns = ConfigStmts.Add("reference.company_campaigns",
		`SELECT id, campaign_approval, credit_limit_on, credit_limit_micro, credit_on_limit, credit_warn_pct
		FROM companies WHERE campaign_approval <> 'ADMIN' OR credit_limit_on <> 0`, false)
)

func (r *ReferenceData) AccountCampaigns(ctx context.Context) ([]dal.AccountCampaignRef, error) {
	rows, err := r.cfgRead(ctx).QueryContext(ctx, stRefAccountCampaigns.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.AccountCampaignRef
	for rows.Next() {
		var x dal.AccountCampaignRef
		var cfg sql.NullString
		var opt int
		if err := rows.Scan(&x.AccountID, &cfg, &opt); err != nil {
			return nil, dal.RowsError{Err: err}
		}
		x.Config, x.OptOutCompany = dal.NullString{String: cfg.String, Valid: cfg.Valid}, opt != 0
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		return out, dal.RowsError{Err: err}
	}
	return out, nil
}

func (r *ReferenceData) CompanyCampaigns(ctx context.Context) ([]dal.CompanyCampaignRef, error) {
	rows, err := r.cfgRead(ctx).QueryContext(ctx, stRefCompanyCampaigns.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.CompanyCampaignRef
	for rows.Next() {
		var x dal.CompanyCampaignRef
		var on, pct int
		if err := rows.Scan(&x.CompanyID, &x.CampaignApproval, &on, &x.CreditLimitMicro, &x.CreditOnLimit, &pct); err != nil {
			return nil, dal.RowsError{Err: err}
		}
		x.CreditOn, x.CreditWarnPct = on != 0, pct
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		return out, dal.RowsError{Err: err}
	}
	return out, nil
}

package dal

import (
	"context"
	"time"
)

// Bulk campaigns, the settings of an account and of a company (config/0195,
// config/0196; Saleem 19 Nov 2026), as the console's door reads and writes
// them (internal/provision). Each read answers have=false (and no error) on a
// store without the columns, so an older store still opens its screens.
type AccountCampaigns interface {
	// AccountCampaign reads sms_service_config.campaign_config (as stored;
	// not Valid = NULL, every default) and opt_out_company.
	AccountCampaign(ctx context.Context, id int64) (cfg NullString, optOutCompany bool, have bool, err error)
	// SetAccountCampaignConfig writes campaign_config (NULL when not Valid).
	SetAccountCampaignConfig(ctx context.Context, id int64, cfg NullString) error
	// SetAccountOptOutCompany writes opt_out_company (1 on, 0 off).
	SetAccountOptOutCompany(ctx context.Context, id int64, on int) error
	// CompanyCampaignCredit reads a company's campaign_approval and credit
	// limit columns.
	CompanyCampaignCredit(ctx context.Context, id int64) (r CompanyCreditRow, have bool, err error)
	// InsertCreditHistory appends one credit_history row (append-only).
	InsertCreditHistory(ctx context.Context, r CreditHistoryRow) error
}

// CompanyCreditRow is a company's campaign approval level and credit limit
// as stored (config/0196). Amounts in millionths of its currency.
type CompanyCreditRow struct {
	CampaignApproval string
	LimitOn          bool
	LimitMicro       int64
	UsedMicro        int64
	OnLimit          string // stop | warn
	WarnPct          int
}

// The kinds of a credit_history row.
const (
	CreditReset   = "reset"   // the count put back to 0 by an operator
	CreditRaise   = "raise"   // the limit made higher (before/after = the limit)
	CreditLimit   = "limit"   // the limit made lower (before/after = the limit)
	CreditOn      = "on"      // the limit turned on (before/after = the limit)
	CreditOff     = "off"     // the limit turned off (before/after = the limit)
	CreditWarned  = "warned"  // the count crossed credit_warn_pct of the limit
	CreditReached = "reached" // the count reached the limit
)

// CreditHistoryRow is one credit_history row. ByUser 0 = the gateway or the
// console (NULL).
type CreditHistoryRow struct {
	Company     int64
	Kind        string
	BeforeMicro int64
	AfterMicro  int64
	ByUser      int64
	Note        string
	At          time.Time // UTC; zero = now
}

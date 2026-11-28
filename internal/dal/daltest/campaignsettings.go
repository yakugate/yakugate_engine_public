package daltest

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/yakugate/yakugate/internal/dal"
)

// CampaignSettings is what RunCampaignSettings needs of one SQL database
// with config/0195-0196: its DAL parts and a postpaid company and an account
// of it the run may change (the caller makes them and removes them after).
type CampaignSettings struct {
	Cfg    dal.ConfigQueries
	Credit dal.CreditStore
	Ref    interface {
		AccountCampaigns(ctx context.Context) ([]dal.AccountCampaignRef, error)
		CompanyCampaigns(ctx context.Context) ([]dal.CompanyCampaignRef, error)
	}
	MO               dal.MORules
	Company, Account int64
	// CompanyStamp is the company row's updated_at as text; Count runs a
	// SELECT COUNT(*) with `?` arguments.
	CompanyStamp func(t *testing.T) string
	Count        func(t *testing.T, q string, args ...any) int
}

// RunCampaignSettings is the contract of the bulk campaign settings on a SQL
// database (19 Nov 2026): an account's Campaigns tab and opt-out switch, a
// company's approval level and credit limit (the console's door and the
// reference cache's reads), the credit count of a gateway with no Redis
// (never below 0, updated_at kept), credit_history, and the company opt-out
// rows of a STOP (one row per number, lifted by a START).
func RunCampaignSettings(t *testing.T, s CampaignSettings) {
	t.Helper()
	ctx := context.Background()
	co, acct := s.Company, s.Account

	// The account's Campaigns tab and opt-out switch.
	cfg, opt, have, err := s.Cfg.AccountCampaign(ctx, acct)
	if err != nil || !have || cfg.Valid || opt {
		t.Fatalf("a new account: %+v %v %v %v", cfg, opt, have, err)
	}
	if err := s.Cfg.SetAccountCampaignConfig(ctx, acct, dal.NullString{String: `{"tps":200,"push_receipts":true}`, Valid: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Cfg.SetAccountOptOutCompany(ctx, acct, 1); err != nil {
		t.Fatal(err)
	}
	cfg, opt, _, err = s.Cfg.AccountCampaign(ctx, acct)
	var got map[string]any
	if err != nil || !cfg.Valid || !opt || json.Unmarshal([]byte(cfg.String), &got) != nil ||
		!reflect.DeepEqual(got, map[string]any{"tps": float64(200), "push_receipts": true}) {
		t.Fatalf("written: %+v %v %v", cfg, opt, err)
	}
	if _, _, _, err := s.Cfg.AccountCampaign(ctx, -1); err != dal.ErrNoRows {
		t.Fatalf("no such account: %v", err)
	}
	tabs, err := s.Ref.AccountCampaigns(ctx)
	found := false
	for _, x := range tabs {
		if x.AccountID == acct {
			found = x.OptOutCompany && x.Config.Valid
		}
	}
	if err != nil || !found {
		t.Fatalf("the reference read: %v %+v", err, tabs)
	}
	if err := s.Cfg.SetAccountCampaignConfig(ctx, acct, dal.NullString{}); err != nil {
		t.Fatal(err)
	}
	if cfg, _, _, _ := s.Cfg.AccountCampaign(ctx, acct); cfg.Valid {
		t.Fatalf("NULL again: %+v", cfg)
	}

	// The company's approval level and credit limit.
	r, have, err := s.Cfg.CompanyCampaignCredit(ctx, co)
	want := dal.CompanyCreditRow{CampaignApproval: "ADMIN", OnLimit: "warn", WarnPct: 80}
	if err != nil || !have || r != want {
		t.Fatalf("a new company's defaults: %+v %v %v", r, have, err)
	}
	for col, v := range map[string]string{"campaign_approval": "NONE", "credit_limit_on": "1", "credit_limit_micro": "5000000",
		"credit_on_limit": "stop", "credit_warn_pct": "70"} {
		if err := s.Cfg.SetCompanyColumn(ctx, co, col, dal.NullString{String: v, Valid: true}); err != nil {
			t.Fatalf("%s: %v", col, err)
		}
	}
	r, _, _ = s.Cfg.CompanyCampaignCredit(ctx, co)
	if want := (dal.CompanyCreditRow{CampaignApproval: "NONE", LimitOn: true, LimitMicro: 5_000_000, OnLimit: "stop", WarnPct: 70}); r != want {
		t.Fatalf("written: %+v", r)
	}
	cos, err := s.Ref.CompanyCampaigns(ctx)
	found = false
	for _, x := range cos {
		if x.CompanyID == co {
			found = x.CampaignApproval == "NONE" && x.CreditOn && x.CreditLimitMicro == 5_000_000 && x.CreditOnLimit == "stop" && x.CreditWarnPct == 70
		}
	}
	if err != nil || !found {
		t.Fatalf("the reference read: %v %+v", err, cos)
	}

	// The count of a gateway with no Redis: never below 0, updated_at kept.
	stamp := s.CompanyStamp(t)
	limits, err := s.Credit.CreditLimits(ctx)
	found = false
	for _, l := range limits {
		if l.Company == co {
			found = l.On && !l.Prepaid && l.LimitMicro == 5_000_000 && l.OnLimit == "stop" && l.WarnPct == 70
		}
	}
	if err != nil || !found {
		t.Fatalf("the limits on: %v %+v", err, limits)
	}
	if v, err := s.Credit.AddCreditUsed(ctx, co, 700); err != nil || v != 700 {
		t.Fatalf("add: %d %v", v, err)
	}
	if v, err := s.Credit.AddCreditUsed(ctx, co, -1000); err != nil || v != 0 {
		t.Fatalf("never below 0: %d %v", v, err)
	}
	if err := s.Credit.SetCreditUsed(ctx, co, 4_200_000); err != nil {
		t.Fatal(err)
	}
	if l, have, err := s.Credit.CreditOf(ctx, co); err != nil || !have || l.UsedMicro != 4_200_000 {
		t.Fatalf("read: %+v %v %v", l, have, err)
	}
	if _, _, err := s.Credit.CreditOf(ctx, -1); err != dal.ErrNoRows {
		t.Fatalf("no such company: %v", err)
	}
	if now := s.CompanyStamp(t); now != stamp {
		t.Fatalf("the count moved updated_at: %s -> %s", stamp, now)
	}
	if v, err := s.Credit.AddCreditUsed(ctx, -1, 5); err != dal.ErrNoRows {
		t.Fatalf("no such company: %d %v", v, err)
	}
	// credit_history, from both doors.
	if err := s.Credit.InsertCreditHistory(ctx, dal.CreditHistoryRow{Company: co, Kind: dal.CreditReached,
		BeforeMicro: 4_900_000, AfterMicro: 5_000_000, Note: "count reached the limit"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Cfg.InsertCreditHistory(ctx, dal.CreditHistoryRow{Company: co, Kind: dal.CreditReset,
		BeforeMicro: 5_000_000, ByUser: 12, Note: "paid"}); err != nil {
		t.Fatal(err)
	}
	if n := s.Count(t, "SELECT COUNT(*) FROM credit_history WHERE company_id = ? AND kind IN ('reached','reset')", co); n != 2 {
		t.Fatalf("history rows: %d", n)
	}
	if n := s.Count(t, "SELECT COUNT(*) FROM credit_history WHERE company_id = ? AND by_user_id IS NULL", co); n != 1 {
		t.Fatalf("by nobody: %d", n)
	}

	// A STOP for the company: one row per number, lifted by a START, live
	// again by the next STOP; the account's own rows untouched.
	msisdn := "92300" + itoa(co%10_000_000)
	for i := 0; i < 2; i++ {
		if err := s.MO.OptOutCompany(ctx, co, msisdn, "8558"); err != nil {
			t.Fatal(err)
		}
	}
	live := "SELECT COUNT(*) FROM blocklist WHERE msisdn = ? AND company_id = ? AND account_id IS NULL AND source = 'unsub' AND is_disabled = 0"
	all := "SELECT COUNT(*) FROM blocklist WHERE msisdn = ? AND company_id = ? AND account_id IS NULL"
	if n, m := s.Count(t, live, msisdn, co), s.Count(t, all, msisdn, co); n != 1 || m != 1 {
		t.Fatalf("company opt-out rows: %d live of %d", n, m)
	}
	if err := s.MO.OptInCompany(ctx, co, msisdn); err != nil {
		t.Fatal(err)
	}
	if n := s.Count(t, live, msisdn, co); n != 0 {
		t.Fatalf("lifted: %d live", n)
	}
	if err := s.MO.OptOutCompany(ctx, co, msisdn, "8558"); err != nil {
		t.Fatal(err)
	}
	if n, m := s.Count(t, live, msisdn, co), s.Count(t, all, msisdn, co); n != 1 || m != 1 {
		t.Fatalf("again: %d live of %d", n, m)
	}
	if n := s.Count(t, "SELECT COUNT(*) FROM blocklist WHERE msisdn = ? AND account_id IS NOT NULL", msisdn); n != 0 {
		t.Fatalf("an account row: %d", n)
	}
	if _, err := s.MO.MORoutes(ctx); err != nil {
		t.Fatalf("the MO rules with the opt-out switch: %v", err)
	}
}

func itoa(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

package provision

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

// The console's door to the bulk campaign settings (campaign.go has the
// rules): an account's Campaigns tab and its company opt-out switch, a
// company's campaign approval level and its credit limit. Each write moves
// the row's updated_at and writes an audit row naming the field, as the
// Admin API does, so a portal form opened before refuses to save over it.
// A store without config/0195 or 0196 is refused in words.

// ── an account's Campaigns tab ──────────────────────────────────────────────

// AccountCampaign is an account's Campaigns tab and opt-out switch as the
// console shows them.
type AccountCampaign struct {
	Have          bool                 // the store has config/0195
	Stored        string               // campaign_config as stored ("" = NULL)
	Config        model.CampaignConfig // with the defaults filled
	OptOutCompany bool
}

// GetAccountCampaign reads an account's Campaigns tab.
func (s Store) GetAccountCampaign(ctx context.Context, id int64) (AccountCampaign, error) {
	raw, opt, have, err := s.DB.AccountCampaign(ctx, id)
	if errors.Is(err, dal.ErrNoRows) {
		return AccountCampaign{}, refusef("there is no account #%d", id)
	}
	if err != nil {
		return AccountCampaign{}, fmt.Errorf("read account %d's campaign settings: %w", id, err)
	}
	a := AccountCampaign{Have: have, OptOutCompany: opt}
	if raw.Valid {
		a.Stored = raw.String
	}
	a.Config, _ = model.CampaignConfigOf(a.Stored) // a hand-made row reads as its defaults
	return a, nil
}

// CampaignFields are the Campaigns tab's settings, one at a time, and the
// opt-out switch, as the console offers them.
func CampaignFields() []Field {
	return []Field{
		{Key: "pay_sources", Label: "Pay sources", Kind: "text",
			Hint: `what a campaign may be paid from, separated by commas: "balance", "bundle" or "balance, bundle". "default" = both`},
		{Key: "bundle_expiry", Label: "When a bundle expires", Kind: "choice", Choices: model.CampaignBundleExpiries,
			Hint: "keep = the units held for a campaign stay valid; pause = the campaign pauses, its maker picks again and it is approved again; refuse = it cannot be scheduled past the bundle's expiry"},
		{Key: "tps", Label: "Campaign messages a second", Kind: "text",
			Hint: `how fast the account's campaigns send, all together: 1 to 2000. "default" = 50`},
		{Key: "prep_pause_days", Label: "Paused prepare expires (days)", Kind: "text",
			Hint: `a prepare paused because the balance ran out fails after this many days: 1 to 30. "default" = 3`},
		{Key: "validity_hours", Label: "Validity (hours)", Kind: "text",
			Hint: `a row not sent this many hours after its time is dropped and refunded: 1 to 720. "default" = 24`},
		{Key: "push_receipts", Label: "Push campaign receipts", Kind: "bool",
			Hint: "yes = receipts of campaign messages go to the account's DLR channel (bind or webhook) like any receipt; no = they are recorded and shown, not pushed"},
		{Key: "max_running", Label: "Most campaigns at once", Kind: "text",
			Hint: `the most of the account's campaigns that send at the same time: 1 to 50. "default" = 2`},
		{Key: "approval_expiry_days", Label: "Approval expires (days)", Kind: "text",
			Hint: `an approved campaign not started this many days after goes back for approval: 1 to 90. "default" = 7`},
		{Key: "quiet_window", Label: "Campaign quiet window", Kind: "text",
			Hint: `campaigns do not send between these times of the company's time zone, e.g. 21:00-08:00 (it may wrap midnight); empty or "none" = no window. Live traffic keeps the account's own quiet hours`},
		{Key: "opt_out_company", Label: "STOP blocks for the whole company", Kind: "bool",
			Hint: "yes = a recipient's STOP blocks the number for every account of the company (a company block, source unsub); no = for this account only"},
		// Last, so the numbers of the settings above stay (house rule).
		{Key: "message_sources", Label: "Message from", Kind: "text",
			Hint: `where a campaign's message may come from, separated by commas: "typed" (text typed in the campaign), "column" (a column of its file, or a field of its contacts), "template" (an approved template). "default" = all three`},
	}
}

// CampaignValue is an account's value of one CampaignFields key, as a person
// reads it.
func CampaignValue(a AccountCampaign, key string) string {
	c := a.Config
	switch key {
	case "pay_sources":
		return strings.Join(c.PaySources, ", ")
	case "message_sources":
		return strings.Join(c.MessageSources, ", ")
	case "bundle_expiry":
		return c.BundleExpiry
	case "tps":
		return strconv.Itoa(c.TPS)
	case "prep_pause_days":
		return strconv.Itoa(c.PrepPauseDays)
	case "validity_hours":
		return strconv.Itoa(c.ValidityHours)
	case "push_receipts":
		return yesNoWord(c.PushReceipts)
	case "max_running":
		return strconv.Itoa(c.MaxRunning)
	case "approval_expiry_days":
		return strconv.Itoa(c.ApprovalExpiryDays)
	case "quiet_window":
		if c.QuietWindow == "" {
			return "none"
		}
		return c.QuietWindow
	case "opt_out_company":
		return yesNoWord(a.OptOutCompany)
	}
	return ""
}

func yesNoWord(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

// campaignAnswer turns what a person typed for one Campaigns tab key into
// the JSON the rule judges: "default" = null (the key's default); a list of
// words for pay_sources; a number when it reads as one (else the text, which
// the rule refuses in its own words); yes/no for push_receipts.
func campaignAnswer(key, value string) json.RawMessage {
	v := strings.TrimSpace(value)
	if strings.EqualFold(v, "default") {
		return json.RawMessage("null")
	}
	var out any = v
	switch key {
	case "pay_sources", "message_sources":
		list := []string{}
		for _, p := range strings.Split(v, ",") {
			if p = strings.TrimSpace(p); p != "" {
				list = append(list, p)
			}
		}
		out = list
	case "push_receipts":
		out = truthy(v)
	case "quiet_window":
		if strings.EqualFold(v, "none") {
			out = ""
		}
	case "bundle_expiry":
	default:
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			out = n
		}
	}
	b, _ := json.Marshal(out)
	return b
}

// SetCampaignSetting changes one setting of an account's Campaigns tab (or
// its opt-out switch), judged by CleanCampaignConfig on the tab as it would
// be. Unchanged = nothing written.
func (s Store) SetCampaignSetting(ctx context.Context, id int64, key, value string) error {
	cur, err := s.GetAccount(ctx, id)
	if err != nil {
		return err
	}
	a, err := s.GetAccountCampaign(ctx, id)
	if err != nil {
		return err
	}
	if !a.Have {
		return refusef("this database has no campaign settings yet (config/0195): run the migrations first")
	}
	if key == "opt_out_company" {
		on, _, err := CleanOptOutCompany(json.RawMessage(strconv.FormatBool(truthy(value))))
		if err != nil {
			return err
		}
		if (on == 1) == a.OptOutCompany {
			return nil
		}
		if err := s.DB.SetAccountOptOutCompany(ctx, id, on); err != nil {
			return fmt.Errorf("update account %d: %w", id, err)
		}
		return s.accountAudit(ctx, cur, "opt_out_company", boolInt(a.OptOutCompany), on)
	}
	if indexOfWord(model.CampaignConfigKeys, key) < 0 {
		return refusef("%q is not a campaign setting", key)
	}
	// The tab as it would be: what is stored, this key replaced (null drops
	// it). A stored row the rule now refuses is cleaned too: only its keys
	// that read are kept (as the gateway reads them).
	keys, vals := []string{}, map[string]json.RawMessage{}
	if a.Stored != "" {
		if k, v, ok := orderedKeys(json.RawMessage(a.Stored)); ok {
			keys, vals = k, v
		}
	}
	if _, ok := vals[key]; !ok {
		keys = append(keys, key)
	}
	vals[key] = campaignAnswer(key, value)
	var next []byte
	{
		var b strings.Builder
		b.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			kb, _ := json.Marshal(k)
			b.Write(kb)
			b.WriteByte(':')
			b.Write(vals[k])
		}
		b.WriteByte('}')
		next = []byte(b.String())
	}
	stored, _, err := CleanCampaignConfig(next)
	if err != nil {
		return err
	}
	if string(stored) == a.Stored {
		return nil
	}
	nv := dal.NullString{String: string(stored), Valid: stored != nil}
	if err := s.DB.SetAccountCampaignConfig(ctx, id, nv); err != nil {
		return fmt.Errorf("update account %d: %w", id, err)
	}
	return s.accountAudit(ctx, cur, "campaign_config", rawOrNull(a.Stored), rawOrNull(string(stored)))
}

// rawOrNull is a stored JSON text as JSON in an audit row ("" = null).
func rawOrNull(s string) json.RawMessage {
	if s == "" || !json.Valid([]byte(s)) {
		return json.RawMessage("null")
	}
	return json.RawMessage(s)
}

func indexOfWord(list []string, s string) int {
	for i, x := range list {
		if x == s {
			return i
		}
	}
	return -1
}

// accountAudit is the accounts.update row naming one field.
func (s Store) accountAudit(ctx context.Context, cur AccountDetail, field string, before, after any) error {
	company, e := s.DB.CompanyName(ctx, cur.CompanyID)
	if e != nil && !errors.Is(e, dal.ErrNoRows) {
		return fmt.Errorf("read company %d: %w", cur.CompanyID, e)
	}
	return s.audit(ctx, auditEntry{
		Action: "accounts.update", Entity: "account", Feature: "accounts", EntityID: cur.ID,
		AccountID: cur.ID, CompanyID: cur.CompanyID, CompanyName: company,
		Label:   cur.Username,
		Summary: "Updated account " + cur.Username + " from the console",
		Detail:  map[string]any{"fields": []string{field}},
		Before:  map[string]any{field: before},
		After:   map[string]any{field: after},
	})
}

// ── a company's campaign approval and credit limit ──────────────────────────

// The company keys these settings are changed by (UpdateCompany).
var companyCampaignKeys = map[string]bool{
	"campaign_approval": true, "credit_limit_on": true, "credit_limit": true,
	"credit_on_limit": true, "credit_warn_pct": true,
}

// companyCampaignFields are the company settings of bulk campaigns, last on
// the company's menu so the numbers of the settings above stay.
func companyCampaignFields() []Field {
	return []Field{
		{Key: "campaign_approval", Label: "Campaign approval", Kind: "choice", Choices: CampaignApprovalLevels,
			Hint: "who approves its bulk campaigns: NONE = approved when submitted; COMPANY = the company only; ADMIN = an admin only (the default); ADMIN_OR_COMPANY = either; ADMIN_AND_COMPANY = one of each. The maker may approve"},
		{Key: "credit_limit_on", Label: "Credit limit", Kind: "choice", Choices: []string{"off", "on"},
			Hint: "postpaid only: on = its charges are counted against the limit below, live traffic and campaigns alike"},
		{Key: "credit_limit", Label: "Credit limit amount", Kind: "text",
			Hint: "in the company's currency, like 2500 or 2500.75; above 0 while the limit is on"},
		{Key: "credit_on_limit", Label: "At the limit", Kind: "choice", Choices: []string{model.CreditWarn, model.CreditStop},
			Hint: "warn = operators are told and messages still go; stop = its messages are refused (402 CREDIT_LIMIT) until the count is reset or the limit raised"},
		{Key: "credit_warn_pct", Label: "Warn at (%)", Kind: "int",
			Hint: "operators are told once when the count passes this share of the limit (1 to 100), and once at 100%"},
	}
}

// companyCampaignValue is a company's value of one of those keys.
// A store without config/0196 reads as the columns' defaults (Enter keeps
// them; a change is refused in words).
func companyCampaignValue(d CompanyDetail, key string) string {
	c := d.CampaignCredit
	if !d.HasCampaignCredit {
		c = dal.CompanyCreditRow{CampaignApproval: DefaultCampaignApproval, OnLimit: model.CreditWarn, WarnPct: 80}
	}
	switch key {
	case "campaign_approval":
		if c.CampaignApproval == "" {
			return DefaultCampaignApproval
		}
		return c.CampaignApproval
	case "credit_limit_on":
		if c.LimitOn {
			return "on"
		}
		return "off"
	case "credit_limit":
		return FormatCurrencyMicro(c.LimitMicro)
	case "credit_on_limit":
		if c.OnLimit == "" {
			return model.CreditWarn
		}
		return c.OnLimit
	case "credit_warn_pct":
		return strconv.Itoa(c.WarnPct)
	}
	return ""
}

// setCompanyCampaign changes one of companyCampaignKeys: the rules of
// campaign.go, one column written, a companies.update audit row, and for the
// credit limit a credit_history row (on, off, raise, limit).
func (s Store) setCompanyCampaign(ctx context.Context, cur CompanyDetail, key, value string) (bool, error) {
	if !cur.HasCampaignCredit {
		return false, refusef("this database has no campaign or credit limit settings yet (config/0196): run the migrations first")
	}
	c := cur.CampaignCredit
	if key == "campaign_approval" {
		// A company we buy from sends nothing through the gateway, so it has
		// no campaigns (as template_approval).
		if strings.EqualFold(cur.Type, "buying") {
			return false, refusef("%s is a company we buy from: it sends nothing through the gateway, so it has no campaigns to approve", cur.Name)
		}
		raw, _ := json.Marshal(value)
		lvl, isGiven, err := CleanCampaignApproval(raw)
		if err != nil {
			return false, err
		}
		was := companyCampaignValue(cur, key)
		if !isGiven || lvl == was {
			return false, nil
		}
		if err := s.DB.SetCompanyColumn(ctx, cur.ID, "campaign_approval", dal.NullString{String: lvl, Valid: true}); err != nil {
			return false, fmt.Errorf("update company %d: %w", cur.ID, err)
		}
		return true, s.audit(ctx, companyUpdateAudit(cur, cur.Name, "campaign_approval", was, lvl))
	}
	existing := CreditLimitValues{On: c.LimitOn, LimitMicro: c.LimitMicro, OnLimit: c.OnLimit, WarnPct: c.WarnPct}
	body := map[string]json.RawMessage{}
	v := strings.TrimSpace(value)
	switch key {
	case "credit_limit_on":
		on := strings.EqualFold(v, "on") || truthy(v)
		if !on && !strings.EqualFold(v, "off") && !isNoWord(v) {
			return false, refuseField(CLFieldOn, "credit_limit_on must be true or false")
		}
		body["credit_limit_on"] = json.RawMessage(strconv.FormatBool(on))
	case "credit_limit":
		n, err := ParseCurrencyMicro(v)
		if err != nil {
			return false, err
		}
		body["credit_limit_micro"] = json.RawMessage(strconv.FormatInt(n, 10))
	case "credit_on_limit":
		b, _ := json.Marshal(v)
		body["credit_on_limit"] = b
	case "credit_warn_pct":
		if _, err := strconv.Atoi(v); err != nil {
			b, _ := json.Marshal(v) // the rule refuses text in its own words
			body["credit_warn_pct"] = b
		} else {
			body["credit_warn_pct"] = json.RawMessage(v)
		}
	}
	ch, err := CleanCreditLimit(cur.Prepaid, existing, body)
	if err != nil {
		return false, err
	}
	var col, kind string
	var before, now any
	var hb, ha int64
	switch {
	case ch.On != nil:
		if *ch.On == existing.On {
			return false, nil
		}
		col, before, now = "credit_limit_on", boolInt(existing.On), boolInt(*ch.On)
		kind, hb, ha = dal.CreditOff, existing.LimitMicro, existing.LimitMicro
		if *ch.On {
			kind = dal.CreditOn
		}
	case ch.LimitMicro != nil:
		if *ch.LimitMicro == existing.LimitMicro {
			return false, nil
		}
		col, before, now = "credit_limit_micro", existing.LimitMicro, *ch.LimitMicro
		kind, hb, ha = dal.CreditLimit, existing.LimitMicro, *ch.LimitMicro
		if *ch.LimitMicro > existing.LimitMicro {
			kind = dal.CreditRaise
		}
	case ch.OnLimit != nil:
		if *ch.OnLimit == existing.OnLimit {
			return false, nil
		}
		col, before, now = "credit_on_limit", existing.OnLimit, *ch.OnLimit
	case ch.WarnPct != nil:
		if *ch.WarnPct == existing.WarnPct {
			return false, nil
		}
		col, before, now = "credit_warn_pct", existing.WarnPct, *ch.WarnPct
	default:
		return false, nil
	}
	if err := s.DB.SetCompanyColumn(ctx, cur.ID, col, dal.NullString{String: fmt.Sprint(now), Valid: true}); err != nil {
		return false, fmt.Errorf("update company %d: %w", cur.ID, err)
	}
	if kind != "" {
		if err := s.DB.InsertCreditHistory(ctx, dal.CreditHistoryRow{Company: cur.ID, Kind: kind,
			BeforeMicro: hb, AfterMicro: ha, Note: "from the console"}); err != nil {
			return true, fmt.Errorf("saved, but the credit history row could not be written: %w", err)
		}
	}
	return true, s.audit(ctx, companyUpdateAudit(cur, cur.Name, col, before, now))
}

// isNoWord is a "no" a person may type for off.
func isNoWord(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "n", "no", "false", "0":
		return true
	}
	return false
}

package provision

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/yakugate/yakugate/internal/model"
)

// Bulk campaigns: the rules of an account's Campaigns tab, its company
// opt-out switch, a company's campaign approval level and its credit limit
// (Saleem, 19 Nov 2026; config/0195, config/0196; the build spec's section 3).
//
// ONE RULE AT BOTH DOORS: the Admin API's twins are
// p13-backend/src/services/campaignConfig.js (cleanCampaignConfig,
// cleanOptOutCompany), creditLimit.js (cleanCreditLimit) and
// campaignApproval.js (cleanLevel). Both read the shared cases in
// sqa/e2e/shared/campaign-config-vectors.json, credit-limit-vectors.json and
// campaign-approval-vectors.json. Change together.
//
// Each rule takes the value as the JSON it would come in (the Admin API's
// body): nil = not given. The console builds that JSON from what a person
// typed (campaign_store.go).

// The fields a refusal of these rules names.
const (
	CCFieldCampaignConfig   SenderMasterField = "campaign_config"
	CCFieldOptOutCompany    SenderMasterField = "opt_out_company"
	CCFieldCampaignApproval SenderMasterField = "campaign_approval"
	CLFieldOn               SenderMasterField = "credit_limit_on"
	CLFieldLimit            SenderMasterField = "credit_limit_micro"
	CLFieldOnLimit          SenderMasterField = "credit_on_limit"
	CLFieldWarnPct          SenderMasterField = "credit_warn_pct"
)

// refuseField is a refusal naming field, saying msg.
func refuseField(field SenderMasterField, format string, a ...any) error {
	return SenderMasterRefusal{Field: field, Err: refusef(format, a...)}
}

// given says raw holds a value: not absent, not JSON null.
func given(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) > 0 && !bytes.Equal(t, []byte("null"))
}

// wholeNumber reads raw as a JSON number with no fraction (100.0 counts)
// from min to max; ok=false for text, true, a list, a fraction or one out of
// range.
func wholeNumber(raw json.RawMessage, min, max int64) (int64, bool) {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || !(t[0] == '-' || (t[0] >= '0' && t[0] <= '9')) {
		return 0, false
	}
	f, err := strconv.ParseFloat(string(t), 64)
	if err != nil || math.IsInf(f, 0) || f != math.Trunc(f) || f < float64(min) || f > float64(max) {
		return 0, false
	}
	return int64(f), true
}

// switchValue reads raw as a switch: true / false or the numbers 1 / 0.
func switchValue(raw json.RawMessage) (bool, bool) {
	switch t := string(bytes.TrimSpace(raw)); t {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	if n, ok := wholeNumber(raw, 0, 1); ok {
		return n == 1, true
	}
	return false, false
}

// textValue reads raw as a JSON string.
func textValue(raw json.RawMessage) (string, bool) {
	var s string
	if json.Unmarshal(bytes.TrimSpace(raw), &s) != nil {
		return "", false
	}
	return s, true
}

// ── the Campaigns tab ───────────────────────────────────────────────────────

// orderedKeys reads raw as one JSON object, keeping its keys in the order
// written (a key named twice keeps its first place and its last value, as
// JSON.parse does). ok=false when raw is not an object.
func orderedKeys(raw json.RawMessage) (keys []string, vals map[string]json.RawMessage, ok bool) {
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(raw)))
	tok, err := dec.Token()
	if d, isDelim := tok.(json.Delim); err != nil || !isDelim || d != '{' {
		return nil, nil, false
	}
	vals = map[string]json.RawMessage{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, nil, false
		}
		k, _ := kt.(string)
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, nil, false
		}
		if _, seen := vals[k]; !seen {
			keys = append(keys, k)
		}
		vals[k] = v
	}
	if _, err := dec.Token(); err != nil {
		return nil, nil, false
	}
	return keys, vals, true
}

// CleanCampaignConfig judges an account's Campaigns tab as saved
// (sms_service_config.campaign_config). raw is the value given: nil (not
// given) answers given=false — on an update the stored value is kept, on a
// create NULL is stored. JSON null, an empty object or an object whose every
// key is null answers stored=nil: NULL, every setting at its default.
// Otherwise stored is the cleaned object, its keys in model.CampaignConfigKeys
// order (words trimmed and lower-cased, a pay source once, numbers whole).
// A refusal names the field ("campaign_config" or "campaign_config.<key>").
func CleanCampaignConfig(raw json.RawMessage) (stored []byte, isGiven bool, err error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, false, nil
	}
	if !given(raw) {
		return nil, true, nil
	}
	keys, vals, ok := orderedKeys(raw)
	if !ok {
		return nil, true, refuseField(CCFieldCampaignConfig, "campaign_config must be an object")
	}
	clean := map[string]any{}
	for _, k := range keys {
		v := vals[k]
		field := SenderMasterField("campaign_config." + k)
		known := false
		for _, kk := range model.CampaignConfigKeys {
			if kk == k {
				known = true
				break
			}
		}
		if !known {
			return nil, true, refuseField(field, "campaign_config.%s is not a campaign setting", k)
		}
		if !given(v) {
			continue // null: its default
		}
		switch k {
		case "pay_sources":
			var list []json.RawMessage
			msg := "campaign_config.pay_sources must be a non-empty list of " + strings.Join(model.CampaignPaySources, ", ")
			if json.Unmarshal(v, &list) != nil || len(list) == 0 {
				return nil, true, refuseField(field, "%s", msg)
			}
			out := []string{}
			for _, e := range list {
				s, ok := textValue(e)
				s = strings.ToLower(strings.TrimSpace(s))
				if !ok || (s != model.CampaignPayBalance && s != model.CampaignPayBundle) {
					return nil, true, refuseField(field, "%s", msg)
				}
				if !containsWord(out, s) {
					out = append(out, s)
				}
			}
			clean[k] = out
		case "message_sources":
			var list []json.RawMessage
			msg := "campaign_config.message_sources must be a non-empty list of " + strings.Join(model.CampaignMessageSources, ", ")
			if json.Unmarshal(v, &list) != nil || len(list) == 0 {
				return nil, true, refuseField(field, "%s", msg)
			}
			out := []string{}
			for _, e := range list {
				s, ok := textValue(e)
				s = strings.ToLower(strings.TrimSpace(s))
				if !ok || !containsWord(model.CampaignMessageSources, s) {
					return nil, true, refuseField(field, "%s", msg)
				}
				if !containsWord(out, s) {
					out = append(out, s)
				}
			}
			clean[k] = out
		case "bundle_expiry":
			s, ok := textValue(v)
			s = strings.ToLower(strings.TrimSpace(s))
			if !ok || !containsWord(model.CampaignBundleExpiries, s) {
				return nil, true, refuseField(field, "campaign_config.bundle_expiry must be one of %s",
					strings.Join(model.CampaignBundleExpiries, ", "))
			}
			clean[k] = s
		case "push_receipts":
			b := bytes.TrimSpace(v)
			if !bytes.Equal(b, []byte("true")) && !bytes.Equal(b, []byte("false")) {
				return nil, true, refuseField(field, "campaign_config.push_receipts must be true or false")
			}
			clean[k] = bytes.Equal(b, []byte("true"))
		case "quiet_window":
			s, ok := textValue(v)
			s = strings.TrimSpace(s)
			if ok && s != "" {
				_, _, ok = model.ParseQuietWindow(s)
			}
			if !ok {
				return nil, true, refuseField(field, "campaign_config.quiet_window must be HH:MM-HH:MM or empty")
			}
			clean[k] = s
		default:
			r := model.CampaignRanges[k]
			n, ok := wholeNumber(v, int64(r.Min), int64(r.Max))
			if !ok {
				return nil, true, refuseField(field, "campaign_config.%s must be a whole number from %d to %d", k, r.Min, r.Max)
			}
			clean[k] = n
		}
	}
	if len(clean) == 0 {
		return nil, true, nil
	}
	return campaignJSON(clean), true, nil
}

// campaignJSON writes a cleaned Campaigns tab as compact JSON, its keys in
// model.CampaignConfigKeys order (the Admin API writes the same text).
func campaignJSON(clean map[string]any) []byte {
	var b bytes.Buffer
	b.WriteByte('{')
	first := true
	for _, k := range model.CampaignConfigKeys {
		v, ok := clean[k]
		if !ok {
			continue
		}
		if !first {
			b.WriteByte(',')
		}
		first = false
		kb, _ := json.Marshal(k)
		vb, _ := json.Marshal(v)
		b.Write(kb)
		b.WriteByte(':')
		b.Write(vb)
	}
	b.WriteByte('}')
	return b.Bytes()
}

func containsWord(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// CleanOptOutCompany judges sms_service_config.opt_out_company: true / false
// or 1 / 0, stored as 1 / 0. Not given (nil or JSON null): given=false (an
// update keeps it, a create stores 0). Anything else is refused.
func CleanOptOutCompany(raw json.RawMessage) (stored int, isGiven bool, err error) {
	if !given(raw) {
		return 0, false, nil
	}
	on, ok := switchValue(raw)
	if !ok {
		return 0, true, refuseField(CCFieldOptOutCompany, "opt_out_company must be true or false")
	}
	return boolInt(on), true, nil
}

// ── who approves a company's campaigns ──────────────────────────────────────

// CampaignApprovalLevels are the five levels, as the template levels.
var CampaignApprovalLevels = TemplateApprovalLevels

// DefaultCampaignApproval is the level a company has until one is chosen.
const DefaultCampaignApproval = "ADMIN"

// approvalRun is a run of spaces, hyphens and underscores: one underscore.
var approvalRun = regexp.MustCompile(`[\s\-_]+`)

// CleanCampaignApproval judges companies.campaign_approval: text only,
// trimmed, upper-cased, each run of spaces, hyphens and underscores one
// underscore, then one of CampaignApprovalLevels. Not given (nil, JSON null,
// empty text): given=false (an update keeps it, a create stores ADMIN).
func CleanCampaignApproval(raw json.RawMessage) (level string, isGiven bool, err error) {
	if !given(raw) {
		return "", false, nil
	}
	s, ok := textValue(raw)
	if ok {
		s = strings.TrimSpace(s)
		if s == "" {
			return "", false, nil
		}
		s = approvalRun.ReplaceAllString(strings.ToUpper(s), "_")
		for _, l := range CampaignApprovalLevels {
			if s == l {
				return l, true, nil
			}
		}
	}
	return "", true, refuseField(CCFieldCampaignApproval, "campaign_approval must be one of %s",
		strings.Join(CampaignApprovalLevels, ", "))
}

// ── a company's credit limit ────────────────────────────────────────────────

// MaxCreditLimitMicro is the highest credit limit: 1e15 millionths (a
// thousand million of the company's currency).
const MaxCreditLimitMicro int64 = 1_000_000_000_000_000

// CreditLimitValues are a company's credit limit columns as stored.
type CreditLimitValues struct {
	On         bool
	LimitMicro int64
	OnLimit    string // stop | warn
	WarnPct    int
}

// CreditLimitChange is what a save writes: only the columns given (nil =
// not written). credit_used_micro is never written by a save.
type CreditLimitChange struct {
	On         *bool
	LimitMicro *int64
	OnLimit    *string
	WarnPct    *int
}

// Empty says nothing is written.
func (c CreditLimitChange) Empty() bool {
	return c.On == nil && c.LimitMicro == nil && c.OnLimit == nil && c.WarnPct == nil
}

// After is existing with the change applied.
func (c CreditLimitChange) After(existing CreditLimitValues) CreditLimitValues {
	v := existing
	if c.On != nil {
		v.On = *c.On
	}
	if c.LimitMicro != nil {
		v.LimitMicro = *c.LimitMicro
	}
	if c.OnLimit != nil {
		v.OnLimit = *c.OnLimit
	}
	if c.WarnPct != nil {
		v.WarnPct = *c.WarnPct
	}
	return v
}

// CleanCreditLimit judges a save of a company's credit limit. body holds the
// fields as given (credit_limit_on, credit_limit_micro, credit_on_limit,
// credit_warn_pct; a missing or null field is not given). Checks in this
// order: each field; then a prepaid company's limit cannot be on; then a
// limit that is on must be above 0 — both on the values after the save.
func CleanCreditLimit(prepaid bool, existing CreditLimitValues, body map[string]json.RawMessage) (CreditLimitChange, error) {
	var c CreditLimitChange
	if v, ok := body["credit_limit_on"]; ok && given(v) {
		on, ok := switchValue(v)
		if !ok {
			return c, refuseField(CLFieldOn, "credit_limit_on must be true or false")
		}
		c.On = &on
	}
	if v, ok := body["credit_limit_micro"]; ok && given(v) {
		n, ok := wholeNumber(v, 0, MaxCreditLimitMicro)
		if !ok {
			return c, refuseField(CLFieldLimit, "credit_limit_micro must be a whole number from 0 to %d", MaxCreditLimitMicro)
		}
		c.LimitMicro = &n
	}
	if v, ok := body["credit_on_limit"]; ok && given(v) {
		s, ok := textValue(v)
		s = strings.ToLower(strings.TrimSpace(s))
		if !ok || (s != model.CreditStop && s != model.CreditWarn) {
			return c, refuseField(CLFieldOnLimit, "credit_on_limit must be one of %s, %s", model.CreditStop, model.CreditWarn)
		}
		c.OnLimit = &s
	}
	if v, ok := body["credit_warn_pct"]; ok && given(v) {
		n, ok := wholeNumber(v, 1, 100)
		if !ok {
			return c, refuseField(CLFieldWarnPct, "credit_warn_pct must be a whole number from 1 to 100")
		}
		p := int(n)
		c.WarnPct = &p
	}
	after := c.After(existing)
	if prepaid && after.On {
		return CreditLimitChange{}, refuseField(CLFieldOn, "the credit limit is for postpaid companies only")
	}
	if after.On && after.LimitMicro <= 0 {
		return CreditLimitChange{}, refuseField(CLFieldLimit, "credit_limit_micro must be above 0 when the credit limit is on")
	}
	return c, nil
}

// creditScale is millionths in one unit of the currency.
const creditScale = 1_000_000

// ParseCurrencyMicro reads an amount of a currency as a person types it
// ("2500", "2500.75", "1,000") into millionths; at most six decimals.
func ParseCurrencyMicro(v string) (int64, error) {
	s := strings.ReplaceAll(strings.TrimSpace(v), ",", "")
	whole, frac, _ := strings.Cut(s, ".")
	if whole == "" || len(frac) > 6 || strings.ContainsAny(whole, "+-") {
		return 0, refusef("%q: an amount like 2500 or 2500.75 (at most six decimals)", v)
	}
	w, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || w > MaxCreditLimitMicro/creditScale {
		return 0, refusef("%q: an amount like 2500 or 2500.75, at most %d", v, MaxCreditLimitMicro/creditScale)
	}
	var f int64
	if frac != "" {
		if f, err = strconv.ParseInt((frac + "000000")[:6], 10, 64); err != nil || strings.ContainsAny(frac, "+-") {
			return 0, refusef("%q: an amount like 2500 or 2500.75 (at most six decimals)", v)
		}
	}
	return w*creditScale + f, nil
}

// FormatCurrencyMicro is millionths as a person reads them: 2500.75.
func FormatCurrencyMicro(micro int64) string {
	sign := ""
	if micro < 0 {
		sign, micro = "-", -micro
	}
	s := fmt.Sprintf("%s%d.%06d", sign, micro/creditScale, micro%creditScale)
	s = strings.TrimRight(s, "0")
	return strings.TrimSuffix(s, ".")
}

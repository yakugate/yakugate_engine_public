package model

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
)

// An account's Campaigns tab (bulk campaigns, Saleem 19 Nov 2026;
// sms_service_config.campaign_config, config/0195): how the account's bulk
// campaigns are paid, paced and told. Stored as a JSON object of the keys
// below (NULL or a key left out = its default); the gateway reads it with the
// defaults filled (CampaignConfigOf). The rule that cleans what is saved is
// provision.CleanCampaignConfig (the console) and the Admin API's
// services/campaignConfig.js — both read sqa/e2e/shared/campaign-config-vectors.json.
//
// A core contract: refdata reads it into Account.Campaign, the bulk roles pace
// and judge by it, the receipt path reads PushReceipts.

// The keys of campaign_config, in the order they are stored.
var CampaignConfigKeys = []string{
	"pay_sources", "bundle_expiry", "tps", "prep_pause_days", "validity_hours",
	"push_receipts", "max_running", "approval_expiry_days", "quiet_window",
	"message_sources",
}

// The pay sources of a campaign.
const (
	CampaignPayBalance = "balance"
	CampaignPayBundle  = "bundle"
)

// CampaignPaySources are the pay sources a campaign may use, in order.
var CampaignPaySources = []string{CampaignPayBalance, CampaignPayBundle}

// Where a campaign's message may come from (message_sources, Saleem 23 Nov
// 2026: "which feature to allow to a specific client"): text typed in the
// campaign, a column of its file (or a field of its contacts), or an
// approved template.
const (
	CampaignMessageTyped    = "typed"
	CampaignMessageColumn   = "column"
	CampaignMessageTemplate = "template"
)

// CampaignMessageSources are the message_sources words, in order.
var CampaignMessageSources = []string{CampaignMessageTyped, CampaignMessageColumn, CampaignMessageTemplate}

// What happens to a campaign paid by a bundle that expires before it ends.
const (
	CampaignBundleKeep   = "keep"   // the units held stay valid
	CampaignBundlePause  = "pause"  // the campaign pauses; the creator picks again, approval again
	CampaignBundleRefuse = "refuse" // no schedule past the bundle's expiry
)

// CampaignBundleExpiries are the bundle_expiry words, in order.
var CampaignBundleExpiries = []string{CampaignBundleKeep, CampaignBundlePause, CampaignBundleRefuse}

// CampaignRange is the lowest and highest of a whole-number setting.
type CampaignRange struct{ Min, Max int }

// CampaignRanges are the limits of the whole-number settings.
var CampaignRanges = map[string]CampaignRange{
	"tps":                  {1, 2000},
	"prep_pause_days":      {1, 30},
	"validity_hours":       {1, 720},
	"max_running":          {1, 50},
	"approval_expiry_days": {1, 90},
}

// CampaignConfig is an account's Campaigns tab with every default filled.
type CampaignConfig struct {
	PaySources         []string // a non-empty subset of balance, bundle
	BundleExpiry       string   // keep | pause | refuse
	TPS                int      // the account's campaign messages a second, 1..2000
	PrepPauseDays      int      // a prepare paused for money fails after this many days, 1..30
	ValidityHours      int      // a row not sent this long after its slot is dropped, 1..720
	PushReceipts       bool     // receipts of campaign messages go to the account's DLR channel
	MaxRunning         int      // the most campaigns of the account sending at once, 1..50
	ApprovalExpiryDays int      // an approval not started this long after goes back for approval, 1..90
	// QuietWindow is "HH:MM-HH:MM" in the company's time zone (it may wrap
	// midnight), or "" for none. QuietStartMin and QuietEndMin are its two
	// ends in minutes after midnight; both -1 when there is none.
	QuietWindow                string
	QuietStartMin, QuietEndMin int
	// MessageSources: a non-empty subset of typed, column, template — where
	// a campaign of the account may take its message from. The Admin API
	// refuses a campaign whose message comes from another (the only door
	// that makes campaigns); the gateway does not judge it again.
	MessageSources []string
}

// DefaultCampaignConfig is the Campaigns tab of an account that set nothing.
func DefaultCampaignConfig() CampaignConfig {
	return CampaignConfig{
		PaySources:         []string{CampaignPayBalance, CampaignPayBundle},
		BundleExpiry:       CampaignBundleKeep,
		TPS:                50,
		PrepPauseDays:      3,
		ValidityHours:      24,
		PushReceipts:       false,
		MaxRunning:         2,
		ApprovalExpiryDays: 7,
		QuietWindow:        "",
		QuietStartMin:      -1,
		QuietEndMin:        -1,
		MessageSources:     []string{CampaignMessageTyped, CampaignMessageColumn, CampaignMessageTemplate},
	}
}

// AllowsMessage says the account lets a campaign take its message from src
// (typed, column or template).
func (c CampaignConfig) AllowsMessage(src string) bool { return contains(c.MessageSources, src) }

// Pays says the account lets a campaign pay from src (balance or bundle).
func (c CampaignConfig) Pays(src string) bool {
	for _, s := range c.PaySources {
		if s == src {
			return true
		}
	}
	return false
}

// HasQuiet says the account has a campaign quiet window.
func (c CampaignConfig) HasQuiet() bool { return c.QuietStartMin >= 0 && c.QuietEndMin >= 0 }

// InQuiet says minute (minutes after midnight in the company's time zone)
// falls in the quiet window: from its start up to, not including, its end;
// a window whose end is before its start wraps midnight.
func (c CampaignConfig) InQuiet(minute int) bool {
	if !c.HasQuiet() {
		return false
	}
	s, e := c.QuietStartMin, c.QuietEndMin
	if s < e {
		return minute >= s && minute < e
	}
	return minute >= s || minute < e
}

// ParseQuietWindow reads "HH:MM-HH:MM" (each end 00:00..23:59, the two
// different) into its ends in minutes after midnight; ok=false otherwise.
func ParseQuietWindow(s string) (start, end int, ok bool) {
	a, b, found := strings.Cut(s, "-")
	if !found {
		return -1, -1, false
	}
	start, ok1 := hhmm(a)
	end, ok2 := hhmm(b)
	if !ok1 || !ok2 || start == end {
		return -1, -1, false
	}
	return start, end, true
}

// hhmm reads exactly two digits, a colon and two digits: 00:00..23:59.
func hhmm(s string) (int, bool) {
	if len(s) != 5 || s[2] != ':' {
		return 0, false
	}
	for _, i := range []int{0, 1, 3, 4} {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	h := int(s[0]-'0')*10 + int(s[1]-'0')
	m := int(s[3]-'0')*10 + int(s[4]-'0')
	if h > 23 || m > 59 {
		return 0, false
	}
	return h*60 + m, true
}

// CampaignConfigOf reads a stored campaign_config (raw: the column's text;
// "" or "null" = NULL) with the defaults filled. A value it cannot read is
// left at its default and named in the error; the caller logs the error and
// uses the answer, which always holds every setting (the store is written
// only by the two doors' rule, so an error means a hand-made row).
func CampaignConfigOf(raw string) (CampaignConfig, error) {
	c := DefaultCampaignConfig()
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" {
		return c, nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return c, fmt.Errorf("campaign_config is not a JSON object: %w", err)
	}
	var bad []string
	for k, v := range m {
		if string(v) == "null" {
			continue
		}
		if !readCampaignKey(&c, k, v) {
			bad = append(bad, k)
		}
	}
	if len(bad) > 0 {
		return c, fmt.Errorf("campaign_config: %s not read (defaults used)", strings.Join(bad, ", "))
	}
	return c, nil
}

// readCampaignKey sets one stored key on c; false when it cannot be read.
func readCampaignKey(c *CampaignConfig, k string, v json.RawMessage) bool {
	switch k {
	case "pay_sources":
		var list []string
		if json.Unmarshal(v, &list) != nil || len(list) == 0 {
			return false
		}
		var out []string
		for _, s := range list {
			s = strings.ToLower(strings.TrimSpace(s))
			if s != CampaignPayBalance && s != CampaignPayBundle {
				return false
			}
			if !contains(out, s) {
				out = append(out, s)
			}
		}
		c.PaySources = out
	case "message_sources":
		var list []string
		if json.Unmarshal(v, &list) != nil || len(list) == 0 {
			return false
		}
		var out []string
		for _, s := range list {
			s = strings.ToLower(strings.TrimSpace(s))
			if !contains(CampaignMessageSources, s) {
				return false
			}
			if !contains(out, s) {
				out = append(out, s)
			}
		}
		c.MessageSources = out
	case "bundle_expiry":
		var s string
		if json.Unmarshal(v, &s) != nil {
			return false
		}
		s = strings.ToLower(strings.TrimSpace(s))
		if !contains(CampaignBundleExpiries, s) {
			return false
		}
		c.BundleExpiry = s
	case "push_receipts":
		var b bool
		if json.Unmarshal(v, &b) != nil {
			return false
		}
		c.PushReceipts = b
	case "quiet_window":
		var s string
		if json.Unmarshal(v, &s) != nil {
			return false
		}
		s = strings.TrimSpace(s)
		if s == "" {
			c.QuietWindow, c.QuietStartMin, c.QuietEndMin = "", -1, -1
			return true
		}
		a, b, ok := ParseQuietWindow(s)
		if !ok {
			return false
		}
		c.QuietWindow, c.QuietStartMin, c.QuietEndMin = s, a, b
	default:
		r, known := CampaignRanges[k]
		if !known {
			return false
		}
		var f float64
		if json.Unmarshal(v, &f) != nil || f != math.Trunc(f) || f < float64(r.Min) || f > float64(r.Max) {
			return false
		}
		n := int(f)
		switch k {
		case "tps":
			c.TPS = n
		case "prep_pause_days":
			c.PrepPauseDays = n
		case "validity_hours":
			c.ValidityHours = n
		case "max_running":
			c.MaxRunning = n
		case "approval_expiry_days":
			c.ApprovalExpiryDays = n
		}
	}
	return true
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// CreditLimit is a POSTPAID company's credit limit (config/0196; bulk
// campaigns plan, Saleem 19 Nov 2026): its charges are counted, and once the
// count reaches LimitMicro a stop company's messages are refused
// (CREDIT_LIMIT) while a warn company's are not. Operators are warned at
// WarnPct of the limit and at 100%. Amounts in millionths of the company's
// currency. On is false for a prepaid company whatever is stored.
type CreditLimit struct {
	On         bool
	LimitMicro int64
	Stop       bool // credit_on_limit = stop; else warn
	WarnPct    int  // 1..100 (80 by default)
}

// The credit_on_limit words.
const (
	CreditStop = "stop"
	CreditWarn = "warn"
)

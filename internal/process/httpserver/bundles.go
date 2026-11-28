package httpserver

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/senderid"
)

// The SMS bundles' admin endpoints (18 Nov 2026), behind the admin key as
// /admin/balance/credit is. The Admin API calls them; the portal never does.
//
//	POST /admin/bundles/activate {plan_id, company_id, account_id?, payment:
//	     "balance"|"external", payment_ref?, starts_at? (RFC 3339),
//	     rollover?: "lost"|"next"|"extend", rollover_days?, by?,
//	     operators?: ["410", "41001", "410-01", "410/01", {mcc, mnc}],
//	     senders?: ["8558", ...]}
//	     → 200 {bundle, debited, balance_after}
//	     ONE OPEN SUBSCRIPTION PER PLAN PER OWNER (19 Nov 2026): the owner
//	     (the company, or account_id) holding the plan open — an entry
//	     active, used up or queued — is 409 ALREADY_SUBSCRIBED, field
//	     plan_id, bundle_id = the latest entry ("renew it instead"); a
//	     company-wide bundle and an account's own are two owners. Buying no
//	     longer tops anything up (extended_from / moved_units are no longer
//	     answered): rollover "extend" carries the units left into the
//	     bundle's renewal when it expires (none = lost).
//	     operators / senders (19 Nov 2026): the bundle's coverage, set when it
//	     is bought (no longer the plan's); null, absent or [] = any. An Admin
//	     API before 19 Nov sends neither: the bundle covers any network and
//	     sender. 400 BAD_OPERATORS / BAD_SENDERS with "field".
//	     400 bad input / account not of the company, 402 the balance does
//	     not cover the price (prepaid, payment balance), 404 plan or company,
//	     409 plan disabled / currency differs, 503 no bundles here.
//	     auto_renew? (19 Nov 2026): the bundle renews itself when it expires
//	     or is used up; 400 AUTO_RENEW_EXTERNAL (field auto_renew) with a
//	     third-party payment, 400 AUTO_RENEW_POSTPAID (field auto_renew) for
//	     a postpaid company (auto renew is prepaid only).
//	POST /admin/bundles/cancel {bundle_id, reason?, by?} → 200 {bundle,
//	     bundles, cancelled_ids}: cancels the whole SUBSCRIPTION (a bundle
//	     and its renewals, Saleem 19 Nov 2026). bundle_id must be its latest
//	     entry, active or used up; every entry still open (earlier ones a
//	     renewal followed, the latest, a renewal queued on it) ends as
//	     cancelled, units left lost, auto renew off, nothing refunded,
//	     nothing started. bundle = the latest after; bundles = each one
//	     cancelled, oldest first; cancelled_ids their ids. 404; 409
//	     BUNDLE_ENDED (ended already, or its subscription ended); 409
//	     CANCEL_LATEST field bundle_id with cancel_bundle_id (a queued
//	     renewal, or an earlier entry: cancel the latest instead).
//	POST /admin/bundles/renew {bundle_id, payment: "balance"|"external",
//	     payment_ref?, auto_renew?, by?} (19 Nov 2026) → 200 {bundle (status
//	     "queued", or "active" when the bundle was used up already: it
//	     starts at once), debited, balance_after}: the same plan on its
//	     terms now, the bundle's owner, networks, short codes and rollover,
//	     paid now; it starts when the bundle expires or is used up. 400 bad
//	     input / AUTO_RENEW_EXTERNAL / AUTO_RENEW_POSTPAID (auto_renew true
//	     for a postpaid company; left out, a postpaid company's renewal has
//	     it off), 402 short, 404 bundle or plan, 409
//	     BUNDLE_NOT_RENEWABLE (not active or used up) / ALREADY_RENEWED (one
//	     queued renewal at most) / PLAN_DISABLED / CURRENCY_MISMATCH.
//	POST /admin/bundles/auto-renew {bundle_id, auto_renew, by?} → 200
//	     {bundle}: active, used-up or queued bundles paid from the balance
//	     (400 AUTO_RENEW_EXTERNAL) of a prepaid company (on for a postpaid
//	     one: 400 AUTO_RENEW_POSTPAID); on clears a failure recorded and renews a
//	     bundle used up already. 404, 409 BUNDLE_ENDED.
//	GET  /admin/bundles/state?company_id= → 200 {bundles: [... with "left"]}
//
// Every bundle answer carries low_alert_pcts (the "% left" thresholds, 19
// Nov 2026) and alerted_pcts (those the Admin API has told).

// bundleOut is a bundle as the endpoints answer it.
type bundleOut struct {
	ID           int64   `json:"id"`
	PlanID       int64   `json:"plan_id"`
	CompanyID    int64   `json:"company_id"`
	AccountID    int64   `json:"account_id,omitempty"`
	Name         string  `json:"name"`
	MsgType      string  `json:"msg_type"`
	Direction    string  `json:"direction"`
	Operators    any     `json:"operators"`
	Senders      any     `json:"senders"`
	UnitsTotal   int64   `json:"units_total"`
	UnitsUsed    int64   `json:"units_used"`
	BonusUnits   int64   `json:"bonus_units"`
	RolledIn     int64   `json:"rolled_in_units"`
	RolledOut    int64   `json:"rolled_out_units"`
	RolledFrom   int64   `json:"rolled_from_id,omitempty"`
	Left         *int64  `json:"left,omitempty"`
	LeftLive     bool    `json:"left_live,omitempty"`
	EndedLeft    *int64  `json:"ended_left,omitempty"`
	StartsAt     string  `json:"starts_at"`
	ExpiresAt    string  `json:"expires_at"`
	EndedAt      string  `json:"ended_at,omitempty"`
	Status       string  `json:"status"`
	Rollover     string  `json:"rollover"`
	RolloverDays int     `json:"rollover_days"`
	LowAlertPct  int     `json:"low_alert_pct"`
	Payment      string  `json:"payment"`
	PaymentRef   string  `json:"payment_ref,omitempty"`
	Model        string  `json:"billing_model"`
	Price        float64 `json:"price"`
	Currency     string  `json:"currency"`
	CancelReason string  `json:"cancel_reason,omitempty"`
	CreatedBy    string  `json:"created_by,omitempty"`
	// When the bundle was bought (NEWA-F1, 23 Nov 2026: the Admin API's
	// bundle answers carried created_at null).
	CreatedAt string `json:"created_at,omitempty"`
	// Renewing (19 Nov 2026).
	AutoRenew     bool    `json:"auto_renew"`
	RenewOf       *int64  `json:"renew_of_id"`
	RenewedBy     *int64  `json:"renewed_by_id"`
	RenewFailedAt *string `json:"renew_failed_at"`
	RenewError    *string `json:"renew_error"`
	// The "% left" thresholds (19 Nov 2026, config/0193): the bundle's list
	// (a bundle bought before: [low_alert_pct]) and those told already.
	LowAlertPcts []int `json:"low_alert_pcts"`
	AlertedPcts  []int `json:"alerted_pcts"`
}

func bundleJSON(b dal.BundleRow) bundleOut {
	o := bundleOut{ID: b.ID, PlanID: b.PlanID, CompanyID: b.Company, AccountID: b.Account, Name: b.Name,
		MsgType: b.MsgType, Direction: b.Direction, Operators: rawOrNil(b.Operators), Senders: rawOrNil(b.Senders),
		UnitsTotal: b.UnitsTotal, UnitsUsed: b.UnitsUsed, BonusUnits: b.BonusUnits, RolledIn: b.RolledIn,
		RolledOut: b.RolledOut, RolledFrom: b.RolledFrom, StartsAt: rfc(b.StartsAt), ExpiresAt: rfc(b.ExpiresAt),
		EndedAt: rfc(b.EndedAt), Status: b.Status, Rollover: b.Rollover, RolloverDays: b.RolloverDays,
		LowAlertPct: b.LowAlertPct, Payment: b.Payment, PaymentRef: b.PaymentRef, Model: b.Model,
		Price: float64(b.Price) / billing.MicroFactor, Currency: b.Currency, CancelReason: b.CancelReason, CreatedBy: b.CreatedBy,
		CreatedAt: rfc(b.CreatedAt)}
	if b.Ended {
		l := b.EndedLeft
		o.EndedLeft = &l
	}
	o.AutoRenew = b.AutoRenew
	o.LowAlertPcts = dal.AlertPctsOf(b.LowAlertPcts, b.LowAlertPct)
	o.AlertedPcts = b.AlertedPcts
	if o.AlertedPcts == nil {
		o.AlertedPcts = []int{}
	}
	if b.RenewOf != 0 {
		v := b.RenewOf
		o.RenewOf = &v
	}
	if b.RenewedBy != 0 {
		v := b.RenewedBy
		o.RenewedBy = &v
	}
	if !b.RenewFailedAt.IsZero() {
		v, e := rfc(b.RenewFailedAt), b.RenewError
		o.RenewFailedAt, o.RenewError = &v, &e
	}
	return o
}

func rawOrNil(js string) any {
	if js == "" {
		return nil
	}
	return json.RawMessage(js)
}

func rfc(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// bundleRefused answers an activation's or a cancel's refusal.
func bundleRefused(w http.ResponseWriter, err error) {
	if be, ok := billing.IsBundleError(err); ok {
		out := map[string]any{"error": be.Code, "message": be.Msg}
		if be.Field != "" {
			out["field"] = be.Field
		}
		if be.Latest != 0 {
			out["cancel_bundle_id"] = be.Latest
		}
		if be.BundleID != 0 {
			out["bundle_id"] = be.BundleID
		}
		writeJSON(w, be.Status, out)
		return
	}
	writeJSON(w, 502, map[string]string{"error": "BUNDLE_STORE", "message": err.Error()})
}

func (p *Process) handleBundleActivate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "POST only"})
		return
	}
	var in struct {
		PlanID       int64           `json:"plan_id"`
		CompanyID    int64           `json:"company_id"`
		AccountID    int64           `json:"account_id"`
		Payment      string          `json:"payment"`
		PaymentRef   string          `json:"payment_ref"`
		StartsAt     string          `json:"starts_at"`
		Rollover     string          `json:"rollover"`
		RolloverDays *int            `json:"rollover_days"`
		By           string          `json:"by"`
		Operators    json.RawMessage `json:"operators"`
		Senders      json.RawMessage `json:"senders"`
		AutoRenew    bool            `json:"auto_renew"`
	}
	// 64 KiB: up to 500 networks and 500 senders.
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&in); err != nil {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "body must be JSON {plan_id, company_id, payment, ...}"})
		return
	}
	ops, ok := textList(in.Operators, true)
	if !ok {
		writeJSON(w, 400, map[string]string{"error": "BAD_OPERATORS", "field": "operators",
			"message": "operators: give a list of networks (MCC and MNC, such as 41001, or a country's MCC alone), or null for any"})
		return
	}
	senders, ok := textList(in.Senders, false)
	if !ok {
		writeJSON(w, 400, map[string]string{"error": "BAD_SENDERS", "field": "senders",
			"message": "senders: give a list of short codes, or null for any"})
		return
	}
	a := billing.Activation{PlanID: in.PlanID, Company: in.CompanyID, Account: in.AccountID, Payment: in.Payment,
		PaymentRef: in.PaymentRef, Rollover: in.Rollover, RolloverDays: in.RolloverDays, By: in.By,
		Operators: ops, Senders: senders, SenderOK: senderid.WellFormed, AutoRenew: in.AutoRenew}
	if in.StartsAt != "" {
		t, err := time.Parse(time.RFC3339, in.StartsAt)
		if err != nil {
			writeJSON(w, 400, map[string]string{"error": "BAD_STARTS_AT", "message": "starts_at must be RFC 3339"})
			return
		}
		a.StartsAt = t
	}
	if p.bundles == nil {
		writeJSON(w, 503, map[string]string{"error": "NO_BUNDLES", "message": "this gateway keeps no bundles"})
		return
	}
	got, err := p.bundles.Activate(r.Context(), a)
	if err != nil {
		bundleRefused(w, err)
		return
	}
	out := map[string]any{"bundle": bundleJSON(got.Bundle), "debited": float64(got.Debited) / billing.MicroFactor}
	if got.ExtendedFrom != 0 {
		out["extended_from"], out["moved_units"] = got.ExtendedFrom, got.Moved
	}
	if got.BalanceAfter != nil {
		out["balance_after"] = float64(*got.BalanceAfter) / billing.MicroFactor
	}
	writeJSON(w, 200, out)
}

// textList reads an activation's operators or senders: absent or null = nil
// (any); else a JSON array of texts — for operators also {mcc, mnc}
// objects, read as "mcc-mnc". false when it is not one.
func textList(raw json.RawMessage, objects bool) ([]string, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, true
	}
	var items []json.RawMessage
	if json.Unmarshal(raw, &items) != nil {
		return nil, false
	}
	out := make([]string, 0, len(items))
	for _, x := range items {
		var s string
		if json.Unmarshal(x, &s) == nil {
			out = append(out, s)
			continue
		}
		if !objects {
			return nil, false
		}
		var o struct {
			MCC any `json:"mcc"`
			MNC any `json:"mnc"`
		}
		if json.Unmarshal(x, &o) != nil {
			return nil, false
		}
		mcc, mnc := codeText(o.MCC), codeText(o.MNC)
		if mcc == "" {
			return nil, false
		}
		out = append(out, mcc+"-"+mnc)
	}
	return out, true
}

// codeText is an MCC or MNC given as a text or a number.
func codeText(v any) string {
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	}
	return ""
}

func (p *Process) handleBundleCancel(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "POST only"})
		return
	}
	var in struct {
		BundleID int64  `json:"bundle_id"`
		Reason   string `json:"reason"`
		By       string `json:"by"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in); err != nil || in.BundleID <= 0 {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "body must be JSON {bundle_id, reason}"})
		return
	}
	if p.bundles == nil {
		writeJSON(w, 503, map[string]string{"error": "NO_BUNDLES", "message": "this gateway keeps no bundles"})
		return
	}
	got, err := p.bundles.Cancel(r.Context(), in.BundleID, in.Reason, in.By)
	if err != nil {
		bundleRefused(w, err)
		return
	}
	list := make([]bundleOut, len(got.Rows))
	for i, x := range got.Rows {
		list[i] = bundleJSON(x)
	}
	writeJSON(w, 200, map[string]any{"bundle": bundleJSON(got.Bundle), "bundles": list, "cancelled_ids": got.IDs()})
}

// handleBundleRenew is POST /admin/bundles/renew (19 Nov 2026).
func (p *Process) handleBundleRenew(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "POST only"})
		return
	}
	var in struct {
		BundleID   int64  `json:"bundle_id"`
		Payment    string `json:"payment"`
		PaymentRef string `json:"payment_ref"`
		AutoRenew  *bool  `json:"auto_renew"`
		By         string `json:"by"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in); err != nil || in.BundleID <= 0 {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "body must be JSON {bundle_id, payment, payment_ref?, auto_renew?}"})
		return
	}
	if p.bundles == nil {
		writeJSON(w, 503, map[string]string{"error": "NO_BUNDLES", "message": "this gateway keeps no bundles"})
		return
	}
	got, err := p.bundles.Renew(r.Context(), billing.Renewal{Bundle: in.BundleID, Payment: in.Payment,
		PaymentRef: in.PaymentRef, AutoRenew: in.AutoRenew, By: in.By})
	if err != nil {
		bundleRefused(w, err)
		return
	}
	out := map[string]any{"bundle": bundleJSON(got.Bundle), "debited": float64(got.Debited) / billing.MicroFactor,
		"renew_of_id": in.BundleID}
	if got.BalanceAfter != nil {
		out["balance_after"] = float64(*got.BalanceAfter) / billing.MicroFactor
	}
	writeJSON(w, 200, out)
}

// handleBundleAutoRenew is POST /admin/bundles/auto-renew (19 Nov 2026).
func (p *Process) handleBundleAutoRenew(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "POST only"})
		return
	}
	var in struct {
		BundleID  int64  `json:"bundle_id"`
		AutoRenew *bool  `json:"auto_renew"`
		By        string `json:"by"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in); err != nil || in.BundleID <= 0 || in.AutoRenew == nil {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "body must be JSON {bundle_id, auto_renew: true|false}"})
		return
	}
	if p.bundles == nil {
		writeJSON(w, 503, map[string]string{"error": "NO_BUNDLES", "message": "this gateway keeps no bundles"})
		return
	}
	got, err := p.bundles.SetAutoRenew(r.Context(), in.BundleID, *in.AutoRenew)
	if err != nil {
		bundleRefused(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"bundle": bundleJSON(got)})
}

func (p *Process) handleBundleState(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, 405, map[string]string{"error": "GET only"})
		return
	}
	co, err := strconv.ParseInt(r.URL.Query().Get("company_id"), 10, 64)
	if err != nil || co <= 0 {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "company_id is required"})
		return
	}
	if p.bundles == nil {
		writeJSON(w, 503, map[string]string{"error": "NO_BUNDLES", "message": "this gateway keeps no bundles"})
		return
	}
	st, err := p.bundles.State(r.Context(), co)
	if err != nil {
		bundleRefused(w, err)
		return
	}
	list := make([]bundleOut, len(st))
	for i, s := range st {
		o := bundleJSON(s.BundleRow)
		l := s.LeftNow
		o.Left, o.LeftLive = &l, s.Live
		list[i] = o
	}
	writeJSON(w, 200, map[string]any{"company_id": co, "bundles": list})
}

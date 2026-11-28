package httpserver

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
)

// A postpaid company's credit limit (bulk campaigns plan, Saleem 19 Nov
// 2026; config/0196; billing.Credit). The Admin API calls these the way it
// calls /admin/balance/credit (same key header, same error handling):
//
//	POST /admin/credit/reset {company_id, user_id, note}
//	     the count to 0 (the live counter and credit_used_micro), a
//	     credit_history row `reset`; answers {ok, company_id, before_micro,
//	     used_micro: 0}. Audited (config.credit_reset).
//	GET  /admin/credit/state?company_id=
//	     {company_id, on, limit_micro, used_micro, on_limit, warn_pct,
//	     prepaid} — the count as it stands (the live counter, else the
//	     column).
//
// Amounts in millionths of the company's currency (not the ten-thousandths
// of /admin/balance/credit's delta_micro). 503 NO_CREDIT when this
// gateway keeps no credit limits; 409 GATEWAY_TOO_OLD on a store without
// config/0196; 404 NOT_FOUND for no such company.

func (p *Process) handleCreditReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "POST only"})
		return
	}
	var in struct {
		CompanyID json.Number `json:"company_id"`
		UserID    json.Number `json:"user_id"`
		Note      string      `json:"note"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	dec.UseNumber()
	if err := dec.Decode(&in); err != nil {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "body must be JSON {company_id, user_id, note}"})
		return
	}
	co, err := in.CompanyID.Int64()
	if err != nil || co <= 0 {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "company_id is required"})
		return
	}
	var by int64
	if s := strings.TrimSpace(in.UserID.String()); s != "" {
		if by, err = strconv.ParseInt(s, 10, 64); err != nil || by < 0 {
			writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "user_id must be a whole number"})
			return
		}
	}
	if n := []rune(strings.TrimSpace(in.Note)); len(n) > 190 {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "note is at most 190 characters"})
		return
	}
	if p.credit == nil {
		writeJSON(w, 503, map[string]string{"error": "NO_CREDIT", "message": "this gateway keeps no credit limits"})
		return
	}
	if _, have, err := p.credit.State(r.Context(), co); !creditFound(w, co, have, err) {
		return
	}
	before, err := p.credit.Reset(r.Context(), co, by, strings.TrimSpace(in.Note))
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": "CREDIT_RESET_FAILED", "message": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "company_id": co, "before_micro": before, "used_micro": 0})
}

func (p *Process) handleCreditState(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, 405, map[string]string{"error": "GET only"})
		return
	}
	co, err := strconv.ParseInt(r.URL.Query().Get("company_id"), 10, 64)
	if err != nil || co <= 0 {
		writeJSON(w, 400, map[string]string{"error": "BAD_REQUEST", "message": "company_id is required"})
		return
	}
	if p.credit == nil {
		writeJSON(w, 503, map[string]string{"error": "NO_CREDIT", "message": "this gateway keeps no credit limits"})
		return
	}
	st, have, err := p.credit.State(r.Context(), co)
	if !creditFound(w, co, have, err) {
		return
	}
	writeJSON(w, 200, map[string]any{"company_id": co, "on": st.On, "limit_micro": st.LimitMicro,
		"used_micro": st.UsedMicro, "on_limit": st.OnLimit, "warn_pct": st.WarnPct, "prepaid": st.Prepaid})
}

// creditFound answers the refusal of a company's credit read and says
// whether to go on.
func creditFound(w http.ResponseWriter, co int64, have bool, err error) bool {
	switch {
	case errors.Is(err, dal.ErrNoRows):
		writeJSON(w, 404, map[string]string{"error": "NOT_FOUND", "message": "there is no company #" + strconv.FormatInt(co, 10)})
		return false
	case err != nil:
		writeJSON(w, 500, map[string]string{"error": "CREDIT_READ_FAILED", "message": err.Error()})
		return false
	case !have:
		writeJSON(w, 409, map[string]string{"error": "GATEWAY_TOO_OLD", "message": "this database has no credit limits yet (config/0196)"})
		return false
	}
	return true
}

package httpadapter

import "strings"

// Our login at an HTTP or SOAP vendor, shown in Monitoring's "System ID /
// Login" column beside an SMPP vendor's system_id (Saleem, 23 Nov 2026).
//
// An HTTP call has no system_id: the login sits in a parameter whose name the
// vendor picks, or in the login call of a vendor that logs in first. So one
// request parameter is ticked "our login" (isLogin in the row's
// config.params). The rule for the tick is written twice: here and in the
// Admin API's services/endpointRules.js (cleanLoginParam); both read
// sqa/e2e/shared/endpoint-login-vectors.json.

// LoginProblem says why a parameter cannot be the login shown in Monitoring:
// "not_fixed" (its value is read from the message or the session, empty, or
// has {variables}), or "" when it can. Any parameter may be ticked, a key or
// password too (Saleem, 23 Nov 2026: "dont add these validations").
func LoginProblem(source, defaultValue string, sessionVar bool) string {
	v := strings.TrimSpace(defaultValue)
	if sessionVar || strings.TrimSpace(source) != "" || v == "" || strings.ContainsAny(v, "{}") {
		return "not_fixed"
	}
	return ""
}

// LoginFrom says where a vendor's login was read (Saleem, 23 Nov 2026:
// "hovering does not show me which field it is"): Kind "param" (Name = the
// ticked parameter's alias) or "basic" (the Basic-auth username), on Call
// "send" or "login". Monitoring shows it on hover.
type LoginFrom struct {
	Kind string `json:"kind"`
	Name string `json:"name,omitempty"`
	Call string `json:"call"`
}

// LoginOf is the login to show for a vendor whose calls are send and, when it
// logs in first, login (nil otherwise), and where it was read. In order: a
// ticked parameter of the send call, a ticked parameter of the login call,
// the send call's Basic-auth username, the login call's. "" = none. A ticked
// parameter that breaks the rule (saved by hand) is passed over; two ticks on
// a call: the first.
func LoginOf(send EndpointRow, login *EndpointRow) (string, LoginFrom) {
	type named struct {
		row  *EndpointRow
		call string
	}
	rows := []named{{&send, "send"}}
	if login != nil {
		rows = append(rows, named{login, "login"})
	}
	for _, r := range rows {
		if v, alias := tickedLogin(*r.row); v != "" {
			return v, LoginFrom{Kind: "param", Name: alias, Call: r.call}
		}
	}
	for _, r := range rows {
		if v := basicUser(*r.row); v != "" {
			return v, LoginFrom{Kind: "basic", Call: r.call}
		}
	}
	return "", LoginFrom{}
}

func tickedLogin(row EndpointRow) (value, alias string) {
	h, err := decodeHadal(row.Config)
	if err != nil {
		return "", ""
	}
	for _, p := range h.Params {
		if !p.IsLogin {
			continue
		}
		if LoginProblem(p.Source, p.DefaultValue, p.IsSessionVariable) == "" {
			return strings.TrimSpace(p.DefaultValue), p.Alias
		}
	}
	return "", ""
}

func basicUser(row EndpointRow) string {
	if t, _ := row.Auth["type"].(string); !strings.EqualFold(strings.TrimSpace(t), "basic") {
		return ""
	}
	u, _ := row.Auth["username"].(string)
	return strings.TrimSpace(u)
}

// Package restorereq is the rule for a restore request (customer scope NF-07,
// 18 Nov 2026): which of a company's days may be brought back from the
// backup server into temporary tables. The Admin API checks the same rule
// before it writes a restore_requests row (shared cases:
// sqa/e2e/shared/restore-request-vectors.json, in both repositories); the
// backup role checks it again before it restores.
package restorereq

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Kinds are the record kinds of a company's day, in the order a restore
// lists them: the hot store's <kind>_<company>_<YYYYMMDD> tables.
var Kinds = []string{"mt", "sub", "dlr", "mo", "mo_out", "mo_sub", "dlr_sub", "rejects", "hlr", "orphans", "wire"}

// MaxHotDays is the most days a company keeps in hot (retention's limit).
const MaxHotDays = 730

// Request is a cleaned restore request.
type Request struct {
	CompanyID int64
	From, To  time.Time // UTC midnights
	Kinds     []string  // known kinds, in Kinds order, no repeats
}

// Days is how many days the request covers.
func (r Request) Days() int { return int(r.To.Sub(r.From).Hours()/24) + 1 }

// Error is a refused request: Code is what the shared cases and the Admin
// API compare, Error the plain-English reason.
type Error struct {
	Code string
	Msg  string
}

func (e *Error) Error() string { return e.Msg }

// The codes of a refusal.
const (
	BadCompany  = "BAD_COMPANY"
	BadDay      = "BAD_DAY"
	BadHotDays  = "BAD_HOT_DAYS"
	FromAfterTo = "FROM_AFTER_TO"
	DayStillHot = "DAY_STILL_HOT"
	TooManyDays = "TOO_MANY_DAYS"
	UnknownKind = "UNKNOWN_KIND"
)

func refuse(code, format string, a ...any) error {
	return &Error{Code: code, Msg: fmt.Sprintf(format, a...)}
}

const dayForm = "2006-01-02"

// ParseDay reads a YYYY-MM-DD day as a UTC midnight.
func ParseDay(s string) (time.Time, bool) {
	d, err := time.ParseInLocation(dayForm, strings.TrimSpace(s), time.UTC)
	return d, err == nil
}

// CleanRequest checks a request for company's days from..to (YYYY-MM-DD,
// both counted) of the kinds named (empty = every kind), for a company that
// keeps hotDays days in hot, asked on the UTC day today:
//
//   - every day must be older than today − hotDays: to < today − hotDays
//     (the days still in hot are read where they are);
//   - from ≤ to, and at most hotDays days in one request;
//   - kinds must be known; repeats are dropped; the answer lists them in
//     Kinds order.
func CleanRequest(company int64, from, to string, kinds []string, hotDays int, today time.Time) (Request, error) {
	if company <= 0 {
		return Request{}, refuse(BadCompany, "the company is not named")
	}
	if hotDays < 1 || hotDays > MaxHotDays {
		return Request{}, refuse(BadHotDays, "days kept in hot must be 1 to %d, not %d", MaxHotDays, hotDays)
	}
	f, ok := ParseDay(from)
	if !ok {
		return Request{}, refuse(BadDay, "the first day %q is not a day (YYYY-MM-DD)", from)
	}
	t, ok := ParseDay(to)
	if !ok {
		return Request{}, refuse(BadDay, "the last day %q is not a day (YYYY-MM-DD)", to)
	}
	if f.After(t) {
		return Request{}, refuse(FromAfterTo, "the first day %s is after the last day %s", from, to)
	}
	td := time.Date(today.UTC().Year(), today.UTC().Month(), today.UTC().Day(), 0, 0, 0, 0, time.UTC)
	limit := td.AddDate(0, 0, -hotDays)
	if !t.Before(limit) {
		return Request{}, refuse(DayStillHot, "only days before %s can be restored: the company keeps %d day(s) in the record database, and %s is still there or too new",
			limit.Format(dayForm), hotDays, t.Format(dayForm))
	}
	if n := int(t.Sub(f).Hours()/24) + 1; n > hotDays {
		return Request{}, refuse(TooManyDays, "at most %d day(s) in one restore (the company's days kept in hot); %s to %s is %d",
			hotDays, f.Format(dayForm), t.Format(dayForm), n)
	}
	out, err := CleanKinds(kinds)
	if err != nil {
		return Request{}, err
	}
	return Request{CompanyID: company, From: f, To: t, Kinds: out}, nil
}

// CleanKinds checks kinds (empty = all) and answers them in Kinds order,
// without repeats.
func CleanKinds(kinds []string) ([]string, error) {
	if len(kinds) == 0 {
		return append([]string(nil), Kinds...), nil
	}
	rank := map[string]int{}
	for i, k := range Kinds {
		rank[k] = i
	}
	seen := map[string]bool{}
	var out []string
	for _, k := range kinds {
		k = strings.ToLower(strings.TrimSpace(k))
		if _, ok := rank[k]; !ok {
			return nil, refuse(UnknownKind, "%q is not a record kind (%s)", k, strings.Join(Kinds, ", "))
		}
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	sort.Slice(out, func(i, j int) bool { return rank[out[i]] < rank[out[j]] })
	return out, nil
}

// TableName is a kind's day table of a company: <kind>_<company>_<YYYYMMDD>.
func TableName(kind string, company int64, day time.Time) string {
	return fmt.Sprintf("%s_%d_%s", kind, company, day.UTC().Format("20060102"))
}

// RestoredName is where a restore puts a day table: rst_<table>.
func RestoredName(table string) string { return "rst_" + table }

// tableRe is a day table's name: kind, company, YYYYMMDD. The longer kinds
// come first in the alternation (mo_out, mo_sub before mo; dlr_sub before
// dlr), as billingstore.RecordTableRe has them.
var tableRe = regexp.MustCompile(`^(mt|sub|dlr_sub|dlr|mo_out|mo_sub|mo|hlr|rejects|orphans|wire)_([0-9]{1,19})_([0-9]{8})$`)

// Table is a day table's name read.
type Table struct {
	Name      string
	Kind      string
	CompanyID int64
	Day       time.Time // UTC midnight
}

// ParseTable reads a day table's name (<kind>_<company>_<YYYYMMDD>); false
// for any other name, and for a date that is not one.
func ParseTable(name string) (Table, bool) {
	m := tableRe.FindStringSubmatch(name)
	if m == nil {
		return Table{}, false
	}
	co, err := strconv.ParseInt(m[2], 10, 64)
	if err != nil {
		return Table{}, false
	}
	d, err := time.ParseInLocation("20060102", m[3], time.UTC)
	if err != nil {
		return Table{}, false
	}
	return Table{Name: name, Kind: m[1], CompanyID: co, Day: d}, true
}

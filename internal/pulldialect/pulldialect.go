// Package pulldialect is the shape of a pull vendor's fetch: how its request
// is read and the answer it gets its messages in (Saleem, 23 Nov 2026: a
// vendor of transport "pull" fetches our messages from its door on the
// pull-vendor role, N a request, in its own format).
//
// ONE MODEL WITH THE DLR / MO DIALECTS (Saleem, 23 Nov 2026: "why is the pull
// dialect different from the others? It should have the same features and
// tabs"). A pull dialect is a row of sms_service_dialects with kind 'pull'
// (config/0200), stored as a DLR / MO dialect is:
//
//	request_format  json | form | xml | "": how the fetch's BODY is read
//	                ("" = by its Content-Type). The query string is always
//	                read too.
//	request_wrapper the form field holding the whole document
//	request_map     a list of request rows, a DLR / MO dialect's
//	                (internal/callbackmap, kind pull): [{alias, source, in,
//	                default, map, patterns}]. Our one field is "limit", how
//	                many messages the vendor wants. Empty = "limit" under its
//	                own name; none sent = the vendor's pull_max.
//	auth_config     the credential places, as a DLR / MO door's dialect
//	response_map    {format json|xml, xml_root, content_type, status_code,
//	                 success:[fields], errors:{REASON:{status_code, fields}},
//	                 messages:{key, item, fields:[fields]}}
//
// The answer's top-level fields (success, and an error rule's fields) are the
// rows of a DLR / MO reply: {alias: THEIR key, source: OUR value, default,
// map}; a default with no source is a fixed text. Their values: statusCode,
// status ("OK" or the reason), error ("" or the reason in words), count.
//
// messages is the list of messages: key = the list's JSON key (needed in
// JSON; in XML an element round the items inside the root, "" = none), item =
// each message's element (XML), fields = one row per value of a message, in
// the answer's order: alias = their key (one name, never nested), source = one
// of Sources() ("" = the alias's own name; a default with no source = a fixed
// text), default, map (gsm7 → 0). id, to and text must be given. No messages
// = the native list: "messages", every source under its own name.
//
// The answer: JSON {top-level fields, "<key>": [{…}, …]}; XML
// <root>top-level elements, [<key>] <item>…</item>… [</key>]</root>. An empty
// fetch is a success with an empty list. Text is refused: a text template
// cannot carry a list.
//
// The reasons a fetch is not answered with messages (an error rule may name
// them): BAD_LIMIT (the limit is not a whole number above 0; 400 with no
// rule), STORE_UNAVAILABLE (the vendor's queue could not be read; 503), and
// "*". A rule may answer 2xx: nothing was taken. A credential refusal is
// never shaped: a bare 403, as at a door.
//
// TODAY'S FIRST SHAPE STILL LOADS. A pull dialect saved on 23 Nov 2026 before
// this model held request_format = the ANSWER's format (json | xml),
// request_map {"limit": "<name>"} and response_map {list, item, fields:
// [{name, source}]}. Such a row is read as it was (parseOld) and answers
// byte for byte as it did. The Admin API shows it in the new shape and saves
// only the new one (services/pullVendor.js presentPull).
//
// Pure: no I/O. The rule is written twice, here and in the Admin API
// (services/pullVendor.js); both read sqa/e2e/shared/pull-vendor-vectors.json.
package pulldialect

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/callbackmap"
	"github.com/yakugate/yakugate/internal/dialect"
)

// The values a message is given out with, by source name.
const (
	SrcID         = "id"          // our message id (ULID): what its receipts name
	SrcFrom       = "from"        // the sender
	SrcTo         = "to"          // the number
	SrcText       = "text"        // the whole text (a long message is one item)
	SrcEncoding   = "encoding"    // gsm7 | ucs2
	SrcParts      = "parts"       // how many SMS parts the text makes
	SrcValidUntil = "valid_until" // RFC 3339 UTC; "" when none
	SrcPriority   = "priority"    // the queue priority (lower first)
	SrcAcceptedAt = "accepted_at" // RFC 3339 UTC, when we accepted it
	SrcAccountID  = "account_id"  // the account that sent it
)

// Sources are the source names a message field may read, in the order
// Native() gives them.
func Sources() []string {
	return []string{SrcID, SrcFrom, SrcTo, SrcText, SrcEncoding, SrcParts, SrcValidUntil, SrcPriority, SrcAcceptedAt, SrcAccountID}
}

// The values of the answer itself (its top-level fields).
const (
	ValueStatusCode = "statusCode"
	ValueStatus     = "status"
	ValueError      = "error"
	ValueCount      = "count"
)

// Values lists them, in screen order.
func Values() []string { return []string{ValueStatusCode, ValueStatus, ValueError, ValueCount} }

// The reasons a fetch is not answered with messages.
const (
	ReasonBadLimit = "BAD_LIMIT"
	ReasonStore    = "STORE_UNAVAILABLE"
	ReasonAny      = "*"
)

// Reasons lists the reason codes an error rule may name, "*" last.
func Reasons() []string { return []string{ReasonBadLimit, ReasonStore, ReasonAny} }

// FieldLimit is our one request field: how many messages the vendor wants.
const FieldLimit = "limit"

// MaxFields is the most fields one message may have.
const MaxFields = 30

// nameRE is a key of a message, the list's key or the item's element: a JSON
// key or an XML element name, used as it is (a dot is part of the name).
var nameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.\-]{0,63}$`)

// Problem codes (the shared cases name them).
const (
	ProbJSON          = "bad_json"
	ProbFormat        = "bad_format"         // the answer's format: json or xml
	ProbRequestFormat = "bad_request_format" // how the body is read: json, form, xml or ""
	ProbWrapper       = "bad_wrapper"
	ProbRequest       = "bad_request"  // a request row (callbackmap's rules)
	ProbResponse      = "bad_response" // a top-level field, a status, content_type, xml_root
	ProbReason        = "bad_reason"
	ProbNoList        = "no_list"
	ProbListName      = "bad_list"
	ProbNoItem        = "no_item"
	ProbItemName      = "bad_item"
	ProbNoFields      = "no_fields"
	ProbManyFields    = "too_many_fields"
	ProbFieldName     = "bad_field_name"
	ProbFieldTwice    = "field_twice"
	ProbSource        = "bad_source"
	ProbNeeds         = "needs_id_to_text"
	ProbTooBig        = "too_big"
	ProbLimitName     = "bad_limit_name" // today's first shape only
)

// Problem is why a dialect cannot be saved: Code for the shared cases, Text
// for people.
type Problem struct {
	Code, Text string
}

func (p *Problem) Error() string { return p.Text }

func refuse(code, text string) *Problem { return &Problem{Code: code, Text: text} }

// Columns are a pull dialect's columns as stored.
type Columns struct {
	Format, Wrapper, RequestMap, ResponseMap string
}

// MessageList is the answer's list of messages.
type MessageList struct {
	Key    string          `json:"key,omitempty"`
	Item   string          `json:"item,omitempty"`
	Fields []dialect.Field `json:"fields,omitempty"`
}

// Answer is a stored response_map of the new shape.
type Answer struct {
	Format       string                       `json:"format,omitempty"`
	XMLRoot      string                       `json:"xml_root,omitempty"`
	ContentType  string                       `json:"content_type,omitempty"`
	StatusCode   int                          `json:"status_code,omitempty"`
	Success      []dialect.Field              `json:"success,omitempty"`
	Errors       map[string]dialect.ErrorRule `json:"errors,omitempty"`
	Messages     *MessageList                 `json:"messages,omitempty"`
	messageRules []dialect.Field              // Messages.Fields as rendered: each source set
}

// Dialect is a pull dialect, cleaned.
type Dialect struct {
	// Request reads the limit; bare is the same list with no format or
	// wrapper, for a fetch with no body (a GET) or one whose body does not
	// read.
	Request, bare *callbackmap.Request
	// Limit is the vendor's name for how many (the limit row's source).
	Limit string
	// Answer is the answer's shape, Native's when none is stored.
	Answer Answer
	// Old is true when the row is still in today's first shape.
	Old bool
}

// Native is the dialect with no row.
func Native() Dialect {
	d, _ := build("", "", "", Answer{Format: dialect.FormatJSON})
	return d
}

// NativeMessages is the native list: "messages", every source under its own
// name.
func NativeMessages() MessageList {
	l := MessageList{Key: "messages", Item: "message"}
	for _, s := range Sources() {
		l.Fields = append(l.Fields, dialect.Field{Alias: s, Source: s})
	}
	return l
}

// Parse cleans a pull dialect's columns: the new shape, or today's first one.
func Parse(c Columns) (Dialect, *Problem) {
	if isOld(c) {
		return parseOld(c.Format, c.RequestMap, c.ResponseMap)
	}
	return parseNew(c)
}

// isOld says the row is in today's first shape: no wrapper, a request_map
// that is no list ({"limit": …} or none), a response_map with list / item /
// fields at its top (or none), and a format that was the answer's.
func isOld(c Columns) bool {
	if strings.TrimSpace(c.Wrapper) != "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(c.Format), dialect.RequestFormatForm) {
		return false
	}
	q := strings.TrimSpace(c.RequestMap)
	if q != "" && q != "null" && !strings.HasPrefix(q, "{") {
		return false
	}
	r := strings.TrimSpace(c.ResponseMap)
	if r == "" || r == "null" {
		return true
	}
	var keys map[string]json.RawMessage
	if json.Unmarshal([]byte(r), &keys) != nil {
		return false
	}
	for k := range keys {
		switch strings.ToLower(k) {
		case "list", "item", "fields":
			return true
		}
	}
	return false
}

// parseNew reads the new shape.
func parseNew(c Columns) (Dialect, *Problem) {
	format := strings.ToLower(strings.TrimSpace(c.Format))
	switch format {
	case "", dialect.RequestFormatJSON, dialect.RequestFormatForm, dialect.RequestFormatXML:
	default:
		return Dialect{}, refuse(ProbRequestFormat, "how the fetch is read is json, form, xml or empty (by its Content-Type), not "+strconv.Quote(c.Format))
	}
	wrapper := strings.TrimSpace(c.Wrapper)
	if err := dialect.CheckWrapper(wrapper); err != nil {
		return Dialect{}, refuse(ProbWrapper, strings.TrimPrefix(err.Error(), "dialect: "))
	}
	rows := strings.TrimSpace(c.RequestMap)
	if rows == "null" || rows == "[]" {
		rows = ""
	}
	if rows != "" && !strings.HasPrefix(rows, "[") {
		return Dialect{}, refuse(ProbJSON, "the request is a list of fields, as a DLR / MO dialect's")
	}
	var a Answer
	if s := strings.TrimSpace(c.ResponseMap); s != "" && s != "null" {
		dec := json.NewDecoder(strings.NewReader(s))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&a); err != nil {
			return Dialect{}, refuse(ProbJSON, "the answer is not a pull dialect's response: "+err.Error())
		}
	}
	return build(format, wrapper, rows, a)
}

// build checks the request rows (a stored list; "" = limit under its own
// name) and the answer, and makes the dialect. The rows are read by
// callbackmap's rules, strict as at a DLR / MO door.
func build(format, wrapper, rows string, a Answer) (Dialect, *Problem) {
	d := Dialect{Limit: FieldLimit}
	if rows == "" {
		rows = `[{"alias":"` + FieldLimit + `"}]`
	}
	q, err := callbackmap.ParseRequestWith(rows, callbackmap.KindPull, callbackmap.Options{Format: format, Wrapper: wrapper})
	if err != nil {
		return d, refuse(ProbRequest, err.Error())
	}
	d.Request = q
	d.bare, _ = callbackmap.ParseRequestWith(rows, callbackmap.KindPull, callbackmap.Options{})
	for _, f := range q.Mapping {
		if f.Alias == FieldLimit && f.Source != "" && !strings.HasPrefix(f.Source, "regex:") {
			d.Limit = f.Source
		}
	}
	if p := a.check(); p != nil {
		return d, p
	}
	if n := len(q.Mapping) + a.fieldCount(); n > dialect.MaxMappings {
		return d, refuse(ProbTooBig, strconv.Itoa(n)+" field lines are more than the "+strconv.Itoa(dialect.MaxMappings)+" a dialect may hold (the list's message fields not counted)")
	}
	d.Answer = a
	return d, nil
}

// check is every rule of the answer. The Admin API applies the same rules at
// save (services/pullVendor.js) — change them together.
func (a *Answer) check() *Problem {
	switch a.Format = strings.ToLower(strings.TrimSpace(a.Format)); a.Format {
	case "":
		a.Format = dialect.FormatJSON
	case dialect.FormatJSON, dialect.FormatXML:
	case dialect.FormatText:
		return refuse(ProbFormat, "the answer is json or xml: a text answer cannot carry a list of messages")
	default:
		return refuse(ProbFormat, "the answer is json or xml, not "+strconv.Quote(a.Format))
	}
	if sc := a.StatusCode; sc != 0 && (sc < 100 || sc > 599) {
		return refuse(ProbResponse, "status_code "+strconv.Itoa(sc)+" is not an HTTP status")
	}
	if p := replyFields("success", a.Success); p != nil {
		return p
	}
	for _, code := range sortedReasons(a.Errors) {
		rule := a.Errors[code]
		if code != ReasonBadLimit && code != ReasonStore && code != ReasonAny {
			return refuse(ProbReason, strconv.Quote(code)+" is not a reason a fetch can have (expected "+strings.Join(Reasons(), ", ")+")")
		}
		if sc := rule.StatusCode; sc != 0 && (sc < 100 || sc > 599) {
			return refuse(ProbResponse, "errors."+code+".status_code "+strconv.Itoa(sc)+" is not an HTTP status")
		}
		if p := replyFields("errors."+code, rule.Fields); p != nil {
			return p
		}
	}
	a.ContentType = strings.TrimSpace(a.ContentType)
	if strings.ContainsAny(a.ContentType, "\r\n") || len(a.ContentType) > 100 {
		return refuse(ProbResponse, "content_type is not a header value")
	}
	a.XMLRoot = strings.TrimSpace(a.XMLRoot)
	if a.XMLRoot != "" && !xmlNameRE.MatchString(a.XMLRoot) {
		return refuse(ProbResponse, "xml_root "+strconv.Quote(a.XMLRoot)+" is not an XML element name")
	}
	if a.Messages == nil {
		l := NativeMessages()
		a.Messages = &l
	}
	return a.Messages.check(a.Format, a)
}

// replyFields is the rule of one top-level field list: a DLR / MO reply's
// (callbackmap.CheckReplyFields) with the answer's values, and no value
// patterns, else items or when (a door's reply has none either).
func replyFields(where string, fields []dialect.Field) *Problem {
	for _, f := range fields {
		if len(f.Patterns) > 0 || len(f.Else) > 0 || f.When != "" {
			return refuse(ProbResponse, "response mapping: "+where+" key "+strconv.Quote(f.Alias)+" takes alias, source, default and map only")
		}
	}
	if err := callbackmap.CheckReplyFields(where, fields, Values()); err != nil {
		return refuse(ProbResponse, err.Error())
	}
	return nil
}

var xmlNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.:-]*$`)

// sortedReasons gives the error rules in a fixed order, so the first refusal
// is always the same one.
func sortedReasons(m map[string]dialect.ErrorRule) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// check is the rule of the message list.
func (l *MessageList) check(format string, a *Answer) *Problem {
	l.Key, l.Item = strings.TrimSpace(l.Key), strings.TrimSpace(l.Item)
	if l.Key == "" && format == dialect.FormatJSON {
		return refuse(ProbNoList, "name the key the messages are given under (for example messages)")
	}
	if l.Key != "" && !nameRE.MatchString(l.Key) {
		return refuse(ProbListName, "the list's key "+strconv.Quote(l.Key)+" must start with a letter or _ and use letters, digits, _ . - only (at most 64)")
	}
	if format == dialect.FormatXML && l.Item == "" {
		return refuse(ProbNoItem, "an XML answer needs the element each message is in (for example message)")
	}
	if l.Item != "" && !nameRE.MatchString(l.Item) {
		return refuse(ProbItemName, "the message element's name "+strconv.Quote(l.Item)+" must start with a letter or _ and use letters, digits, _ . - only (at most 64)")
	}
	if len(l.Fields) == 0 {
		return refuse(ProbNoFields, "give at least the message id, the number and the text")
	}
	if len(l.Fields) > MaxFields {
		return refuse(ProbManyFields, "a message has at most "+strconv.Itoa(MaxFields)+" fields")
	}
	seen, have := map[string]bool{}, map[string]bool{}
	a.messageRules = nil
	for i, f := range l.Fields {
		f.Alias, f.Source = strings.TrimSpace(f.Alias), strings.ToLower(strings.TrimSpace(f.Source))
		if !nameRE.MatchString(f.Alias) {
			return refuse(ProbFieldName, "the message key "+strconv.Quote(f.Alias)+" must start with a letter or _ and use letters, digits, _ . - only (at most 64)")
		}
		if seen[f.Alias] {
			return refuse(ProbFieldTwice, "the message key "+strconv.Quote(f.Alias)+" is given twice")
		}
		if f.SentIn != "" || len(f.Patterns) > 0 || len(f.Else) > 0 || f.When != "" {
			return refuse(ProbJSON, "a message field takes alias, source, default and map only")
		}
		seen[f.Alias] = true
		src := f.Source
		switch {
		case src == "" && f.Default != "":
			src = "" // a fixed text
		case src == "":
			src = strings.ToLower(f.Alias)
			if !oneOf(src, Sources()) {
				return refuse(ProbSource, strconv.Quote(f.Alias)+" is not a value we give and has no source: use "+strings.Join(Sources(), ", ")+", or a default for a fixed text")
			}
		case !oneOf(src, Sources()):
			return refuse(ProbSource, strconv.Quote(f.Source)+" is not a value we give: use "+strings.Join(Sources(), ", "))
		}
		have[src] = true
		l.Fields[i] = f
		rule := f
		rule.Source = src
		a.messageRules = append(a.messageRules, rule)
	}
	if !have[SrcID] || !have[SrcTo] || !have[SrcText] {
		return refuse(ProbNeeds, "the answer must give the message id (its receipts name it), the number and the text")
	}
	return nil
}

// fieldCount is the answer's field lines, the message list not counted (it
// has its own limit, MaxFields).
func (a *Answer) fieldCount() int {
	n := len(a.Success)
	for _, r := range a.Errors {
		n += len(r.Fields)
	}
	return n
}

func oneOf(s string, in []string) bool {
	for _, x := range in {
		if s == x {
			return true
		}
	}
	return false
}

// --- today's first shape ---

type oldField struct {
	Name   string `json:"name"`
	Source string `json:"source"`
}

// parseOld reads a row saved in today's first shape and turns it into the
// new one, answering as it did: request_format was the answer's format; the
// JSON list sat under its name, the XML one was the root.
func parseOld(format, requestMapJSON, responseMapJSON string) (Dialect, *Problem) {
	a := Answer{Format: dialect.FormatJSON}
	switch f := strings.ToLower(strings.TrimSpace(format)); f {
	case "", "json":
	case "xml":
		a.Format = dialect.FormatXML
	default:
		return Dialect{}, refuse(ProbFormat, "the answer's format is json or xml, not "+strconv.Quote(format))
	}
	rows := ""
	if s := strings.TrimSpace(requestMapJSON); s != "" && s != "null" {
		var rq struct {
			Limit string `json:"limit"`
		}
		if err := json.Unmarshal([]byte(s), &rq); err != nil {
			return Dialect{}, refuse(ProbJSON, "the request names are not a JSON object: "+err.Error())
		}
		if n := strings.TrimSpace(rq.Limit); n != "" {
			if !nameRE.MatchString(n) {
				return Dialect{}, refuse(ProbLimitName, "the name for how many messages, "+strconv.Quote(n)+", must start with a letter or _ and use letters, digits, _ . - only (at most 64)")
			}
			b, _ := json.Marshal([]dialect.Field{{Alias: FieldLimit, Source: n}})
			rows = string(b)
		}
	}
	l := NativeMessages()
	if s := strings.TrimSpace(responseMapJSON); s != "" && s != "null" {
		var rs struct {
			List   string     `json:"list"`
			Item   string     `json:"item"`
			Fields []oldField `json:"fields"`
		}
		if err := json.Unmarshal([]byte(s), &rs); err != nil {
			return Dialect{}, refuse(ProbJSON, "the answer's shape is not a JSON object: "+err.Error())
		}
		list := strings.TrimSpace(rs.List)
		if list == "" {
			return Dialect{}, refuse(ProbNoList, "name the list the messages are given in (for example messages)")
		}
		if !nameRE.MatchString(list) {
			return Dialect{}, refuse(ProbListName, "the list's name "+strconv.Quote(list)+" must start with a letter or _ and use letters, digits, _ . - only")
		}
		l.Key = list
		l.Item = strings.TrimSpace(rs.Item)
		if a.Format == dialect.FormatXML && l.Item == "" {
			return Dialect{}, refuse(ProbNoItem, "an XML answer needs the element each message is in (for example message)")
		}
		if l.Item == "" {
			l.Item = "message"
		}
		if len(rs.Fields) == 0 {
			return Dialect{}, refuse(ProbNoFields, "give at least the message id, the number and the text")
		}
		l.Fields = nil
		for _, f := range rs.Fields {
			// A first-shape field always names its source: an empty one is
			// refused as it was, never read as the name's own value.
			if strings.TrimSpace(f.Source) == "" {
				return Dialect{}, refuse(ProbSource, `"" is not a value we give: use `+strings.Join(Sources(), ", "))
			}
			l.Fields = append(l.Fields, dialect.Field{Alias: f.Name, Source: f.Source})
		}
	}
	if a.Format == dialect.FormatXML {
		// The first shape's XML list was the root itself.
		a.XMLRoot, l.Key = l.Key, ""
	}
	a.Messages = &l
	d, p := build("", "", rows, a)
	d.Old = true
	return d, p
}

// --- reading the fetch ---

// LimitOf reads how many messages the fetch asks for, through the request
// rows (their name, place, default, value map, patterns). 0 = not said;
// ok = false: said, and not a whole number above 0. A fetch with no body, or
// a body that does not read as the dialect says, is read from its query
// string (and headers) alone.
func (d Dialect) LimitOf(r *http.Request, body []byte) (int, bool) {
	q := d.Request
	if q == nil {
		q = Native().Request
	}
	var items []callbackmap.Item
	var err error
	if len(bytes.TrimSpace(body)) > 0 {
		items, err = q.Read(r, body)
	}
	if len(bytes.TrimSpace(body)) == 0 || err != nil {
		bare := d.bare
		if bare == nil {
			bare = q
		}
		items, err = bare.Read(r, nil)
	}
	if err != nil || len(items) == 0 {
		return 0, true
	}
	raw, said := items[0].Values[FieldLimit]
	if !said || strings.TrimSpace(raw) == "" {
		return 0, true
	}
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < 1 {
		return 0, false
	}
	return n, true
}

// --- the answer ---

// Message is one message as it is given out.
type Message struct {
	ID, From, To, Text, Encoding string
	Parts, Priority              int
	AccountID                    int64
	ValidUntil, AcceptedAt       time.Time
}

func (m Message) values() map[string]any {
	return map[string]any{
		SrcID: m.ID, SrcFrom: m.From, SrcTo: m.To, SrcText: m.Text, SrcEncoding: m.Encoding,
		SrcParts: m.Parts, SrcPriority: m.Priority, SrcAccountID: m.AccountID,
		SrcValidUntil: stamp(m.ValidUntil), SrcAcceptedAt: stamp(m.AcceptedAt),
	}
}

func stamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// Rendered is an answer ready to write.
type Rendered struct {
	Status      int
	ContentType string
	Body        []byte
}

const plainText = "text/plain; charset=utf-8"

// ContentType is the Content-Type of a shaped answer.
func (d Dialect) ContentType() string {
	if d.Answer.ContentType != "" {
		return d.Answer.ContentType
	}
	if d.Answer.Format == dialect.FormatXML {
		return "application/xml; charset=utf-8"
	}
	return "application/json; charset=utf-8"
}

// Render is the answer for ms (none = an empty list).
func (d Dialect) Render(ms []Message) Rendered {
	a := d.Answer
	status := http.StatusOK
	if a.StatusCode != 0 {
		status = a.StatusCode
	}
	vals := map[string]any{ValueStatusCode: status, ValueStatus: "OK", ValueError: "", ValueCount: len(ms)}
	top := map[string]any{}
	if len(a.Success) > 0 {
		top = dialect.Project(vals, callbackmap.FixedTexts(a.Success))
	}
	items := make([]item, len(ms))
	for i, m := range ms {
		items[i] = d.item(m)
	}
	return Rendered{Status: status, ContentType: d.ContentType(), Body: d.write(top, items, true)}
}

// RenderError is the answer for a fetch not answered with messages: its
// rule's (or "*"'s) status and fields; with no rule, BAD_LIMIT is a 400 and
// STORE_UNAVAILABLE a 503 in plain text. A rule with a status and no fields
// changes the status only.
func (d Dialect) RenderError(reason string) Rendered {
	status, text := http.StatusServiceUnavailable, "temporarily unavailable\n"
	if reason == ReasonBadLimit {
		status = http.StatusBadRequest
		text = "the number of messages asked for (" + d.Limit + ") is not a whole number above 0\n"
	}
	r := dialect.Response{Errors: d.Answer.Errors}
	rule, ok := r.RuleFor(reason)
	if ok && rule.StatusCode != 0 {
		status = rule.StatusCode
	}
	if !ok || len(rule.Fields) == 0 {
		return Rendered{Status: status, ContentType: plainText, Body: []byte(text)}
	}
	vals := map[string]any{ValueStatusCode: status, ValueStatus: reason, ValueError: strings.TrimSpace(reasonText(reason, d.Limit)), ValueCount: 0}
	top := dialect.Project(vals, callbackmap.FixedTexts(rule.Fields))
	return Rendered{Status: status, ContentType: d.ContentType(), Body: d.write(top, nil, false)}
}

func reasonText(reason, limit string) string {
	switch reason {
	case ReasonBadLimit:
		return "the number of messages asked for (" + limit + ") is not a whole number above 0"
	case ReasonStore:
		return "the messages cannot be read now, fetch again"
	}
	return reason
}

// item is one message's values in the dialect's order.
type item struct {
	keys []string
	vals []any
}

func (d Dialect) item(m Message) item {
	vals := m.values()
	var it item
	for _, f := range d.Answer.messageRules {
		one := f
		one.Alias = "v"
		if one.Source == "" {
			one = callbackmap.FixedTexts([]dialect.Field{one})[0]
		}
		v, ok := dialect.Project(vals, []dialect.Field{one})["v"]
		if !ok {
			continue
		}
		it.keys = append(it.keys, f.Alias)
		it.vals = append(it.vals, v)
	}
	return it
}

// MarshalJSON writes the item with its keys in the dialect's order.
func (it item) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range it.keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := json.Marshal(k)
		b.Write(kb)
		b.WriteByte(':')
		vb, err := json.Marshal(it.vals[i])
		if err != nil {
			return nil, err
		}
		b.Write(vb)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// write is the body: the top-level fields and, on a success, the list.
func (d Dialect) write(top map[string]any, items []item, withList bool) []byte {
	a := d.Answer
	l := a.Messages
	if a.Format == dialect.FormatXML {
		root := a.XMLRoot
		if root == "" {
			root = "response"
		}
		var b strings.Builder
		b.WriteString(xml.Header)
		b.WriteString("<" + root + ">")
		keys := make([]string, 0, len(top))
		for k := range top {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			b.WriteString("<" + k + ">" + escape(dialect.Text(top[k])) + "</" + k + ">")
		}
		if withList {
			if l.Key != "" {
				b.WriteString("<" + l.Key + ">")
			}
			for _, it := range items {
				b.WriteString("<" + l.Item + ">")
				for i, k := range it.keys {
					b.WriteString("<" + k + ">" + escape(dialect.Text(it.vals[i])) + "</" + k + ">")
				}
				b.WriteString("</" + l.Item + ">")
			}
			if l.Key != "" {
				b.WriteString("</" + l.Key + ">")
			}
		}
		b.WriteString("</" + root + ">")
		return []byte(b.String())
	}
	if withList {
		if items == nil {
			items = []item{}
		}
		top[l.Key] = items
	}
	out, err := json.Marshal(top)
	if err != nil {
		return []byte("{}")
	}
	return out
}

func escape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

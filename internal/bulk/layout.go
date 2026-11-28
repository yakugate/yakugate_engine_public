package bulk

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// Layout is bulk_campaigns.layout: which column of the files holds the
// number, which the message (when each row brings its own text), and which
// column fills each {{var}} of the campaign's text. Columns is the files'
// header, in order (every file of a campaign has the first file's columns).
type Layout struct {
	Number  string            `json:"number"`
	Message *string           `json:"message,omitempty"`
	Vars    map[string]string `json:"vars,omitempty"`
	Columns []string          `json:"columns,omitempty"`
}

// ParseLayout reads the layout column. An empty one has no columns: a
// campaign of contacts and groups only (their number is the contact's).
func ParseLayout(raw string) (Layout, error) {
	var l Layout
	if strings.TrimSpace(raw) == "" || strings.TrimSpace(raw) == "null" {
		return l, nil
	}
	if err := json.Unmarshal([]byte(raw), &l); err != nil {
		return l, fmt.Errorf("layout: %w", err)
	}
	return l, nil
}

// index is the position of a column in the header (-1 = none).
func (l Layout) index(col string) int {
	for i, c := range l.Columns {
		if c == col {
			return i
		}
	}
	return -1
}

// cell is the value of column col in a row ("" and false when the row has
// no such column).
func (l Layout) cell(cells []string, col string) (string, bool) {
	i := l.index(col)
	if i < 0 || i >= len(cells) {
		return "", false
	}
	return cells[i], true
}

// NumberOf is the number cell of an uploaded row.
func (l Layout) NumberOf(cells []string) string {
	col := l.Number
	if col == "" {
		col = "number"
	}
	v, ok := l.cell(cells, col)
	if !ok && len(cells) > 0 && len(l.Columns) == 0 {
		return cells[0] // a file with no header named: the first column
	}
	return v
}

// placeholder is one {{name}} of a text (spaces inside the braces allowed).
var placeholder = regexp.MustCompile(`\{\{\s*([A-Za-z0-9_.\-]+)\s*\}\}`)

// VarsOf is the values of the {{vars}} the row fills (name -> value), kept on
// bulk_rows.vars.
func (l Layout) VarsOf(cells []string) map[string]string {
	if len(l.Vars) == 0 {
		return nil
	}
	out := make(map[string]string, len(l.Vars))
	for name, col := range l.Vars {
		if v, ok := l.cell(cells, col); ok {
			out[name] = v
		}
	}
	return out
}

// ErrBadTemplate: the row cannot make its text (a {{var}} with no column or
// no value, or no text at all). The row is dropped as bad_template.
type ErrBadTemplate struct{ Why string }

func (e ErrBadTemplate) Error() string { return "bad template: " + e.Why }

// TextOf is the final text of a row: the row's own message cell when the
// layout names one, else body with each {{var}} filled from its column.
func (l Layout) TextOf(body string, cells []string) (string, error) {
	text := body
	if l.Message != nil && *l.Message != "" {
		v, ok := l.cell(cells, *l.Message)
		if !ok {
			return "", ErrBadTemplate{Why: "the row has no message column " + *l.Message}
		}
		text = v
	}
	var missing string
	out := placeholder.ReplaceAllStringFunc(text, func(m string) string {
		name := placeholder.FindStringSubmatch(m)[1]
		col, ok := l.Vars[name]
		if !ok {
			if missing == "" {
				missing = name
			}
			return m
		}
		v, ok := l.cell(cells, col)
		if !ok || v == "" {
			if missing == "" {
				missing = name
			}
			return m
		}
		return v
	})
	if missing != "" {
		return "", ErrBadTemplate{Why: "no value for {{" + missing + "}}"}
	}
	if strings.TrimSpace(out) == "" {
		return "", ErrBadTemplate{Why: "the text is empty"}
	}
	return out, nil
}

// ContactCells is a contact (portal_contacts) as an uploaded row in the
// layout's columns: the number column gets its number, and a column named
// like a contact field (first_name, last_name, email) or one of its
// attributes gets that value. Columns returned when the layout has none:
// number, first_name, last_name, email.
func (l Layout) ContactCells(msisdn, first, last, email string, attrs map[string]string) (cells, columns []string) {
	cols := l.Columns
	if len(cols) == 0 {
		cols = []string{"number", "first_name", "last_name", "email"}
	}
	numberCol := l.Number
	if numberCol == "" {
		numberCol = "number"
	}
	out := make([]string, len(cols))
	for i, c := range cols {
		switch {
		case c == numberCol:
			out[i] = msisdn
		case c == "first_name":
			out[i] = first
		case c == "last_name":
			out[i] = last
		case c == "email":
			out[i] = email
		default:
			out[i] = attrs[c]
		}
	}
	return out, cols
}

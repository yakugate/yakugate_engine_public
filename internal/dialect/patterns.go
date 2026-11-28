package dialect

// Regex value patterns on a request field (Saleem, 17 Nov 2026: "on mapping
// section in dialects we need regex based mapping, i.e. we may need to map
// smsc into operator, if comes from mobilink_* make it 41001").
//
// A field's Map translates exact values. Patterns, beside it, translate the
// values Map does not list: each pattern's Match (RE2) is tried on the value
// in the listed order, and the first that finds it gives Value — which may
// use $1 to keep a group of what was sent. So the order a value is read in is:
//
//   1. an exact Map key;
//   2. the patterns, in their order, the first match;
//   3. the value as it was sent.
//
// A list, not an object: a JSON object has no order (MySQL re-sorts the keys
// of a JSON column), and "the first match wins" needs one. The patterns are
// compiled once, when the dialect is loaded (Config.Validate for a client's
// dialect, callbackmap.build for a vendor's door), never per message.
//
// The rule is the Admin API's too (services/callbackMap.js) — change
// together; both read sqa/e2e/shared/callback-dialect-vectors.json
// (pattern_checks, pattern_values).

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// Limits of a field's patterns.
const (
	MaxPatterns     = 50  // patterns on one field
	MaxPatternChars = 200 // characters of one pattern
)

// Pattern is one regex value rule: a value Match finds is taken as Value.
type Pattern struct {
	Match string `json:"match"`
	Value string `json:"value"`

	// notList marks a "patterns" that was not a JSON list (an object, a
	// text): kept so the check can refuse it by its field's name instead of
	// the whole dialect failing to decode, or the rules being dropped.
	notList bool
}

// Patterns is a field's ordered list of value rules.
type Patterns []Pattern

// UnmarshalJSON reads a list. Anything else is kept as a mark the check
// refuses (CompilePatterns): never silently ignored.
func (p *Patterns) UnmarshalJSON(b []byte) error {
	t := bytes.TrimSpace(b)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		*p = nil
		return nil
	}
	if t[0] != '[' {
		*p = Patterns{{notList: true}}
		return nil
	}
	// A pattern takes "match" and "value" only: a misspelt key is refused,
	// as the door's own fields are (callbackmap's DisallowUnknownFields).
	dec := json.NewDecoder(bytes.NewReader(t))
	dec.DisallowUnknownFields()
	var list []Pattern
	if err := dec.Decode(&list); err != nil {
		return err
	}
	*p = list
	return nil
}

// compiledPattern is a Pattern ready to run.
type compiledPattern struct {
	re    *regexp.Regexp
	match string
	value string
}

// PatternError is a refused pattern, named by its place in the dialect:
// "request_map.<alias>.patterns[<i>]", or "request_map.<alias>.patterns"
// for the list itself. Its text begins with that name, so whoever shows the
// refusal can find the field in it.
type PatternError struct {
	Field string
	Why   string
}

func (e *PatternError) Error() string { return e.Field + ": " + e.Why }

// CompilePatterns checks the field's patterns and makes them ready. `value`
// (optional) judges each pattern's Value as well — a receipt's status, whose
// value must be one of the eight words. A field with no patterns has nothing
// to do.
func (f *Field) CompilePatterns(value func(string) error) error {
	f.compiled = nil
	if len(f.Patterns) == 0 {
		return nil
	}
	list := "request_map." + f.Alias + ".patterns"
	if len(f.Patterns) == 1 && f.Patterns[0].notList {
		return &PatternError{Field: list, Why: `give a list of {"match": "<regex>", "value": "<our value>"}`}
	}
	if len(f.Patterns) > MaxPatterns {
		return &PatternError{Field: list, Why: fmt.Sprintf("at most %d patterns on a field — this one has %d", MaxPatterns, len(f.Patterns))}
	}
	out := make([]compiledPattern, 0, len(f.Patterns))
	for i, p := range f.Patterns {
		at := fmt.Sprintf("%s[%d]", list, i)
		if p.Match == "" {
			return &PatternError{Field: at, Why: "the pattern is empty"}
		}
		if n := len([]rune(p.Match)); n > MaxPatternChars {
			return &PatternError{Field: at, Why: fmt.Sprintf("the pattern is %d characters — at most %d", n, MaxPatternChars)}
		}
		re, err := regexp.Compile(p.Match)
		if err != nil {
			return &PatternError{Field: at, Why: fmt.Sprintf("the pattern %q does not compile: %v", p.Match, err)}
		}
		if strings.TrimSpace(p.Value) == "" {
			return &PatternError{Field: at, Why: fmt.Sprintf("the pattern %q gives no value", p.Match)}
		}
		if value != nil {
			if err := value(p.Value); err != nil {
				return &PatternError{Field: at, Why: err.Error()}
			}
		}
		out = append(out, compiledPattern{re: re, match: p.Match, value: p.Value})
	}
	f.compiled = out
	return nil
}

// MapValue reads a value through the field's exact map, then its patterns:
// the value to take, and what gave it — "map <key>", "pattern <match>", or
// "none" (the value is returned as it was sent).
func (f *Field) MapValue(v string) (string, string) {
	if mapped, ok := f.Map[v]; ok {
		return mapped, "map " + v
	}
	pats := f.compiled
	if pats == nil && len(f.Patterns) > 0 {
		// Not compiled (a Field made in code, not loaded): compiled here,
		// once per call. A refused list maps nothing.
		c := *f
		if c.CompilePatterns(nil) != nil {
			return v, "none"
		}
		pats = c.compiled
	}
	for _, p := range pats {
		idx := p.re.FindStringSubmatchIndex(v)
		if idx == nil {
			continue
		}
		return string(p.re.ExpandString(nil, p.value, v, idx)), "pattern " + p.match
	}
	return v, "none"
}

// HasValueRules says whether the field translates values at all.
func (f *Field) HasValueRules() bool { return len(f.Map) > 0 || len(f.Patterns) > 0 }

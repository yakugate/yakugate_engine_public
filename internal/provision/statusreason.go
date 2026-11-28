package provision

import (
	"strings"
	"unicode/utf8"
)

// Why an account was switched off or on (customer scope PF-04, Saleem 18 Nov
// 2026: "a reason when a person disables an account", picked from a short
// list plus a note; the history and the active / suspended report are the
// audit log). [SCOPE P14-ACCT]
//
// A person switching an account OFF picks a reason; Other needs a note. A
// person switching it ON may add a note (and may name a reason). The switch
// is audited as accounts.disabled / accounts.enabled with detail {reason,
// note, from, to, source}, and the row is written in the switch's own
// transaction: a switch whose audit row cannot be written does not happen.
//
// ONE RULE AT BOTH DOORS: the Admin API's twin is
// p13-backend/src/services/accountStatus.js (cleanStatusReason). Both read
// sqa/e2e/shared/status-reason-vectors.json. Change together.

// StatusReasons are the reasons, as stored.
var StatusReasons = []string{"customer_request", "non_payment", "abuse", "compliance", "other"}

// StatusNoteMax is the longest note, in characters.
const StatusNoteMax = 500

// The fields a refusal of CleanStatusReason names.
const (
	SRFieldReason SenderMasterField = "status_reason"
	SRFieldNote   SenderMasterField = "status_note"
)

// CleanStatusReason judges the reason and note of a switch, with no
// database. disabling = the switch turns the account off. It answers the
// reason as stored ("" = none) and the note (trimmed, inner runs of spaces
// and line breaks made one space).
//
//   - reason: one of StatusReasons, any case, spaces or hyphens for the
//     underscore ("Non payment", "non-payment"); required when disabling,
//     optional when enabling;
//   - note: at most StatusNoteMax characters; required with "other".
func CleanStatusReason(disabling bool, reason, note string) (string, string, error) {
	refuse := func(f SenderMasterField, format string, a ...any) (string, string, error) {
		return "", "", SenderMasterRefusal{Field: f, Err: refusef(format, a...)}
	}
	r := strings.ToLower(strings.TrimSpace(reason))
	r = strings.Join(strings.FieldsFunc(r, func(c rune) bool { return c == ' ' || c == '-' || c == '_' }), "_")
	if r != "" {
		known := false
		for _, v := range StatusReasons {
			if v == r {
				known = true
				break
			}
		}
		if !known {
			return refuse(SRFieldReason, "%q is not a reason: pick customer request, non-payment, abuse, compliance or other", strings.TrimSpace(reason))
		}
	} else if disabling {
		return refuse(SRFieldReason, "say why the account is switched off: customer request, non-payment, abuse, compliance or other")
	}
	n := strings.Join(strings.Fields(note), " ")
	if utf8.RuneCountInString(n) > StatusNoteMax {
		return refuse(SRFieldNote, "a note may be %d characters; this one is %d", StatusNoteMax, utf8.RuneCountInString(n))
	}
	if r == "other" && n == "" {
		return refuse(SRFieldNote, `with "other", write a note that says why`)
	}
	return r, n, nil
}

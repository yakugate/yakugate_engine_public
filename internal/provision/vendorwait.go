package provision

// Whether an SMPP vendor's next batch waits for the last one's answers
// (Saleem, 28 Nov 2026: "each submit_sm in one second must wait for
// submit_sm_responses then submit new chunk"; then "default is off and
// configurable against each vendor"). Stored in protocol_config.wait_answers:
//
//	yes      a session sends its next batch only once every submit_sm of the
//	         last one is answered or timed out
//	no       a check sends whatever the window has free (the batches overlap)
//	(none)   the gateway's YAKU_SMPP_WAIT_ANSWERS, off by default
//
// SMPP vendors only. The engine reads it in smppvendor (waitsForAnswers).
//
// ONE RULE AT BOTH DOORS ("one database, two doors"): the Admin API's twin is
// routes/resources.js (WAIT_ANSWERS in assertVendorWords); shared cases:
// sqa/e2e/shared/vendor-tps-vectors.json "wait_answers". Change together.

import "strings"

// WaitAnswers are the words a person picks from: gateway (the gateway's
// setting; nothing stored), yes, no.
func WaitAnswers() []string { return []string{"gateway", "yes", "no"} }

// CleanWaitAnswers is the rule for protocol_config.wait_answers: trimmed,
// any case; yes and no are stored lower case; "" and "gateway" = none stored
// (the gateway's setting).
func CleanWaitAnswers(s string) (string, error) {
	switch w := strings.ToLower(strings.TrimSpace(s)); w {
	case "", "gateway":
		return "", nil
	case "yes", "no":
		return w, nil
	}
	return "", refusef("wait_answers: %q is not allowed — use yes (the next batch waits for every answer of the last), "+
		"no (it does not wait) or gateway (YAKU_SMPP_WAIT_ANSWERS decides)", s)
}

// Whether an SMPP vendor's sessions send evenly, counted in packets (Saleem,
// 28 Nov 2026: "100 mean 100 packets mt+dlr, if 60 were dlrs in that second
// we need to 40 mt only"). Stored in protocol_config.send_evenly: yes, or none
// (no). Needs a TPS on the vendor's deployments; the engine reads it in
// smppvendor/even.go. Same doors as wait_answers (resources.js SEND_EVENLY;
// shared cases vendor-tps-vectors.json "send_evenly").

// SendEvenly are the words a person picks from.
func SendEvenly() []string { return []string{"no", "yes"} }

// CleanSendEvenly is the rule for protocol_config.send_evenly: trimmed, any
// case; yes is stored; "" and no = none stored.
func CleanSendEvenly(s string) (string, error) {
	switch w := strings.ToLower(strings.TrimSpace(s)); w {
	case "", "no":
		return "", nil
	case "yes":
		return w, nil
	}
	return "", refusef("send_evenly: %q is not allowed — use yes (each session sends its packets evenly, MT and the "+
		"receipts/MO its TPS counts together within the TPS in any second) or no", s)
}

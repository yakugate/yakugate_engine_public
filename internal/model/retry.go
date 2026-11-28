package model

import (
	"fmt"
	"time"
)

// Retry is a routing rule's retries (config/0131): how many rounds after the
// first a message may have, and how long it waits before each. A round is
// Main, then every backup; a round in which no vendor took the message sends
// it back to its queue to wait, and the next round starts again from Main.
//
// Since 16 Nov 2026 (Saleem: "there should not be any max attempts for
// messages with vendor, rule always") a message tried again on the SAME
// vendor — no answer in time, a bind lost before the answer, a status code
// whose retry is "same", a rule with one vendor — uses these too: each such
// try is a round. Until then those took the vendor's max_attempts (else
// YAKU_MAX_ATTEMPTS, 5) and a fixed 30 s doubling wait, whatever the rule
// said. It lives here, not in internal/sendplan, so the vendor roles and
// internal/giveup can read it (sendplan.Retry is this type).
type Retry struct {
	Rounds     int    `json:"rounds"`       // retries after the first round
	FirstSec   int    `json:"first_sec"`    // wait before the second round
	Backoff    string `json:"backoff"`      // "double" | "same"
	MaxWaitSec int    `json:"max_wait_sec"` // longest wait when doubling
}

// DefaultRetry is the gateway's retries for a rule that sets none: five
// retries, 30 s doubling up to 30 min.
var DefaultRetry = Retry{Rounds: 5, FirstSec: 30, Backoff: "double", MaxWaitSec: 1800}

// Validate checks a rule's retries.
func (r Retry) Validate() error {
	if r.Rounds < 0 || r.Rounds > 50 {
		return fmt.Errorf("retries: %d is outside 0..50", r.Rounds)
	}
	if r.FirstSec < 1 || r.FirstSec > 86400 {
		return fmt.Errorf("retries: first wait %d s is outside 1 s..1 day", r.FirstSec)
	}
	if r.Backoff != "double" && r.Backoff != "same" {
		return fmt.Errorf("retries: backoff %q must be double or same", r.Backoff)
	}
	if r.MaxWaitSec < r.FirstSec || r.MaxWaitSec > 86400 {
		return fmt.Errorf("retries: longest wait %d s must be between the first wait and 1 day", r.MaxWaitSec)
	}
	return nil
}

// Wait is how long a message waits before round n+1, after n failed rounds
// (n >= 1).
func (r Retry) Wait(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	s := r.FirstSec
	if r.Backoff == "double" {
		for i := 1; i < n && s < r.MaxWaitSec; i++ {
			s *= 2
		}
		if s > r.MaxWaitSec {
			s = r.MaxWaitSec
		}
	}
	return time.Duration(s) * time.Second
}

// WithDefaults fills unset fields from DefaultRetry (a rule stores NULL for
// "the gateway's default").
func (r Retry) WithDefaults(set bool) Retry {
	if !set {
		return DefaultRetry
	}
	if r.FirstSec == 0 {
		r.FirstSec = DefaultRetry.FirstSec
	}
	if r.Backoff == "" {
		r.Backoff = DefaultRetry.Backoff
	}
	if r.MaxWaitSec == 0 {
		r.MaxWaitSec = DefaultRetry.MaxWaitSec
		if r.MaxWaitSec < r.FirstSec {
			r.MaxWaitSec = r.FirstSec
		}
	}
	return r
}

// RuleRetry is a rule's retries from its stored columns (routes.retry_rounds,
// retry_first_sec, retry_backoff, retry_max_wait_sec; nil = NULL): all NULL
// is the gateway's default; a NULL count is the default count; the other
// NULLs are filled from the default. Retries that do not validate are the
// default too, with the reason.
func RuleRetry(rounds, firstSec *int, backoff *string, maxWaitSec *int) (Retry, error) {
	if rounds == nil && firstSec == nil && backoff == nil && maxWaitSec == nil {
		return DefaultRetry, nil
	}
	r := Retry{Rounds: DefaultRetry.Rounds}
	if rounds != nil {
		r.Rounds = *rounds
	}
	if firstSec != nil {
		r.FirstSec = *firstSec
	}
	if backoff != nil {
		r.Backoff = *backoff
	}
	if maxWaitSec != nil {
		r.MaxWaitSec = *maxWaitSec
	}
	r = r.WithDefaults(true)
	if err := r.Validate(); err != nil {
		return DefaultRetry, err
	}
	return r, nil
}

// TriesLeft says a message may have one more round after this one: its rule
// allows more retries than the rounds already failed (SendRound).
func (r Retry) TriesLeft(m Message) bool { return m.SendRound < r.Rounds }

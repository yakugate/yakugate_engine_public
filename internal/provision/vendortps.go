package provision

// What an SMPP vendor's TPS counts, and a vendor's deployments (Saleem, 12
// Nov 2026: "jazz is throttling and it considers all incoming dlr as well in
// our mt tps … this is not only for jazz it is for all"; "we also need to set
// number of session per deployment"; a vendor's MO and DLR rates "remove from
// vendor").
//
// ONE RULE AT BOTH DOORS ("one database, two doors"): the Admin API's twins
// are routes/resources.js (protocol_config.tps_counts, tps_per; shared
// cases: sqa/e2e/shared/vendor-tps-vectors.json) and
// services/deployments.js (a vendor's entries). Change together.

import (
	"strconv"
	"strings"

	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/throttlectl"
)

// TPSCounts are what an SMPP vendor's TPS may count, stored in
// protocol_config.tps_counts:
//
//	mt      our submits only (the default; no word = mt)
//	mt_dlr  our submits and the receipts the vendor sends us
//	mt_mo   our submits and the MO the vendor sends us
//	all     our submits, its receipts and its MO
func TPSCounts() []string { return []string{"mt", "mt_dlr", "mt_mo", "all"} }

// DefaultTPSCounts is what a vendor counts until one is chosen.
const DefaultTPSCounts = "mt"

// CleanTPSCounts is the rule for protocol_config.tps_counts: trimmed, any
// case, stored lower case; "" = the default.
func CleanTPSCounts(s string) (string, error) {
	w := strings.ToLower(strings.TrimSpace(s))
	if w == "" {
		return DefaultTPSCounts, nil
	}
	if !oneOf(w, TPSCounts()) {
		return "", refusef("tps_counts: %q is not allowed — use mt (our submits only), mt_dlr (and the receipts it sends us), "+
			"mt_mo (and the MO it sends us) or all", s)
	}
	return w, nil
}

// TPSPer is what a vendor's per-deployment TPS (deployments[].mt_throughput)
// is for, stored in protocol_config.tps_per (Saleem, 14 Nov 2026: "introduce
// setting on vendor side that weather given tps is per deployment or per
// session per deployment"):
//
//	deployment  the whole deployment, shared equally by its sessions (the
//	            default; no word = deployment; the rule since 12 Nov)
//	session     each live session of the deployment: the deployment may send
//	            TPS × its sessions that are up
//
// SMPP vendors only, like tps_counts: an HTTP vendor has no sessions.
func TPSPer() []string { return []string{"deployment", "session"} }

// DefaultTPSPer is what a vendor's TPS is for until one is chosen.
const DefaultTPSPer = "deployment"

// CleanTPSPer is the rule for protocol_config.tps_per: trimmed, any case,
// stored lower case; "" = the default.
func CleanTPSPer(s string) (string, error) {
	w := strings.ToLower(strings.TrimSpace(s))
	if w == "" {
		return DefaultTPSPer, nil
	}
	if !oneOf(w, TPSPer()) {
		return "", refusef("tps_per: %q is not allowed — use deployment (the TPS is for the whole deployment, "+
			"shared by its sessions) or session (each session may send the whole TPS)", s)
	}
	return w, nil
}

// CleanVendorDeployments is the rule for a vendor's deployments entries: an
// MT rate and a number of sessions, never an MO or DLR rate (we never send a
// vendor MO or receipts; an HTTP vendor's incoming calls are limited on its
// inbound door), sessions 1 to deployment.MaxSessions (none given = 1).
func CleanVendorDeployments(l deployment.List) error {
	for _, a := range l {
		if a.MOThroughput != 0 || a.DLRThroughput != 0 {
			return refusef("deployments: %s gives an MO or DLR rate — a vendor's receipts and MO are limited on its inbound door, "+
				"never on its deployments", a.ID)
		}
		if a.MTThroughput < 0 {
			return refusef("deployments: %s has a negative send rate", a.ID)
		}
		if a.Sessions < 0 || a.Sessions > deployment.MaxSessions {
			return refusef("deployments: %s asks for %d sessions — at least 1 and at most %d",
				a.ID, a.Sessions, deployment.MaxSessions)
		}
	}
	return nil
}

// What a vendor's sending does when the vendor throttles us (Saleem, 25 Nov
// 2026: "it must be setting based, 0 means 0 and we need to choose between
// throttle pause or reduce tps"). The engine's reading is
// internal/throttlectl; the Admin API's twin is routes/resources.js
// (assertVendorThrottle); shared cases sqa/e2e/shared/vendor-tps-vectors.json
// "throttle". Change together.
//
//	throttle_mode         pause (the default) | reduce — protocol_config
//	throttle_pause_sec    0..3600, 0 = no pause — the vendors column
//	throttle_step_pct     1..90 (10) — the n % of each cut and each rise
//	throttle_observe_sec  1..3600 (10) — the n seconds of each window
//	throttle_min_tps      1.. (1) — never below; at most each deployment's TPS
//
// SMPP, HTTP and SOAP vendors (a pull vendor is not sent to).

// ThrottleModes are the two ways.
func ThrottleModes() []string { return []string{throttlectl.ModePause, throttlectl.ModeReduce} }

// CleanThrottleMode is the rule for protocol_config.throttle_mode: trimmed,
// any case, stored lower case; "" = pause.
func CleanThrottleMode(s string) (string, error) {
	w := strings.ToLower(strings.TrimSpace(s))
	if w == "" {
		return throttlectl.ModePause, nil
	}
	if !oneOf(w, ThrottleModes()) {
		return "", refusef("throttle_mode: %q is not allowed — use pause (its sending stops for the throttle pause) "+
			"or reduce (its TPS is lowered step by step, and raised again once the throttles stop)", s)
	}
	return w, nil
}

// throttleWhole reads a whole number from lo to hi; "" is def.
func throttleWhole(key, s string, lo, hi, def int, what string) (int, error) {
	t := strings.TrimSpace(s)
	if t == "" {
		return def, nil
	}
	n, err := strconv.Atoi(t)
	if err != nil || n < lo || (hi > 0 && n > hi) {
		if hi <= 0 {
			return 0, refusef("%s: %q — %s, a whole number of at least %d", key, s, what, lo)
		}
		return 0, refusef("%s: %q — %s, a whole number from %d to %d", key, s, what, lo, hi)
	}
	return n, nil
}

// CleanThrottlePause is the rule for throttle_pause_sec: 0 to 3600 seconds,
// 0 = no pause; "" = 0.
func CleanThrottlePause(s string) (int, error) {
	return throttleWhole("throttle_pause_sec", s, 0, throttlectl.MaxPauseSec, 0,
		"the seconds its sending stops after a throttle (0 = it does not stop)")
}

// CleanThrottleStep is the rule for throttle_step_pct: 1 to 90; "" = 10.
func CleanThrottleStep(s string) (int, error) {
	return throttleWhole("throttle_step_pct", s, throttlectl.MinStepPct, throttlectl.MaxStepPct, throttlectl.DefaultStepPct,
		"the percent its TPS is lowered by at each throttle window and raised by at each quiet one")
}

// CleanThrottleObserve is the rule for throttle_observe_sec: 1 to 3600;
// "" = 10.
func CleanThrottleObserve(s string) (int, error) {
	return throttleWhole("throttle_observe_sec", s, throttlectl.MinObserveSec, throttlectl.MaxObserveSec, throttlectl.DefaultObserveSec,
		"the seconds each lowered or raised TPS is watched before the next step")
}

// CleanThrottleMinTPS is the rule for throttle_min_tps: at least 1; "" = 1.
func CleanThrottleMinTPS(s string) (int, error) {
	return throttleWhole("throttle_min_tps", s, 1, 0, throttlectl.DefaultMinTPS,
		"the lowest TPS a throttle may take it to")
}

// CheckThrottleReduce is the rule for reduce mode against the vendor's
// deployments: every deployment it is on has a TPS (there is nothing to
// lower otherwise), it is on at least one, and the lowest TPS is no higher
// than any of them.
func CheckThrottleReduce(deps deployment.List, minTPS int) error {
	if len(deps) == 0 {
		return refusef("throttle_mode: reduce lowers the vendor's TPS, and it is on no deployment, so it has none — " +
			"place it on its deployments with a TPS first, or choose pause")
	}
	for _, d := range deps {
		if d.MTThroughput <= 0 {
			return refusef("throttle_mode: reduce lowers the vendor's TPS, and it has none on %s — "+
				"give it a TPS there first, or choose pause", d.ID)
		}
		if minTPS > d.MTThroughput {
			return refusef("throttle_min_tps: %d is above its TPS on %s (%d) — the lowest TPS is at most its TPS on every deployment",
				minTPS, d.ID, d.MTThroughput)
		}
	}
	return nil
}

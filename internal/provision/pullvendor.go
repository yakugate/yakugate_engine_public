package provision

import (
	"strconv"
	"strings"
)

// A pull vendor's settings (Saleem, 23 Nov 2026: a vendor of transport "pull"
// fetches our messages from its door on the pull-vendor role), kept in
// vendors.protocol_config:
//
//	pull_store  where its waiting messages are kept: database | redis, or
//	            "" = where this install's queues are (YAKU_QUEUE_BACKEND)
//	pull_max    the most messages one fetch gives (1..PullMaxCap; none = 100)
//
// One rule written twice: here (the console's door) and the Admin API's
// services/pullVendor.js cleanPullSettings; both read
// sqa/e2e/shared/pull-vendor-vectors.json.

// PullStores are the stores a pull vendor's messages may be kept in.
func PullStores() []string { return []string{"database", "redis"} }

// DefaultPullMax is how many one fetch gives when nothing is set.
const DefaultPullMax = 100

// PullMaxCap is the most pull_max may be.
const PullMaxCap = 1000

// CleanPullStore is pull_store as kept: "" (the install's queues), database
// or redis.
func CleanPullStore(s string) (string, error) {
	w := strings.ToLower(strings.TrimSpace(s))
	if w == "" || oneOf(w, PullStores()) {
		return w, nil
	}
	return "", refusef("pull_store: %q is not allowed — use database or redis, or leave it empty for where this gateway's queues are", s)
}

// CleanPullMax is pull_max as kept: 0 (none given) becomes DefaultPullMax.
func CleanPullMax(n int) (int, error) {
	if n == 0 {
		return DefaultPullMax, nil
	}
	if n < 1 || n > PullMaxCap {
		return 0, refusef("pull_max: %s is not allowed — one fetch gives 1 to %d messages", strconv.Itoa(n), PullMaxCap)
	}
	return n, nil
}

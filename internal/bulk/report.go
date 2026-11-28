package bulk

import (
	"sync"
	"time"
)

// LastFault keeps the newest fault a campaign role met and how many it met
// since it started, for its status report (monitoring, 20 Nov 2026: Saleem,
// "no proper monitoring is there for these"). Cheap: one lock, taken only
// when something went wrong.
type LastFault struct {
	mu  sync.Mutex
	msg string
	at  time.Time
	n   int64
}

// Note keeps msg as the newest fault, met at at. A long message is cut to
// 200 characters: a status report is not a log.
func (f *LastFault) Note(at time.Time, msg string) {
	if len(msg) > 200 {
		msg = msg[:200] + "…"
	}
	f.mu.Lock()
	f.msg, f.at = msg, at
	f.n++
	f.mu.Unlock()
}

// Put writes the faults into a status section: errors (how many since the
// role started), and when there was one, last_error and last_error_at.
func (f *LastFault) Put(sec map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sec["errors"] = f.n
	if f.msg != "" {
		sec["last_error"] = f.msg
		sec["last_error_at"] = f.at.UTC().Format(time.RFC3339)
	}
}

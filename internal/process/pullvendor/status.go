package pullvendor

import (
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/inboundauth"
	"github.com/yakugate/yakugate/internal/monitor"
)

// Monitoring: section pull_vendor, one row a pull vendor (the names were
// given to the portal on 23 Nov 2026). Every figure is this role's memory;
// queue_depth is the count checkHealth read last.

// pullState is one vendor's counters.
type pullState struct {
	since     time.Time // first served by this process
	lastFetch time.Time
	fetches   int64
	given     int64 // messages handed out
	packets   int64 // their SMS parts
	depth     int64
	depthRead bool
	// tps: messages given a second, a 60-second ring.
	tps    [60]int64
	tpsSec [60]int64
	// Fetches its door refused, and by reason (24 Nov 2026).
	refused   int64
	refusedBy map[string]int64
}

// pullStats holds every vendor's counters; its own lock, never held over a
// store call.
type pullStats struct {
	mu sync.Mutex
	m  map[string]*pullState // by lower-case cid
}

func newPullStats() *pullStats { return &pullStats{m: map[string]*pullState{}} }

func (s *pullStats) get(cid string) *pullState {
	k := strings.ToLower(cid)
	st := s.m[k]
	if st == nil {
		st = &pullState{}
		s.m[k] = st
	}
	return st
}

// refused counts one fetch the vendor's door refused, by reason.
func (s *pullStats) refused(cid, code string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.get(cid)
	st.refused++
	if code != "" {
		if st.refusedBy == nil {
			st.refusedBy = map[string]int64{}
		}
		st.refusedBy[code]++
	}
}

// serve notes a vendor served from now (kept if already served).
func (s *pullStats) serve(cid string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.get(cid); st.since.IsZero() {
		st.since = now
	}
}

// keep forgets the vendors not in cids.
func (s *pullStats) keep(cids map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	in := make(map[string]bool, len(cids))
	for c := range cids {
		in[strings.ToLower(c)] = true
	}
	for k := range s.m {
		if !in[k] {
			delete(s.m, k)
		}
	}
}

// fetched notes one fetch that gave msgs messages (packets parts).
func (s *pullStats) fetched(cid string, at time.Time, msgs, packets int64) {
	monitor.Flow.NoteOut(packets) // the gateway's Out line, in parts
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.get(cid)
	st.lastFetch = at
	st.fetches++
	st.given += msgs
	st.packets += packets
	sec := at.Unix()
	i := sec % 60
	if st.tpsSec[i] != sec {
		st.tps[i], st.tpsSec[i] = 0, sec
	}
	st.tps[i] += msgs
}

func (s *pullStats) setDepth(cid string, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.get(cid)
	st.depth, st.depthRead = n, true
}

func (s *pullStats) depthOf(cid string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.get(cid).depth
}

// quietFrom is when a vendor last fetched, else when it was first served.
func (s *pullStats) quietFrom(cid string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.get(cid)
	if !st.lastFetch.IsZero() {
		return st.lastFetch
	}
	return st.since
}

func (st *pullState) tps60(now time.Time) float64 {
	var n int64
	for i := range st.tps {
		if now.Unix()-st.tpsSec[i] < 60 {
			n += st.tps[i]
		}
	}
	return float64(n) / 60
}

// notFetchingAfter is how long a vendor with messages waiting may go
// without a fetch before it shows NOT_FETCHING when its down_after_sec is 0.
const notFetchingAfter = 5 * time.Minute

// activeWithin: a fetch this recent shows ACTIVE.
const activeWithin = time.Minute

// pullStatus names what a vendor is doing.
func pullStatus(hasDoor bool, st pullState, downAfter time.Duration, now time.Time) string {
	if !hasDoor {
		return "NO_DOOR"
	}
	limit := downAfter
	if limit <= 0 {
		limit = notFetchingAfter
	}
	from := st.lastFetch
	if from.IsZero() {
		from = st.since
	}
	if st.depth > 0 && !from.IsZero() && now.Sub(from) >= limit {
		return "NOT_FETCHING"
	}
	if !st.lastFetch.IsZero() && now.Sub(st.lastFetch) < activeWithin {
		return "ACTIVE"
	}
	return "IDLE"
}

// MonitorSections publishes the pull vendors (section pull_vendor).
func (p *Process) MonitorSections() map[string]any {
	vendors := p.vendorList()
	sort.Slice(vendors, func(i, j int) bool { return vendors[i].cid < vendors[j].cid })
	// The doors, read before the stats lock.
	doors := make(map[string]inboundauth.Endpoint, len(vendors))
	for _, v := range vendors {
		if d, ok := p.doors.For(v.cid, inboundauth.KindPull); ok && d.ID != 0 {
			doors[v.cid] = d
		}
	}
	now := p.now()
	rows := make([]map[string]any, 0, len(vendors))
	p.stats.mu.Lock()
	for _, v := range vendors {
		st := *p.stats.get(v.cid) // a copy: the JSON is built after the lock
		d, hasDoor := doors[v.cid]
		host := "/pull/" + v.cid
		if d.CustomPath != "" {
			host = d.CustomPath
		}
		row := map[string]any{
			"vendor_id":   v.id,
			"cid":         v.cid,
			"type":        "PULL",
			"host":        host,
			"status":      pullStatus(hasDoor, st, v.downAfter, now),
			"state":       string(monitor.State(st.lastFetch, now)),
			"fetches":     st.fetches,
			"submitted":   st.given,
			"accepted":    st.given,
			"failed":      int64(0),
			"tps_60s":     round2(st.tps60(now)),
			"queue_depth": st.depth,
			"store":       v.store,
		}
		if !hasDoor {
			row["host"] = ""
		}
		if st.refused > 0 {
			row["refused"] = st.refused
			by := make(map[string]int64, len(st.refusedBy))
			for k, c := range st.refusedBy {
				by[k] = c
			}
			row["refused_by"] = by
		}
		if !st.lastFetch.IsZero() {
			row["last_fetch"] = st.lastFetch.UTC().Format(time.RFC3339)
		}
		rows = append(rows, row)
	}
	p.stats.mu.Unlock()
	return p.recQ.AddTo(map[string]any{
		"pull_vendor": map[string]any{
			"listen":        p.addr,
			"vendors_total": len(rows),
			"vendors":       rows,
		},
	})
}

func round2(f float64) float64 { return float64(int64(f*100)) / 100 }

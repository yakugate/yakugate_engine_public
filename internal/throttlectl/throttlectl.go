// Package throttlectl is what a vendor's sending does when the vendor
// throttles us (Saleem, 25 Nov 2026: "it must be setting based, 0 means 0 and
// we need to choose between throttle pause or reduce tps").
//
// Two ways, chosen per vendor (protocol_config.throttle_mode):
//
//	pause   the vendor's sending stops for throttle_pause_sec (the vendors
//	        column) — 0 means no pause at all, not a default
//	reduce  the vendor's TPS is cut by throttle_step_pct and held for
//	        throttle_observe_sec; a throttle in that window cuts it again,
//	        a window with none raises it by the same step, window by window,
//	        back up to the TPS it is set to. Never below throttle_min_tps.
//
// The message a throttle refused is handled the same in both: tried again
// where its retry_on says. Only the pace changes.
//
// The rules are written once more at the doors that save them
// (provision.CleanThrottle*, the Admin API's routes/resources.js; shared
// cases sqa/e2e/shared/vendor-tps-vectors.json "throttle"). This package only
// reads what was stored: a value out of range is read as its default.
package throttlectl

import (
	"encoding/json"
	"math"
	"strings"
	"sync"
	"time"
)

// The two ways.
const (
	ModePause  = "pause"
	ModeReduce = "reduce"
)

// The limits and defaults of the settings (the doors refuse outside them).
const (
	MaxPauseSec       = 3600
	DefaultStepPct    = 10
	MinStepPct        = 1
	MaxStepPct        = 90
	DefaultObserveSec = 10
	MinObserveSec     = 1
	MaxObserveSec     = 3600
	DefaultMinTPS     = 1
)

// Settings are one vendor's throttle settings.
type Settings struct {
	Mode       string // ModePause | ModeReduce
	PauseSec   int    // pause: seconds its sending stops; 0 = none
	StepPct    int    // reduce: the n % of each cut and each rise
	ObserveSec int    // reduce: the n seconds of each window
	MinTPS     int    // reduce: never below this (the TPS's own unit)
}

// Reduce says whether the vendor's TPS is lowered rather than its sending
// paused.
func (s Settings) Reduce() bool { return s.Mode == ModeReduce }

// Pause is how long a throttle stops the vendor's sending (0 = not at all,
// and always 0 in reduce mode).
func (s Settings) Pause() time.Duration {
	if s.Reduce() || s.PauseSec <= 0 {
		return 0
	}
	return time.Duration(min(s.PauseSec, MaxPauseSec)) * time.Second
}

// Observe is the length of one window.
func (s Settings) Observe() time.Duration { return time.Duration(s.ObserveSec) * time.Second }

// protocolKeys are the protocol_config keys read here.
type protocolKeys struct {
	Mode       string `json:"throttle_mode"`
	StepPct    any    `json:"throttle_step_pct"`
	ObserveSec any    `json:"throttle_observe_sec"`
	MinTPS     any    `json:"throttle_min_tps"`
}

// Parse reads a vendor's settings from its protocol_config (JSON text) and
// its throttle_pause_sec column. Missing or unreadable values are their
// defaults; a negative pause is none.
func Parse(protocolJSON string, pauseSec int) Settings {
	var k protocolKeys
	_ = json.Unmarshal([]byte(protocolJSON), &k)
	return FromValues(k.Mode, pauseSec, whole(k.StepPct), whole(k.ObserveSec), whole(k.MinTPS))
}

// FromValues is Parse for values already read (0 = not set).
func FromValues(mode string, pauseSec, stepPct, observeSec, minTPS int) Settings {
	s := Settings{Mode: ModePause, PauseSec: max(pauseSec, 0)}
	if strings.EqualFold(strings.TrimSpace(mode), ModeReduce) {
		s.Mode = ModeReduce
	}
	s.StepPct = inRange(stepPct, MinStepPct, MaxStepPct, DefaultStepPct)
	s.ObserveSec = inRange(observeSec, MinObserveSec, MaxObserveSec, DefaultObserveSec)
	s.MinTPS = DefaultMinTPS
	if minTPS >= 1 {
		s.MinTPS = minTPS
	}
	return s
}

func inRange(v, lo, hi, def int) int {
	if v < lo || v > hi {
		return def
	}
	return v
}

// whole reads a JSON number or a digit string; anything else is 0.
func whole(v any) int {
	switch x := v.(type) {
	case float64:
		if x == math.Trunc(x) && x >= 0 && x <= 1e9 {
			return int(x)
		}
	case string:
		n := 0
		s := strings.TrimSpace(x)
		if s == "" || len(s) > 9 {
			return 0
		}
		for _, c := range s {
			if c < '0' || c > '9' {
				return 0
			}
			n = n*10 + int(c-'0')
		}
		return n
	}
	return 0
}

// The states of a controller.
const (
	StateSteady     = "steady"     // at its set TPS, nothing being watched
	StateReducing   = "reducing"   // lowered; its last window had a throttle
	StateRecovering = "recovering" // lowered or just raised; its last window was quiet
)

// Change is one move of a controller's TPS, for the vendor's log.
type Change struct {
	Event    string // rate_cut | rate_raise | rate_restored
	From, To int
	Set      int
}

// Controller lowers and raises one vendor's TPS in reduce mode. Safe for use
// by the vendor's sessions at once. The zero value is not ready: New.
type Controller struct {
	mu        sync.Mutex
	s         Settings
	set       int // the TPS it was last asked for (its unit: what Rate is given)
	active    int // 0 = at the set TPS (steady)
	state     string
	windowEnd time.Time
	hit       bool // a throttle in the current window
	changedAt time.Time
	throttles int64
	onChange  func(Change)
}

// New makes a controller with settings s. onChange (may be nil) is told of
// every move of the TPS, outside the controller's lock.
func New(s Settings, onChange func(Change)) *Controller {
	return &Controller{s: s, state: StateSteady, onChange: onChange}
}

// Configure takes a vendor's settings again (a reload). Leaving reduce mode
// puts the TPS back at once; the TPS a lowered controller is at is kept
// otherwise (and held to the new lowest TPS).
func (c *Controller) Configure(s Settings) {
	var ch *Change
	c.mu.Lock()
	c.s = s
	if !s.Reduce() && c.active > 0 {
		ch = &Change{Event: "rate_restored", From: c.active, To: c.set, Set: c.set}
		c.steady(time.Now())
	} else if s.Reduce() && c.active > 0 && c.active < s.MinTPS {
		c.active = min(s.MinTPS, c.set)
		if c.active >= c.set {
			c.steady(time.Now())
		}
	}
	c.mu.Unlock()
	c.tell(ch)
}

// Settings are the controller's settings now.
func (c *Controller) Settings() Settings {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.s
}

// Throttled notes one throttle from the vendor, set being the TPS it is set
// to (as Rate is given it). In reduce mode a controller at its set TPS cuts
// at once and starts watching; one already lowered counts it against its
// current window. Pause mode only counts it.
func (c *Controller) Throttled(set int, now time.Time) {
	var ch []Change
	c.mu.Lock()
	c.throttles++
	ch = c.setTo(set, now)
	if c.s.Reduce() && c.set > 0 {
		ch = append(ch, c.advance(now)...)
		if c.active == 0 {
			if x := c.cut(now); x != nil {
				ch = append(ch, *x)
			}
			c.state = StateReducing
			c.windowEnd = now.Add(c.s.Observe())
			c.hit = false
		} else {
			c.hit = true
		}
	}
	c.mu.Unlock()
	for i := range ch {
		c.tell(&ch[i])
	}
}

// Rate is the TPS to send at now, given the TPS the vendor is set to (its
// unit: per deployment or per session, whatever the caller multiplies).
// 0 = no rate set: no limit, and nothing to lower.
func (c *Controller) Rate(set int, now time.Time) int {
	c.mu.Lock()
	ch := c.setTo(set, now)
	ch = append(ch, c.advance(now)...)
	r := c.rateLocked()
	c.mu.Unlock()
	for i := range ch {
		c.tell(&ch[i])
	}
	return r
}

// setTo takes the TPS the vendor is set to now: one at or under the lowered
// TPS ends the lowering. Under mu.
func (c *Controller) setTo(set int, now time.Time) []Change {
	if set == c.set {
		return nil
	}
	c.set = set
	var ch []Change
	if set <= 0 || c.active >= set {
		if c.active > 0 && set > 0 {
			ch = append(ch, Change{Event: "rate_restored", From: c.active, To: set, Set: set})
		}
		c.steady(now)
	}
	return ch
}

func (c *Controller) rateLocked() int {
	if c.set <= 0 || c.active <= 0 || !c.s.Reduce() {
		return c.set
	}
	return c.active
}

// Snapshot is what monitoring shows of a controller.
type Snapshot struct {
	Mode      string
	Set       int // the TPS it is set to (0 = no rate)
	Active    int // the TPS it sends at now
	State     string
	ChangedAt time.Time // the last move of its TPS (zero = never)
	Throttles int64     // throttles noted since start
}

// Snapshot reads the controller as of now (moving its windows on first).
func (c *Controller) Snapshot(now time.Time) Snapshot {
	c.mu.Lock()
	ch := c.advance(now)
	sn := Snapshot{Mode: c.s.Mode, Set: c.set, Active: c.rateLocked(), State: c.state, ChangedAt: c.changedAt, Throttles: c.throttles}
	c.mu.Unlock()
	for i := range ch {
		c.tell(&ch[i])
	}
	return sn
}

// advance closes every window that has ended by now: one with a throttle
// cuts, a quiet one raises, and one that brings the TPS back to its set
// value ends the watching. Windows nobody sent in are quiet. Under mu.
func (c *Controller) advance(now time.Time) []Change {
	var out []Change
	for i := 0; c.active > 0 && !c.windowEnd.IsZero() && !now.Before(c.windowEnd); i++ {
		if i >= 1000 { // a clock jump: start watching from now
			c.windowEnd = now.Add(c.s.Observe())
			break
		}
		end := c.windowEnd
		if c.hit {
			if x := c.cut(end); x != nil {
				out = append(out, *x)
			}
			c.state = StateReducing
		} else {
			x := c.raise(end)
			if x != nil {
				out = append(out, *x)
			}
			if c.active == 0 {
				break // back at its set TPS: steady
			}
			c.state = StateRecovering
		}
		c.hit = false
		c.windowEnd = end.Add(c.s.Observe())
	}
	return out
}

// cut lowers the TPS by the step, never below the lowest TPS. Under mu.
func (c *Controller) cut(at time.Time) *Change {
	from := c.set
	if c.active > 0 {
		from = c.active
	}
	floor := min(max(c.s.MinTPS, 1), c.set)
	to := int(math.Floor(float64(from) * float64(100-c.s.StepPct) / 100))
	if to >= from {
		to = from - 1
	}
	to = max(to, floor)
	c.active = to
	if to == from {
		return nil // already at its lowest
	}
	c.changedAt = at
	return &Change{Event: "rate_cut", From: from, To: to, Set: c.set}
}

// raise lifts the TPS by the step (at least 1), up to its set TPS; at the
// set TPS it is steady again. Under mu.
func (c *Controller) raise(at time.Time) *Change {
	from := c.active
	to := int(math.Ceil(float64(from) * float64(100+c.s.StepPct) / 100))
	if to <= from {
		to = from + 1
	}
	c.changedAt = at
	if to >= c.set {
		c.steady(at)
		c.changedAt = at
		return &Change{Event: "rate_restored", From: from, To: c.set, Set: c.set}
	}
	c.active = to
	return &Change{Event: "rate_raise", From: from, To: to, Set: c.set}
}

func (c *Controller) steady(at time.Time) {
	if c.active > 0 {
		c.changedAt = at
	}
	c.active, c.state, c.windowEnd, c.hit = 0, StateSteady, time.Time{}, false
}

func (c *Controller) tell(ch *Change) {
	if ch != nil && c.onChange != nil {
		c.onChange(*ch)
	}
}

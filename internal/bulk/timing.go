package bulk

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultSpreadMinutes is the spread window of a campaign that names none
// (bulk_campaigns.spread_minutes, config/0201): a clock hour, the rule before
// 23 Nov 2026. MaxSpreadMinutes is the longest window: a day.
const (
	DefaultSpreadMinutes = 60
	MaxSpreadMinutes     = 1440
)

// SpreadWindow is the length of a campaign's spread window: spreadMinutes
// minutes (Saleem, 23 Nov 2026: "split into minutes, configurable"); 0 or
// less is the default hour, more than a day is a day.
func SpreadWindow(spreadMinutes int64) time.Duration {
	if spreadMinutes <= 0 {
		spreadMinutes = DefaultSpreadMinutes
	}
	if spreadMinutes > MaxSpreadMinutes {
		spreadMinutes = MaxSpreadMinutes
	}
	return time.Duration(spreadMinutes) * time.Minute
}

// Slot is when the row at position i (0 = the first row, in seq order) is
// due under a spread of perWindow rows every spreadMinutes minutes: start +
// floor(i / perWindow) windows. perWindow <= 0 (no spread): every row is due
// at start.
func Slot(start time.Time, i, perWindow, spreadMinutes int64) time.Time {
	if perWindow <= 0 || i <= 0 {
		return start
	}
	return start.Add(time.Duration(i/perWindow) * SpreadWindow(spreadMinutes))
}

// LastSlot is when the last of rows rows is due, started at start with
// perWindow rows a window (bundle_expiry refuse): start + floor((rows-1) /
// perWindow) windows; start itself with no spread or no more than one row.
func LastSlot(start time.Time, rows, perWindow, spreadMinutes int64) time.Time {
	return Slot(start, rows-1, perWindow, spreadMinutes)
}

// PastValidity says the row at position i may no longer be sent at now: its
// slot plus the validity hours has passed. A row past it is dropped and its
// money given back (reason DropValidity). validityHours <= 0 = never past.
func PastValidity(start time.Time, i, perWindow, spreadMinutes int64, validityHours int, now time.Time) bool {
	if validityHours <= 0 || start.IsZero() {
		return false
	}
	return !now.Before(Slot(start, i, perWindow, spreadMinutes).Add(time.Duration(validityHours) * time.Hour))
}

// ValidUntil is the ValidUntil stamped on the row's message: its slot plus
// the validity hours (the message expires in its queue after that).
func ValidUntil(start time.Time, i, perWindow, spreadMinutes int64, validityHours int) time.Time {
	if validityHours <= 0 {
		validityHours = 24
	}
	return Slot(start, i, perWindow, spreadMinutes).Add(time.Duration(validityHours) * time.Hour)
}

// Window is a quiet window in minutes after midnight, company time: no
// campaign message is sent from Start (inclusive) to End (exclusive). It may
// wrap midnight (Start > End). The zero Window is no window.
type Window struct {
	Start, End int
	set        bool
}

// ParseWindow reads "HH:MM-HH:MM" (or "" = no window). Start and end must
// differ. The Campaigns tab's own rule (provision.CleanCampaignConfig) has
// refused anything else already; a bad value read here is no window.
func ParseWindow(s string) (Window, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Window{}, nil
	}
	a, b, ok := strings.Cut(s, "-")
	if !ok {
		return Window{}, fmt.Errorf("quiet window %q is not HH:MM-HH:MM", s)
	}
	start, err := hhmm(a)
	if err != nil {
		return Window{}, fmt.Errorf("quiet window %q: %w", s, err)
	}
	end, err := hhmm(b)
	if err != nil {
		return Window{}, fmt.Errorf("quiet window %q: %w", s, err)
	}
	if start == end {
		return Window{}, fmt.Errorf("quiet window %q starts and ends at the same time", s)
	}
	return Window{Start: start, End: end, set: true}, nil
}

func hhmm(s string) (int, error) {
	h, m, ok := strings.Cut(strings.TrimSpace(s), ":")
	if !ok || len(h) != 2 || len(m) != 2 {
		return 0, fmt.Errorf("%q is not HH:MM", s)
	}
	hh, err1 := strconv.Atoi(h)
	mm, err2 := strconv.Atoi(m)
	if err1 != nil || err2 != nil || hh < 0 || hh > 23 || mm < 0 || mm > 59 {
		return 0, fmt.Errorf("%q is not HH:MM", s)
	}
	return hh*60 + mm, nil
}

// Set says the window is there.
func (w Window) Set() bool { return w.set }

// Quiet says now falls inside the window, read in the zone loc.
func (w Window) Quiet(now time.Time, loc *time.Location) bool {
	if !w.set {
		return false
	}
	if loc == nil {
		loc = time.UTC
	}
	t := now.In(loc)
	mins := t.Hour()*60 + t.Minute()
	if w.Start < w.End {
		return mins >= w.Start && mins < w.End
	}
	return mins >= w.Start || mins < w.End // wraps midnight
}

// Ends is when the quiet period now is in ends (zero when now is not quiet).
func (w Window) Ends(now time.Time, loc *time.Location) time.Time {
	if !w.Quiet(now, loc) {
		return time.Time{}
	}
	if loc == nil {
		loc = time.UTC
	}
	t := now.In(loc)
	end := time.Date(t.Year(), t.Month(), t.Day(), w.End/60, w.End%60, 0, 0, loc)
	if !end.After(t) {
		end = end.AddDate(0, 0, 1)
	}
	return end
}

// String is the window as HH:MM-HH:MM ("" when none).
func (w Window) String() string {
	if !w.set {
		return ""
	}
	return fmt.Sprintf("%02d:%02d-%02d:%02d", w.Start/60, w.Start%60, w.End/60, w.End%60)
}

var zones sync.Map // zone name -> *time.Location

// Zone is the company's time zone; "" or unknown = UTC.
func Zone(name string) *time.Location {
	if name == "" {
		return time.UTC
	}
	if v, ok := zones.Load(name); ok {
		return v.(*time.Location)
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		loc = time.UTC
	}
	zones.Store(name, loc)
	return loc
}

// Pacer hands out a campaign run's sends: at most TPS a second. One Pacer
// per account (one owner sends all of an account's campaigns, so the
// account's campaign TPS needs no split); the spread (per_hour rows every
// spread_minutes) is the campaign's own (WindowAllows).
type Pacer struct {
	TPS int

	mu     sync.Mutex
	second int64
	used   int
}

// Take asks for up to n sends now: the number allowed this second (0 =
// wait for the next second).
func (p *Pacer) Take(now time.Time, n int) int {
	if n <= 0 {
		return 0
	}
	tps := p.TPS
	if tps <= 0 {
		tps = 1
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if s := now.Unix(); s != p.second {
		p.second, p.used = s, 0
	}
	left := tps - p.used
	if left <= 0 {
		return 0
	}
	if n > left {
		n = left
	}
	p.used += n
	return n
}

// Give puts back sends taken and not used this second.
func (p *Pacer) Give(now time.Time, n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if now.Unix() == p.second {
		p.used -= n
		if p.used < 0 {
			p.used = 0
		}
	}
}

// WindowStart is the start of the spread window now is in: windows of
// spreadMinutes minutes counted from UTC midnight (a window that does not
// divide a day evenly is counted from the zero time, so it still never
// moves). With the default hour it is the clock hour.
func WindowStart(now time.Time, spreadMinutes int64) time.Time {
	return now.UTC().Truncate(SpreadWindow(spreadMinutes))
}

// WindowAllows is how many more rows a campaign with a spread may send in
// the window now is in, having sent sentThisWindow in it (perWindow <= 0: no
// spread, want back).
func WindowAllows(perWindow, sentThisWindow int64, want int) int {
	if perWindow <= 0 {
		return want
	}
	left := perWindow - sentThisWindow
	if left <= 0 {
		return 0
	}
	if int64(want) > left {
		return int(left)
	}
	return want
}

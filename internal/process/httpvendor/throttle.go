package httpvendor

// A vendor that throttles us (Saleem, 25 Nov 2026): a Status Codes row with
// action throttle holds the vendor's sends for its throttle_pause_sec (0 = not
// at all; it was a fixed second), or — throttle_mode reduce — lowers its rate
// step by step and raises it again once the throttles stop
// (internal/throttlectl). One controller per vendor in this process.

import (
	"time"

	"github.com/yakugate/yakugate/internal/throttlectl"
)

// throttleEntry is one vendor's controller and the rate it was loaded with.
type throttleEntry struct {
	ctl *throttlectl.Controller
	set int
}

// throttleCtl is the vendor's controller, made on first use and given its
// settings at every load.
func (p *Process) throttleCtl(cid string, s throttlectl.Settings, set int) *throttlectl.Controller {
	p.throttleMu.Lock()
	defer p.throttleMu.Unlock()
	if p.throttles == nil {
		p.throttles = map[string]*throttleEntry{}
	}
	e := p.throttles[cid]
	if e == nil {
		log := p.log
		e = &throttleEntry{ctl: throttlectl.New(s, func(ch throttlectl.Change) {
			if log == nil {
				return
			}
			switch ch.Event {
			case "rate_cut":
				log.ForVendor(cid).Warnf(ch.Event, "throttled: rate lowered from %d to %d calls/s (set %d)", ch.From, ch.To, ch.Set)
			case "rate_raise":
				log.ForVendor(cid).Infof(ch.Event, "no throttle for a window: rate raised from %d to %d calls/s (set %d)", ch.From, ch.To, ch.Set)
			default:
				log.ForVendor(cid).Infof(ch.Event, "rate back at its set %d calls/s (was %d)", ch.To, ch.From)
			}
		})}
		p.throttles[cid] = e
	} else {
		e.ctl.Configure(s)
	}
	e.set = set
	return e.ctl
}

// rateNow is the rate v's calls are paced at now: its TPS, or lower while a
// throttle has it lowered. 0 = no rate.
func (v vendorAdapter) rateNow() int {
	if v.submitTPS <= 0 || v.ctl == nil {
		return v.submitTPS
	}
	return v.ctl.Rate(v.submitTPS, time.Now())
}

// throttled is what a throttle row does to v's sending: hold it for its
// pause, or tell its controller (reduce mode).
func (p *Process) throttled(v vendorAdapter) {
	if v.ctl != nil {
		v.ctl.Throttled(v.submitTPS, time.Now())
	}
	if d := v.throttle.Pause(); d > 0 {
		p.holdVendor(v.cid, d)
	}
}

// tpsView is what monitoring shows of a vendor's rate.
type tpsView struct {
	mode        string
	set, active int
	reduced     bool
	state       string
	changedAt   time.Time
}

func (p *Process) tpsNow(cid string, now time.Time) tpsView {
	p.throttleMu.Lock()
	e := p.throttles[cid]
	p.throttleMu.Unlock()
	if e == nil {
		return tpsView{mode: throttlectl.ModePause, state: throttlectl.StateSteady}
	}
	sn := e.ctl.Snapshot(now)
	t := tpsView{mode: sn.Mode, set: e.set, active: e.set, state: throttlectl.StateSteady, changedAt: sn.ChangedAt}
	if e.set > 0 && sn.Set == e.set && sn.Active > 0 && sn.Active < e.set {
		t.active, t.reduced, t.state = sn.Active, true, sn.State
	}
	return t
}

package smppvendor

// A vendor that throttles us (Saleem, 25 Nov 2026): its sessions pause for
// its throttle_pause_sec (0 = not at all), or — throttle_mode reduce — its
// TPS is lowered step by step and raised again once the throttles stop
// (internal/throttlectl). One controller per vendor in this process, shared
// by its sessions, as the vendor's rate is (dealer).

import (
	"time"

	"github.com/yakugate/yakugate/internal/throttlectl"
)

// throttleCtl is vendor id's controller, made on first use and given the
// vendor's settings at every load.
func (p *Process) throttleCtl(id int64, cid string, s throttlectl.Settings) *throttlectl.Controller {
	p.throttleMu.Lock()
	defer p.throttleMu.Unlock()
	if p.throttleCtls == nil {
		p.throttleCtls = map[int64]*throttlectl.Controller{}
	}
	c := p.throttleCtls[id]
	if c == nil {
		log := p.log
		c = throttlectl.New(s, func(ch throttlectl.Change) {
			if log == nil {
				return
			}
			switch ch.Event {
			case "rate_cut":
				log.ForVendor(cid).Warnf(ch.Event, "throttled: TPS lowered from %d to %d (set %d)", ch.From, ch.To, ch.Set)
			case "rate_raise":
				log.ForVendor(cid).Infof(ch.Event, "no throttle for a window: TPS raised from %d to %d (set %d)", ch.From, ch.To, ch.Set)
			default:
				log.ForVendor(cid).Infof(ch.Event, "TPS back at its set %d (was %d)", ch.To, ch.From)
			}
		})
		p.throttleCtls[id] = c
		return c
	}
	c.Configure(s)
	return c
}

// tpsNow is what monitoring shows of v's TPS: the TPS it is set to and the
// one it sends at now (lower while a throttle has it lowered), in the TPS's
// own unit (tps_per).
func (v vendorConn) tpsNow(now time.Time) (set, active int, snap throttlectl.Snapshot) {
	set, active = v.submitTPS, v.submitTPS
	if v.ctl == nil {
		return
	}
	snap = v.ctl.Snapshot(now)
	if set > 0 && snap.Set == set && snap.Active > 0 && snap.Active < set {
		active = snap.Active
	}
	return
}

package pullvendor

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/doorlog"
	"github.com/yakugate/yakugate/internal/giveup"
	"github.com/yakugate/yakugate/internal/vendorhealth"
)

// Run serves the pull vendors' doors until the context is cancelled.
//
//	INPUT   — GET|POST /pull/<vendor_cid>[/<token>], a door's own path, a pull
//	          dialect's own URL: a vendor fetching its messages
//	LOGIC   — the door checks the caller; up to N messages are taken from the
//	          vendor's queue (N = its limit, capped by pull_max and its rate
//	          this second), refused when spent (giveup), long ones joined
//	OUTPUT  — the answer in the door's pull dialect; each message given is
//	          filed as sent (billing, receipt facts, sub_ row, ack, notice)
//
// Beside it: the vendors reloaded every YAKU_VENDOR_RELOAD_SEC, their health
// every healthEvery (waiting and not fetched = failing), and the expiry sweep
// every sweepEvery.
func (p *Process) Run(ctx context.Context) error {
	if p.queue == nil || p.traffic == nil || p.rec == nil {
		p.log.Printf("stores unavailable; pull-vendor idle")
		<-ctx.Done()
		return ctx.Err()
	}
	p.loadVendors(ctx)
	p.doors.Start(ctx, 30*time.Second, p.log.Printf)
	go vendorhealth.NewPublisher(p.traffic.VendorHealth(), "pull-vendor", vendorhealth.Instance(), p.health, p.log.Printf).Run(ctx)
	p.drain.Add(1)
	go func() { defer p.drain.Done(); p.loop(ctx) }()

	mux := http.NewServeMux()
	mux.HandleFunc("/pull/", p.handleDefault)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	// Any other path is a door's own path, a pull dialect's URL, or nothing.
	mux.HandleFunc("/", p.handleOther)
	srv := &http.Server{Addr: p.addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	ln, err := net.Listen("tcp", p.addr)
	if err != nil {
		return fmt.Errorf("pull-vendor listen on %s: %w", p.addr, err)
	}
	// A request the HTTP server refuses by itself is a door refusal too
	// (24 Nov 2026): the listener keeps it (doorlog.Wrap).
	ln = doorlog.Wrap(ln, dal.DoorPull, deployment.ID(), nil)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		// A fetch being answered is finished and filed, not cut: what was
		// given is sent.
		sctx, cancel := context.WithTimeout(context.Background(), stopFor)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	p.listening.Store(true)
	p.log.Printf("pull vendors fetch on %s", p.addr)
	err = srv.Serve(ln)
	p.listening.Store(false)
	if !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-stopped
	p.drain.Wait()
	return ctx.Err()
}

// stopFor is how long a stop waits for the fetches being answered (under the
// supervisor's 20 s).
const stopFor = 15 * time.Second

// Step does nothing: the role is a server loop (Run).
func (p *Process) Step(ctx context.Context) error { return nil }

// ReadyForTraffic: listening, and the doors read once.
func (p *Process) ReadyForTraffic() bool { return p.listening.Load() && p.doors.Loaded() }

const (
	// healthEvery is how often each vendor's waiting messages are counted
	// and its health worked out.
	healthEvery = 5 * time.Second
	// quietAfter is how long a vendor with messages waiting may go without
	// a fetch before it is reported failing (from its last fetch); routing
	// counts it down after its down_after_sec (vendorhealth, the pull rule).
	quietAfter = 10 * time.Second
	// sweepEvery: every so often the vendors that have not fetched lately
	// have their spent messages refused (sweepExpired).
	sweepEvery = 30 * time.Second
	// sweepMost is the most messages one sweep looks at for a vendor.
	sweepMost = 500
)

// loop runs the reload, the health and the expiry sweep until ctx ends.
func (p *Process) loop(ctx context.Context) {
	health := time.NewTicker(healthEvery)
	sweep := time.NewTicker(sweepEvery)
	defer health.Stop()
	defer sweep.Stop()
	p.checkHealth(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-health.C:
			if p.now().Sub(p.loadedAt) >= p.reload {
				p.loadVendors(ctx)
			}
			p.checkHealth(ctx)
		case <-sweep.C:
			p.sweepExpired(ctx)
		}
	}
}

// checkHealth counts each vendor's waiting messages (kept for monitoring)
// and says its health: messages waiting and no fetch for quietAfter =
// failing since its last fetch (or since it was first served); otherwise
// working. An empty queue is never failing.
func (p *Process) checkHealth(ctx context.Context) {
	now := p.now()
	for _, v := range p.vendorList() {
		c, cancel := context.WithTimeout(ctx, 3*time.Second)
		n, err := p.queue.QueuedForVendor(c, v.cid)
		cancel()
		if err != nil {
			continue // the last count stands
		}
		p.stats.setDepth(v.cid, n)
		from := p.stats.quietFrom(v.cid)
		if n > 0 && !from.IsZero() && now.Sub(from) >= quietAfter {
			p.health.FailSince(v.id, from, fmt.Sprintf("%d message(s) waiting", n))
			continue
		}
		p.health.OK(v.id)
	}
}

// sweepExpired refuses the spent messages of the vendors nobody fetches for:
// every sweepEvery, each vendor that has messages waiting and no fetch in the
// last sweepEvery has up to sweepMost taken, those past their validity or
// out of tries refused (giveup), and the rest put back as they were.
func (p *Process) sweepExpired(ctx context.Context) {
	now := p.now()
	for _, v := range p.vendorList() {
		if p.stats.depthOf(v.cid) <= 0 {
			continue
		}
		if from := p.stats.quietFrom(v.cid); !from.IsZero() && now.Sub(from) < sweepEvery {
			continue
		}
		p.sweepOne(ctx, v)
	}
}

// sweepOne is one vendor's sweep.
func (p *Process) sweepOne(ctx context.Context, v pullVendor) {
	msgs, err := p.queue.ClaimSplit(ctx, v.cid, sweepMost, v.split)
	if err != nil {
		p.log.ForVendor(v.cid).Warnf("queue", "expiry sweep take: %v", err)
	}
	if len(msgs) == 0 {
		return
	}
	keep, expired, exhausted := giveup.Sort(msgs, p.now(), &p.retries)
	d := p.refuser()
	for _, m := range expired {
		d.Expired(ctx, m)
	}
	for _, m := range exhausted {
		d.Exhausted(ctx, m)
	}
	p.putBack(ctx, keep)
	if n := len(expired) + len(exhausted); n > 0 {
		p.log.ForVendor(v.cid).Infof("pull", "not fetched lately: %d spent message(s) refused, %d put back", n, len(keep))
	}
}

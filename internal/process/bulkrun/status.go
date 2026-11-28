package bulkrun

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/monitor"
)

// What bulk-run reports to monitoring (20 Nov 2026, Saleem: "bulk are there
// in monitoring, also no proper monitoring is there for these ... proper
// reporting from each"). Every figure is this process's own, kept in memory:
// counters (and the money moved, in millionths) add up across gateways; the
// gauges are what its account runners hold now. No query is made for them.

// figures are bulk-run's counts since it started.
type figures struct {
	// Campaign rows queued (one message each) and dropped (validity,
	// blocked, refused, lost), with the drops by reason.
	rowsSent, rowsDropped monitor.Counter
	dropMu                sync.Mutex
	droppedBy             map[string]int64

	// Test sends finished (sent or failed), and of them failed.
	tests, testsFailed atomic.Int64
	// Campaigns completed, run jobs taken over from another gateway,
	// approvals that expired (sent back for approval).
	completed, takeovers, approvalsExpired atomic.Int64
	// The hold: more money taken when the hold ran out (and refused: the
	// campaign waits for balance), holds released (a campaign completed,
	// its approval expired, it ended, its bundle expired) with what went
	// back, and rows' money given back (dropped rows).
	topUps, topUpsRefused, releases           atomic.Int64
	releasedMicro, releasedUnits              atomic.Int64
	givenBackMicro, givenBackUnits, givenRows atomic.Int64

	// The kill switches on at the last read of an account runner.
	swMu sync.Mutex
	swOn map[string]int
	swAt time.Time

	fault bulk.LastFault
}

// campLook is one campaign an account runner here holds, for the status:
// its account, why it waits ("" = it sends), and since when it does so.
type campLook struct {
	account int64
	wait    string
	since   time.Time
}

// dropReason folds a drop's reason into the status's few: validity,
// blocked, refused (the queue refused it for good), lost.
func dropReason(reason string) string {
	if strings.HasPrefix(reason, bulk.DropRefusedPrefix) {
		return "refused"
	}
	return reason
}

// noteDropped counts n rows dropped for reason.
func (f *figures) noteDropped(reason string, n int64) {
	if n <= 0 {
		return
	}
	f.rowsDropped.Add(n)
	f.dropMu.Lock()
	if f.droppedBy == nil {
		f.droppedBy = map[string]int64{}
	}
	f.droppedBy[dropReason(reason)] += n
	f.dropMu.Unlock()
}

// noteSwitches keeps the kill switches on at a read.
func (f *figures) noteSwitches(at time.Time, sw []dal.BulkSwitch) {
	on := map[string]int{"all": 0, "company": 0, "vendor": 0}
	for _, s := range sw {
		if s.On {
			on[s.Scope]++
		}
	}
	f.swMu.Lock()
	f.swOn, f.swAt = on, at
	f.swMu.Unlock()
}

// noteRelease counts a hold released and what went back.
func (f *figures) noteRelease(money, units int64) {
	f.releases.Add(1)
	f.releasedMicro.Add(money)
	f.releasedUnits.Add(units)
}

// noteGiveBack counts rows' money given back.
func (f *figures) noteGiveBack(rows int, money, units int64) {
	f.givenRows.Add(int64(rows))
	f.givenBackMicro.Add(money)
	f.givenBackUnits.Add(units)
}

// fault logs a fault and keeps it as the newest for the status.
func (p *Process) fault(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	p.log.Printf("%s", msg)
	p.figs.fault.Note(p.now(), msg)
}

// showCamp notes why one of an account's campaigns waits now ("" = it sends).
func (p *Process) showCamp(account, id int64, wait string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l, ok := p.looks[id]; ok && l.wait == wait && l.account == account {
		return
	}
	p.looks[id] = campLook{account: account, wait: wait, since: p.now()}
}

// forgetCamps drops campaigns from the status: one (id > 0), or every one of
// an account (id 0, its runner ended).
func (p *Process) forgetCamps(account, id int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if id > 0 {
		delete(p.looks, id)
		return
	}
	for k, l := range p.looks {
		if l.account == account {
			delete(p.looks, k)
		}
	}
}

// maxListed is the most campaigns the status lists one by one (the counts
// cover them all).
const maxListed = 50

// MonitorSections is the role's figures on its status: the "bulk_run"
// section.
//
//	on, off                    campaigns on here, and why not
//	accounts                   accounts whose campaigns this gateway holds (run locks)
//	accounts_elsewhere         accounts left to another gateway for now (a vendor not here)
//	sending                    campaigns sending now
//	waiting, waiting_by        campaigns waiting, and how many for each reason
//	                           (schedule, spread, quiet, switch, max_running, balance,
//	                           vendor_busy, network_paused, deployment, account_off,
//	                           bundle_expired, bundle_expires)
//	campaigns                  those campaigns: id, account, state, waiting_for, state_since, for_sec (50 at most)
//	rows_sent                  rows queued (counter: total, a second)
//	rows_dropped, dropped_by   rows dropped (counter) and by reason
//	tests, tests_failed        test sends finished, failed
//	completed, takeovers, approvals_expired
//	top_ups, top_ups_refused   more money held when a hold ran out (refused: waits for balance)
//	releases, released_micro, released_units  holds released and what went back
//	given_back_rows, given_back_micro, given_back_units  dropped rows' money given back
//	switches_on, switches_read_at  kill switches on at the last read (all, company, vendor)
//	errors, last_error, last_error_at
func (p *Process) MonitorSections() map[string]any {
	now := p.now()
	f := &p.figs
	sec := map[string]any{
		"on":           p.off == "",
		"rows_sent":    f.rowsSent.Snapshot(0),
		"rows_dropped": f.rowsDropped.Snapshot(0),
		"tests":        f.tests.Load(), "tests_failed": f.testsFailed.Load(),
		"completed": f.completed.Load(), "takeovers": f.takeovers.Load(), "approvals_expired": f.approvalsExpired.Load(),
		"top_ups": f.topUps.Load(), "top_ups_refused": f.topUpsRefused.Load(),
		"releases": f.releases.Load(), "released_micro": f.releasedMicro.Load(), "released_units": f.releasedUnits.Load(),
		"given_back_rows": f.givenRows.Load(), "given_back_micro": f.givenBackMicro.Load(), "given_back_units": f.givenBackUnits.Load(),
	}
	f.dropMu.Lock()
	by := make(map[string]int64, len(f.droppedBy))
	for k, v := range f.droppedBy {
		by[k] = v
	}
	f.dropMu.Unlock()
	sec["dropped_by"] = by
	f.swMu.Lock()
	if !f.swAt.IsZero() {
		on := make(map[string]int, len(f.swOn))
		for k, v := range f.swOn {
			on[k] = v
		}
		sec["switches_on"] = on
		sec["switches_read_at"] = f.swAt.UTC().Format(time.RFC3339)
	}
	f.swMu.Unlock()

	type row struct {
		id int64
		l  campLook
	}
	var rows []row
	p.mu.Lock()
	accounts := len(p.runners)
	elsewhere := 0
	for _, until := range p.notHere {
		if now.Before(until) {
			elsewhere++
		}
	}
	for id, l := range p.looks {
		rows = append(rows, row{id, l})
	}
	p.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool { return rows[i].id < rows[j].id })
	sending, waiting := 0, 0
	waitBy := map[string]int{}
	list := make([]map[string]any, 0, min(len(rows), maxListed))
	for _, r := range rows {
		state := "sending"
		if r.l.wait == "" {
			sending++
		} else {
			waiting++
			waitBy[r.l.wait]++
			state = "waiting"
		}
		if len(list) < maxListed {
			m := map[string]any{"campaign_id": r.id, "account_id": r.l.account, "state": state,
				"state_since": r.l.since.UTC().Format(time.RFC3339), "for_sec": int64(now.Sub(r.l.since).Seconds())}
			if r.l.wait != "" {
				m["waiting_for"] = r.l.wait
			}
			list = append(list, m)
		}
	}
	sec["accounts"] = accounts
	sec["accounts_elsewhere"] = elsewhere
	sec["sending"] = sending
	sec["waiting"] = waiting
	sec["waiting_by"] = waitBy
	sec["campaigns"] = list
	f.fault.Put(sec)
	if p.off != "" {
		sec["off"] = p.off
	}
	return map[string]any{"bulk_run": sec}
}

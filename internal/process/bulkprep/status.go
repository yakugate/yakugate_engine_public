package bulkprep

import (
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/monitor"
)

// What bulk-prep reports to monitoring (20 Nov 2026, Saleem: "bulk are there
// in monitoring, also no proper monitoring is there for these ... proper
// reporting from each"). Every figure is this process's own, kept in memory:
// counters (a total and a rate a second, monitor.Counter) add up across
// gateways; the gauges are what this process holds or saw at its last look
// (its Step reads the paused campaigns every two seconds anyway: no query is
// made for monitoring).

// figures are bulk-prep's counts since it started.
type figures struct {
	// Rows of uploaded files (and contacts) looked at, and what became of
	// them: kept (a row ready to send), bad (dropped: bad number, blocked,
	// no route, bad template, too long) and duplicate (the same number with
	// the same text, in the file or already prepared).
	rowsChecked, rowsKept, rowsBad, rowsDup monitor.Counter
	// Paid HLR lookups charged while preparing.
	lookups monitor.Counter
	// Campaigns prepared, failed, paused for money (each pause) and resumed.
	prepared, failed, paused, resumed atomic.Int64
	// Gauges at the last look (Step): campaigns of accounts this gateway
	// serves, paused for balance; and preparing but waiting because their
	// account is off, or for a free worker here.
	pausedNow, accountOffNow, waitingWorker atomic.Int64
	fault                                   bulk.LastFault
}

// prepLook is one campaign being prepared here, for the status: since when,
// for which account, how far (rows done of about how many).
type prepLook struct {
	since       time.Time
	account     int64
	done, total atomic.Int64
}

// noteBatch counts one written batch: rows the rows kept, drops the rows
// dropped (by their reason), dups the rows the campaign store found already
// prepared (duplicates the batch could not see).
func (f *figures) noteBatch(rows []dal.BulkRow, drops []dal.BulkDrop, dups int) {
	var dup, bad int64
	for _, d := range drops {
		if d.Reason == bulk.DropDuplicate {
			dup++
		} else {
			bad++
		}
	}
	dup += int64(dups)
	f.rowsChecked.Add(int64(len(rows) + len(drops)))
	f.rowsKept.Add(int64(len(rows) - dups))
	if bad > 0 {
		f.rowsBad.Add(bad)
	}
	if dup > 0 {
		f.rowsDup.Add(dup)
	}
}

// fault logs a fault and keeps it as the newest for the status.
func (p *Process) fault(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	p.log.Printf("%s", msg)
	p.figs.fault.Note(p.now(), msg)
}

// MonitorSections is the role's figures on its status: the "bulk_prep"
// section.
//
//	on, off                 campaigns on here, and why not
//	workers                 campaigns it may prepare at once
//	batch, parallel         rows a batch; batches of one campaign judged at once
//	preparing               campaigns being prepared here now
//	preparing_oldest_sec    how long the oldest of them has been at it
//	campaigns               those campaigns: id, account, rows done, of about
//	paused_for_balance      campaigns paused because a paid lookup could not
//	                        be charged (accounts this gateway serves)
//	waiting_account_off     preparing campaigns whose account is off
//	waiting_for_worker      preparing campaigns waiting for a free worker here
//	rows_checked            rows looked at (counter: total, a second)
//	rows_kept / rows_bad / rows_duplicate   what became of them (counters)
//	paid_lookups            paid HLR lookups charged (counter)
//	prepared / failed / paused / resumed    campaigns, since the role started
//	errors, last_error, last_error_at       faults met
func (p *Process) MonitorSections() map[string]any {
	now := p.now()
	sec := map[string]any{
		"on": p.off == "", "workers": p.workers, "batch": p.batch, "parallel": p.parallel, "max_file_rows": p.maxRows, "max_file_mb": p.maxMB,
		"rows_checked":   p.figs.rowsChecked.Snapshot(0),
		"rows_kept":      p.figs.rowsKept.Snapshot(0),
		"rows_bad":       p.figs.rowsBad.Snapshot(0),
		"rows_duplicate": p.figs.rowsDup.Snapshot(0),
		"paid_lookups":   p.figs.lookups.Snapshot(0),
		"prepared":       p.figs.prepared.Load(), "failed": p.figs.failed.Load(),
		"paused": p.figs.paused.Load(), "resumed": p.figs.resumed.Load(),
		"paused_for_balance":  p.figs.pausedNow.Load(),
		"waiting_account_off": p.figs.accountOffNow.Load(),
		"waiting_for_worker":  p.figs.waitingWorker.Load(),
	}
	type row struct {
		id    int64
		since time.Time
		m     map[string]any
	}
	var rows []row
	p.mu.Lock()
	for id, l := range p.active {
		rows = append(rows, row{id, l.since, map[string]any{"campaign_id": id, "account_id": l.account,
			"rows_done": l.done.Load(), "rows_total": l.total.Load(),
			"started_at": l.since.UTC().Format(time.RFC3339), "for_sec": int64(now.Sub(l.since).Seconds())}})
	}
	p.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool { return rows[i].id < rows[j].id })
	list := make([]map[string]any, 0, len(rows))
	var oldest time.Time
	for _, r := range rows {
		list = append(list, r.m)
		if oldest.IsZero() || r.since.Before(oldest) {
			oldest = r.since
		}
	}
	sec["preparing"] = len(list)
	sec["campaigns"] = list
	if !oldest.IsZero() {
		sec["preparing_oldest_sec"] = int64(now.Sub(oldest).Seconds())
	}
	p.figs.fault.Put(sec)
	if p.off != "" {
		sec["off"] = p.off
	}
	return map[string]any{"bulk_prep": sec}
}

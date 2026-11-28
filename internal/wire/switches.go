package wire

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// Who keeps a wire log: the accounts (the client side) and the vendors (the
// vendor side) whose switch is on (config/0176-0177), read again every
// RefreshEvery. A process runs one role, so the switches and the log are the
// process's. When nothing is on, a check is one atomic load.

// RefreshEvery is how often the switches are read again.
const RefreshEvery = 5 * time.Second

type switches struct {
	accounts, vendors map[int64]bool
}

var (
	on   atomic.Pointer[switches]
	sink atomic.Pointer[dal.WireLog]
)

// Account says whether the account keeps its client side.
func Account(id int64) bool {
	s := on.Load()
	return s != nil && id != 0 && s.accounts[id] && sink.Load().On()
}

// Vendor says whether the vendor keeps its side.
func Vendor(id int64) bool {
	s := on.Load()
	return s != nil && id != 0 && s.vendors[id] && sink.Load().On()
}

// Set replaces the switches (a test's, and Refresh's).
func Set(accounts, vendors []int64) {
	s := &switches{accounts: map[int64]bool{}, vendors: map[int64]bool{}}
	for _, id := range accounts {
		s.accounts[id] = true
	}
	for _, id := range vendors {
		s.vendors[id] = true
	}
	on.Store(s)
}

// SetLog makes l the process's wire log (nil: none).
func SetLog(l *dal.WireLog) { sink.Store(l) }

// Log is the process's wire log (nil when it has none).
func Log() *dal.WireLog { return sink.Load() }

// Note keeps one row in the process's wire log. The caller has checked the
// switch (Account or Vendor).
func Note(r dal.WireRow) {
	if !ready() {
		return // no codec or maskers (kit.go): nothing kept
	}
	if l := sink.Load(); l != nil {
		l.Note(r)
	}
}

// Refresh reads the switches once. On an error (a store without the
// columns yet) the switches are left as they were.
func Refresh(ctx context.Context, db dal.LogSettings) error {
	if db == nil {
		return nil
	}
	a, v, err := db.WireSwitches(ctx)
	if err != nil {
		return err
	}
	Set(a, v)
	return nil
}

// Start reads the switches now and every RefreshEvery until ctx ends. An
// error is told once, then again only after the reads worked in between.
func Start(ctx context.Context, db dal.LogSettings, logf func(string, ...any)) {
	if db == nil {
		return
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	said := false
	read := func() {
		c, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := Refresh(c, db); err != nil {
			if !said {
				logf("wire log switches not read (kept as they were): %v", err)
				said = true
			}
			return
		}
		said = false
	}
	read()
	go func() {
		t := time.NewTicker(RefreshEvery)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				read()
			}
		}
	}()
}

// sealerBox holds the process's encryption (an interface in an atomic).
type sealerBox struct{ s Sealer }

var sealer atomic.Pointer[sealerBox]

// UseSealer is the process's encryption for an all_encrypted company's rows
// (crypto.Service); without one their contents are not kept (fail closed).
func UseSealer(s Sealer) {
	if s != nil {
		sealer.Store(&sealerBox{s: s})
	}
}

func currentSealer() Sealer {
	if b := sealer.Load(); b != nil {
		return b.s
	}
	return nil
}

// Use makes the process's wire log on w — the role's own record writer (the
// record queue in worker mode, else the record store) — when w writes wire
// rows and the process has no log yet. Rows are masked or sealed as their
// company's privacy says (Prep) with the process's encryption at the time
// they are written.
func Use(w any, logf func(string, ...any)) {
	if sink.Load() != nil {
		return
	}
	wr, ok := w.(dal.WireRows)
	if !ok || wr == nil {
		return
	}
	SetLog(dal.NewWireLog(wr, func(ctx context.Context, rs []dal.WireRow) []dal.WireRow {
		return Prep(currentSealer())(ctx, rs)
	}, logf))
}

package monitor

// MySQL and Redis are read by ONE process of each deployment (2026-10-26,
// issue 1 of the design audit). Until then only the http-server read them, so
// a deployment that ran none reported no stores at all, and one that ran three
// read every store three times a push.
//
// Now any role may read them: on every push a process takes or keeps its
// deployment's turn, and only the holder adds `stores` to its snapshot. The
// turn is a key in the main Redis. It is held for storeTurnHolds push
// intervals and renewed at every push, so when the holder stops another role
// takes it a few intervals later.
//
// WITHOUT Redis (a database-only install; Saleem, 11 Nov 2026: "can this be
// done in memory, at least something is better than nothing, when db only no
// redis") there is no key to take, and nobody read the stores: Monitoring →
// Stores stayed empty and no store event was ever raised. Now the reader is
// worked out in memory: every process of a gateway reads the same settings,
// so each one knows the gateway's roles (YAKU_ROLES, empty = all), and the
// first of storeReaderOrder among them reads (memoryReader). No process asks
// another. What this cannot do that the Redis turn does: move when the reader
// stops (the panel is empty until it runs again), or tell apart two copies of
// one role run as separate units (both read: a store read twice a push).
// The first reading after a move has no rates (they are worked out between
// two reads), as after a restart.

import (
	"context"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/storewatch"
)

// storeTurnHolds is how many push intervals a turn lasts without a renewal.
const storeTurnHolds = 3

// StoreReader is what reads the stores: a *storewatch.Watcher in a role.
type StoreReader interface {
	Empty() bool
	Section(ctx context.Context) *storewatch.Section
	Close()
}

var (
	storeReaderMu    sync.Mutex
	newStoreReaderFn func() StoreReader
)

// SetStoreReader says how this process reads the stores when it has the turn
// (cmd/yakugate: storewatch.New(cfg, …)). Nothing is built until it is
// needed; unset, the process never takes the turn.
func SetStoreReader(build func() StoreReader) {
	storeReaderMu.Lock()
	defer storeReaderMu.Unlock()
	newStoreReaderFn = build
}

func storeReaderBuilder() func() StoreReader {
	storeReaderMu.Lock()
	defer storeReaderMu.Unlock()
	return newStoreReaderFn
}

// storeTurn is one process's part in its deployment's turn.
type storeTurn struct {
	scope string // the deployment, or the host when none is set
	me    string // role/instance
	hold  time.Duration
	rdb   dal.LiveStatus
	build func() StoreReader
	// alone: no Redis; this process is its gateway's reader by memoryReader.
	alone bool

	reader StoreReader
}

// storeReaderOrder is who reads the stores when there is no Redis to take
// turns in: the first of these the gateway runs. Any role can read.
var storeReaderOrder = []string{"http-server", "smpp-server", "dlr", "mo", "db-worker", "http-vendor",
	"smpp-vendor", "pull-vendor", "blackhole", "retention", "backup", "abuse-monitor", "bulk-run", "bulk-prep"}

// memoryReader is the role that reads the stores without Redis, from the
// gateway's roles setting (YAKU_ROLES: a comma list; empty = every role).
func memoryReader(rolesSetting string) string {
	run := map[string]bool{}
	var first string
	for _, r := range strings.Split(rolesSetting, ",") {
		r = strings.ToLower(strings.TrimSpace(r))
		if r == "" {
			continue
		}
		if first == "" {
			first = r
		}
		run[r] = true
	}
	if len(run) == 0 {
		return storeReaderOrder[0]
	}
	for _, r := range storeReaderOrder {
		if run[r] {
			return r
		}
	}
	return first
}

func newStoreTurn(role, instance string, every time.Duration, rdb dal.LiveStatus, build func() StoreReader) *storeTurn {
	if build == nil {
		return nil
	}
	if rdb == nil {
		// No Redis: worked out in memory, the same in every process.
		if role != memoryReader(os.Getenv("YAKU_ROLES")) {
			return nil
		}
		return &storeTurn{me: role + "/" + instance, build: build, alone: true}
	}
	d := DeploymentInfo()
	scope := d.ID
	if scope == "" {
		scope = "host:" + d.Host
	}
	return &storeTurn{scope: scope, me: role + "/" + instance, hold: storeTurnHolds * every,
		rdb: rdb, build: build}
}

// section is the stores' reading when this process has the turn, else nil.
func (t *storeTurn) section(ctx context.Context) *storewatch.Section {
	if t == nil || !t.take(ctx) {
		return nil
	}
	if t.reader == nil {
		t.reader = t.build()
	}
	if t.reader == nil || t.reader.Empty() {
		return nil
	}
	return t.reader.Section(ctx)
}

// take takes the turn when it is free, or keeps it when it is ours (the
// live view's TakeStoreTurn: one script, storewatch:turn@<scope>). An error
// is "not mine": a Redis that cannot be asked must not make two readers.
func (t *storeTurn) take(ctx context.Context) bool {
	if t.alone {
		return true
	}
	c, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ok, err := t.rdb.TakeStoreTurn(c, t.scope, t.me, t.hold)
	return err == nil && ok
}

// close gives the reader's connections back; the turn runs out by itself.
func (t *storeTurn) close() {
	if t != nil && t.reader != nil {
		t.reader.Close()
	}
}

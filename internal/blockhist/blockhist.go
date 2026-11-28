// Package blockhist writes the login block history (config/0178; Saleem,
// 12 Nov 2026: "i need to see lifted login blocks as well in history, each
// login block should come with all necessary details", "keep history of
// unblocks whether auto or from portal", "dont auto delete").
//
// The gateway is the one that blocks (internal/lockout: a login, a token, an
// address, a vendor's door, after failed logins) and the one that lifts — by
// itself when the block's time is over, or on POST /admin/unblock, which the
// portal calls for a person. So the gateway writes the history: one row the
// moment a block starts (Trip, at the places a ladder is failed), marked when
// it lifts it (Lifted). A row not lifted ended by itself at its until_at.
//
// Nothing here may slow a login check: rows go to the config store from a
// queue in the background; past QueueMost waiting, a row is dropped and
// counted. A process runs one role, so the recorder is the process's.
package blockhist

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/lockout"
)

// QueueMost is how many rows may wait to be written.
const QueueMost = 2000

// triedWindow and triedMost bound what is kept of the failed logins per
// address: the minute a ladder counts in, at most this many names.
const (
	triedWindow = time.Minute
	triedMost   = 20
)

// Context is what the place that failed the ladder knows of the attempt.
type Context struct {
	Address string // where the attempt came from
	Account string // the account the attempt named, when we have it
	Door    string // http | smpp | dlr | mo
	Vendor  string // a vendor door's vendor (cid)
}

type job struct {
	start *dal.BlockStart
	lift  *dal.BlockLift
}

type recorder struct {
	db   dal.BlockHistory
	role string
	dep  string // the deployment (YAKU_DEPLOYMENT_ID), handed in at Start
	host string
	q    chan job
	logf func(string, ...any)
}

var (
	rec     atomic.Pointer[recorder]
	dropped atomic.Int64
	written atomic.Int64
	lastErr atomic.Value

	triedMu sync.Mutex
	tried   = map[string][]seen{}
	swept   time.Time
)

type seen struct {
	who string
	at  time.Time
}

// Start makes the process's recorder on db (the config store) and writes
// from its queue until ctx ends; dep is the deployment the process runs in
// (handed in, so this client-edge package reaches no other lane). db nil:
// nothing is kept.
func Start(ctx context.Context, db dal.BlockHistory, role, dep string, logf func(string, ...any)) {
	if db == nil {
		return
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	host, _ := os.Hostname()
	r := &recorder{db: db, role: role, dep: dep, host: host, q: make(chan job, QueueMost), logf: logf}
	rec.Store(r)
	go r.run(ctx)
}

func (r *recorder) run(ctx context.Context) {
	said := false
	for {
		var j job
		select {
		case <-ctx.Done():
			// What still waits is written, a few seconds at most.
			end := time.Now().Add(3 * time.Second)
			for time.Now().Before(end) {
				select {
				case j = <-r.q:
					r.write(context.Background(), j)
				default:
					return
				}
			}
			return
		case j = <-r.q:
		}
		if err := r.write(ctx, j); err != nil {
			lastErr.Store(err.Error())
			if !said {
				r.logf("login block history: a row was not written: %v", err)
				said = true
			}
			continue
		}
		said = false
	}
}

func (r *recorder) write(ctx context.Context, j job) error {
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var err error
	switch {
	case j.start != nil:
		err = r.db.BlockStarted(c, *j.start)
	case j.lift != nil:
		_, err = r.db.BlocksLifted(c, *j.lift)
	}
	if err == nil {
		written.Add(1)
	}
	return err
}

func (r *recorder) put(j job) {
	select {
	case r.q <- j:
	default:
		if n := dropped.Add(1); n == 1 || n%100 == 0 {
			r.logf("login block history: %d rows not kept — the config store is not keeping up", n)
		}
	}
}

// Failed notes one failed login from addr (identity as the ladder keys it:
// "u:name", "t:token", "smpp:name", "in:cid:kind"), so a block's row can say
// what was tried from there. Cheap: a small map, swept as it goes.
func Failed(addr, identity string) {
	if addr == "" || identity == "" || rec.Load() == nil {
		return
	}
	now := time.Now()
	triedMu.Lock()
	defer triedMu.Unlock()
	if now.Sub(swept) > triedWindow {
		swept = now
		for a, l := range tried {
			if len(l) == 0 || now.Sub(l[len(l)-1].at) > triedWindow {
				delete(tried, a)
			}
		}
	}
	l := tried[addr]
	keep := l[:0]
	for _, s := range l {
		if now.Sub(s.at) <= triedWindow && s.who != identity {
			keep = append(keep, s)
		}
	}
	keep = append(keep, seen{who: identity, at: now})
	if len(keep) > triedMost {
		keep = keep[len(keep)-triedMost:]
	}
	tried[addr] = keep
}

// triedFrom is what was tried from addr in the last minute, as a person may
// read it: names as they are, a token never (only its reference).
func triedFrom(addr string) []string {
	if addr == "" {
		return nil
	}
	triedMu.Lock()
	l := append([]seen(nil), tried[addr]...)
	triedMu.Unlock()
	now := time.Now()
	var out []string
	for _, s := range l {
		if now.Sub(s.at) <= triedWindow {
			out = append(out, Readable(s.who))
		}
	}
	return out
}

// Readable is a ladder's key as a person may read it: a login name, an SMPP
// system_id, a vendor's door; a token only as its reference.
func Readable(key string) string {
	switch {
	case strings.HasPrefix(key, "u:"):
		return key[2:]
	case strings.HasPrefix(key, "smpp:"):
		return key[5:] + " (SMPP)"
	case strings.HasPrefix(key, "t:"), strings.HasPrefix(key, "tok:"):
		return "token #" + lockout.Ref(key)[:8]
	case strings.HasPrefix(key, "in:"):
		return "door " + strings.TrimPrefix(key, "in:")
	}
	return key
}

// Describe is what a ladder's key blocks: its kind, why (an address), its
// value and, for a token, who it says it is. The same reading as GET
// /admin/blocks (httpserver describeBlock), plus vendor doors.
func Describe(key string) (kind, reason, value, hint, vendor string) {
	switch {
	case strings.HasPrefix(key, "u:"):
		return "login", "", key[2:], "", ""
	case strings.HasPrefix(key, "smpp:"):
		return "smpp", "", key[5:], "", ""
	case strings.HasPrefix(key, "ip:"):
		return "address", "failures", key[3:], "", ""
	case strings.HasPrefix(key, "tok:"):
		return "token", "", "", "", ""
	case strings.HasPrefix(key, "t:"):
		return "token", "", "", tokenSubject(key[2:]), ""
	case strings.HasPrefix(key, "in:url:"):
		return "door", "", strings.TrimPrefix(key, "in:url:"), "", ""
	case strings.HasPrefix(key, "in:"):
		v := strings.TrimPrefix(key, "in:")
		cid := v
		if i := strings.LastIndex(v, ":"); i > 0 {
			cid = v[:i]
		}
		return "door", "", v, "", cid
	}
	if net.ParseIP(key) != nil {
		return "address", "guessing", key, "", ""
	}
	return "other", "", "", "", ""
}

// tokenSubject reads who a token SAYS it is (its "sub"), unchecked.
func tokenSubject(tok string) string {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 || len(parts[1]) > 4096 {
		return ""
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return ""
	}
	var c struct {
		Sub string `json:"sub"`
	}
	if json.Unmarshal(raw, &c) != nil || len(c.Sub) > 64 {
		return ""
	}
	return c.Sub
}

// Trip writes a block that started now, when locked says the ladder just
// locked key: for retry, at level. shared: the ladder is the deployment's
// (lockout.Shares). Nothing when locked is false or there is no recorder.
func Trip(key string, locked bool, retry time.Duration, level int, shared bool, c Context) {
	r := rec.Load()
	if r == nil || !locked || key == "" {
		return
	}
	kind, reason, value, hint, vendor := Describe(key)
	if c.Vendor == "" {
		c.Vendor = vendor
	}
	now := time.Now().UTC()
	b := dal.BlockStart{Ref: lockout.Ref(key), Kind: kind, Reason: reason, Value: value, Hint: hint,
		Account: c.Account, Address: c.Address, Tried: triedFrom(c.Address), Door: c.Door, Vendor: c.Vendor,
		Level: level, Lasts: retry, Shared: shared, Deployment: r.dep, Role: r.role, Host: r.host,
		Started: now, Until: now.Add(retry)}
	r.put(job{start: &b})
}

// Lifted marks the blocks of keys (as the ladders key them) that hold still on
// this deployment as lifted now: via portal (by: the person) or admin_key.
// A block not shared is marked only on this process's role.
func Lifted(keys []string, via, by, reason string) {
	r := rec.Load()
	if r == nil || len(keys) == 0 {
		return
	}
	refs := make([]string, 0, len(keys))
	for _, k := range keys {
		if k != "" {
			refs = append(refs, lockout.Ref(k))
		}
	}
	for len(refs) > 0 {
		n := min(len(refs), dal.BlockLiftMost)
		l := dal.BlockLift{Refs: refs[:n], Deployment: r.dep, Role: r.role, At: time.Now().UTC(),
			Via: via, By: by, Reason: reason}
		r.put(job{lift: &l})
		refs = refs[n:]
	}
}

// LiftedRefs is Lifted for blocks named by their reference (GET
// /admin/blocks' ref).
func LiftedRefs(refs []string, via, by, reason string) {
	r := rec.Load()
	if r == nil || len(refs) == 0 {
		return
	}
	l := dal.BlockLift{Refs: refs, Deployment: r.dep, Role: r.role, At: time.Now().UTC(),
		Via: via, By: by, Reason: reason}
	r.put(job{lift: &l})
}

// Stats is what the recorder did, for the role's status.
func Stats() map[string]any {
	if rec.Load() == nil {
		return nil
	}
	st := map[string]any{"written": written.Load(), "dropped": dropped.Load()}
	if e, ok := lastErr.Load().(string); ok {
		st["last_error"] = e
	}
	return st
}

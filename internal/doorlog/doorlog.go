// Package doorlog keeps every call a vendor's door refused before it was read
// (Saleem, 24 Nov 2026: "rejects on mo and dlr or pull are not shown
// anywhere, how will we debug"; rows and counts): a row of
// door_rejects_0_<YYYYMMDD> (dal.DoorReject), written off the request path in
// batches, as the wire log is.
//
// A flood is folded: the first refused call a minute per door, vendor,
// reason and address is kept in full, with its request (headers and body,
// secrets masked, the body cut at 8 KB); the others of that minute become one
// row with their count and first and last times, and no request. A door
// hammered by a scanner writes a few rows a minute, not one a call.
//
// The roles hand it their record writer and the HTTP masking (Use): without
// the masking no request is kept (fail closed).
package doorlog

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// Limits of the log.
const (
	Window    = time.Minute // the folding window
	BodyMax   = 8 << 10     // the body kept, at most
	QueryMax  = 2048        // the query string kept, at most
	Buffer    = 20000       // rows waiting at most; past it, dropped and counted
	Batch     = 500         // rows written in one call
	Every     = 500 * time.Millisecond
	foldMax   = 10000 // keys being folded at most; past it every fold is written out
	writeWait = 10 * time.Second
)

// Masking is how a request's headers, query string and body are made safe to
// keep; extra are names to mask besides the usual secret names (the door's
// own credential places).
type Masking struct {
	Headers func(h http.Header, host string, extra []string) string
	Query   func(raw string, extra []string) string
	Body    func(b []byte, extra []string) []byte
}

// Call is one refused call, as a door saw it.
type Call struct {
	Door       string // dal.DoorDLR | DoorMO | DoorPull
	VendorID   int64
	VendorCID  string
	Status     int    // what we answered
	Code       string // dal.Door* reason code
	Reason     string // our words (operators only)
	IP         string // the caller as the door judged it
	Request    *http.Request
	Body       []byte // the body as read, if it was; nil = not read
	Deployment string
	// Secrets are names a credential may travel under at this door (its
	// places; inboundauth.Endpoint.SecretNames), masked besides the usual.
	Secrets []string
	// PathToken is the token the path carried as its last part, masked in
	// the path kept.
	PathToken string
	// Raw is the request as read from the wire, when the HTTP server could
	// not make one (Request nil): a MALFORMED_REQUEST.
	Raw *Raw
}

// Raw is what could be read of a request the HTTP server refused by itself.
type Raw struct {
	Method, Path, Query string
	Header              http.Header
}

type foldKey struct{ door, vendor, code, ip string }

type fold struct {
	start        time.Time
	held         int
	first, last  time.Time
	vendorID     int64
	status       int
	reason, depl string
	method, path string
}

// Log is a process's door refusal log.
type Log struct {
	w    dal.DoorRejectRows
	mask Masking
	logf func(string, ...any)
	now  func() time.Time

	mu    sync.Mutex
	wait  []dal.DoorReject
	folds map[foldKey]*fold

	kick    chan struct{}
	start   sync.Once
	stop    chan struct{}
	done    chan struct{}
	closed  atomic.Bool
	written atomic.Int64
	folded  atomic.Int64
	dropped atomic.Int64
	refused atomic.Int64
	lastErr atomic.Value
}

// New is a log writing to w. w nil: a log that keeps nothing.
func New(w dal.DoorRejectRows, m Masking, logf func(string, ...any)) *Log {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Log{w: w, mask: m, logf: logf, now: time.Now, folds: map[foldKey]*fold{},
		kick: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
}

// On says whether rows are kept.
func (l *Log) On() bool { return l != nil && l.w != nil }

// Refused notes one refused call. Never blocks.
func (l *Log) Refused(c Call) {
	if !l.On() || l.closed.Load() || c.Code == "" {
		return
	}
	now := l.now()
	l.start.Do(func() { go l.run() })
	k := foldKey{c.Door, c.VendorCID, c.Code, c.IP}
	method, path := "", ""
	if c.Request == nil && c.Raw != nil {
		method, path = cut(c.Raw.Method, 8), c.Raw.Path
		if c.PathToken != "" {
			path = strings.ReplaceAll(path, c.PathToken, "***")
		}
		path = cut(path, 255)
	}
	if c.Request != nil {
		method = c.Request.Method
		if c.Request.URL != nil {
			path = c.Request.URL.Path
			if c.PathToken != "" {
				path = strings.ReplaceAll(path, c.PathToken, "***")
			}
			path = cut(path, 255)
		}
	}
	l.mu.Lock()
	if f := l.folds[k]; f != nil && now.Sub(f.start) < Window {
		// A repeat inside the window: counted, written as one row later.
		if f.held == 0 {
			f.first = now
		}
		f.held++
		f.last = now
		l.mu.Unlock()
		l.folded.Add(1)
		return
	}
	if len(l.folds) >= foldMax {
		l.flushFoldsLocked(now, true)
	}
	l.folds[k] = &fold{start: now, vendorID: c.VendorID, status: c.Status, reason: c.Reason, depl: c.Deployment,
		method: method, path: path}
	r := dal.DoorReject{RejectID: dal.NewTryID(), At: now, Door: c.Door, VendorID: c.VendorID, VendorCID: c.VendorCID,
		Method: method, Path: path, IP: c.IP, HTTPStatus: c.Status, ReasonCode: c.Code, Reason: cut(c.Reason, 255),
		Calls: 1, Deployment: c.Deployment}
	l.request(&r, c)
	l.addLocked(r)
	l.mu.Unlock()
}

// request keeps the call's headers and body, masked; nothing without the
// masking.
func (l *Log) request(r *dal.DoorReject, c Call) {
	if l.mask.Headers == nil || l.mask.Body == nil || l.mask.Query == nil {
		return
	}
	if c.Request == nil && c.Raw != nil {
		secrets := append([]string{"yaku-sms-key"}, c.Secrets...)
		r.ReqHeaders = l.mask.Headers(c.Raw.Header, "", secrets)
		q := l.mask.Query(c.Raw.Query, secrets)
		if q == "" && c.Raw.Query != "" {
			q = "(a query string that does not read, " + strconv.Itoa(len(c.Raw.Query)) + " characters)"
		}
		if c.PathToken != "" {
			q = strings.ReplaceAll(q, c.PathToken, "***")
		}
		r.Query = cut(q, QueryMax)
		return
	}
	if c.Request == nil {
		return
	}
	r.ReqHeaders = l.mask.Headers(c.Request.Header, c.Request.Host, c.Secrets)
	if c.Request.URL != nil {
		q := l.mask.Query(c.Request.URL.RawQuery, c.Secrets)
		if c.PathToken != "" {
			q = strings.ReplaceAll(q, c.PathToken, "***")
		}
		r.Query = cut(q, QueryMax)
	}
	if len(c.Body) > 0 {
		b := c.Body
		if len(b) > BodyMax {
			b, r.ReqCut = b[:BodyMax], true
		}
		r.ReqBody = string(l.mask.Body(append([]byte(nil), b...), c.Secrets))
	}
}

func (l *Log) addLocked(r dal.DoorReject) {
	if len(l.wait) >= Buffer {
		if n := l.dropped.Add(1); n == 1 || n%1000 == 0 {
			l.logf("door refusals: %d rows not kept — the record store is not keeping up", n)
		}
		return
	}
	l.wait = append(l.wait, r)
	if len(l.wait) >= Batch {
		select {
		case l.kick <- struct{}{}:
		default:
		}
	}
}

// flushFoldsLocked writes out the folds whose window ended (all of them when
// every is true) as one row each, and forgets them.
func (l *Log) flushFoldsLocked(now time.Time, every bool) {
	for k, f := range l.folds {
		if !every && now.Sub(f.start) < Window {
			continue
		}
		if f.held > 0 {
			l.addLocked(dal.DoorReject{RejectID: dal.NewTryID(), At: f.first, Door: k.door, VendorID: f.vendorID,
				VendorCID: k.vendor, Method: f.method, Path: f.path, IP: k.ip, HTTPStatus: f.status, ReasonCode: k.code,
				Reason: cut(f.reason, 255), Calls: f.held, FirstAt: f.first, LastAt: f.last, Deployment: f.depl})
		}
		delete(l.folds, k)
	}
}

func (l *Log) run() {
	defer close(l.done)
	tk := time.NewTicker(Every)
	defer tk.Stop()
	for {
		select {
		case <-l.stop:
			l.mu.Lock()
			l.flushFoldsLocked(l.now(), true)
			l.mu.Unlock()
			deadline := time.Now().Add(5 * time.Second)
			for l.pending() > 0 && time.Now().Before(deadline) {
				if !l.flush() {
					time.Sleep(200 * time.Millisecond)
				}
			}
			return
		case <-tk.C:
			l.mu.Lock()
			l.flushFoldsLocked(l.now(), false)
			l.mu.Unlock()
		case <-l.kick:
		}
		for l.pending() > 0 && l.flush() {
			if l.pending() < Batch {
				break
			}
		}
	}
}

func (l *Log) pending() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.wait)
}

// flush writes the oldest batch; false when the store refused it (it stays,
// first in line).
func (l *Log) flush() bool {
	l.mu.Lock()
	n := min(len(l.wait), Batch)
	batch := append([]dal.DoorReject(nil), l.wait[:n]...)
	l.mu.Unlock()
	if n == 0 {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), writeWait)
	defer cancel()
	if err := l.w.WriteDoorRejects(ctx, batch, false); err != nil {
		l.lastErr.Store(err.Error())
		if c := l.refused.Add(1); c == 1 || c%100 == 0 {
			l.logf("door refusals: %d rows not written yet, kept to try again: %v", n, err)
		}
		return false
	}
	l.mu.Lock()
	l.wait = l.wait[n:]
	if len(l.wait) == 0 {
		l.wait = nil
	}
	l.mu.Unlock()
	l.written.Add(int64(n))
	return true
}

// Close writes out the folds and what waits (a few seconds at most) and
// stops. Safe on a nil log or one that never started.
func (l *Log) Close() {
	if !l.On() || !l.closed.CompareAndSwap(false, true) {
		return
	}
	l.start.Do(func() { go l.run() })
	close(l.stop)
	select {
	case <-l.done:
	case <-time.After(7 * time.Second):
	}
}

// Stats is what the log did, for the role's status.
func (l *Log) Stats() map[string]any {
	if !l.On() {
		return nil
	}
	st := map[string]any{"written": l.written.Load(), "folded": l.folded.Load(), "dropped": l.dropped.Load(),
		"refused_batches": l.refused.Load(), "waiting": l.pending()}
	if e, ok := l.lastErr.Load().(string); ok {
		st["last_error"] = e
	}
	return st
}

func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// The process's log: one a role, made by Use.
var current atomic.Pointer[Log]

// Use makes the process's log on w — the role's own record writer (the
// record queue in worker mode, else the record store) — when w writes door
// rejects and the process has none yet.
func Use(w any, m Masking, logf func(string, ...any)) *Log {
	if l := current.Load(); l != nil {
		return l
	}
	wr, ok := w.(dal.DoorRejectRows)
	if !ok || wr == nil {
		return nil
	}
	l := New(wr, m, logf)
	if !current.CompareAndSwap(nil, l) {
		return current.Load()
	}
	return l
}

// Refused notes one refused call on the process's log (none: nothing kept).
func Refused(c Call) {
	if l := current.Load(); l != nil {
		l.Refused(c)
	}
}

// Current is the process's log, nil when there is none.
func Current() *Log { return current.Load() }

// Swap makes l the process's log and gives back the one before (tests).
func Swap(l *Log) *Log { return current.Swap(l) }

package dal

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/model"
)

// The wire log (Saleem, 12 Nov 2026): every SMPP PDU and every HTTP request
// and answer of a message, kept when its account (the client side) or its
// vendor (the vendor side) says so — "i need to see pdu of an sms on smpp and
// request/response on http for both incoming and outgoing and also dlrs, also
// in rejected … saved separately … default is off".
//
// wire_<company>_<day> (hot/0084): one row per PDU or per HTTP exchange,
// written once, filed by the day of its message's id with the company's
// records. Rows are written off the message path, in batches (WireLog); a
// row the store cannot take in time is dropped and counted, never waited for.

// The kinds of traffic a wire row is about.
const (
	WireMT     = "mt"
	WireMO     = "mo"
	WireDLR    = "dlr"
	WireReject = "reject"
)

// Which side of the gateway a wire row was on.
const (
	WireClient = "client"
	WireVendor = "vendor"
)

// Which way it went: in = to us, out = from us.
const (
	WireIn  = "in"
	WireOut = "out"
)

// The protocols.
const (
	WireSMPP = "smpp"
	WireHTTP = "http"
)

// Caps on what one row keeps (a PDU as hex is twice its octets).
const (
	WirePDUHexCap = 16 << 10
	WireReqCap    = 16 << 10
	WireRespCap   = 8 << 10
)

// WireRow is one row of wire_.
type WireRow struct {
	// WireID is made with the row (WireLog.Note fills it): a write that is
	// repeated leaves out the rows that are there.
	WireID string `json:"w"`
	// MsgID is the message the row is about: an MT (its parts, its
	// receipts), an MO, or a refused submit's rejects_ id. RequestID is an
	// HTTP submit's batch: one row for every recipient of the call.
	MsgID     string `json:"m"`
	RequestID string `json:"rq,omitempty"`
	Part      int    `json:"p,omitempty"`
	CompanyID int64  `json:"c,omitempty"`
	AccountID int64  `json:"a,omitempty"`
	VendorID  int64  `json:"v,omitempty"`
	Kind      string `json:"k"`  // WireMT | WireMO | WireDLR | WireReject
	Side      string `json:"sd"` // WireClient | WireVendor
	Way       string `json:"wy"` // WireIn | WireOut
	Protocol  string `json:"pr"` // WireSMPP | WireHTTP
	Session   string `json:"ss,omitempty"`
	// SMPP: the PDU's command, sequence and status; the whole PDU as hex
	// (PDUCut: it was longer than WirePDUHexCap) and the PDU read as JSON.
	Command       string  `json:"cm,omitempty"`
	Seq           uint32  `json:"sq,omitempty"`
	CommandStatus *uint32 `json:"cs,omitempty"`
	PDUHex        string  `json:"x,omitempty"`
	PDUCut        bool    `json:"xc,omitempty"`
	Fields        string  `json:"f,omitempty"`
	// HTTP: the request and its answer as they went.
	Method      string `json:"mt,omitempty"`
	URL         string `json:"u,omitempty"`
	ReqHeaders  string `json:"qh,omitempty"`
	ReqBody     string `json:"qb,omitempty"`
	ReqCut      bool   `json:"qc,omitempty"`
	HTTPStatus  int    `json:"hs,omitempty"`
	RespHeaders string `json:"rh,omitempty"`
	RespBody    string `json:"rb,omitempty"`
	RespCut     bool   `json:"rc,omitempty"`
	// Sealed: PDUHex, Fields, URL and the bodies are encrypted under the
	// company's key.
	Sealed bool      `json:"se,omitempty"`
	TookMS int64     `json:"t,omitempty"`
	At     time.Time `json:"at"`
	// Privacy is the company's body_privacy as the role knew it: the role's
	// prep (wire.Prep) masks or seals the row before it leaves. Not written.
	Privacy model.Privacy `json:"-"`
}

// CutPDU sets r's PDU from raw octets, hex, cut at WirePDUHexCap.
func (r *WireRow) CutPDU(hexText string) {
	if len(hexText) > WirePDUHexCap {
		r.PDUHex, r.PDUCut = hexText[:WirePDUHexCap], true
		return
	}
	r.PDUHex = hexText
}

// WireRows writes wire rows (the record store, and the record queue for the
// DB worker): one multi-row INSERT per day table. once: a row already there
// (its WireID) is not written again.
type WireRows interface {
	WriteWire(ctx context.Context, rows []WireRow, once bool) error
}

// WireLog writes wire rows off the message path, in batches, as TryLog
// writes tries: a role notes each row and goes on; every WireLogEvery, or
// every WireLogBatch rows, they go to the store in one call. A batch the
// store refuses is kept and sent again with the next; what passes
// WireLogBuffer waiting is dropped and counted.
type WireLog struct {
	w    WireRows
	prep func(ctx context.Context, rs []WireRow) []WireRow
	logf func(string, ...any)

	mu      sync.Mutex
	wait    []WireRow
	kick    chan struct{}
	closed  atomic.Bool
	start   sync.Once
	stop    chan struct{}
	done    chan struct{}
	dropped atomic.Int64
	written atomic.Int64
	refused atomic.Int64
	lastErr atomic.Value
}

const (
	WireLogBuffer = 50000
	WireLogBatch  = 500
	WireLogEvery  = 250 * time.Millisecond
)

// NewWireLog is a log writing to w. prep, when set, works on each batch
// before it is written (sealing and masking). w nil: a log that keeps
// nothing.
func NewWireLog(w WireRows, prep func(context.Context, []WireRow) []WireRow, logf func(string, ...any)) *WireLog {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &WireLog{w: w, prep: prep, logf: logf, kick: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
}

// On says whether rows are kept.
func (l *WireLog) On() bool { return l != nil && l.w != nil }

// Note keeps one row. Never blocks.
func (l *WireLog) Note(r WireRow) {
	if !l.On() || l.closed.Load() || r.MsgID == "" {
		return
	}
	if r.WireID == "" {
		r.WireID = NewTryID()
	}
	if r.At.IsZero() {
		r.At = time.Now()
	}
	l.start.Do(func() { go l.run() })
	l.mu.Lock()
	if len(l.wait) >= WireLogBuffer {
		l.mu.Unlock()
		if n := l.dropped.Add(1); n == 1 || n%1000 == 0 {
			l.logf("wire log: %d rows not kept — the record store is not keeping up", n)
		}
		return
	}
	l.wait = append(l.wait, r)
	full := len(l.wait) >= WireLogBatch
	l.mu.Unlock()
	if full {
		select {
		case l.kick <- struct{}{}:
		default:
		}
	}
}

func (l *WireLog) run() {
	defer close(l.done)
	tk := time.NewTicker(WireLogEvery)
	defer tk.Stop()
	for {
		select {
		case <-l.stop:
			deadline := time.Now().Add(5 * time.Second)
			for l.pending() > 0 && time.Now().Before(deadline) {
				if !l.flush() {
					time.Sleep(200 * time.Millisecond)
				}
			}
			return
		case <-tk.C:
		case <-l.kick:
		}
		for l.pending() > 0 && l.flush() {
			if l.pending() < WireLogBatch {
				break
			}
		}
	}
}

func (l *WireLog) pending() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.wait)
}

// flush writes the oldest batch; false when the store refused it (it stays,
// first in line).
func (l *WireLog) flush() bool {
	l.mu.Lock()
	n := min(len(l.wait), WireLogBatch)
	batch := append([]WireRow(nil), l.wait[:n]...)
	l.mu.Unlock()
	if n == 0 {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows := batch
	if l.prep != nil {
		rows = l.prep(ctx, append([]WireRow(nil), batch...))
	}
	if err := l.w.WriteWire(ctx, rows, false); err != nil {
		l.lastErr.Store(err.Error())
		if c := l.refused.Add(1); c == 1 || c%100 == 0 {
			l.logf("wire log: %d rows not written yet, kept to try again: %v", n, err)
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

// Close writes what still waits (at most a few seconds) and stops. Safe on a
// nil log or one that never started.
func (l *WireLog) Close() {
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
func (l *WireLog) Stats() map[string]any {
	if l == nil {
		return nil
	}
	st := map[string]any{"written": l.written.Load(), "dropped": l.dropped.Load(),
		"refused_batches": l.refused.Load(), "waiting": l.pending()}
	if e, ok := l.lastErr.Load().(string); ok {
		st["last_error"] = e
	}
	return st
}

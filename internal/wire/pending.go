package wire

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

// What came in before we knew its message: a vendor's deliver_sm (a receipt
// or an MO, or one part of a long MO) and our answer to it, or an HTTP call
// to a vendor's receipt or MO door. The role holds its rows under a token
// that rides with the receipt or the MO (dlr.ReceiptIn.WireToken,
// mo.Inbound.WireTokens); the receipt service, once the receipt matched its
// message, and the MO service, once the MO is filed, release the token with
// the message, and the rows are written under it. A row held after its
// token was released (our answer, sent after the receipt was applied) is
// written at once. Rows never released — a receipt that matched nothing, an
// MO no rule owns, the parts of a long MO joined on another gateway — are
// dropped after HoldFor.

// HoldFor is how long held rows wait for their message.
const HoldFor = 10 * time.Minute

// releasedFor is how long a released token keeps its messages, for the rows
// held after it.
const releasedFor = 2 * time.Minute

// mostPerToken bounds the messages one token is written under (an HTTP
// receipt call carrying many receipts).
const mostPerToken = 50

// Matched is a message a token became.
type Matched struct {
	MsgID     string
	CompanyID int64
	AccountID int64
	Kind      string // dal.WireDLR | dal.WireMO
	Part      int
	Privacy   model.Privacy
}

type held struct {
	rows     []dal.WireRow
	matches  []Matched
	released bool
	at       time.Time
}

var (
	pendMu    sync.Mutex
	pend      = map[string]*held{}
	pendCount atomic.Int64
	lastSweep time.Time
)

// NewToken is a token for rows to hold.
func NewToken() string { return ulid.Make().String() }

// Hold keeps r under token until the token is released; when it was
// released already, r is written now under each of its messages.
func Hold(token string, r dal.WireRow) {
	if token == "" {
		return
	}
	pendMu.Lock()
	sweepLocked(time.Now())
	h := pend[token]
	if h == nil {
		h = &held{at: time.Now()}
		pend[token] = h
		pendCount.Add(1)
	}
	if h.released {
		ms := append([]Matched(nil), h.matches...)
		pendMu.Unlock()
		for _, m := range ms {
			Note(under(r, m))
		}
		return
	}
	h.rows = append(h.rows, r)
	pendMu.Unlock()
}

// Release says what each token became: its held rows are written under the
// message, and rows held after it are written at once — also when nothing
// was held under it yet (an HTTP door files its call after the receipt or MO
// in it was applied). Callers release only tokens they made (a switch was
// on), so a token unknown here is one whose rows are still to come.
func Release(tokens []string, m Matched) {
	if len(tokens) == 0 || m.MsgID == "" {
		return
	}
	var write []dal.WireRow
	pendMu.Lock()
	sweepLocked(time.Now())
	for _, t := range tokens {
		if t == "" {
			continue
		}
		h := pend[t]
		if h == nil {
			h = &held{at: time.Now()}
			pend[t] = h
			pendCount.Add(1)
		}
		if len(h.matches) >= mostPerToken {
			continue
		}
		h.matches = append(h.matches, m)
		for _, r := range h.rows {
			write = append(write, under(r, m))
		}
		if !h.released {
			h.released, h.at = true, time.Now()
		}
	}
	pendMu.Unlock()
	for _, r := range write {
		Note(r)
	}
}

// Forget drops what a token holds (its receipt or MO came to nothing).
func Forget(token string) {
	if token == "" {
		return
	}
	pendMu.Lock()
	if _, ok := pend[token]; ok {
		delete(pend, token)
		pendCount.Add(-1)
	}
	pendMu.Unlock()
}

// under is r filed under m.
func under(r dal.WireRow, m Matched) dal.WireRow {
	r.MsgID, r.CompanyID, r.Privacy = m.MsgID, m.CompanyID, m.Privacy
	if m.AccountID != 0 {
		r.AccountID = m.AccountID
	}
	if r.Kind == "" {
		r.Kind = m.Kind
	}
	if r.Part == 0 {
		r.Part = m.Part
	}
	return r
}

// sweepLocked drops tokens past their time, at most once a second.
func sweepLocked(now time.Time) {
	if now.Sub(lastSweep) < time.Second {
		return
	}
	lastSweep = now
	for t, h := range pend {
		limit := HoldFor
		if h.released {
			limit = releasedFor
		}
		if now.Sub(h.at) > limit {
			delete(pend, t)
			pendCount.Add(-1)
		}
	}
}

type tokenKey struct{}

// WithToken is ctx carrying a wire token (an HTTP door's call, for what it
// becomes further in).
func WithToken(ctx context.Context, token string) context.Context {
	if token == "" {
		return ctx
	}
	return context.WithValue(ctx, tokenKey{}, token)
}

// Tokens is the token ctx carries, as the list mo.Inbound.WireTokens takes;
// nil when none.
func Tokens(ctx context.Context) []string {
	if t, _ := ctx.Value(tokenKey{}).(string); t != "" {
		return []string{t}
	}
	return nil
}

// Rename moves what token from holds to token to (rows held under both are
// kept, from's after to's). A token released already keeps its messages.
func Rename(from, to string) {
	if from == "" || to == "" || from == to {
		return
	}
	pendMu.Lock()
	h := pend[from]
	if h == nil {
		pendMu.Unlock()
		return
	}
	delete(pend, from)
	if t := pend[to]; t != nil {
		t.rows = append(t.rows, h.rows...)
		pendCount.Add(-1)
	} else {
		pend[to] = h
	}
	pendMu.Unlock()
}

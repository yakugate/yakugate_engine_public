package httpserver

// The wire log on the client side (Saleem, 12 Nov 2026): every send request
// of an account whose wire_log is on, as it came (credentials masked), and
// our answer as it went, filed under each message the request became — its
// accepted messages and its refusals. A request with many recipients is
// filed under its first wireMostIDs messages, each row naming the batch
// (request_id), so every recipient's detail finds it.
//
// What the request was is known only at the end, so every send request is
// tapped: its body copied as it is read (at most dal.WireReqCap) and the
// answer as it is written (at most dal.WireRespCap). Nothing is kept unless
// the account's switch is on.

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/refdata"
	"github.com/yakugate/yakugate/internal/wire"
)

// wireMostIDs is the most messages one request is filed under.
const wireMostIDs = 20

type wireTapKey struct{}

type tapID struct {
	id, kind string
}

// wireTap is one send request's tap.
type wireTap struct {
	start time.Time
	body  wire.CapBuf
	out   *wire.TapWriter

	mu    sync.Mutex
	acct  *refdata.Account
	reqID string
	ids   []tapID
}

type readCloser struct {
	io.Reader
	io.Closer
}

// tapRequest taps r and w; the request carries its tap (wireTapOf).
func tapRequest(w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, *wireTap) {
	t := &wireTap{start: time.Now(), body: wire.CapBuf{Max: dal.WireReqCap}}
	t.out = wire.NewTapWriter(w)
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = readCloser{Reader: io.TeeReader(r.Body, &t.body), Closer: r.Body}
	}
	return t.out, r.WithContext(context.WithValue(r.Context(), wireTapKey{}, t)), t
}

// wireTapOf is the request's tap (nil when it has none).
func wireTapOf(r *http.Request) *wireTap {
	if r == nil {
		return nil
	}
	t, _ := r.Context().Value(wireTapKey{}).(*wireTap)
	return t
}

// note says the request became message id (kind dal.WireMT or
// dal.WireReject) of acct.
func (t *wireTap) note(acct *refdata.Account, id, kind, requestID string) {
	if t == nil || acct == nil || id == "" || !wire.Account(acct.ID) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.acct == nil {
		t.acct = acct
	}
	if t.reqID == "" {
		t.reqID = requestID
	}
	if len(t.ids) < wireMostIDs {
		t.ids = append(t.ids, tapID{id: id, kind: kind})
	}
}

// finish files the request and its answer under every message it became.
func (t *wireTap) finish(r *http.Request) {
	if t == nil {
		return
	}
	t.mu.Lock()
	acct, ids, reqID := t.acct, t.ids, t.reqID
	t.mu.Unlock()
	if acct == nil || len(ids) == 0 {
		return
	}
	priv := model.PrivacyPlain
	switch acct.BodyPrivacy {
	case "all_encrypted":
		priv = model.PrivacyEncrypted
	case "pii_masked":
		priv = model.PrivacyMasked
	}
	base := dal.WireRow{AccountID: acct.ID, CompanyID: acct.CompanyID, Side: dal.WireClient, Way: dal.WireIn,
		RequestID: reqID, Privacy: priv, At: t.start}
	row := wire.HTTPIn(base, r, t.body.B, t.out.Status, t.out.Header(), t.out.Body.B, time.Since(t.start))
	row.ReqCut = row.ReqCut || t.body.Cut
	row.RespCut = row.RespCut || t.out.Body.Cut
	for _, x := range ids {
		r := row
		r.MsgID, r.Kind = x.id, x.kind
		wire.Note(r)
	}
}

// rejectID is a refusal row's id, made now so the wire log can file the
// request under it.
func rejectID(m *model.Message) string {
	if m.ID == "" {
		m.ID = ulid.Make().String()
	}
	return m.ID
}

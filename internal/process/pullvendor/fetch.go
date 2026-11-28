package pullvendor

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/doorlog"
	"github.com/yakugate/yakugate/internal/inboundauth"
	"github.com/yakugate/yakugate/internal/pulldialect"
	"github.com/yakugate/yakugate/internal/webhookauth"
)

// A vendor's fetch: GET|POST /pull/<cid>[/<token>], its door's own path, or
// its pull dialect's own URL. The door is judged as a DLR / MO door is
// (inboundauth.Guard.Check); every refusal is bare.

// handleDefault takes a fetch on a door's default path, /pull/<cid>[/<token>].
func (p *Process) handleDefault(w http.ResponseWriter, r *http.Request) {
	cid, urlToken := webhookauth.SplitPath(strings.TrimPrefix(r.URL.Path, "/pull/"))
	door, known := p.doors.For(cid, inboundauth.KindPull)
	if !known || door.ID == 0 {
		p.noDoor(w, r, cid, urlToken)
		return
	}
	p.serve(w, r, door, readBody(r), urlToken)
}

// handleOther takes a fetch on any other path: a door's own path, a pull
// dialect's own URL (the caller's credentials name the door), else 404.
func (p *Process) handleOther(w http.ResponseWriter, r *http.Request) {
	if door, urlToken, ok := p.doors.ForPath(r.URL.Path, inboundauth.KindPull); ok {
		p.serve(w, r, door, readBody(r), urlToken)
		return
	}
	if doors, urlToken, ok := p.doors.ForDialectPath(r.URL.Path, inboundauth.KindPull); ok {
		body := readBody(r)
		door, res := p.guard.Identify(r, body, doors, urlToken)
		if !res.OK {
			p.log.Printf("REFUSED fetch at the dialect URL %s from %s: %s", doors[0].DialectURL, r.RemoteAddr, res.Reason)
			p.doorRefused(r, body, 0, "", res.Status, res.Code, "at the dialect URL "+doors[0].DialectURL+": "+res.Reason, secretsOf(doors), urlToken)
			refuse(w, res)
			return
		}
		p.serve(w, r, door, body, urlToken)
		return
	}
	p.noDoor(w, r, "", "")
}

// noDoor answers a fetch no door takes: 503 while the doors are not read
// yet, else 404 (which vendors exist is not said). cid is the vendor the
// default path named, "" for any other path.
func (p *Process) noDoor(w http.ResponseWriter, r *http.Request, cid, urlToken string) {
	if !p.doors.Loaded() {
		p.doorRefused(r, nil, 0, cid, http.StatusServiceUnavailable, dal.DoorNotLoaded, "doors not loaded yet", nil, urlToken)
		http.Error(w, "doors not loaded yet", http.StatusServiceUnavailable)
		return
	}
	if cid != "" {
		p.doorRefused(r, readBody(r), 0, cid, http.StatusNotFound, dal.DoorUnknownVendor, "no vendor "+cid+" with a pull door", nil, urlToken)
	} else {
		p.doorRefused(r, readBody(r), 0, "", http.StatusNotFound, dal.DoorUnknownPath, "no pull door or pull dialect answers this path", nil, "")
	}
	http.NotFound(w, r)
}

// secretsOf are the credential names of every door at a dialect URL: a
// call refused there is masked by all of them.
func secretsOf(doors []inboundauth.Endpoint) []string {
	var out []string
	for _, d := range doors {
		out = append(out, d.SecretNames()...)
	}
	return out
}

// doorRefused keeps a fetch this door refused (24 Nov 2026): a door_rejects
// row (internal/doorlog; folded in a flood, the request masked), and the
// vendor's count by reason for Monitoring when the vendor is one of ours.
func (p *Process) doorRefused(r *http.Request, body []byte, vendorID int64, cid string, status int, code, reason string,
	secrets []string, pathToken string) {
	if vendorID != 0 && cid != "" {
		p.stats.refused(cid, code)
	}
	ip := ""
	if p.guard != nil {
		ip = p.guard.ClientIP(r)
	}
	doorlog.Refused(doorlog.Call{Door: dal.DoorPull, VendorID: vendorID, VendorCID: cid, Status: status, Code: code,
		Reason: reason, IP: ip, Request: r, Body: body, Deployment: deployment.ID(),
		Secrets: append(secrets, inboundauth.DefaultTokenHeader), PathToken: pathToken})
}

// readBody reads the request's body, bounded: a credential or the limit may
// be in it.
func readBody(r *http.Request) []byte {
	if r.Body == nil {
		return nil
	}
	b, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	return b
}

// refuse answers a refusal bare: its status, and Retry-After when it has one.
func refuse(w http.ResponseWriter, res inboundauth.Result) {
	if res.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(res.RetryAfter))
	}
	http.Error(w, http.StatusText(res.Status), res.Status)
}

// serve judges a fetch at its door and gives the vendor its messages.
func (p *Process) serve(w http.ResponseWriter, r *http.Request, door inboundauth.Endpoint, body []byte, urlToken string) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, POST")
		p.doorRefused(r, body, door.VendorID, door.VendorCID, http.StatusMethodNotAllowed, dal.DoorMethod, "a fetch is GET or POST, not "+r.Method, door.SecretNames(), urlToken)
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	if res := p.guard.Check(r, body, door, urlToken); !res.OK {
		// The reason is for our log only.
		p.log.Printf("REFUSED fetch for vendor %s from %s: %s", door.VendorCID, r.RemoteAddr, res.Reason)
		p.doorRefused(r, body, door.VendorID, door.VendorCID, res.Status, res.Code, res.Reason, door.SecretNames(), urlToken)
		refuse(w, res)
		return
	}
	v, ok := p.vendor(door.VendorCID)
	if !ok {
		// A door of a vendor not active on this deployment.
		http.NotFound(w, r)
		return
	}
	d := dialectOf(door)
	n, ok := d.LimitOf(r, body)
	if !ok {
		answer(w, d.RenderError(pulldialect.ReasonBadLimit))
		return
	}
	if n == 0 || n > v.max {
		n = v.max
	}
	p.fetch(r.Context(), w, v, d, n)
}

// fetch takes up to n messages, gives them in the dialect's shape and files
// them. The vendor's rate this second caps n in SMS parts; while the record
// queue is full nothing is taken (an empty list).
func (p *Process) fetch(reqCtx context.Context, w http.ResponseWriter, v pullVendor, d pulldialect.Dialect, n int) {
	ctx := context.WithoutCancel(reqCtx)
	p.health.OK(v.id) // it came: it is working
	var items []handed
	if !p.recQ.Full() {
		took := p.sendBudget(v.cid, v.tps, n)
		if took.n < n {
			n = took.n
		}
		taken, err := p.take(ctx, v, n)
		if err != nil && len(taken) == 0 {
			// The vendor's queue could not be read: nothing was taken.
			p.giveBack(took, 0)
			answer(w, d.RenderError(pulldialect.ReasonStore))
			return
		}
		items = p.items(ctx, v, taken)
		used := 0
		for _, h := range items {
			used += h.packets()
		}
		p.giveBack(took, used)
	}
	given := make([]pulldialect.Message, len(items))
	for i, h := range items {
		given[i] = h.item()
	}
	out := d.Render(given)
	if reqCtx.Err() != nil {
		// The vendor left before a byte was written: nothing was given.
		p.putBack(ctx, messagesOf(items))
		p.stats.fetched(v.cid, p.now(), 0, 0)
		return
	}
	w.Header().Set("Content-Type", out.ContentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(out.Body)))
	w.WriteHeader(out.Status)
	wrote, err := w.Write(out.Body)
	if err != nil && wrote == 0 {
		p.log.ForVendor(v.cid).Warnf("pull", "the answer could not be written (%v): %d message(s) put back", err, len(items))
		p.putBack(ctx, messagesOf(items))
		p.stats.fetched(v.cid, p.now(), 0, 0)
		return
	}
	// Written: they are sent. Out to the vendor before the filing.
	_ = http.NewResponseController(w).Flush()
	packets := 0
	for _, h := range items {
		packets += h.packets()
	}
	p.stats.fetched(v.cid, p.now(), int64(len(items)), int64(packets))
	p.file(ctx, v, items)
}

// dialectOf is the door's pull dialect; none, or one that does not read, is
// the native answer (logged by the doors' load as for any door).
func dialectOf(door inboundauth.Endpoint) pulldialect.Dialect {
	if door.Pull == (inboundauth.PullDialect{}) {
		return pulldialect.Native()
	}
	d, prob := pulldialect.Parse(pulldialect.Columns{Format: door.Pull.Format, Wrapper: door.Pull.Wrapper,
		RequestMap: door.Pull.RequestMap, ResponseMap: door.Pull.ResponseMap})
	if prob != nil {
		return pulldialect.Native()
	}
	return d
}

// answer writes an answer that gives no messages (an error rule's).
func answer(w http.ResponseWriter, out pulldialect.Rendered) {
	w.Header().Set("Content-Type", out.ContentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(out.Body)))
	w.WriteHeader(out.Status)
	_, _ = w.Write(out.Body)
}

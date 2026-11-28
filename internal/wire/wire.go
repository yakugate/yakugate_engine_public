// Package wire makes the wire log's rows (Saleem, 12 Nov 2026: every SMPP
// PDU and every HTTP request and answer of a message, kept when its account
// or its vendor says so) and makes them safe to keep: secrets masked when the
// row is made, the company's privacy applied before it leaves the role (Prep).
// The rows themselves are dal.WireRow, written by dal.WireLog.
package wire

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/mask"
	"github.com/yakugate/yakugate/internal/model"
)

// SMPP is base with frame — one PDU as it went — filled in: its command,
// sequence and status, its octets as hex and its fields read (packed: the
// link's GSM-7 comes packed).
func SMPP(base dal.WireRow, frame []byte, packed bool) dal.WireRow {
	r := base
	r.Protocol = dal.WireSMPP
	k := theKit()
	if k.Head == nil {
		return r
	}
	cmd, st, seq, ok := k.Head(frame)
	if !ok {
		return r
	}
	r.Command = k.CommandName(cmd)
	r.Seq = seq
	r.CommandStatus = &st
	r.CutPDU(hex.EncodeToString(frame))
	if b, err := json.Marshal(k.Inspect(frame, packed)); err == nil {
		r.Fields = string(b)
	}
	if r.At.IsZero() {
		r.At = time.Now()
	}
	return r
}

// clientSecret is a header or field name of a CLIENT's credentials that the
// vendor-side SecretName does not cover: the gateway's own API key header.
var clientSecret = regexp.MustCompile(`(?i)(yaku-sms-key|sms[-_]?key)`)

// clientSecretValue is such a name with its value in a JSON or form body.
var clientSecretValue = regexp.MustCompile(`(?i)("(?:yaku-sms-key|sms[-_]?key)"\s*:\s*)"(?:[^"\\]|\\.)*"|((?:^|&)(?:yaku-sms-key|sms[-_]?key)=)[^&]*`)

// Headers is h as "Name: value" lines, secrets masked (a vendor's and a
// client's names alike).
func Headers(h http.Header, host string) string {
	c := make(http.Header, len(h))
	for k, v := range h {
		if clientSecret.MatchString(k) && !theKit().secret(k) {
			c[k] = []string{theKit().Masked}
			continue
		}
		c[k] = v
	}
	return theKit().headers(c, host)
}

// URL is u with its credentials and secret query values masked.
func URL(u *url.URL) string {
	if u == nil {
		return ""
	}
	c := *u
	if c.RawQuery != "" {
		q := c.Query()
		changed := false
		for k := range q {
			if clientSecret.MatchString(k) && !theKit().secret(k) {
				for i := range q[k] {
					q[k][i] = theKit().Masked
				}
				changed = true
			}
		}
		if changed {
			c.RawQuery = q.Encode()
		}
	}
	return theKit().url(&c)
}

// Body is b with its secret values masked, cut at max.
func Body(b []byte, max int) (string, bool) {
	m := theKit().body(b)
	m = clientSecretValue.ReplaceAllFunc(m, func(x []byte) []byte {
		s := clientSecretValue.FindSubmatch(x)
		if len(s[1]) > 0 {
			return append(append([]byte{}, s[1]...), []byte(`"`+theKit().Masked+`"`)...)
		}
		return append(append([]byte{}, s[2]...), theKit().Masked...)
	})
	return keep(m, max)
}

// HTTPIn is base for an HTTP request that came to us and our answer: method,
// URL, headers and body as they came (secrets masked), our status, headers
// and body.
func HTTPIn(base dal.WireRow, req *http.Request, reqBody []byte, status int, respHeaders http.Header, respBody []byte, took time.Duration) dal.WireRow {
	r := base
	r.Protocol = dal.WireHTTP
	if req != nil {
		r.Method, r.URL = req.Method, URL(req.URL)
		r.ReqHeaders = Headers(req.Header, req.Host)
	}
	r.ReqBody, r.ReqCut = Body(reqBody, dal.WireReqCap)
	r.HTTPStatus = status
	if respHeaders != nil {
		r.RespHeaders = theKit().headers(respHeaders, "")
	}
	r.RespBody, r.RespCut = keep(respBody, dal.WireRespCap)
	r.TookMS = took.Milliseconds()
	if r.At.IsZero() {
		r.At = time.Now()
	}
	return r
}

// FromCall is base with a call we made (a vendor send, a client webhook),
// as the call recorders keep it — already masked.
func FromCall(base dal.WireRow, method, u, reqHeaders, reqBody string, reqCut bool, status int, respHeaders, respBody string, respCut bool, sentAt time.Time, took time.Duration) dal.WireRow {
	r := base
	r.Protocol = dal.WireHTTP
	r.Method, r.URL, r.ReqHeaders = method, u, reqHeaders
	r.ReqBody, r.ReqCut = reqBody, reqCut
	if len(r.ReqBody) > dal.WireReqCap {
		r.ReqBody, r.ReqCut = cutText(r.ReqBody, dal.WireReqCap), true
	}
	r.HTTPStatus = status
	r.RespHeaders, r.RespBody, r.RespCut = respHeaders, respBody, respCut
	if len(r.RespBody) > dal.WireRespCap {
		r.RespBody, r.RespCut = cutText(r.RespBody, dal.WireRespCap), true
	}
	r.TookMS = took.Milliseconds()
	r.At = sentAt
	if r.At.IsZero() {
		r.At = time.Now()
	}
	return r
}

// Sealer encrypts text under a company's key (crypto.Service).
type Sealer interface {
	Encrypt(ctx context.Context, accountID, companyID int64, plaintext string) (string, error)
}

// Prep is a WireLog's prep: each row as its company's privacy says
// (model.Privacy on the row) — pii_masked: digit runs hidden in the fields,
// URL and bodies, the PDU's addresses and text blanked; all_encrypted: the
// PDU, the fields, the URL's query and the bodies sealed under the company's
// key, or not kept when they cannot be (fail closed). s nil: no encryption
// here.
func Prep(s Sealer) func(context.Context, []dal.WireRow) []dal.WireRow {
	return func(ctx context.Context, rs []dal.WireRow) []dal.WireRow {
		for i := range rs {
			switch rs[i].Privacy {
			case model.PrivacyMasked:
				maskRow(&rs[i])
			case model.PrivacyEncrypted:
				sealRow(ctx, s, &rs[i])
			}
		}
		return rs
	}
}

func maskRow(r *dal.WireRow) {
	n := mask.DefaultMinDigits
	if r.PDUHex != "" {
		h := r.PDUHex
		if len(h)%2 == 1 {
			h = h[:len(h)-1]
		}
		if b, err := hex.DecodeString(h); err == nil {
			if red := theKit().Redact; red != nil {
				r.PDUHex = hex.EncodeToString(red(b))
			} else {
				r.PDUHex = ""
			}
		} else {
			r.PDUHex = ""
		}
	}
	r.Fields = mask.Digits(r.Fields, n)
	r.URL = mask.Digits(r.URL, n)
	r.ReqBody = mask.Digits(r.ReqBody, n)
	r.RespBody = mask.Digits(r.RespBody, n)
}

func sealRow(ctx context.Context, s Sealer, r *dal.WireRow) {
	// A GET's query goes into the sealed request body, as sealCall does.
	if base, q, ok := strings.Cut(r.URL, "?"); ok {
		r.URL = base
		if r.ReqBody != "" {
			r.ReqBody = "?" + q + "\n\n" + r.ReqBody
		} else {
			r.ReqBody = "?" + q
		}
	}
	r.Sealed = true
	for _, f := range []*string{&r.PDUHex, &r.Fields, &r.ReqBody, &r.RespBody} {
		if *f == "" {
			continue
		}
		if s == nil {
			*f = ""
			continue
		}
		c, err := s.Encrypt(ctx, r.AccountID, r.CompanyID, *f)
		if err != nil {
			*f = ""
			continue
		}
		*f = c
	}
}

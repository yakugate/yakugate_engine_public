package wire

// What the wire log borrows from the vendor edge: the SMPP codec and the HTTP
// call masking (internal/wire/wirekit hands them in at start; cmd/yakugate
// imports it). This package is used by three lanes — client edge, vendor
// edge, receipts and records — so it sits in the shared group, which may not
// import a lane (internal/lanes).
//
// No kit: nothing is kept (Note drops every row). A row is never stored
// with its secrets or numbers unmasked for want of the maskers.

import (
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"unicode/utf8"
)

// Kit is the SMPP codec's and the HTTP masking's part of the wire log.
type Kit struct {
	// Head reads a PDU's header: command id, status, sequence; ok false
	// when the frame is not a PDU.
	Head func(frame []byte) (command, status, seq uint32, ok bool)
	// CommandName names a command id (submit_sm, deliver_sm_resp, …).
	CommandName func(id uint32) string
	// Inspect reads a PDU's fields (packed: the link's GSM-7 is packed).
	Inspect func(frame []byte, packed bool) map[string]any
	// Redact blanks a PDU's addresses and text octets.
	Redact func(frame []byte) []byte
	// SecretName says a header, query, JSON or form name holds a secret.
	SecretName func(name string) bool
	// Masked is what a secret value is replaced by.
	Masked string
	// MaskHeaders, MaskURL, MaskBody mask a call's secrets.
	MaskHeaders func(h http.Header, host string) string
	MaskURL     func(u *url.URL) string
	MaskBody    func(b []byte) []byte
}

var kit atomic.Pointer[Kit]

// UseKit hands the wire log its codec and maskers (internal/wire/wirekit).
func UseKit(k Kit) { kit.Store(&k) }

// ready says the kit is there: without it nothing is kept.
func ready() bool { return kit.Load() != nil }

func theKit() *Kit {
	if k := kit.Load(); k != nil {
		return k
	}
	return &Kit{}
}

// keep is b as text, cut at max bytes on a character boundary; cut says it
// was (the call recorders' rule, httpadapter.Keep).
func keep(b []byte, max int) (string, bool) {
	if len(b) <= max {
		return strings.ToValidUTF8(string(b), "�"), false
	}
	b = b[:max]
	for len(b) > 0 && !utf8.Valid(b) {
		b = b[:len(b)-1]
	}
	return string(b), true
}

// cutText is s cut at max bytes on a character boundary.
func cutText(s string, max int) string {
	out, _ := keep([]byte(s), max)
	return out
}

// The maskers, each failing closed when the kit is missing a part: a secret
// name is any name, a header set or URL or body is kept as nothing.
func (k *Kit) secret(name string) bool { return k.SecretName == nil || k.SecretName(name) }

func (k *Kit) headers(h http.Header, host string) string {
	if k.MaskHeaders == nil {
		return ""
	}
	return k.MaskHeaders(h, host)
}

func (k *Kit) url(u *url.URL) string {
	if k.MaskURL == nil {
		return ""
	}
	return k.MaskURL(u)
}

func (k *Kit) body(b []byte) []byte {
	if k.MaskBody == nil {
		return nil
	}
	return k.MaskBody(b)
}

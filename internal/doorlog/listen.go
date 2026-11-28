package doorlog

// A request the HTTP server refuses before any door reads it (Saleem, 24 Nov
// 2026: "getting 400 on mo/test but it is logged nowhere, can't see the
// refusal or its reason"; into 1.3.0): a space not encoded in the URL, a
// header line that does not read, no Host header, headers too large. Go's
// server answers those itself ("400 Bad Request", "431 …") and no handler
// runs, so no door could keep them. A door's listener is wrapped: each
// connection keeps the bytes of the request it is reading, and when the
// server writes ITS OWN error answer — recognised by its fixed headers and
// no Date header, which every handler's answer has — the request is kept as
// a door refusal, MALFORMED_REQUEST, its request line and headers masked.

import (
	"bytes"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/yakugate/yakugate/internal/dal"
)

// serverErrorHeaders are the headers net/http writes on the answers it gives
// by itself (server.go errorHeaders); a handler's answer always has a Date.
var serverErrorHeaders = []byte("\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\n\r\n")

// headMax is the most of a request kept to read its line and headers.
const headMax = 16 << 10

// Wrap makes l keep, as a door refusal, every request the HTTP server
// refuses by itself. door is dal.DoorDLR | DoorMO | DoorPull; count, when
// set, is told each one (the cid the path named, "" for none; the code) for
// the role's Monitoring counts.
func Wrap(l net.Listener, door, deployment string, count func(cid, code string)) net.Listener {
	return &listener{Listener: l, door: door, deployment: deployment, count: count}
}

type listener struct {
	net.Listener
	door, deployment string
	count            func(cid, code string)
}

func (l *listener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return c, err
	}
	return &sniffConn{Conn: c, l: l}, nil
}

// sniffConn keeps the bytes read since the last answer was written.
type sniffConn struct {
	net.Conn
	l    *listener
	mu   sync.Mutex
	head []byte
}

func (c *sniffConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.mu.Lock()
		if room := headMax - len(c.head); room > 0 {
			c.head = append(c.head, p[:min(n, room)]...)
		}
		c.mu.Unlock()
	}
	return n, err
}

func (c *sniffConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	head := c.head
	c.head = nil
	c.mu.Unlock()
	if status, why, ok := serverOwnError(p); ok {
		c.l.refused(c.RemoteAddr(), head, status, why)
	}
	return c.Conn.Write(p)
}

// serverOwnError reads an answer the HTTP server wrote by itself: its status
// and its words ("400 Bad Request: missing required Host header").
func serverOwnError(p []byte) (int, string, bool) {
	if !bytes.HasPrefix(p, []byte("HTTP/1.")) || len(p) < 12 {
		return 0, "", false
	}
	end := bytes.Index(p, serverErrorHeaders)
	if end < 0 || bytes.Contains(p[:end], []byte("\r\nDate:")) {
		return 0, "", false
	}
	line := string(p[9:end]) // "400 Bad Request: …"
	status, err := strconv.Atoi(line[:3])
	if err != nil || status < 400 {
		return 0, "", false
	}
	return status, line, true
}

// refused keeps one request the server refused by itself.
func (l *listener) refused(addr net.Addr, head []byte, status int, why string) {
	raw := readHead(head, l.door)
	ip := ""
	if addr != nil {
		ip, _, _ = net.SplitHostPort(addr.String())
	}
	reason := "the gateway's HTTP server refused the request before any door read it: " + why
	if strings.TrimSpace(why) == "400 Bad Request" {
		reason += " (the request line or a header could not be read: e.g. a space not encoded in the URL, a header without a colon)"
	}
	if l.count != nil {
		l.count(raw.cid, dal.DoorMalformed)
	}
	Refused(Call{Door: l.door, VendorCID: raw.cid, Status: status, Code: dal.DoorMalformed, Reason: reason, IP: ip,
		Raw: &raw.req, Deployment: l.deployment, PathToken: raw.token})
}

type headRead struct {
	req        Raw
	cid, token string
}

// readHead reads what it can of a request the server could not: its line
// (method, path, query) and its header lines. The vendor is the path's
// second part on the door's default path (/<door>/<cid>[/<token>]).
func readHead(head []byte, door string) headRead {
	var out headRead
	text := string(head)
	if i := strings.Index(text, "\r\n\r\n"); i >= 0 {
		text = text[:i]
	}
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	if len(lines) == 0 {
		return out
	}
	first := lines[0]
	if sp := strings.IndexByte(first, ' '); sp > 0 && sp <= 16 {
		out.req.Method = first[:sp]
		target := first[sp+1:]
		if i := strings.LastIndex(target, " HTTP/"); i >= 0 {
			target = target[:i]
		}
		path, query, _ := strings.Cut(target, "?")
		out.req.Path, out.req.Query = path, query
		parts := strings.Split(strings.Trim(path, "/"), "/")
		if len(parts) >= 2 && strings.EqualFold(parts[0], door) {
			out.cid = parts[1]
			if len(parts) >= 3 {
				out.token = parts[2]
			}
		}
	} else {
		out.req.Path = first
	}
	out.req.Header = http.Header{}
	for _, ln := range lines[1:] {
		name, value, ok := strings.Cut(ln, ":")
		if !ok {
			// Never its text: a line with no colon may be a credential the
			// names cannot mask.
			out.req.Header.Add("X-Unreadable-Line", "(a line with no colon, "+strconv.Itoa(len(ln))+" characters)")
			continue
		}
		out.req.Header.Add(strings.TrimSpace(name), strings.TrimSpace(value))
	}
	return out
}

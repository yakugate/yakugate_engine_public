// Package ftpstore is the one remote server the daily backup is sent to and
// a restore reads from (customer scope NF-05/06/07, 18 Nov 2026): SFTP, FTPS
// (explicit TLS) or plain FTP, set by YAKU_FTP_* in yakugate.config.
//
// The client is small on purpose: put a file (written as <name>.part, then
// renamed, then its size checked), get a file, make a folder, ask a file's
// size, close. Errors name the server and the path, never the password.
package ftpstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrNotExist is what Stat and Get answer for a remote file that is not
// there (errors.Is).
var ErrNotExist = errors.New("no such file on the server")

// Client is one connection to the backup server.
type Client interface {
	// Put sends the local file to remote: written as remote+".part", renamed
	// to remote (an older file of that name is replaced), then its size on
	// the server checked against the local file's.
	Put(ctx context.Context, local, remote string) error
	// Get copies remote into the local file (made 0600, replaced).
	Get(ctx context.Context, remote, local string) error
	// MkdirAll makes the folder and its parents; one that is there is fine.
	MkdirAll(ctx context.Context, dir string) error
	// Stat is the size of a remote file; ErrNotExist when it is not there.
	Stat(ctx context.Context, remote string) (int64, error)
	// Close ends the connection.
	Close() error
}

// The protocols.
const (
	SFTP = "sftp"
	FTPS = "ftps"
	FTP  = "ftp"
)

// InsecureSkip is the one YAKU_FTP_HOST_KEY value that lets an SFTP
// connection take any host key (warned at every start).
const InsecureSkip = "insecure-skip"

// Settings is the backup server as yakugate.config names it.
type Settings struct {
	Protocol string // sftp | ftps | ftp
	Host     string
	Port     int
	User     string
	Password string // never logged
	KeyFile  string // SFTP private key file
	Base     string // remote base folder ("" = the login's own folder)
	// HostKey pins the SFTP server's key: an authorized_keys or known_hosts
	// line (ssh-keyscan prints the second) or a "SHA256:" fingerprint
	// (ssh-keygen -lf). InsecureSkip takes any key.
	HostKey string
	// TLSSkipVerify: FTPS without checking the server's certificate.
	TLSSkipVerify bool
}

// Enabled says a server is named. No host = no FTP backup and no restore.
func (s Settings) Enabled() bool { return strings.TrimSpace(s.Host) != "" }

// Addr is host:port.
func (s Settings) Addr() string {
	h := s.Host
	if strings.Contains(h, ":") && !strings.HasPrefix(h, "[") {
		h = "[" + h + "]" // an IPv6 address
	}
	return h + ":" + strconv.Itoa(s.Port)
}

// Where names the server for a log line or an error: protocol, user, host,
// port. Never the password.
func (s Settings) Where() string {
	u := s.User
	if u != "" {
		u += "@"
	}
	return s.Protocol + "://" + u + s.Addr()
}

// FromEnv reads the YAKU_FTP_* settings through get (os.Getenv, or a test's
// map). resolve, when given, turns a password that is a secret reference
// (env://, file://) into its value. An error is a setting that cannot be
// used: the caller sends nothing and says why. Settings with no host are not
// an error: Enabled says false.
func FromEnv(get func(string) string, resolve func(string) (string, error)) (Settings, error) {
	g := func(k string) string { return strings.TrimSpace(get(k)) }
	s := Settings{
		Protocol: strings.ToLower(g("YAKU_FTP_PROTOCOL")),
		Host:     g("YAKU_FTP_HOST"),
		User:     g("YAKU_FTP_USER"),
		Password: get("YAKU_FTP_PASSWORD"),
		KeyFile:  g("YAKU_FTP_KEY_FILE"),
		Base:     g("YAKU_FTP_BASE"),
		HostKey:  g("YAKU_FTP_HOST_KEY"),
	}
	if s.Protocol == "" {
		s.Protocol = SFTP
	}
	switch g("YAKU_FTP_TLS_SKIP_VERIFY") {
	case "1", "true", "yes", "on":
		s.TLSSkipVerify = true
	}
	if !s.Enabled() {
		return s, nil
	}
	switch s.Protocol {
	case SFTP:
		s.Port = 22
	case FTPS, FTP:
		s.Port = 21
	default:
		return s, fmt.Errorf("YAKU_FTP_PROTOCOL %q is not sftp, ftps or ftp", s.Protocol)
	}
	if p := g("YAKU_FTP_PORT"); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return s, fmt.Errorf("YAKU_FTP_PORT %q is not a port number", p)
		}
		s.Port = n
	}
	if s.User == "" {
		return s, fmt.Errorf("YAKU_FTP_USER is not set for %s", s.Where())
	}
	if resolve != nil && s.Password != "" {
		v, err := resolve(s.Password)
		if err != nil {
			return s, fmt.Errorf("YAKU_FTP_PASSWORD could not be read: %v", err)
		}
		s.Password = v
	}
	if s.Protocol == SFTP {
		if s.Password == "" && s.KeyFile == "" {
			return s, fmt.Errorf("%s: set YAKU_FTP_PASSWORD or YAKU_FTP_KEY_FILE", s.Where())
		}
		if s.HostKey == "" {
			return s, fmt.Errorf("%s: YAKU_FTP_HOST_KEY is not set — give the server's key (ssh-keyscan -p %d %s) or its SHA256: fingerprint; %q takes any key and is warned at every start",
				s.Where(), s.Port, s.Host, InsecureSkip)
		}
		if s.HostKey != InsecureSkip {
			if _, err := parseHostKey(s.HostKey); err != nil {
				return s, fmt.Errorf("YAKU_FTP_HOST_KEY: %v", err)
			}
		}
	}
	// A relative base is under the login's own folder; "/" stays the root.
	if b := strings.TrimRight(s.Base, "/"); b != "" || s.Base == "" {
		s.Base = b
	} else {
		s.Base = "/"
	}
	if strings.Contains("/"+s.Base+"/", "/../") {
		return s, fmt.Errorf("YAKU_FTP_BASE %q may not hold \"..\"", s.Base)
	}
	return s, nil
}

// Warnings are what the settings make unsafe, said at every start.
func (s Settings) Warnings() []string {
	if !s.Enabled() {
		return nil
	}
	var out []string
	switch s.Protocol {
	case FTP:
		out = append(out, fmt.Sprintf("WARNING: the backup server %s is plain FTP — the password and every backup file cross the network unencrypted; use sftp or ftps", s.Where()))
	case FTPS:
		if s.TLSSkipVerify {
			out = append(out, fmt.Sprintf("WARNING: YAKU_FTP_TLS_SKIP_VERIFY is on — the certificate of %s is not checked, so anyone between us and it can read the password and the backups", s.Where()))
		}
	case SFTP:
		if s.HostKey == InsecureSkip {
			out = append(out, fmt.Sprintf("WARNING: YAKU_FTP_HOST_KEY=%s — the key of %s is not checked, so anyone between us and it can take the password and the backups; set the server's key (ssh-keyscan) instead",
				InsecureSkip, s.Where()))
		}
	}
	return out
}

// Dial connects and logs in.
func Dial(ctx context.Context, s Settings) (Client, error) {
	if !s.Enabled() {
		return nil, errors.New("no backup server is set (YAKU_FTP_HOST)")
	}
	switch s.Protocol {
	case SFTP:
		return dialSFTP(ctx, s)
	case FTPS, FTP:
		return dialFTP(ctx, s)
	}
	return nil, fmt.Errorf("YAKU_FTP_PROTOCOL %q is not sftp, ftps or ftp", s.Protocol)
}

// Join makes a remote path of parts, with forward slashes.
func Join(parts ...string) string {
	var keep []string
	for i, p := range parts {
		if p == "" {
			continue
		}
		if i > 0 {
			p = strings.Trim(p, "/")
		} else if p != "/" {
			p = strings.TrimRight(p, "/")
		}
		if p == "" {
			continue
		}
		keep = append(keep, p)
	}
	out := strings.Join(keep, "/")
	return strings.ReplaceAll(out, "//", "/")
}

// opError is an error of one remote operation, naming the server and path.
func opError(s Settings, op, path string, err error) error {
	return fmt.Errorf("%s %s on %s: %w", op, path, s.Where(), err)
}

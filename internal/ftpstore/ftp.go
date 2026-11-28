package ftpstore

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/textproto"
	"os"
	"path"
	"strings"

	"github.com/jlaffaye/ftp"
)

// ftpClient is plain FTP or FTPS with explicit TLS (AUTH TLS, then PBSZ 0
// and PROT P so the files travel encrypted too).
type ftpClient struct {
	s    Settings
	c    *ftp.ServerConn
	home string // the folder the login starts in
}

// tlsConfig is FTPS's: the server's certificate checked against the
// system's roots for the host name, unless YAKU_FTP_TLS_SKIP_VERIFY. A
// session cache, because many servers want the data connection to take up
// the control connection's TLS session.
func tlsConfig(s Settings) *tls.Config {
	return &tls.Config{
		ServerName:         s.Host,
		InsecureSkipVerify: s.TLSSkipVerify, //nolint:gosec // asked for, warned at every start
		MinVersion:         tls.VersionTLS12,
		ClientSessionCache: tls.NewLRUClientSessionCache(4),
	}
}

// ftpTLS is the TLS the tests give (a test server's own roots); nil = the
// settings' (tlsConfig).
var ftpTLS func(Settings) *tls.Config

func dialFTP(ctx context.Context, s Settings) (Client, error) {
	opts := []ftp.DialOption{ftp.DialWithContext(ctx), ftp.DialWithTimeout(dialTimeout)}
	if s.Protocol == FTPS {
		tc := tlsConfig(s)
		if ftpTLS != nil {
			tc = ftpTLS(s)
		}
		opts = append(opts, ftp.DialWithExplicitTLS(tc))
	}
	c, err := ftp.Dial(s.Addr(), opts...)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", s.Where(), err)
	}
	if err := c.Login(s.User, s.Password); err != nil {
		_ = c.Quit()
		return nil, fmt.Errorf("log in to %s: %w", s.Where(), err)
	}
	home, err := c.CurrentDir()
	if err != nil {
		home = "/"
	}
	return &ftpClient{s: s, c: c, home: home}, nil
}

// notThere says an FTP answer is "no such file" (550).
func notThere(err error) bool {
	var te *textproto.Error
	return errors.As(err, &te) && te.Code == ftp.StatusFileUnavailable
}

func (c *ftpClient) err(op, p string, err error) error {
	if notThere(err) {
		err = fmt.Errorf("%w (%v)", ErrNotExist, err)
	}
	return opError(c.s, op, p, err)
}

func (c *ftpClient) Put(ctx context.Context, local, remote string) error {
	in, err := os.Open(local)
	if err != nil {
		return err
	}
	defer in.Close()
	st, err := in.Stat()
	if err != nil {
		return err
	}
	part := remote + ".part"
	if err := c.c.Stor(part, ctxReader{ctx, in}); err != nil {
		_ = c.c.Delete(part)
		return c.err("write", part, err)
	}
	// RNTO over an existing name is refused by some servers: make room.
	_ = c.c.Delete(remote)
	if err := c.c.Rename(part, remote); err != nil {
		_ = c.c.Delete(part)
		return c.err("rename "+part+" to", remote, err)
	}
	got, err := c.c.FileSize(remote)
	if err != nil {
		return c.err("check", remote, err)
	}
	if got != st.Size() {
		return opError(c.s, "check", remote, fmt.Errorf("the server has %d bytes, we sent %d", got, st.Size()))
	}
	return ctx.Err()
}

func (c *ftpClient) Get(ctx context.Context, remote, local string) error {
	r, err := c.c.Retr(remote)
	if err != nil {
		return c.err("read", remote, err)
	}
	out, err := os.OpenFile(local, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		r.Close()
		return err
	}
	_, cerr := io.Copy(out, ctxReader{ctx, r})
	if err := r.Close(); cerr == nil {
		cerr = err
	}
	if err := out.Close(); cerr == nil {
		cerr = err
	}
	if cerr != nil {
		return c.err("read", remote, cerr)
	}
	return nil
}

// MkdirAll makes each folder of dir in turn (an answer that it is there
// already is fine), then goes into it to be sure it is there.
func (c *ftpClient) MkdirAll(ctx context.Context, dir string) error {
	dir = path.Clean(dir)
	cur := ""
	if strings.HasPrefix(dir, "/") {
		cur = "/"
	}
	for _, part := range strings.Split(strings.Trim(dir, "/"), "/") {
		if part == "" || part == "." {
			continue
		}
		cur = path.Join(cur, part)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_ = c.c.MakeDir(cur)
	}
	if err := c.c.ChangeDir(dir); err != nil {
		return c.err("make folder", dir, err)
	}
	if err := c.c.ChangeDir(c.home); err != nil {
		return c.err("go back to", c.home, err)
	}
	return nil
}

func (c *ftpClient) Stat(_ context.Context, remote string) (int64, error) {
	n, err := c.c.FileSize(remote)
	if err != nil {
		return 0, c.err("look at", remote, err)
	}
	return n, nil
}

func (c *ftpClient) Close() error { return c.c.Quit() }

// ctxReader stops a copy when ctx ends.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (r ctxReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

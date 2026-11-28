package ftpstore

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path"
	"strings"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

// dialTimeout bounds the connection and the login.
const dialTimeout = 30 * time.Second

// hostKeyCheck is a pinned SFTP host key: the whole key, or its SHA-256
// fingerprint.
type hostKeyCheck struct {
	key         ssh.PublicKey // nil when only the fingerprint is known
	fingerprint string        // "SHA256:…"
}

// parseHostKey reads YAKU_FTP_HOST_KEY: a "SHA256:" fingerprint, an
// authorized_keys line ("ssh-ed25519 AAAA… comment") or a known_hosts line
// as ssh-keyscan prints it ("host ssh-ed25519 AAAA…").
func parseHostKey(v string) (hostKeyCheck, error) {
	v = strings.TrimSpace(v)
	if strings.HasPrefix(v, "SHA256:") {
		if len(v) < len("SHA256:")+20 || strings.ContainsAny(v, " \t") {
			return hostKeyCheck{}, fmt.Errorf("%q is not a SHA256 fingerprint as ssh-keygen -lf prints it", v)
		}
		return hostKeyCheck{fingerprint: v}, nil
	}
	if k, _, _, _, err := ssh.ParseAuthorizedKey([]byte(v)); err == nil {
		return hostKeyCheck{key: k, fingerprint: ssh.FingerprintSHA256(k)}, nil
	}
	if _, _, k, _, _, err := ssh.ParseKnownHosts([]byte(v)); err == nil {
		return hostKeyCheck{key: k, fingerprint: ssh.FingerprintSHA256(k)}, nil
	}
	return hostKeyCheck{}, errors.New("not a key line (ssh-keyscan) nor a SHA256: fingerprint (ssh-keygen -lf)")
}

// callback checks the key the server shows.
func (h hostKeyCheck) callback(where string) ssh.HostKeyCallback {
	return func(_ string, _ net.Addr, got ssh.PublicKey) error {
		if h.key != nil {
			if subtle.ConstantTimeCompare(got.Marshal(), h.key.Marshal()) == 1 {
				return nil
			}
		} else if ssh.FingerprintSHA256(got) == h.fingerprint {
			return nil
		}
		return fmt.Errorf("the host key of %s is %s %s, not the one YAKU_FTP_HOST_KEY names (%s) — refused",
			where, got.Type(), ssh.FingerprintSHA256(got), h.fingerprint)
	}
}

// algorithms are the host key algorithms to ask for when the whole key is
// pinned, so the server shows that key and not another of its keys.
func (h hostKeyCheck) algorithms() []string {
	if h.key == nil {
		return nil
	}
	if h.key.Type() == ssh.KeyAlgoRSA {
		return []string{ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256, ssh.KeyAlgoRSA}
	}
	return []string{h.key.Type()}
}

type sftpClient struct {
	s   Settings
	ssh *ssh.Client
	c   *sftp.Client
}

func dialSFTP(ctx context.Context, s Settings) (Client, error) {
	cfg := &ssh.ClientConfig{User: s.User, Timeout: dialTimeout}
	if s.HostKey == InsecureSkip {
		cfg.HostKeyCallback = ssh.InsecureIgnoreHostKey()
	} else {
		hk, err := parseHostKey(s.HostKey)
		if err != nil {
			return nil, fmt.Errorf("YAKU_FTP_HOST_KEY: %v", err)
		}
		cfg.HostKeyCallback = hk.callback(s.Where())
		cfg.HostKeyAlgorithms = hk.algorithms()
	}
	if s.KeyFile != "" {
		pem, err := os.ReadFile(s.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("YAKU_FTP_KEY_FILE: %v", err)
		}
		// A key sealed with a pass phrase takes YAKU_FTP_PASSWORD as it.
		signer, err := ssh.ParsePrivateKey(pem)
		var missing *ssh.PassphraseMissingError
		if errors.As(err, &missing) && s.Password != "" {
			signer, err = ssh.ParsePrivateKeyWithPassphrase(pem, []byte(s.Password))
		}
		if err != nil {
			return nil, fmt.Errorf("YAKU_FTP_KEY_FILE %s: %v", s.KeyFile, err)
		}
		cfg.Auth = append(cfg.Auth, ssh.PublicKeys(signer))
	}
	if s.Password != "" {
		cfg.Auth = append(cfg.Auth, ssh.Password(s.Password))
	}
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(dctx, "tcp", s.Addr())
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", s.Where(), err)
	}
	if dl, ok := dctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	cc, chans, reqs, err := ssh.NewClientConn(conn, s.Addr(), cfg)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("log in to %s: %w", s.Where(), err)
	}
	_ = conn.SetDeadline(time.Time{})
	sc := ssh.NewClient(cc, chans, reqs)
	c, err := sftp.NewClient(sc)
	if err != nil {
		sc.Close()
		return nil, fmt.Errorf("start sftp on %s: %w", s.Where(), err)
	}
	return &sftpClient{s: s, ssh: sc, c: c}, nil
}

// err names the server and path; a file that is not there is ErrNotExist.
func (c *sftpClient) err(op, p string, err error) error {
	if errors.Is(err, fs.ErrNotExist) || os.IsNotExist(err) {
		err = fmt.Errorf("%w (%v)", ErrNotExist, err)
	}
	return opError(c.s, op, p, err)
}

// watch closes the connection when ctx ends, so a call blocked on the
// network returns.
func (c *sftpClient) watch(ctx context.Context) func() {
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			c.ssh.Close()
		case <-stop:
		}
	}()
	return func() { close(stop) }
}

func (c *sftpClient) Put(ctx context.Context, local, remote string) error {
	defer c.watch(ctx)()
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
	out, err := c.c.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		return c.err("write", part, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		_ = c.c.Remove(part)
		return c.err("write", part, err)
	}
	if err := out.Close(); err != nil {
		_ = c.c.Remove(part)
		return c.err("write", part, err)
	}
	if _, ok := c.c.HasExtension("posix-rename@openssh.com"); ok {
		err = c.c.PosixRename(part, remote)
	} else {
		_ = c.c.Remove(remote) // plain RENAME refuses an existing name
		err = c.c.Rename(part, remote)
	}
	if err != nil {
		_ = c.c.Remove(part)
		return c.err("rename "+part+" to", remote, err)
	}
	got, err := c.c.Stat(remote)
	if err != nil {
		return c.err("check", remote, err)
	}
	if got.Size() != st.Size() {
		return opError(c.s, "check", remote, fmt.Errorf("the server has %d bytes, we sent %d", got.Size(), st.Size()))
	}
	return ctx.Err()
}

func (c *sftpClient) Get(ctx context.Context, remote, local string) error {
	defer c.watch(ctx)()
	in, err := c.c.Open(remote)
	if err != nil {
		return c.err("read", remote, err)
	}
	defer in.Close()
	out, err := os.OpenFile(local, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return c.err("read", remote, err)
	}
	if err := out.Close(); err != nil {
		return err
	}
	return ctx.Err()
}

func (c *sftpClient) MkdirAll(ctx context.Context, dir string) error {
	defer c.watch(ctx)()
	if err := c.c.MkdirAll(path.Clean(dir)); err != nil {
		return c.err("make folder", dir, err)
	}
	return nil
}

func (c *sftpClient) Stat(ctx context.Context, remote string) (int64, error) {
	defer c.watch(ctx)()
	st, err := c.c.Stat(remote)
	if err != nil {
		return 0, c.err("look at", remote, err)
	}
	return st.Size(), nil
}

func (c *sftpClient) Close() error {
	err := c.c.Close()
	if cerr := c.ssh.Close(); err == nil {
		err = cerr
	}
	return err
}

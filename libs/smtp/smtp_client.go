package smtp

import (
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp/sanitize"

	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"net"
	"net/mail"
	netsmtp "net/smtp"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// Client sends mail with the standard library's net/smtp. It targets the
// Mailpit sink in development (no auth, no TLS) and supports mandatory
// STARTTLS and PLAIN authentication when configured; there is deliberately no
// real mail provider (Week 3 decision D6).
//
// Connections are pooled (redesign todo 0.6): at most cfg.PoolSize are open at
// once, each handshaken (EHLO, STARTTLS, AUTH) once and reused for later
// messages with RSET between them. A connection that saw any error is closed,
// never reused; one idle longer than cfg.PoolIdleTimeout is closed instead of
// reused; a reused one whose RSET fails (the server dropped it while idle) is
// replaced by a fresh dial before anything of the message is sent. A send that
// finds every connection busy waits for one, within its SendTimeout. Close
// ends the idle connections with QUIT; one Client per process, shared by every
// sender.
type Client struct {
	cfg       config.SMTPConfig
	tlsConfig *tls.Config
	helo      string

	slots  chan struct{} // one token per connection in use (bounds the pool)
	mu     sync.Mutex
	idle   []*pooledConn // LIFO: the most recently used is reused first
	closed bool
}

// pooledConn is one handshaken SMTP session.
type pooledConn struct {
	conn     net.Conn
	c        *netsmtp.Client
	lastUsed time.Time
	broken   bool // the context closed it under us, or an exchange failed
}

func (pc *pooledConn) close() { _ = pc.conn.Close() }

// ErrClosed is returned by Send after Close.
var ErrClosed = errors.New("smtp: client closed")

const (
	defaultPoolSize        = 4
	defaultPoolIdleTimeout = 30 * time.Second
	quitTimeout            = 2 * time.Second
)

// Option customises an Client.
type Option func(*Client)

// WithTLSConfig overrides the TLS settings used for STARTTLS (tests use it
// to trust a throwaway CA). ServerName defaults to the configured host and
// the minimum version to TLS 1.2.
func WithTLSConfig(c *tls.Config) Option { return func(p *Client) { p.tlsConfig = c } }

// WithHelloName sets the name sent in EHLO (default "localhost").
func WithHelloName(name string) Option { return func(p *Client) { p.helo = name } }

// New validates cfg the way config.Load does (so a hand-built
// config cannot bypass the cleartext-credentials rule) and returns a
// provider. Unset timeouts and pool settings take their defaults.
func New(cfg config.SMTPConfig, opts ...Option) (*Client, error) {
	if !cfg.Configured() {
		return nil, errors.New("smtp: host is not configured")
	}
	if cfg.Port < 1 || cfg.Port > 65535 {
		return nil, errors.New("smtp: port out of range")
	}
	a, err := mail.ParseAddress(cfg.From)
	if err != nil || a.Address != cfg.From {
		return nil, errors.New("smtp: from must be a bare email address")
	}
	if (cfg.Username == "") != (cfg.Password == "") {
		return nil, errors.New("smtp: username and password must be set together")
	}
	if cfg.Username != "" && !cfg.StartTLS && !cfg.AllowInsecureAuth {
		return nil, errors.New("smtp: refusing to send credentials over a cleartext link (enable STARTTLS or AllowInsecureAuth)")
	}
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 5 * time.Second
	}
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = 30 * time.Second
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = defaultPoolSize
	}
	if cfg.PoolIdleTimeout <= 0 {
		cfg.PoolIdleTimeout = defaultPoolIdleTimeout
	}
	p := &Client{cfg: cfg, helo: "localhost", slots: make(chan struct{}, cfg.PoolSize)}
	for _, o := range opts {
		o(p)
	}
	return p, nil
}

// Send delivers msg. SMTP 5xx replies to the message's own transaction (MAIL,
// RCPT, DATA) and invalid messages wrap ErrPermanent; connection problems,
// handshake failures (any reply to the greeting, EHLO, STARTTLS or AUTH, 5xx
// included), timeouts and 4xx replies are plain errors the caller should retry.
// msg.BeforeSend, when set, runs after the pool slot wait and the dial, just
// before MAIL.
//
// If the connection dies after the final "." of DATA was sent but before the
// reply arrived, the server may have accepted the message: that ambiguity is
// inherent to SMTP and is one source of the rare duplicate (README). A stale
// pooled connection is only ever retried at RSET, before MAIL, so pooling adds
// no duplicate of its own.
func (p *Client) Send(ctx context.Context, msg Message) error {
	if err := msg.validate(); err != nil {
		return err
	}
	body, err := p.build(msg)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, p.cfg.SendTimeout)
	defer cancel()
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("smtp send: waiting for a pooled connection: %w", ctx.Err())
	}
	defer func() { <-p.slots }()

	pc, err := p.take()
	if err != nil {
		return err
	}
	if pc != nil {
		// RSET clears any leftover transaction state and proves the idle
		// connection is still alive; nothing of msg has been sent yet, so a
		// failure here is safe to answer with a fresh dial.
		if err := p.exchange(ctx, pc, pc.c.Reset); err != nil {
			pc.close()
			pc = nil
		}
	}
	if pc == nil {
		if pc, err = p.dial(ctx); err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("smtp send: %w", ctx.Err())
			}
			// Never permanent: a 5xx at the greeting, STARTTLS or AUTH (a
			// 535 for a rotated password, a 554 "no service") says nothing
			// about this message, and every queued mail would fail with it.
			return fmt.Errorf("smtp connect: %w", err)
		}
	}
	if msg.BeforeSend != nil {
		// After the slot wait and the dial: only the MAIL/RCPT/DATA exchange
		// is left between this check and the send.
		if err := msg.BeforeSend(ctx); err != nil {
			p.put(pc)
			return err
		}
	}
	if err := p.exchange(ctx, pc, func() error { return p.transact(pc.c, msg, body) }); err != nil {
		pc.close()
		if ctx.Err() != nil {
			return fmt.Errorf("smtp send: %w", ctx.Err())
		}
		return classify(err)
	}
	p.put(pc)
	return nil
}

// Close ends every idle connection with QUIT and makes later sends fail with
// ErrClosed. A send in flight finishes and then closes its connection.
func (p *Client) Close() error {
	p.mu.Lock()
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, pc := range idle {
		_ = pc.conn.SetDeadline(time.Now().Add(quitTimeout))
		_ = pc.c.Quit()
		pc.close()
	}
	return nil
}

// take returns the most recently used idle connection, or nil when none is
// left; connections idle past PoolIdleTimeout are closed on the way.
func (p *Client) take() (*pooledConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrClosed
	}
	for len(p.idle) > 0 {
		pc := p.idle[len(p.idle)-1]
		p.idle = p.idle[:len(p.idle)-1]
		if time.Since(pc.lastUsed) <= p.cfg.PoolIdleTimeout {
			return pc, nil
		}
		pc.close()
	}
	return nil, nil
}

// put returns a healthy connection to the pool (or closes it after Close).
func (p *Client) put(pc *pooledConn) {
	if pc.broken {
		pc.close()
		return
	}
	pc.lastUsed = time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || len(p.idle) >= p.cfg.PoolSize {
		pc.close()
		return
	}
	p.idle = append(p.idle, pc)
}

// exchange runs fn on pc bounded by ctx. net/smtp has no context support:
// closing the connection is what unblocks it when ctx ends, and such a
// connection is marked broken so it never returns to the pool.
func (p *Client) exchange(ctx context.Context, pc *pooledConn, fn func() error) error {
	if dl, ok := ctx.Deadline(); ok {
		_ = pc.conn.SetDeadline(dl)
	}
	stop := context.AfterFunc(ctx, pc.close)
	err := fn()
	if !stop() {
		pc.broken = true
	}
	if err != nil {
		pc.broken = true
		return err
	}
	_ = pc.conn.SetDeadline(time.Time{})
	return nil
}

// dial opens and handshakes a new connection: EHLO, mandatory STARTTLS when
// configured, then AUTH.
func (p *Client) dial(ctx context.Context) (*pooledConn, error) {
	addr := net.JoinHostPort(p.cfg.Host, strconv.Itoa(p.cfg.Port))
	d := net.Dialer{Timeout: p.cfg.ConnectTimeout}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("smtp dial %s: %w", addr, err)
	}
	pc := &pooledConn{conn: conn}
	if err := p.exchange(ctx, pc, func() error { return p.handshake(pc) }); err != nil {
		pc.close()
		return nil, err
	}
	return pc, nil
}

func (p *Client) handshake(pc *pooledConn) error {
	c, err := netsmtp.NewClient(pc.conn, p.cfg.Host)
	if err != nil {
		return err
	}
	pc.c = c
	if err := c.Hello(p.helo); err != nil {
		return err
	}
	secure := false
	if p.cfg.StartTLS {
		if ok, _ := c.Extension("STARTTLS"); !ok {
			// Never fall back to cleartext when TLS was asked for.
			return errors.New("smtp: server does not offer STARTTLS")
		}
		tc := &tls.Config{}
		if p.tlsConfig != nil {
			tc = p.tlsConfig.Clone()
		}
		if tc.ServerName == "" {
			tc.ServerName = p.cfg.Host
		}
		if tc.MinVersion == 0 {
			tc.MinVersion = tls.VersionTLS12
		}
		if err := c.StartTLS(tc); err != nil {
			return err
		}
		secure = true
	}
	if p.cfg.Username != "" {
		if !secure && !p.cfg.AllowInsecureAuth {
			return errors.New("smtp: refusing to send credentials over a cleartext link")
		}
		if ok, _ := c.Extension("AUTH"); !ok {
			return errors.New("smtp: server does not offer AUTH")
		}
		// net/smtp's own PlainAuth refuses cleartext to non-localhost
		// hosts even when the operator allowed it, so this one trusts the
		// decision made above.
		if err := c.Auth(plainAuth{user: p.cfg.Username, pass: p.cfg.Password}); err != nil {
			return err
		}
	}
	return nil
}

// transact sends one message on a handshaken connection, leaving it open.
func (p *Client) transact(c *netsmtp.Client, msg Message, body []byte) error {
	if err := c.Mail(p.cfg.From); err != nil {
		return err
	}
	if err := c.Rcpt(msg.To); err != nil {
		return err
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	// The Data writer normalises line endings and dot-stuffs, so a body line
	// of "." cannot end the message early.
	if _, err := w.Write(body); err != nil {
		return err
	}
	return w.Close()
}

// classify wraps 5xx replies as permanent. Only transact errors come here:
// a handshake reply is never about the message.
func classify(err error) error {
	var te *textproto.Error
	if errors.As(err, &te) && te.Code >= 500 {
		return fmt.Errorf("%w: smtp %d %s", ErrPermanent, te.Code, te.Msg)
	}
	return fmt.Errorf("smtp send: %w", err)
}

type plainAuth struct{ user, pass string }

func (a plainAuth) Start(*netsmtp.ServerInfo) (string, []byte, error) {
	return "PLAIN", []byte("\x00" + a.user + "\x00" + a.pass), nil
}

func (a plainAuth) Next(_ []byte, more bool) ([]byte, error) {
	if more {
		return nil, errors.New("smtp: unexpected server challenge")
	}
	return nil, nil
}

// build renders the RFC 5322 message. Every header value that carries
// untrusted text is stripped of control characters first (cleanLine) and
// then encoded, so no input can add a header or end the header block.
// BuildMessage renders m as the raw RFC 5322 message the client would send
// from the given From address. Exported so templates and the wire format can be
// tested together.
func BuildMessage(from string, m Message) ([]byte, error) {
	p := &Client{}
	p.cfg.From = from
	return p.build(m)
}

// Header injection is the classic bug here; message_test.go pins it.
func (p *Client) build(m Message) ([]byte, error) {
	// The display name is user-controlled and shows in the recipient's To line:
	// the same allowlist as the body (S-10).
	to := mail.Address{Name: sanitize.DisplayName(m.ToName), Address: m.To}
	var b strings.Builder
	h := func(k, v string) { b.WriteString(k + ": " + v + "\r\n") }
	h("From", p.cfg.From)
	h("To", to.String())
	h("Subject", mime.QEncoding.Encode("utf-8", cleanLine(m.Subject)))
	h("Date", time.Now().UTC().Format(time.RFC1123Z))
	if m.ID != "" {
		domain := "smartcourse.local"
		if i := strings.LastIndexByte(p.cfg.From, '@'); i >= 0 {
			domain = p.cfg.From[i+1:]
		}
		h("Message-ID", "<"+m.ID+"@"+domain+">")
	}
	h("MIME-Version", "1.0")
	if m.HTML == "" {
		h("Content-Type", `text/plain; charset="utf-8"`)
		h("Content-Transfer-Encoding", "8bit")
		b.WriteString("\r\n" + m.Text)
		return []byte(b.String()), nil
	}
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("smtp: boundary: %w", err)
	}
	boundary := "sc-" + hex.EncodeToString(raw[:])
	h("Content-Type", `multipart/alternative; boundary="`+boundary+`"`)
	b.WriteString("\r\n")
	part := func(ctype, content string) {
		b.WriteString("--" + boundary + "\r\n")
		b.WriteString("Content-Type: " + ctype + "; charset=\"utf-8\"\r\n")
		b.WriteString("Content-Transfer-Encoding: 8bit\r\n\r\n")
		b.WriteString(content + "\r\n")
	}
	part("text/plain", m.Text)
	part("text/html", m.HTML)
	b.WriteString("--" + boundary + "--\r\n")
	return []byte(b.String()), nil
}

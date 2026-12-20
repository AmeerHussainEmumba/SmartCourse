// Package smtptest is an in-process SMTP server with failure injection, for
// the SMTP client tests and notification's delivery tests.
package smtptest

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"fmt"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// Server is a minimal in-process SMTP server with failure injection. It
// speaks just enough of RFC 5321 for net/smtp: EHLO, STARTTLS, AUTH PLAIN,
// MAIL, RCPT, DATA, RSET, QUIT.
type Server struct {
	Ln       net.Listener
	tlsConf  *tls.Config
	CAPool   *x509.CertPool
	once     sync.Once
	mu       sync.Mutex
	messages []Message
	auths    []string // decoded AUTH PLAIN payloads, "authzid\x00user\x00pass"
	commands []string
	conns    int // sessions accepted

	// Knobs (set before traffic).
	AdvertiseSTARTTLS bool
	AdvertiseAuth     bool
	Greeting          string // first reply, default "220 fake ESMTP" (e.g. "554 no service")
	FailAuth          string // reply to AUTH, e.g. "535 bad credentials"
	FailMail          string // reply to MAIL, e.g. "451 try later"
	FailRcpt          string
	FailData          string // reply after the final "."
	DropAfterData     bool   // close the connection instead of replying after the final "."
	DropAfterMessage  bool   // accept a message, then close the connection (an idle drop)
	Hang              bool   // accept, then never speak
	RequireTLSForMail bool
}

type Message struct {
	From string
	To   []string
	Data string
	TLS  bool
}

func NewServer(t *testing.T) *Server {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &Server{Ln: ln}
	f.tlsConf, f.CAPool = selfSignedTLS(t)
	t.Cleanup(func() { _ = ln.Close() })
	return f
}

// HostPort also starts serving: the knobs are set before the first call, and
// starting the goroutine here gives the race detector a happens-before edge.
func (f *Server) HostPort() (string, int) {
	f.once.Do(func() { go f.serve() })
	a := f.Ln.Addr().(*net.TCPAddr)
	return a.IP.String(), a.Port
}

func (f *Server) Messages() []Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Message(nil), f.messages...)
}

func (f *Server) Auths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.auths...)
}

func (f *Server) Commands() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.commands...)
}

// Conns reports how many connections the server has accepted.
func (f *Server) Conns() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conns
}

func (f *Server) serve() {
	for {
		c, err := f.Ln.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		f.conns++
		f.mu.Unlock()
		go f.session(c)
	}
}

func (f *Server) session(c net.Conn) {
	defer func() { _ = c.Close() }()
	if f.Hang {
		time.Sleep(10 * time.Second)
		return
	}
	var isTLS bool
	r := bufio.NewReader(c)
	say := func(s string) { _, _ = fmt.Fprintf(c, "%s\r\n", s) }
	if f.Greeting != "" {
		say(f.Greeting)
		if !strings.HasPrefix(f.Greeting, "2") {
			return
		}
	} else {
		say("220 fake ESMTP")
	}
	var cur Message
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		f.mu.Lock()
		f.commands = append(f.commands, line)
		f.mu.Unlock()
		verb := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(verb, "EHLO"), strings.HasPrefix(verb, "HELO"):
			_, _ = fmt.Fprintf(c, "250-fake\r\n")
			if f.AdvertiseSTARTTLS && !isTLS {
				_, _ = fmt.Fprintf(c, "250-STARTTLS\r\n")
			}
			if f.AdvertiseAuth {
				_, _ = fmt.Fprintf(c, "250-AUTH PLAIN\r\n")
			}
			_, _ = fmt.Fprintf(c, "250 8BITMIME\r\n")
		case verb == "STARTTLS":
			say("220 go ahead")
			tc := tls.Server(c, f.tlsConf)
			if err := tc.Handshake(); err != nil {
				return
			}
			c, isTLS = tc, true
			r = bufio.NewReader(tc)
		case strings.HasPrefix(verb, "AUTH PLAIN"):
			raw, _ := base64.StdEncoding.DecodeString(strings.TrimSpace(line[len("AUTH PLAIN"):]))
			f.mu.Lock()
			f.auths = append(f.auths, string(raw))
			f.mu.Unlock()
			if f.FailAuth != "" {
				say(f.FailAuth)
				continue
			}
			say("235 ok")
		case strings.HasPrefix(verb, "MAIL FROM:"):
			if f.RequireTLSForMail && !isTLS {
				say("530 must issue STARTTLS first")
				continue
			}
			if f.FailMail != "" {
				say(f.FailMail)
				continue
			}
			cur = Message{From: angle(line[len("MAIL FROM:"):]), TLS: isTLS}
			say("250 ok")
		case strings.HasPrefix(verb, "RCPT TO:"):
			if f.FailRcpt != "" {
				say(f.FailRcpt)
				continue
			}
			cur.To = append(cur.To, angle(line[len("RCPT TO:"):]))
			say("250 ok")
		case verb == "DATA":
			say("354 end with .")
			var b strings.Builder
			for {
				l, err := r.ReadString('\n')
				if err != nil {
					return
				}
				if l == ".\r\n" {
					break
				}
				b.WriteString(strings.TrimPrefix(l, ".")) // undo dot-stuffing
			}
			if f.DropAfterData {
				return
			}
			if f.FailData != "" {
				say(f.FailData)
				continue
			}
			cur.Data = b.String()
			f.mu.Lock()
			f.messages = append(f.messages, cur)
			f.mu.Unlock()
			say("250 queued")
			if f.DropAfterMessage {
				return
			}
		case verb == "RSET":
			cur = Message{}
			say("250 ok")
		case verb == "QUIT":
			say("221 bye")
			return
		default:
			say("502 not implemented")
		}
	}
}

// selfSignedTLS returns a server config for 127.0.0.1 and a pool trusting it.
func selfSignedTLS(t *testing.T) (*tls.Config, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fake-smtp"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}, pool
}

// angle extracts the address from "<addr> PARAMS".
func angle(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '>'); i >= 0 {
		s = s[:i]
	}
	return strings.TrimPrefix(s, "<")
}

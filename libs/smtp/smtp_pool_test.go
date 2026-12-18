package smtp

import (
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp/smtptest"

	"context"
	"crypto/tls"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func countCmd(f *smtptest.Server, verb string) int {
	n := 0
	for _, c := range f.Commands() {
		if strings.EqualFold(c, verb) {
			n++
		}
	}
	return n
}

// One authenticated STARTTLS session carries every message, RSET between them.
func TestPool_ReusesHandshakenConnection(t *testing.T) {
	f := smtptest.NewServer(t)
	f.AdvertiseSTARTTLS, f.AdvertiseAuth, f.RequireTLSForMail = true, true, true
	cfg := smtpCfg(f)
	cfg.StartTLS, cfg.Username, cfg.Password = true, "svc", "s3cret"
	p := mustProvider(t, cfg, WithTLSConfig(&tls.Config{RootCAs: f.CAPool}))
	t.Cleanup(func() { _ = p.Close() })
	for range 3 {
		if err := p.Send(context.Background(), baseMsg()); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	msgs := f.Messages()
	if len(msgs) != 3 {
		t.Fatalf("want 3 messages, got %d", len(msgs))
	}
	for _, m := range msgs {
		if !m.TLS {
			t.Fatal("a reused connection lost TLS")
		}
	}
	if c := f.Conns(); c != 1 {
		t.Fatalf("want 1 connection, got %d", c)
	}
	if a := len(f.Auths()); a != 1 {
		t.Fatalf("want 1 AUTH, got %d", a)
	}
	if r := countCmd(f, "RSET"); r != 2 {
		t.Fatalf("want RSET before each reuse (2), got %d", r)
	}
}

func TestPool_IdleConnectionExpires(t *testing.T) {
	f := smtptest.NewServer(t)
	cfg := smtpCfg(f)
	cfg.PoolIdleTimeout = 50 * time.Millisecond
	p := mustProvider(t, cfg)
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Send(context.Background(), baseMsg()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(120 * time.Millisecond)
	if err := p.Send(context.Background(), baseMsg()); err != nil {
		t.Fatal(err)
	}
	if c := f.Conns(); c != 2 {
		t.Fatalf("an expired idle connection was reused: %d connections", c)
	}
}

// The server dropped the idle connection: RSET fails, a fresh dial carries
// the message, and nothing is sent twice.
func TestPool_StaleConnectionIsRedialled(t *testing.T) {
	f := smtptest.NewServer(t)
	f.DropAfterMessage = true
	p := mustProvider(t, smtpCfg(f))
	t.Cleanup(func() { _ = p.Close() })
	for range 2 {
		if err := p.Send(context.Background(), baseMsg()); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	if n := len(f.Messages()); n != 2 {
		t.Fatalf("want 2 messages, got %d", n)
	}
	if c := f.Conns(); c != 2 {
		t.Fatalf("want a redial (2 connections), got %d", c)
	}
}

func TestPool_ConnectionIsDiscardedAfterError(t *testing.T) {
	f := smtptest.NewServer(t)
	f.FailRcpt = "550 no such user"
	p := mustProvider(t, smtpCfg(f))
	t.Cleanup(func() { _ = p.Close() })
	for range 2 {
		if err := p.Send(context.Background(), baseMsg()); !errors.Is(err, ErrPermanent) {
			t.Fatalf("want ErrPermanent, got %v", err)
		}
	}
	if c := f.Conns(); c != 2 {
		t.Fatalf("a connection that saw an error was reused: %d connections", c)
	}
}

func TestPool_BoundsOpenConnections(t *testing.T) {
	f := smtptest.NewServer(t)
	cfg := smtpCfg(f)
	cfg.PoolSize = 2
	p := mustProvider(t, cfg)
	t.Cleanup(func() { _ = p.Close() })
	var wg sync.WaitGroup
	errs := make(chan error, 12)
	for range 12 {
		wg.Go(func() { errs <- p.Send(context.Background(), baseMsg()) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	if n := len(f.Messages()); n != 12 {
		t.Fatalf("want 12 messages, got %d", n)
	}
	if c := f.Conns(); c > 2 {
		t.Fatalf("pool of 2 opened %d connections", c)
	}
}

func TestPool_WaitForSlotHonoursContext(t *testing.T) {
	f := smtptest.NewServer(t)
	f.Hang = true
	cfg := smtpCfg(f)
	cfg.PoolSize = 1
	p := mustProvider(t, cfg)
	t.Cleanup(func() { _ = p.Close() })
	go func() { _ = p.Send(context.Background(), baseMsg()) }() // holds the only slot
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := p.Send(ctx, baseMsg())
	if err == nil || errors.Is(err, ErrPermanent) || !strings.Contains(err.Error(), "waiting for a pooled connection") {
		t.Fatalf("want a retryable wait timeout, got %v", err)
	}
}

func TestPool_CloseQuitsIdleAndRefusesSends(t *testing.T) {
	f := smtptest.NewServer(t)
	p := mustProvider(t, smtpCfg(f))
	if err := p.Send(context.Background(), baseMsg()); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if q := countCmd(f, "QUIT"); q != 1 {
		t.Fatalf("want QUIT on close, got %d", q)
	}
	if err := p.Send(context.Background(), baseMsg()); !errors.Is(err, ErrClosed) {
		t.Fatalf("want ErrClosed, got %v", err)
	}
}

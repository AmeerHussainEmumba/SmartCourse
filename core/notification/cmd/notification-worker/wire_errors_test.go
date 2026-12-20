package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	deliverysvc "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

// What this file checks: the worker's build steps refuse a configuration that
// cannot work instead of starting half wired (a pool of zero workers, a job
// without a body, a delivery task registered twice); an SMTP configuration
// that is set but invalid leaves deliveries pending with an error logged
// rather than crashing; and the SMTP readiness probe follows the server.

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestBuildAsynq_RefusesAnEmptyPool(t *testing.T) {
	cfg := &config.Config{Asynq: config.AsynqConfig{CriticalConcurrency: 0, DefaultConcurrency: 1, LowConcurrency: 1, ShutdownTimeout: time.Second}}
	if _, _, err := buildAsynq(cfg, discard(), nil, nil); err == nil || !strings.Contains(err.Error(), "build asynq servers") {
		t.Fatalf("buildAsynq with a zero pool = %v", err)
	}
}

func TestBuildAsynq_RefusesAJobWithoutABody(t *testing.T) {
	cfg := &config.Config{Asynq: config.AsynqConfig{CriticalConcurrency: 1, DefaultConcurrency: 1, LowConcurrency: 1, ShutdownTimeout: time.Second}}
	_, _, err := buildAsynq(cfg, discard(), []jobs.Job{{Name: "notification:nothing", Spec: "@every 1h"}}, nil)
	if err == nil || !strings.Contains(err.Error(), "has no Run") {
		t.Fatalf("buildAsynq with a job without Run = %v", err)
	}
}

func TestRegisterDelivery_TwiceIsAnError(t *testing.T) {
	servers := testServers(t)
	svc := deliverysvc.NewService(nil, nil)
	if _, err := registerDelivery(discard(), servers, svc, true); err != nil {
		t.Fatal(err)
	}
	ok, err := registerDelivery(discard(), servers, svc, true)
	if ok || err == nil || !strings.Contains(err.Error(), "register notification delivery task") {
		t.Fatalf("second registerDelivery = %v, %v", ok, err)
	}
}

func TestNewProvider_AnInvalidSMTPConfigIsLoggedNotFatal(t *testing.T) {
	var buf bytes.Buffer
	p := newProvider(slog.New(slog.NewTextHandler(&buf, nil)), &config.Config{SMTP: config.SMTPConfig{Host: "mail.example.com", Port: 70000, From: "noreply@example.com"}})
	if p != nil {
		t.Fatalf("a provider was built from an invalid config: %v", p)
	}
	if !strings.Contains(buf.String(), "smtp provider not built") || !strings.Contains(buf.String(), "port out of range") {
		t.Fatalf("the reason is not logged: %q", buf.String())
	}
	if p := newProvider(discard(), &config.Config{SMTP: config.SMTPConfig{Host: "127.0.0.1", Port: 1025, From: "noreply@example.com"}}); p == nil {
		t.Fatal("a valid config built no provider")
	}
}

func TestSMTPCheck_FollowsTheServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	check := smtpCheck(config.SMTPConfig{Host: "127.0.0.1", Port: port})
	if err := check(context.Background()); err != nil {
		t.Fatalf("check with the server up = %v", err)
	}
	_ = ln.Close()
	if err := check(context.Background()); err == nil {
		t.Fatal("check with the server down succeeded")
	}
}

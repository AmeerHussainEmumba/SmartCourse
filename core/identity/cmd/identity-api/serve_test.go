package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// A listener that cannot bind is returned as the component's error (the
// runtime then stops the process), not swallowed.
func TestServe_ABindFailureIsReturned(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	err = serve(context.Background(), quiet(), &http.Server{Addr: l.Addr().String()})
	if err == nil {
		t.Fatal("serve on a taken address returned nil")
	}
}

// Stopping the process drains the server and returns nil.
func TestServe_ReturnsNilOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, quiet(), &http.Server{Addr: "127.0.0.1:0", Handler: http.NotFoundHandler()})
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve after cancel = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return")
	}
}

// A trusted-proxy list that does not parse is a configuration error at boot.
func TestNewRouter_InvalidConfigurationIsAnError(t *testing.T) {
	cfg := &config.Config{TrustedProxies: []string{"not-an-address"}}
	if _, err := newRouter(cfg, nil, nil, nil, nil); err == nil {
		t.Fatal("newRouter accepted invalid trusted proxies")
	}
}

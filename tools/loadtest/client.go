package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"
)

// apiError is a non-2xx answer.
type apiError struct {
	Method, Path string
	Status       int
	Code         string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("%s %s: HTTP %d %s", e.Method, e.Path, e.Status, e.Code)
}

func statusOf(err error) int {
	var ae *apiError
	if errors.As(err, &ae) {
		return ae.Status
	}
	return 0
}

func codeOf(err error) string {
	var ae *apiError
	if errors.As(err, &ae) {
		return ae.Code
	}
	return ""
}

// errClass is a short label for an error, used in the per-stage error breakdown.
func errClass(err error) string {
	if err == nil {
		return ""
	}
	if s := statusOf(err); s != 0 {
		if c := codeOf(err); c != "" {
			return strconv.Itoa(s) + ":" + c
		}
		return strconv.Itoa(s)
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "timeout"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var le *loadError
	if errors.As(err, &le) {
		return le.class
	}
	return "transport"
}

// loadError is a harness-level failure (an async flow that never finished,
// an unexpected body) with a short class for the report.
type loadError struct {
	class, msg string
}

func (e *loadError) Error() string { return e.class + ": " + e.msg }

func fail(class, format string, a ...any) error {
	return &loadError{class: class, msg: fmt.Sprintf(format, a...)}
}

// ipSeq numbers the client addresses sent as X-Forwarded-For. identity-api
// rate-limits register and login per client IP (DR-022); with TRUSTED_PROXIES
// covering the peer (compose.perf.yml), every request claims its own address so
// the limits do not cap the measured throughput. Without it the header is
// ignored and the per-IP limits apply (the run then shows 429s).
var ipSeq atomic.Uint32

func nextIP() string {
	n := ipSeq.Add(1)
	return fmt.Sprintf("10.%d.%d.%d", (n>>16)&255, (n>>8)&255, n&255)
}

// client is a JSON-over-HTTP client for one service. It never retries: the
// scenarios decide what a retry is, so every call is one measured request.
type client struct {
	base string
	http *http.Client
}

// sharedTransport keeps many idle connections per host: an open-loop load test
// at a few hundred requests a second would otherwise churn through ephemeral
// ports and measure TCP setup instead of the service.
var sharedTransport = &http.Transport{
	Proxy:               nil,
	DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	MaxIdleConns:        2048,
	MaxIdleConnsPerHost: 1024,
	IdleConnTimeout:     90 * time.Second,
}

func newClient(base string, timeout time.Duration) *client {
	return &client{base: base, http: &http.Client{Timeout: timeout, Transport: sharedTransport}}
}

type req struct {
	method, path, token, key string
	body                     any
	out                      any
	loc                      *string // when set, receives the Location header of a 2xx answer
}

// do sends one request and returns its wall time (request start to body read).
func (c *client) do(ctx context.Context, r req) (time.Duration, int, error) {
	var payload io.Reader
	if r.body != nil {
		b, err := json.Marshal(r.body)
		if err != nil {
			return 0, 0, err
		}
		payload = bytes.NewReader(b)
	}
	hr, err := http.NewRequestWithContext(ctx, r.method, c.base+r.path, payload)
	if err != nil {
		return 0, 0, err
	}
	hr.Header.Set("Accept", "application/json")
	hr.Header.Set("X-Forwarded-For", nextIP())
	if r.body != nil {
		hr.Header.Set("Content-Type", "application/json")
	}
	if r.token != "" {
		hr.Header.Set("Authorization", "Bearer "+r.token)
	}
	if r.key != "" {
		hr.Header.Set("Idempotency-Key", r.key)
	}
	start := time.Now()
	resp, err := c.http.Do(hr)
	if err != nil {
		return time.Since(start), 0, err
	}
	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	_ = resp.Body.Close()
	took := time.Since(start)
	if rerr != nil {
		return took, resp.StatusCode, rerr
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		ae := &apiError{Method: r.method, Path: r.path, Status: resp.StatusCode}
		var eb struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(raw, &eb) == nil {
			ae.Code = eb.Code
		}
		return took, resp.StatusCode, ae
	}
	if r.loc != nil {
		*r.loc = resp.Header.Get("Location")
	}
	if r.out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, r.out); err != nil {
			return took, resp.StatusCode, fmt.Errorf("%s %s: decode: %w", r.method, r.path, err)
		}
	}
	return took, resp.StatusCode, nil
}

// sleepCtx waits d or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

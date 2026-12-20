package internalapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/actor"
)

const (
	// DefaultTimeout bounds one call. It is below the 30 s StartToClose of the
	// activities, so a hung service is a retryable timeout of the call, not of the
	// activity.
	DefaultTimeout = 20 * time.Second
	// DefaultMaxResponse caps how much of an answer the client reads.
	DefaultMaxResponse = 4 << 20
)

// ClientConfig configures a Client.
type ClientConfig struct {
	// BaseURL is the service's internal listener, e.g. http://course-api:8191.
	BaseURL string
	// Audience is the service name the tokens are made for ("course").
	Audience string
	Signer   *Signer
	// Timeout bounds one call (zero: DefaultTimeout).
	Timeout time.Duration
	// MaxResponseBytes caps the answer read (zero: DefaultMaxResponse).
	MaxResponseBytes int64
	// Transport (optional) replaces the pooled default, for tests.
	Transport http.RoundTripper
}

// Client calls the steps one service owns. It is safe for concurrent use and
// reuses its connections.
type Client struct {
	base     string
	audience string
	signer   *Signer
	hc       *http.Client
	maxResp  int64
}

// NewClient returns a Client.
func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.BaseURL == "" || cfg.Audience == "" || cfg.Signer == nil {
		return nil, errors.New("internalapi: the client needs a base URL, an audience and a signer")
	}
	if u, err := url.Parse(cfg.BaseURL); err != nil || u.Host == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		// The token binds the path Call is given; a path prefix in the base URL
		// would be sent but not signed, and every call refused.
		return nil, errors.New("internalapi: the base URL must be scheme://host:port with no path or query")
	}
	if !cfg.Signer.Signs(cfg.Audience) {
		return nil, fmt.Errorf("internalapi: the signer has no key for %s", cfg.Audience)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = DefaultMaxResponse
	}
	tr := cfg.Transport
	if tr == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.MaxIdleConns = 64
		t.MaxIdleConnsPerHost = 32
		t.IdleConnTimeout = 90 * time.Second
		tr = t
	}
	return &Client{
		base: strings.TrimRight(cfg.BaseURL, "/"), audience: cfg.Audience, signer: cfg.Signer,
		hc: &http.Client{Transport: tr, Timeout: cfg.Timeout}, maxResp: cfg.MaxResponseBytes,
	}, nil
}

// ActivityIdentity is the Identity of the Temporal activity running in ctx.
func ActivityIdentity(ctx context.Context) Identity {
	i := activity.GetInfo(ctx)
	return Identity{WorkflowID: i.WorkflowExecution.ID, RunID: i.WorkflowExecution.RunID, ActivityID: i.ActivityID, Step: i.ActivityType.Name}
}

// Call POSTs in (JSON) to path and decodes the answer into out (nil to ignore
// it). The identity comes from WithIdentity or, inside an activity, from the
// activity itself. The returned error is what the activity returns:
//   - a 2xx answer is nil;
//   - 408, 423, 425 and 429 are retryable: the service is busy or a row is
//     briefly locked, and the same call succeeds later;
//   - 422 step_failed is a retryable ApplicationError carrying the reason;
//   - 401 and 403 are a configuration error (a wrong or rotated key): they raise
//     an alert (an ERROR log with alert=true) and stay retryable, so a half-done
//     archive or delete finishes once an operator fixes the key instead of
//     failing for good;
//   - any other 4xx, 409 included, is a final, non-retryable refusal with the
//     answer's status and code (eventflow.Fail), such as "course full";
//   - a 5xx, a timeout or a network error is a plain, retryable error.
func (c *Client) Call(ctx context.Context, path string, in, out any) error {
	id, ok := IdentityFrom(ctx)
	if !ok && activity.IsActivity(ctx) {
		id, ok = ActivityIdentity(ctx), true
	}
	if !ok || !id.Valid() {
		return errors.New("internalapi: a call needs a flow identity (workflow, run and activity id, and step)")
	}
	body, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("internalapi: encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("internalapi: build request: %w", err)
	}
	bind := Binding{Method: http.MethodPost, Path: path, Body: body, Flow: id}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderWorkflowID, id.WorkflowID)
	req.Header.Set(HeaderRunID, id.RunID)
	req.Header.Set(HeaderActivityID, id.ActivityID)
	req.Header.Set(HeaderStep, id.Step)
	if actor, ok := actor.From(ctx); ok {
		bind.Actor = actor.String()
		req.Header.Set(HeaderActor, bind.Actor)
	}
	req.Header.Set("Authorization", "Bearer "+c.signer.Token(c.audience, bind))
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))

	resp, err := c.hc.Do(req)
	if err != nil {
		return fmt.Errorf("internalapi: call %s: %w", path, err) // network, timeout: retryable
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, c.maxResp))
	if err != nil {
		return fmt.Errorf("internalapi: read answer of %s: %w", path, err)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if out == nil || len(bytes.TrimSpace(raw)) == 0 {
			return nil
		}
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("internalapi: decode answer of %s: %w", path, err)
		}
		return nil
	}
	err = ErrorFromAnswer(resp.StatusCode, raw)
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		slog.ErrorContext(ctx, "internal API refused the service token",
			slog.Bool("alert", true), slog.String("audience", c.audience),
			slog.String("path", path), slog.Int("status", resp.StatusCode))
	}
	return err
}

// retryable4xx reports the client errors that mean "not now" rather than "no".
func retryable4xx(status int) bool {
	switch status {
	case http.StatusRequestTimeout, http.StatusLocked, http.StatusTooEarly, http.StatusTooManyRequests:
		return true
	}
	return false
}

// answer is the error body every internal endpoint writes (the public error
// shape of libs/httpx).
type answer struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details"`
	// OriginalStatus is set on a 409 that stands in for a step's refusal with a
	// reserved status (401, 403, 408, 423, 425, 429): see server.Handle.
	OriginalStatus int `json:"original_status"`
}

// FieldOriginalStatus is the answer field carrying the status a step refused
// with when the server had to answer 409 instead (a reserved status).
const FieldOriginalStatus = "original_status"

// ErrorFromAnswer is the mapping Call applies to a non-2xx answer; exported so
// the rule is testable on its own.
func ErrorFromAnswer(status int, body []byte) error {
	var a answer
	_ = json.Unmarshal(body, &a)
	switch {
	case status == http.StatusUnprocessableEntity && a.Code == CodeStepFailed:
		typ, _ := a.Details["failure_type"].(string)
		return temporal.NewApplicationError(a.Message, typ)
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return fmt.Errorf("internalapi: the service refused the call (HTTP %d): check the signing keys", status)
	case retryable4xx(status):
		return fmt.Errorf("internalapi: the service answered HTTP %d, try again later", status)
	case status >= 400 && status < 500:
		if a.Code == "" {
			a.Code = "rejected"
		}
		if status == http.StatusConflict && a.OriginalStatus >= 400 && a.OriginalStatus < 500 {
			status = a.OriginalStatus // still final: the answer was a 409
		}
		if a.Message == "" {
			a.Message = http.StatusText(status)
		}
		return eventflow.Fail(apperrors.New(status, a.Code, a.Message))
	}
	return fmt.Errorf("internalapi: the service answered HTTP %d", status)
}

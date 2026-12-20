// Package admin is audit-api's HTTP surface (ADR-0031, RFC §6.9, §15.8):
// health probes and the admin-only failed-events routes (list, inspect,
// replay).
//
// It is built like the other services' HTTP layer: libs/router's hardened
// engine (body cap, security headers, request id, recovery), libs/auth for the
// token (verified with JWT_PUBLIC_KEYS, like every API), errors as
// {code, message, details}. The failed-events routes demand an admin role,
// read on every request from the auth Redis entries (auth.Authenticator.Require:
// this service cannot read identity's tables, so a missing entry is 401
// auth_entry_missing and Redis unreachable is 503). A replay is a republish to the consumer's retry topic (package
// replay) and is written to the audit_log (who, which event, which consumer,
// the outcome). MongoDB being unreachable answers 503 on those routes and shows
// as degraded, not failed, on /health/ready. /metrics is never served here: it
// is on the internal listener (libs/runtime).
package admin

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/replay"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
)

// ErrNotConfigured is what a Checker returns for a dependency that is not
// configured at all; /health/ready reports it as "not_configured".
var ErrNotConfigured = errors.New("admin: dependency not configured")

// FailedStore is the read side of failed_events.
type FailedStore interface {
	ListFailedEvents(ctx context.Context, f mongostore.FailedFilter, cursor string, limit int) (*mongostore.FailedPage, error)
	GetFailedEvent(ctx context.Context, eventID, consumer string) (*mongostore.FailedEvent, error)
}

// Replayer replays failed events by republishing them (replay.Replayer).
type Replayer interface {
	Replay(ctx context.Context, eventID string) (*replay.Result, error)
}

// Auditor appends audit_log records (*mongostore.Store; this service's MongoDB
// wiring). AppendAudit, not AppendAuditOnce: a replay has no domain event id,
// and every attempt is its own record.
type Auditor interface {
	AppendAudit(ctx context.Context, a mongostore.AuditEntry) (string, error)
}

// AuditLog reads audit_log (*mongostore.Store).
type AuditLog interface {
	ListAudit(ctx context.Context, f mongostore.AuditFilter, cursor string, limit int) (*mongostore.AuditPage, error)
}

// ActionReplayed is the audit_log action of an admin replay of a failed event.
const ActionReplayed = "failed_event_replayed"

// ResourceFailedEvent is the audit_log resource type of the replayed event.
const ResourceFailedEvent = "failed_event"

// Deps is what the admin surface needs.
type Deps struct {
	Config *config.Config
	// RDB is the auth Redis: the admin routes read the caller's authorization
	// entries there (libs/auth); a missing entry is 401, Redis down is 503.
	RDB *redis.Client
	// Failed and Replayer may be nil when MongoDB is not configured: the
	// failed-events routes then answer 503.
	Failed   FailedStore
	Replayer Replayer
	// Auditor records each replay in audit_log. Nil means replays are not
	// audited (logged and counted as audit failures), never that they fail.
	Auditor Auditor
	// AuditLog backs GET /admin/audit-log; nil answers 503.
	AuditLog AuditLog
	// Required are the dependencies whose failure makes /health/ready 503
	// (Redis: without it no admin token can be checked); Optional ones only
	// mark it degraded (MongoDB, Kafka).
	Required map[string]router.Checker
	Optional map[string]router.Checker
	// Observe is the telemetry middleware (infra.Observability.Middleware).
	Observe []gin.HandlerFunc
}

// Handler builds the admin engine.
func Handler(d Deps) (*gin.Engine, error) {
	cfg := d.Config
	r, err := router.NewWithOptions(router.Options{
		Env:            cfg.Env,
		TrustedProxies: cfg.TrustedProxies,
		MaxBodyBytes:   cfg.MaxBodyBytes,
		HSTS:           cfg.EnableHSTS,
		Observe:        d.Observe,
		// No AllowedOrigins: an operator tool is never called cross-origin from a browser.
	})
	if err != nil {
		return nil, err
	}
	h := &handler{failed: d.Failed, replayer: d.Replayer, auditor: d.Auditor, log: d.AuditLog}
	registerHealth(r, d.Required, d.Optional)

	g := r.Group("/api/v1/admin/failed-events")
	authn := auth.NewAuthenticator(cfg.JWT, auth.NewEntries(d.RDB, cfg.AuthRedis))
	g.Use(authn.Require(), auth.RequireRole("admin"))
	g.GET("", h.list)
	g.GET("/:event_id", h.get)
	g.POST("/:event_id/replay", h.replay)
	r.GET("/api/v1/admin/audit-log", authn.Require(), auth.RequireRole("admin"), h.auditLog)
	return r, nil
}

// NewServer wraps the engine in an http.Server with every timeout set,
// listening on the API port (HTTP_PORT, 8080 in the container).
func NewServer(cfg *config.Config, h http.Handler) *http.Server {
	return router.NewServer(fmt.Sprintf(":%d", cfg.HTTPPort), h, router.ServerOptions{
		ReadTimeout:  cfg.HTTPReadTimeout,
		WriteTimeout: cfg.HTTPWriteTimeout,
		IdleTimeout:  cfg.HTTPIdleTimeout,
	})
}

// registerHealth wires /health/live (never checks dependencies) and
// /health/ready: 503 when a required dependency fails, 200 with status
// "degraded" when only an optional one does. Per-dependency results are bare
// words: driver errors carry hosts and users and the route is unauthenticated.
func registerHealth(r *gin.Engine, required, optional map[string]router.Checker) {
	r.GET("/health/live", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "live"})
	})
	r.GET("/health/ready", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		checks := map[string]string{}
		fatal, degraded := false, false
		for name, check := range required {
			if err := check(ctx); err != nil {
				fatal, checks[name] = true, "failed"
				slog.Error("readiness check failed", slog.String("dependency", name), slog.Any("error", err))
				continue
			}
			checks[name] = "ok"
		}
		for name, check := range optional {
			err := check(ctx)
			switch {
			case err == nil:
				checks[name] = "ok"
			case errors.Is(err, ErrNotConfigured):
				checks[name] = "not_configured"
			default:
				degraded, checks[name] = true, "failed"
				slog.Warn("optional dependency unavailable", slog.String("dependency", name), slog.Any("error", err))
			}
		}
		switch {
		case fatal:
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready", "checks": checks})
		case degraded:
			c.JSON(http.StatusOK, gin.H{"status": "degraded", "checks": checks})
		default:
			c.JSON(http.StatusOK, gin.H{"status": "ready", "checks": checks})
		}
	})
}

type handler struct {
	log      AuditLog
	failed   FailedStore
	replayer Replayer
	auditor  Auditor
}

// auditFailures counts replay audit entries that could not be written. There
// is no Prometheus series for it (libs/telemetry has no such counter yet); the
// worker logs every one at error level and AuditFailures exposes the count.
var auditFailures atomic.Int64

// AuditFailures is the number of replay audit entries that could not be
// written since the process started.
func AuditFailures() int64 { return auditFailures.Load() }

// auditTimeout bounds one audit write; it runs detached from the request so a
// client that hangs up after a replay does not lose the record.
const auditTimeout = 5 * time.Second

// auditReplay appends one audit_log record per record outcome of a replay
// attempt: the admin from the verified token, the event id, the consumer and
// the outcome (replayed, already_replayed, refused, produce_failed or
// produced_not_marked). Entries are per attempt, not per event: a second replay
// of the same event is recorded again. A write failure never changes the
// replay's response (the replay already happened); it is logged loudly and
// counted.
func (h *handler) auditReplay(c *gin.Context, res *replay.Result) {
	id, ok := auth.FromContext(c.Request.Context())
	if !ok { // Require ran, so this cannot happen; do not guess an actor
		h.auditFailed(res.EventID, "", errors.New("no verified identity on the request"))
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.Request.Context()), auditTimeout)
	defer cancel()
	at := time.Now().UTC()
	for _, o := range res.Outcomes {
		after := map[string]any{"consumer": o.Consumer, "outcome": o.Status}
		if o.Topic != "" {
			after["retry_topic"] = o.Topic
		}
		if o.WorkflowID != "" {
			after["workflow_id"] = o.WorkflowID
		}
		if o.Error != "" {
			after["error"] = o.Error
		}
		entry := mongostore.AuditEntry{
			ActorID: id.UserID.String(), ActorRole: id.Role, Action: ActionReplayed,
			ResourceType: ResourceFailedEvent, ResourceID: res.EventID, After: after,
			IP: c.ClientIP(), UserAgent: c.Request.UserAgent(), At: at,
		}
		if h.auditor == nil {
			h.auditFailed(res.EventID, o.Consumer, errors.New("no audit store configured"))
			continue
		}
		if _, err := h.auditor.AppendAudit(ctx, entry); err != nil {
			h.auditFailed(res.EventID, o.Consumer, err)
		}
	}
}

func (h *handler) auditFailed(eventID, consumer string, err error) {
	auditFailures.Add(1)
	slog.Error("admin: replay happened but its audit_log entry could not be written",
		slog.String("event_id", eventID), slog.String("consumer", consumer), slog.Any("error", err))
}

const maxConsumerLen = 128

// failedItem is the list/detail shape of one failed event. Payload is only on
// the detail view.
type failedItem struct {
	ID            string       `json:"id"`
	EventID       string       `json:"event_id"`
	Consumer      string       `json:"consumer"`
	EventType     string       `json:"event_type"`
	Topic         string       `json:"topic,omitempty"`
	AggregateType string       `json:"aggregate_type,omitempty"`
	AggregateID   string       `json:"aggregate_id,omitempty"`
	Status        string       `json:"status"`
	Attempts      int          `json:"attempts"`
	SchemaID      int32        `json:"schema_id,omitempty"`
	SchemaVersion int32        `json:"schema_version,omitempty"`
	OccurredAt    *time.Time   `json:"occurred_at,omitempty"`
	FirstFailedAt time.Time    `json:"first_failed_at"`
	LastFailedAt  time.Time    `json:"last_failed_at"`
	ReplayedAt    *time.Time   `json:"replayed_at,omitempty"`
	LastError     string       `json:"last_error,omitempty"`
	Errors        []errorEntry `json:"errors,omitempty"`
	Payload       any          `json:"payload,omitempty"`
	PayloadBase64 string       `json:"payload_base64,omitempty"`
}

type errorEntry struct {
	At      time.Time `json:"at"`
	Attempt int       `json:"attempt"`
	Message string    `json:"message"`
}

func toItem(f mongostore.FailedEvent, detail bool) failedItem {
	it := failedItem{
		ID: f.ID, EventID: f.EventID, Consumer: f.Consumer, EventType: f.EventType, Topic: f.Topic,
		AggregateType: f.AggregateType, AggregateID: f.AggregateID, Status: string(f.Status), Attempts: f.Attempts,
		SchemaID: f.SchemaID, SchemaVersion: f.SchemaVersion,
		FirstFailedAt: f.FirstFailedAt, LastFailedAt: f.LastFailedAt, ReplayedAt: f.ReplayedAt,
	}
	if !f.OccurredAt.IsZero() {
		t := f.OccurredAt
		it.OccurredAt = &t
	}
	if n := len(f.Errors); n > 0 {
		it.LastError = f.Errors[n-1].Message
	}
	if detail {
		for _, e := range f.Errors {
			it.Errors = append(it.Errors, errorEntry{At: e.At, Attempt: e.Attempt, Message: e.Message})
		}
		switch {
		case len(f.Payload) == 0:
		case json.Valid(f.Payload):
			it.Payload = json.RawMessage(f.Payload)
		default:
			it.PayloadBase64 = base64.StdEncoding.EncodeToString(f.Payload)
		}
	}
	return it
}

// list backs GET /api/v1/admin/failed-events: newest first, keyset-paginated.
func (h *handler) list(c *gin.Context) {
	if h.failed == nil {
		unavailable(c, errNoStore)
		return
	}
	var filter mongostore.FailedFilter
	switch s := c.Query("status"); s {
	case "":
	case string(mongostore.StatusParked), string(mongostore.StatusReplayed):
		filter.Status = mongostore.Status(s)
	default:
		invalid(c, "status must be parked or replayed")
		return
	}
	if v := c.Query("consumer"); v != "" {
		if len(v) > maxConsumerLen || !utf8.ValidString(v) {
			invalid(c, "consumer is too long or not valid text")
			return
		}
		filter.Consumer = v
	}
	limit := 0 // httpx.ClampLimit turns "not given" into the default
	if raw := c.Query("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			invalid(c, "limit must be a positive integer")
			return
		}
		limit = n
	}
	cursor, ok := decodeCursor(c.Query("cursor"))
	if !ok {
		invalid(c, "cursor is not valid")
		return
	}
	page, err := h.failed.ListFailedEvents(c.Request.Context(), filter, cursor, httpx.ClampLimit(limit))
	if errors.Is(err, mongostore.ErrInvalid) {
		invalid(c, "cursor is not valid")
		return
	}
	if err != nil {
		unavailable(c, err)
		return
	}
	items := make([]failedItem, 0, len(page.Items))
	for _, f := range page.Items {
		items = append(items, toItem(f, false))
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "next_cursor": encodeCursor(page.NextCursor)})
}

// get backs GET /api/v1/admin/failed-events/{event_id}: every record parked
// for the event (one per consumer), with payload and error history.
func (h *handler) get(c *gin.Context) {
	eventID, ok := eventIDParam(c)
	if !ok {
		return
	}
	if h.failed == nil {
		unavailable(c, errNoStore)
		return
	}
	consumer := c.Query("consumer")
	if len(consumer) > maxConsumerLen || !utf8.ValidString(consumer) {
		invalid(c, "consumer is too long or not valid text")
		return
	}
	ctx := c.Request.Context()
	var records []failedItem
	cursor := ""
	for {
		page, err := h.failed.ListFailedEvents(ctx, mongostore.FailedFilter{EventID: eventID, Consumer: consumer}, cursor, mongostore.MaxPageSize)
		if err != nil {
			unavailable(c, err)
			return
		}
		for _, f := range page.Items {
			full, err := h.failed.GetFailedEvent(ctx, f.EventID, f.Consumer)
			if errors.Is(err, mongostore.ErrNotFound) {
				continue
			}
			if err != nil {
				unavailable(c, err)
				return
			}
			records = append(records, toItem(*full, true))
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(records) == 0 {
		httpx.Fail(c, apperrors.ErrNotFound)
		return
	}
	c.JSON(http.StatusOK, gin.H{"event_id": eventID, "records": records})
}

// replay backs POST /api/v1/admin/failed-events/{event_id}/replay. A parked
// workflow (consumer workflow:<type>) is started again instead of republished
// (its outcome carries workflow_id). Replaying
// an already replayed event is a 202 that says so (replayed=false); a record
// past its expiry (mongostore.FailedEvent.ExpiresAt: an event older than 89
// days, a workflow parked more than 89 days ago) is 409 replay_too_old and
// stays parked. A record that cannot be decoded or encoded is refused with 422
// replay_refused and stays parked; a store or broker failure is 503 with no
// detail and leaves the record parked. When the event has several records and
// this call replayed at least one, the answer is 202 with every outcome
// (replayed=true), whatever happened to the others.
func (h *handler) replay(c *gin.Context) {
	eventID, ok := eventIDParam(c)
	if !ok {
		return
	}
	if h.replayer == nil {
		unavailable(c, errNoStore)
		return
	}
	res, err := h.replayer.Replay(c.Request.Context(), eventID)
	switch {
	case errors.Is(err, replay.ErrNotFound):
		httpx.Fail(c, apperrors.ErrNotFound)
		return
	case errors.Is(err, replay.ErrInvalidID):
		invalid(c, "event_id must be a UUID")
		return
	case res == nil: // nothing was attempted
		if err == nil {
			err = errNoStore
		}
		unavailable(c, err)
		return
	}
	// The outcomes so far are audited whatever happened after them.
	h.auditReplay(c, res)
	if err != nil {
		unavailable(c, err)
		return
	}
	outcomes := make([]gin.H, 0, len(res.Outcomes))
	for _, o := range res.Outcomes {
		m := gin.H{"consumer": o.Consumer, "status": o.Status}
		if o.Topic != "" {
			m["retry_topic"] = o.Topic
		}
		if o.WorkflowID != "" {
			m["workflow_id"] = o.WorkflowID
		}
		if o.Error != "" {
			m["error"] = o.Error
		}
		outcomes = append(outcomes, m)
	}
	// One event can have several records (one per consumer that gave up on
	// it). When this call replayed any of them the answer is 202 with every
	// outcome, so the admin is not told it failed when part of it went
	// through; the error answers below are for a call that replayed nothing.
	if res.Replayed() {
		c.JSON(http.StatusAccepted, gin.H{"event_id": res.EventID, "replayed": true, "outcomes": outcomes})
		return
	}
	if res.TooOld() {
		e := *apperrors.New(http.StatusConflict, "replay_too_old",
			"The record is past its 89-day replay limit, so it is not replayed. It stays parked until it expires.")
		e.Details = gin.H{"event_id": res.EventID, "outcomes": outcomes}
		httpx.Fail(c, &e)
		return
	}
	if res.Running() {
		e := *apperrors.New(http.StatusConflict, "replay_workflow_running",
			"A run of the parked workflow is still open, so nothing was started. The record stays parked: replay it again once that run has closed.")
		e.Details = gin.H{"event_id": res.EventID, "outcomes": outcomes}
		httpx.Fail(c, &e)
		return
	}
	if res.Refused() {
		e := *apperrors.New(http.StatusUnprocessableEntity, "replay_refused",
			"The parked record cannot be decoded or encoded for a retry, so it was not replayed. It stays parked.")
		e.Details = gin.H{"event_id": res.EventID, "outcomes": outcomes}
		slog.Warn("replay refused", slog.String("event_id", res.EventID))
		httpx.Fail(c, &e)
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"event_id": res.EventID, "replayed": res.Replayed(), "outcomes": outcomes})
}

var errNoStore = errors.New("MongoDB is not available")

func eventIDParam(c *gin.Context) (string, bool) {
	id, err := uuid.Parse(c.Param("event_id"))
	if err != nil {
		invalid(c, "event_id must be a UUID")
		return "", false
	}
	return id.String(), true
}

func invalid(c *gin.Context, msg string) {
	e := *apperrors.ErrValidation
	e.Message = msg
	httpx.Fail(c, &e)
}

// unavailable answers 503 and logs the cause; the raw error (hosts, users) is
// never sent.
func unavailable(c *gin.Context, cause error) {
	slog.Error("admin: failed-events store unavailable", slog.String("path", c.FullPath()), slog.Any("error", cause))
	httpx.Fail(c, apperrors.ErrUnavailable.Wrap(fmt.Errorf("failed-events: %w", cause)))
}

// The page cursor is mongostore's keyset position (a document id), wrapped so
// the wire format stays opaque and can change.
func encodeCursor(next string) string {
	if next == "" {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(next))
}

func decodeCursor(s string) (string, bool) {
	if s == "" {
		return "", true
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) == 0 || len(b) > 64 {
		return "", false
	}
	return string(b), true
}

// auditLog backs GET /api/v1/admin/audit-log: who did what (role changes,
// publishes, archives, deletes, removals, certificates, replays), newest
// first, kept 120 days. Filters: actor (a user id or "system"), resource (an
// id), from and to (RFC 3339 times or dates; from inclusive, to exclusive),
// cursor and limit.
func (h *handler) auditLog(c *gin.Context) {
	if h.log == nil {
		unavailable(c, errNoStore)
		return
	}
	var f mongostore.AuditFilter
	if v := c.Query("actor"); v != "" {
		if _, err := uuid.Parse(v); err != nil && v != "system" {
			invalid(c, "actor must be a user id or system")
			return
		}
		f.ActorID = v
	}
	if v := c.Query("resource"); v != "" {
		id, err := uuid.Parse(v)
		if err != nil {
			invalid(c, "resource must be an id")
			return
		}
		f.ResourceID = id.String()
	}
	var ok bool
	if f.From, ok = parseWhen(c.Query("from")); !ok {
		invalid(c, "from must be an RFC 3339 time or a date")
		return
	}
	if f.To, ok = parseWhen(c.Query("to")); !ok {
		invalid(c, "to must be an RFC 3339 time or a date")
		return
	}
	if !f.From.IsZero() && !f.To.IsZero() && !f.To.After(f.From) {
		invalid(c, "to must be after from")
		return
	}
	limit := 0
	if raw := c.Query("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			invalid(c, "limit must be a positive integer")
			return
		}
		limit = n
	}
	cursor, ok := decodeCursor(c.Query("cursor"))
	if !ok {
		invalid(c, "cursor is not valid")
		return
	}
	page, err := h.log.ListAudit(c.Request.Context(), f, cursor, httpx.ClampLimit(limit))
	if errors.Is(err, mongostore.ErrInvalid) {
		invalid(c, "cursor is not valid")
		return
	}
	if err != nil {
		unavailable(c, err)
		return
	}
	items := make([]gin.H, 0, len(page.Items))
	for _, a := range page.Items {
		it := gin.H{"id": a.ID, "actor_id": a.ActorID, "action": a.Action, "resource_type": a.ResourceType,
			"resource_id": a.ResourceID, "at": a.At.UTC().Format(time.RFC3339Nano)}
		if a.After != nil {
			it["after"] = a.After
		}
		if a.EventID != "" {
			it["event_id"] = a.EventID
		}
		items = append(items, it)
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "next_cursor": encodeCursor(page.NextCursor)})
}

// parseWhen reads an RFC 3339 time or a date (midnight UTC); "" is zero.
func parseWhen(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, true
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, true
	}
	t, err := time.Parse(time.DateOnly, s)
	return t, err == nil
}

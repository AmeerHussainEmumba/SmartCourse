//go:build integration

// What this file checks: the admin routes' handling of their stores, with
// the stores replaced by fakes (Redis is real: every route reads the
// caller's authorization entries there). It covers what a real MongoDB
// cannot easily produce: a store that is not configured, a record removed
// between the list and the get, a store error in the middle of paging, a
// payload that is not JSON, a replay whose workflow is still running, a
// replay with no audit store, and the audit-log filters and store errors.
package admin_test

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/admin"
	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/replay"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// fakeFailed serves pages of records from memory.
type fakeFailed struct {
	pages   []mongostore.FailedPage // successive ListFailedEvents answers
	listErr error                   // returned once the pages run out
	full    map[string]*mongostore.FailedEvent
	getErr  map[string]error
	calls   int
	cursors []string
}

func (f *fakeFailed) ListFailedEvents(_ context.Context, _ mongostore.FailedFilter, cursor string, _ int) (*mongostore.FailedPage, error) {
	f.cursors = append(f.cursors, cursor)
	if f.calls >= len(f.pages) {
		if f.listErr != nil {
			return nil, f.listErr
		}
		return &mongostore.FailedPage{}, nil
	}
	p := f.pages[f.calls]
	f.calls++
	return &p, nil
}

func (f *fakeFailed) GetFailedEvent(_ context.Context, eventID, consumer string) (*mongostore.FailedEvent, error) {
	k := eventID + "/" + consumer
	if err := f.getErr[k]; err != nil {
		return nil, err
	}
	if r, ok := f.full[k]; ok {
		return r, nil
	}
	return nil, mongostore.ErrNotFound
}

type fakeReplayer struct {
	res *replay.Result
	err error
}

func (f fakeReplayer) Replay(context.Context, string) (*replay.Result, error) { return f.res, f.err }

type fakeLog struct {
	page *mongostore.AuditPage
	err  error
	got  mongostore.AuditFilter
}

func (f *fakeLog) ListAudit(_ context.Context, filt mongostore.AuditFilter, _ string, _ int) (*mongostore.AuditPage, error) {
	f.got = filt
	return f.page, f.err
}

type fakeEnv struct {
	t   *testing.T
	rdb *redis.Client
	r   *gin.Engine
	tok string
}

func newFakeEnv(t *testing.T, rdb *redis.Client, d admin.Deps) *fakeEnv {
	t.Helper()
	d.Config, d.RDB = testConfig(), rdb
	r, err := admin.Handler(d)
	if err != nil {
		t.Fatal(err)
	}
	return &fakeEnv{t: t, rdb: rdb, r: r, tok: authtest.Token(t, rdb, uuid.New(), "admin")}
}

func (e *fakeEnv) do(method, path string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("Authorization", "Bearer "+e.tok)
	rec := httptest.NewRecorder()
	e.r.ServeHTTP(rec, req)
	return rec
}

func TestAdminWithFakeStores(t *testing.T) {
	rdb := testenv.SetupRedis(t)
	id := uuid.NewString()

	t.Run("no store configured: every route answers 503", func(t *testing.T) {
		e := newFakeEnv(t, rdb, admin.Deps{})
		wantStatus(t, e.do("GET", base), 503, "temporarily_unavailable")
		wantStatus(t, e.do("GET", base+"/"+id), 503, "temporarily_unavailable")
		wantStatus(t, e.do("POST", base+"/"+id+"/replay"), 503, "temporarily_unavailable")
		wantStatus(t, e.do("GET", "/api/v1/admin/audit-log"), 503, "temporarily_unavailable")
	})

	t.Run("detail pages through every record, skips one removed meanwhile, shows a non-JSON payload as base64", func(t *testing.T) {
		raw := []byte{0xff, 0x00, 0x01}
		f := &fakeFailed{
			pages: []mongostore.FailedPage{
				{Items: []mongostore.FailedEvent{{EventID: id, Consumer: "a"}, {EventID: id, Consumer: "gone"}}, NextCursor: "c1"},
				{Items: []mongostore.FailedEvent{{EventID: id, Consumer: "b"}}},
			},
			full: map[string]*mongostore.FailedEvent{
				id + "/a": {EventID: id, Consumer: "a", Payload: raw, Status: mongostore.StatusParked},
				id + "/b": {EventID: id, Consumer: "b", Status: mongostore.StatusParked},
			},
		}
		e := newFakeEnv(t, rdb, admin.Deps{Failed: f})
		rec := e.do("GET", base+"/"+id)
		wantStatus(t, rec, 200, "")
		type item struct {
			Consumer      string `json:"consumer"`
			Payload       any    `json:"payload"`
			PayloadBase64 string `json:"payload_base64"`
		}
		got := decode[struct {
			Records []item `json:"records"`
		}](t, rec)
		if len(got.Records) != 2 || got.Records[0].Consumer != "a" || got.Records[1].Consumer != "b" {
			t.Fatalf("records = %+v", got.Records)
		}
		if got.Records[0].PayloadBase64 != base64.StdEncoding.EncodeToString(raw) || got.Records[0].Payload != nil {
			t.Errorf("non-JSON payload = %+v", got.Records[0])
		}
		if got.Records[1].Payload != nil || got.Records[1].PayloadBase64 != "" {
			t.Errorf("an empty payload is left out: %+v", got.Records[1])
		}
		if len(f.cursors) != 2 || f.cursors[1] != "c1" {
			t.Errorf("cursors = %v, want the second page asked with the first's cursor", f.cursors)
		}
	})

	t.Run("detail: a store error while paging or reading a record is 503", func(t *testing.T) {
		f := &fakeFailed{
			pages:   []mongostore.FailedPage{{Items: []mongostore.FailedEvent{{EventID: id, Consumer: "a"}}, NextCursor: "c1"}},
			listErr: errors.New("mongo: host=db1 user=svc"),
			full:    map[string]*mongostore.FailedEvent{id + "/a": {EventID: id, Consumer: "a"}},
		}
		rec := newFakeEnv(t, rdb, admin.Deps{Failed: f}).do("GET", base+"/"+id)
		wantStatus(t, rec, 503, "temporarily_unavailable")
		if contains(rec.Body.String(), "db1") {
			t.Error("the store error leaks into the answer")
		}

		f2 := &fakeFailed{
			pages:  []mongostore.FailedPage{{Items: []mongostore.FailedEvent{{EventID: id, Consumer: "a"}}}},
			getErr: map[string]error{id + "/a": errors.New("timeout")},
		}
		wantStatus(t, newFakeEnv(t, rdb, admin.Deps{Failed: f2}).do("GET", base+"/"+id), 503, "temporarily_unavailable")
	})

	t.Run("detail: every record removed meanwhile is 404, a bad consumer filter is 400", func(t *testing.T) {
		f := &fakeFailed{pages: []mongostore.FailedPage{{Items: []mongostore.FailedEvent{{EventID: id, Consumer: "gone"}}}}}
		e := newFakeEnv(t, rdb, admin.Deps{Failed: f})
		wantStatus(t, e.do("GET", base+"/"+id), 404, "not_found")
		wantStatus(t, e.do("GET", base+"/"+id+"?consumer="+url.QueryEscape("bad\xff")), 400, "validation_failed")
	})

	t.Run("list: an invalid consumer filter is 400", func(t *testing.T) {
		e := newFakeEnv(t, rdb, admin.Deps{Failed: &fakeFailed{}})
		wantStatus(t, e.do("GET", base+"?consumer="+url.QueryEscape("bad\xff")), 400, "validation_failed")
	})

	t.Run("replay: a still running workflow is 409 and nothing is replayed", func(t *testing.T) {
		res := &replay.Result{EventID: id, Outcomes: []replay.Outcome{{Consumer: "workflow:X", Status: replay.StatusAlreadyRunning, WorkflowID: "wf-1"}}}
		before := admin.AuditFailures()
		rec := newFakeEnv(t, rdb, admin.Deps{Replayer: fakeReplayer{res: res}}).do("POST", base+"/"+id+"/replay")
		wantStatus(t, rec, 409, "replay_workflow_running")
		if !contains(rec.Body.String(), `"workflow_id":"wf-1"`) {
			t.Errorf("body = %s, want the outcome with its workflow id", rec.Body.String())
		}
		// No Auditor: the attempt is still answered, and the missing entry counted.
		if admin.AuditFailures() != before+1 {
			t.Errorf("audit failures = %d, want %d", admin.AuditFailures(), before+1)
		}
	})

	t.Run("replay: an invalid id from the replayer is 400, nothing attempted without an error is 503", func(t *testing.T) {
		wantStatus(t, newFakeEnv(t, rdb, admin.Deps{Replayer: fakeReplayer{err: replay.ErrInvalidID}}).do("POST", base+"/"+id+"/replay"), 400, "validation_failed")
		wantStatus(t, newFakeEnv(t, rdb, admin.Deps{Replayer: fakeReplayer{}}).do("POST", base+"/"+id+"/replay"), 503, "temporarily_unavailable")
	})

	t.Run("audit log: filters, fields and store errors", func(t *testing.T) {
		at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
		lg := &fakeLog{page: &mongostore.AuditPage{Items: []mongostore.AuditRecord{
			{ID: "1", AuditEntry: mongostore.AuditEntry{ActorID: "system", Action: "course_archived", ResourceType: "course", ResourceID: id, At: at, After: map[string]any{"status": "archived"}, EventID: "ev-1"}},
		}}}
		e := newFakeEnv(t, rdb, admin.Deps{AuditLog: lg})
		rec := e.do("GET", "/api/v1/admin/audit-log?actor=system&from=2026-11-30T00:00:00Z&to=2026-12-02")
		wantStatus(t, rec, 200, "")
		if !lg.got.From.Equal(time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)) || !lg.got.To.Equal(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)) || lg.got.ActorID != "system" {
			t.Errorf("filter = %+v", lg.got)
		}
		body := rec.Body.String()
		if !contains(body, `"event_id":"ev-1"`) || !contains(body, `"after":{"status":"archived"}`) || !contains(body, `"at":"2026-12-01T10:00:00Z"`) {
			t.Errorf("body = %s", body)
		}
		wantStatus(t, e.do("GET", "/api/v1/admin/audit-log?to=yesterday"), 400, "validation_failed")

		lg.err = mongostore.ErrInvalid
		wantStatus(t, e.do("GET", "/api/v1/admin/audit-log"), 400, "validation_failed")
		lg.err = errors.New("mongo down")
		wantStatus(t, e.do("GET", "/api/v1/admin/audit-log"), 503, "temporarily_unavailable")
	})

	t.Run("readiness reports an unconfigured optional dependency as not_configured", func(t *testing.T) {
		r, err := admin.Handler(admin.Deps{
			Config:   testConfig(),
			Optional: map[string]router.Checker{"kafka": func(context.Context) error { return admin.ErrNotConfigured }},
		})
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest("GET", "/health/ready", nil))
		wantStatus(t, rec, 200, "")
		if body := rec.Body.String(); !contains(body, `"status":"ready"`) || !contains(body, `"kafka":"not_configured"`) {
			t.Errorf("ready = %s", body)
		}
	})

	t.Run("an invalid trusted proxy fails the build", func(t *testing.T) {
		cfg := testConfig()
		cfg.TrustedProxies = []string{"not-an-ip"}
		if _, err := admin.Handler(admin.Deps{Config: cfg}); err == nil {
			t.Fatal("Handler accepted an invalid trusted proxy")
		}
	})
}

func contains(s, sub string) bool { return strings.Contains(s, sub) }

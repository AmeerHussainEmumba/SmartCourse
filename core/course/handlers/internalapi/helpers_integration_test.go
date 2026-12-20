//go:build integration

package internalapi_test

import (
	"context"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	courseia "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/internalapi"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// The tests of this package drive the course service's publish steps the way the
// orchestrator does: through the real internal client, over HTTP, against the real
// middleware and handlers, with real Postgres, Redis and (where a test needs it)
// MinIO behind the service. `steps` is that client with the activities' method
// names, so a test reads like the activity it replaced.

var signingKey = []byte("0123456789abcdef0123456789abcdef")

func newRouter(t *testing.T, svc *coursesvc.Service) (*gin.Engine, *internalapi.Verifier) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	v, err := internalapi.NewVerifier("course", internalapi.KeyRing{CurrentID: "k1", Current: signingKey}, "orchestrator")
	if err != nil {
		t.Fatal(err)
	}
	r := gin.New()
	courseia.Register(r.Group("/", server.RequireToken(v)), courseia.Services{Course: svc})
	return r, v
}

type steps struct {
	c      *internalapi.Client
	wf     string // a fixed workflow id: every call is a retry of the same activity run
	nextID atomic.Int64
}

func newSteps(t *testing.T, svc *coursesvc.Service) *steps {
	t.Helper()
	r, _ := newRouter(t, svc)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	signer, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"course": {CurrentID: "k1", Current: signingKey}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	c, err := internalapi.NewClient(internalapi.ClientConfig{BaseURL: srv.URL, Audience: "course", Signer: signer})
	if err != nil {
		t.Fatal(err)
	}
	return &steps{c: c}
}

// withWorkflow makes every call carry the same identity, as Temporal's retry of one
// activity does after a lost acknowledgement.
func (s *steps) withWorkflow(id string) *steps { s.wf = id; return s }

func (s *steps) ctx(ctx context.Context) context.Context {
	if s.wf != "" {
		return internalapi.WithIdentity(ctx, internalapi.Identity{WorkflowID: s.wf, RunID: "run", ActivityID: "1", Step: "Step"})
	}
	n := s.nextID.Add(1)
	return internalapi.WithIdentity(ctx, internalapi.Identity{WorkflowID: "wf-" + uuid.NewString(), RunID: "run", ActivityID: strconv.FormatInt(n, 10), Step: "Step"})
}

func (s *steps) ValidateMetadata(ctx context.Context, versionID uuid.UUID) error {
	return s.c.Call(s.ctx(ctx), publishflow.PathValidateMetadata, publishflow.VersionRequest{VersionID: versionID}, nil)
}

func (s *steps) VerifyAssets(ctx context.Context, versionID uuid.UUID) error {
	return s.c.Call(s.ctx(ctx), publishflow.PathVerifyAssets, publishflow.VersionRequest{VersionID: versionID}, nil)
}

func (s *steps) ComputeMetadata(ctx context.Context, versionID uuid.UUID) error {
	return s.c.Call(s.ctx(ctx), publishflow.PathComputeMetadata, publishflow.VersionRequest{VersionID: versionID}, nil)
}

func (s *steps) BuildOutline(ctx context.Context, courseID, versionID uuid.UUID) (*publishflow.PublishOutline, error) {
	var out publishflow.PublishOutline
	if err := s.c.Call(s.ctx(ctx), publishflow.PathBuildOutline, publishflow.BuildOutlineRequest{CourseID: courseID, VersionID: versionID}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (s *steps) IndexSearch(ctx context.Context, o publishflow.PublishOutline) error {
	return s.c.Call(s.ctx(ctx), publishflow.PathIndexSearch, o, nil)
}

func (s *steps) WarmCache(ctx context.Context, o publishflow.PublishOutline) error {
	return s.c.Call(s.ctx(ctx), publishflow.PathWarmCache, o, nil)
}

func (s *steps) PromoteAndPublish(ctx context.Context, courseID, versionID uuid.UUID, old *uuid.UUID, title string) (*eventflow.EventInput, error) {
	var out publishflow.EventResponse
	err := s.c.Call(s.ctx(ctx), publishflow.PathPromoteAndPublish, publishflow.PromoteRequest{CourseID: courseID, VersionID: versionID, OldVersionID: old, Title: title}, &out)
	return out.Event, err
}

func (s *steps) MarkPublishFailed(ctx context.Context, versionID uuid.UUID, reason, failedActivity string) (*eventflow.EventInput, error) {
	var out publishflow.EventResponse
	err := s.c.Call(s.ctx(ctx), publishflow.PathMarkPublishFailed, publishflow.MarkFailedRequest{VersionID: versionID, Reason: reason, FailedActivity: failedActivity}, &out)
	return out.Event, err
}

func (s *steps) CleanupFailedPublish(ctx context.Context, versionID uuid.UUID) error {
	return s.c.Call(s.ctx(ctx), publishflow.PathCleanupFailedPublish, publishflow.VersionRequest{VersionID: versionID}, nil)
}

func (s *steps) ReleaseStalePublish(ctx context.Context, in publishflow.ReleaseStaleInput) (*eventflow.EventInput, error) {
	var out publishflow.EventResponse
	err := s.c.Call(s.ctx(ctx), publishflow.PathReleaseStalePublish, in, &out)
	return out.Event, err
}

func draftWithOneLesson(t *testing.T, env *testenv.Env, svc *coursesvc.Service, slug string) (courseID, versionID, instr uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	instr = seedInstructor(t, env)
	cResp, vResp, err := svc.CreateCourse(ctx, instr, apiv1.CreateCourseRequest{Title: "Go Concurrency", Slug: slug, Description: "d"})
	if err != nil {
		t.Fatal(err)
	}
	courseID, versionID = uuid.MustParse(cResp.ID), uuid.MustParse(vResp.ID)
	mod, err := svc.AddModule(ctx, courseID, instr, apiv1.CreateModuleRequest{Title: "M", Position: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AddLesson(ctx, courseID, instr, uuid.MustParse(mod.ID), apiv1.CreateLessonRequest{Title: "L", Position: 1, ContentType: "text", Content: map[string]any{"b": "x"}, DurationS: 5}); err != nil {
		t.Fatal(err)
	}
	return courseID, versionID, instr
}

func count(t *testing.T, db *gorm.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.Raw(query, args...).Row().Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

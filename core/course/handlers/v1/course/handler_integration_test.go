//go:build integration

// What this file checks: each authoring handler answers 400 for a malformed
// path id or body before it reaches the service, maps a service failure (the
// database failing on its first call) to 503, and on success answers with the
// documented status and shape: the lesson patch's content type and asset
// clearing, the upload URL, the student list's next cursor, the enrollment
// switch, the publish and lifecycle 202s with their Location, the unarchive 202 and
// the owner's view of it (last_request). The caller is
// put in the request context directly (the authenticator is tested in libs/auth
// and through the real routes in cmd/course-api).
package course_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	coursehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

type presigner struct{}

func (presigner) PresignUpload(_ context.Context, key, ct string, _ int64, exp time.Duration) (objectstore.PresignedUpload, error) {
	return objectstore.PresignedUpload{URL: "https://assets.example/" + key, Headers: map[string]string{"Content-Type": ct}, ExpiresAt: time.Now().Add(exp)}, nil
}
func (presigner) Stat(context.Context, string) (objectstore.AssetInfo, error) {
	return objectstore.AssetInfo{}, objectstore.ErrNotFound
}
func (presigner) List(context.Context, string, func([]objectstore.Object) (bool, error)) error {
	return nil
}
func (presigner) Delete(context.Context, []string) error { return nil }

// runner accepts every start; Lookup answers what a test put in looks (not
// found otherwise).
type runner struct {
	n     int
	ids   []string
	looks map[string]eventflow.FlowStatus
}

func (r *runner) Start(_ context.Context, _ string, id string, _ any, _ ...eventflow.StartOption) error {
	r.n++
	r.ids = append(r.ids, id)
	return nil
}

func (r *runner) Lookup(_ context.Context, id string) (eventflow.FlowStatus, error) {
	if st, ok := r.looks[id]; ok {
		return st, nil
	}
	return eventflow.FlowStatus{State: eventflow.FlowNotFound}, nil
}

// engine mounts every authoring handler of h; the X-Test-User header names the
// signed-in instructor.
func engine(h *coursehandler.Handler) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(func(c *gin.Context) {
		if u, err := uuid.Parse(c.GetHeader("X-Test-User")); err == nil {
			c.Request = c.Request.WithContext(auth.WithIdentity(c.Request.Context(), auth.Identity{UserID: u, Role: "instructor"}))
		}
	})
	r.POST("/courses", h.Create)
	r.PATCH("/courses/:id", h.UpdateSettings)
	r.POST("/courses/:id/draft", h.CreateDraft)
	r.PATCH("/courses/:id/draft", h.UpdateDraft)
	r.GET("/courses/:id/draft/changes", h.Changes)
	r.POST("/courses/:id/modules", h.AddModule)
	r.PATCH("/modules/:id", h.UpdateModule)
	r.DELETE("/modules/:id", h.DeleteModule)
	r.POST("/modules/:id/lessons", h.AddLesson)
	r.PATCH("/lessons/:id", h.UpdateLesson)
	r.DELETE("/lessons/:id", h.DeleteLesson)
	r.POST("/courses/:id/prerequisites", h.AddPrerequisite)
	r.DELETE("/courses/:id/prerequisites/:prerequisiteId", h.RemovePrerequisite)
	r.POST("/assets/upload-url", h.UploadURL)
	r.GET("/courses/:id/students", h.Students)
	r.POST("/courses/:id/publish", h.Publish)
	r.GET("/courses/:id/publish-status", h.PublishStatus)
	r.PUT("/courses/:id/enrollment", h.SetEnrollment)
	r.POST("/courses/:id/archive", h.Archive)
	r.DELETE("/courses/:id", h.Delete)
	r.POST("/courses/:id/unarchive", h.Unarchive)
	r.GET("/courses/:id", func(c *gin.Context) { h.View(c, uuid.MustParse(c.Param("id"))) })
	return r
}

func do(r http.Handler, user uuid.UUID, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("X-Test-User", user.String())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func code(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &m), w.Body.String())
	s, _ := m["code"].(string)
	return s
}

func TestHandlers(t *testing.T) {
	env := coursetest.Setup(t)
	fdb, faults := coursetest.Faulty(t, env.DB)
	life := &runner{}
	pub := coursesvc.Publishing{Starter: life, Entries: authtest.Entries(env.RDB), Lifecycle: life}
	svc := coursesvc.NewService(env.DB).WithPublishing(pub)
	ok := engine(coursehandler.NewHandler(svc, presigner{}))
	broken := engine(coursehandler.NewHandler(coursesvc.NewService(fdb).WithPublishing(pub), presigner{}))

	owner := uuid.New()
	authtest.Token(t, env.RDB, owner, "instructor")
	c, l := coursetest.Course(t, env.DB, owner, "Handled")
	cid, lid, mid := c.ID.String(), l.ID.String(), l.ModuleID.String()
	other := uuid.NewString()

	routes := []struct {
		method, path, body string
		pathID             bool // has an :id to break
		bodyBound          bool // binds a JSON body
	}{
		{"POST", "/courses", `{"title":"T","level":"beginner","category_id":"` + coursetest.Engineering.String() + `"}`, false, true},
		{"PATCH", "/courses/" + cid, `{"category_id":"` + coursetest.Medical.String() + `"}`, true, true},
		{"POST", "/courses/" + cid + "/draft", "", true, false},
		{"PATCH", "/courses/" + cid + "/draft", `{"title":"T2","level":"advanced"}`, true, true},
		{"GET", "/courses/" + cid + "/draft/changes", "", true, false},
		{"POST", "/courses/" + cid + "/modules", `{"title":"M","position":0}`, true, true},
		{"PATCH", "/modules/" + mid, `{"title":"M2"}`, true, true},
		{"DELETE", "/modules/" + other, "", true, false},
		{"POST", "/modules/" + mid + "/lessons", `{"title":"L","content_type":"text","position":0}`, true, true},
		{"PATCH", "/lessons/" + lid, `{"title":"L2"}`, true, true},
		{"DELETE", "/lessons/" + other, "", true, false},
		{"POST", "/courses/" + cid + "/prerequisites", `{"prerequisite_id":"` + other + `"}`, true, true},
		{"DELETE", "/courses/" + cid + "/prerequisites/" + other, "", true, false},
		{"POST", "/assets/upload-url", `{"course_id":"` + cid + `","file_name":"a.pdf","content_type":"application/pdf","size":10}`, false, true},
		{"GET", "/courses/" + cid + "/students", "", true, false},
		{"POST", "/courses/" + cid + "/publish", "", true, false},
		{"GET", "/courses/" + cid + "/publish-status", "", true, false},
		{"PUT", "/courses/" + cid + "/enrollment", `{"open":false}`, true, true},
		{"POST", "/courses/" + cid + "/archive", "", true, false},
		{"DELETE", "/courses/" + cid, "", true, false},
		{"POST", "/courses/" + cid + "/unarchive", "", true, false},
	}

	t.Run("a malformed path id is 400 before the service", func(t *testing.T) {
		for _, rt := range routes {
			if !rt.pathID {
				continue
			}
			bad := strings.Replace(strings.Replace(strings.Replace(strings.Replace(rt.path, cid, "nope", 1), mid, "nope", 1), lid, "nope", 1), other, "nope", 1)
			faults.FailAt(0)
			w := do(broken, owner, rt.method, bad, rt.body)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s %s: %s", rt.method, bad, w.Body.String())
			require.Zero(t, faults.Calls(), "%s %s reached the database", rt.method, bad)
		}
		// The second id of the prerequisite route is checked too.
		w := do(broken, owner, "DELETE", "/courses/"+cid+"/prerequisites/nope", "")
		require.Equal(t, http.StatusBadRequest, w.Code)
	})

	t.Run("a malformed body is 400 before the service", func(t *testing.T) {
		for _, rt := range routes {
			if !rt.bodyBound {
				continue
			}
			faults.FailAt(0)
			w := do(broken, owner, rt.method, rt.path, `{"title":`)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s %s: %s", rt.method, rt.path, w.Body.String())
			require.Zero(t, faults.Calls(), "%s %s reached the database", rt.method, rt.path)
		}
		w := do(broken, owner, "PUT", "/courses/"+cid+"/enrollment", `{}`)
		require.Equal(t, http.StatusBadRequest, w.Code, "open is required")
	})

	t.Run("a database failure is 503", func(t *testing.T) {
		for _, rt := range routes {
			faults.FailAt(1)
			w := do(broken, owner, rt.method, rt.path, rt.body)
			require.True(t, faults.Hit(), "%s %s made no database call", rt.method, rt.path)
			require.Equal(t, http.StatusServiceUnavailable, w.Code, "%s %s: %s", rt.method, rt.path, w.Body.String())
			require.Equal(t, "temporarily_unavailable", code(t, w))
		}
		faults.FailAt(0)
	})

	t.Run("lesson patch: content type, asset key, clearing it", func(t *testing.T) {
		key := "courses/" + cid + "/assets/" + uuid.NewString() + ".mp4"
		w := do(ok, owner, "PATCH", "/lessons/"+lid, `{"content_type":"video","asset_key":"`+key+`"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		require.Equal(t, "video", got["content_type"])
		require.Equal(t, key, got["asset_key"])

		w = do(ok, owner, "PATCH", "/lessons/"+lid, `{"asset_key":""}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		got = nil
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		require.Nil(t, got["asset_key"], "an empty asset_key clears it")
	})

	t.Run("upload url", func(t *testing.T) {
		w := do(ok, owner, "POST", "/assets/upload-url", `{"course_id":"`+cid+`","file_name":"a.pdf","content_type":"application/pdf","size":10}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		require.Equal(t, "PUT", got["method"])
		require.True(t, strings.HasPrefix(got["asset_key"].(string), "courses/"+cid+"/assets/"))
		require.True(t, strings.HasSuffix(got["asset_key"].(string), ".pdf"))
		require.Contains(t, got["upload_url"], got["asset_key"])
	})

	t.Run("students page with a next cursor", func(t *testing.T) {
		for i := 0; i < 3; i++ {
			coursetest.Enroll(t, env.DB, c.ID, uuid.New())
		}
		seen := map[string]bool{}
		path := "/courses/" + cid + "/students?limit=2"
		for pages := 0; ; pages++ {
			require.Less(t, pages, 3)
			w := do(ok, owner, "GET", path, "")
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			var page struct {
				Items []struct {
					EnrollmentID string `json:"enrollment_id"`
				} `json:"items"`
				NextCursor string `json:"next_cursor"`
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
			for _, it := range page.Items {
				require.False(t, seen[it.EnrollmentID], "a student listed twice")
				seen[it.EnrollmentID] = true
			}
			if page.NextCursor == "" {
				break
			}
			path = "/courses/" + cid + "/students?limit=2&cursor=" + page.NextCursor
		}
		require.Len(t, seen, 3)
		require.Equal(t, http.StatusBadRequest, do(ok, owner, "GET", "/courses/"+cid+"/students?cursor=!!!", "").Code)
	})

	t.Run("enrollment switch", func(t *testing.T) {
		w := do(ok, owner, "PUT", "/courses/"+cid+"/enrollment", `{"open":false}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		require.Equal(t, false, got["enrollment_open"])
		require.Equal(t, http.StatusNotFound, do(ok, uuid.New(), "PUT", "/courses/"+cid+"/enrollment", `{"open":true}`).Code)
	})

	t.Run("publish, archive, unarchive and delete", func(t *testing.T) {
		w := do(ok, owner, "POST", "/courses/"+cid+"/publish", "")
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"status":"publishing"`)
		require.Equal(t, "/api/v1/courses/"+cid+"/publish-status", w.Header().Get("Location"))

		live, _ := coursetest.Course(t, env.DB, owner, "Lifecycle")
		lid := live.ID.String()
		coursetest.GoLive(t, env.DB, live.ID)
		w = do(ok, owner, "POST", "/courses/"+lid+"/archive", "")
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"status":"archiving"`)
		require.Equal(t, "/api/v1/courses/"+lid, w.Header().Get("Location"))
		// The run archives the course and ends; then the owner unarchives it.
		require.NoError(t, env.DB.Exec(`UPDATE courses SET archived_at = now(), lifecycle_workflow_id = NULL WHERE id = ?`, live.ID).Error)
		var archivedAt time.Time
		require.NoError(t, env.DB.Raw(`SELECT archived_at FROM courses WHERE id = ?`, live.ID).Row().Scan(&archivedAt))
		wf := courseflow.UnarchiveWorkflowID(live.ID, archivedAt)
		w = do(ok, owner, "POST", "/courses/"+lid+"/unarchive", "")
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		require.Equal(t, "/api/v1/courses/"+lid, w.Header().Get("Location"))
		require.JSONEq(t, `{"status":"unarchiving","workflow_id":"`+wf+`"}`, w.Body.String())
		w = do(ok, owner, "POST", "/courses/"+lid+"/unarchive", "")
		require.Equal(t, http.StatusAccepted, w.Code, "a second click: the same run")
		require.JSONEq(t, `{"status":"unarchiving","workflow_id":"`+wf+`"}`, w.Body.String())

		// The owner's view: archived with the unarchive pending, then refused.
		life.looks = map[string]eventflow.FlowStatus{wf: {State: eventflow.FlowRunning}}
		w = do(ok, owner, "GET", "/courses/"+lid, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var view struct {
			Course struct {
				Archived bool `json:"archived"`
			} `json:"course"`
			LastRequest *apiv1.RequestStatus `json:"last_request"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &view))
		require.True(t, view.Course.Archived)
		require.Equal(t, &apiv1.RequestStatus{Action: "unarchive", Status: "pending"}, view.LastRequest)
		life.looks[wf] = eventflow.FlowStatus{State: eventflow.FlowRejected, Rejection: apperrors.New(http.StatusConflict, "not_authorized", "No.")}
		w = do(ok, owner, "GET", "/courses/"+lid, "")
		view.LastRequest = nil
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &view))
		require.Equal(t, &apiv1.RequestStatus{Action: "unarchive", Status: "rejected", Reason: "not_authorized", Message: "No."}, view.LastRequest)
		// It ran: live again, no request.
		require.NoError(t, env.DB.Exec(`UPDATE courses SET archived_at = NULL WHERE id = ?`, live.ID).Error)
		life.looks[wf] = eventflow.FlowStatus{State: eventflow.FlowCompleted}
		w = do(ok, owner, "GET", "/courses/"+lid, "")
		view.LastRequest = nil
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &view))
		require.False(t, view.Course.Archived)
		require.Nil(t, view.LastRequest)
		require.NotContains(t, w.Body.String(), "last_request")
		w = do(ok, owner, "POST", "/courses/"+lid+"/unarchive", "")
		require.Equal(t, http.StatusConflict, w.Code)
		require.Equal(t, "not_archived", code(t, w))

		w = do(ok, owner, "DELETE", "/courses/"+lid, "")
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"status":"deleting"`)
		require.Equal(t, "/api/v1/courses/"+lid, w.Header().Get("Location"))
		require.Equal(t, 5, life.n, "publish, archive, two unarchive clicks and delete each started a run")
		require.Equal(t, wf, life.ids[2])
		require.Equal(t, wf, life.ids[3])
	})

}

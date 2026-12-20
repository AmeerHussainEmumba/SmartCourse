//go:build integration

// What this file checks: the authoring and catalogue handlers through the real
// routes: request binding, the error-to-status mapping, the shared
// GET /courses/:id (owner view for a UUID from an instructor or admin, public
// outline otherwise), the Idempotency-Key replay on POST /courses, and cursors.
package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
)

func decode(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &m), w.Body.String())
	return m
}

func TestAuthoringOverHTTP(t *testing.T) {
	r, env := bootEngine(t)
	owner := uuid.New()
	tok := authtest.Token(t, env.RDB, owner, "instructor")
	other := authtest.Token(t, env.RDB, uuid.New(), "instructor")
	admin := authtest.Token(t, env.RDB, uuid.New(), "admin")
	student := uuid.New()
	studentTok := authtest.Token(t, env.RDB, student, "student")

	body := fmt.Sprintf(`{"title":"HTTP Course","level":"beginner","category_id":%q}`, coursetest.Engineering)
	req := httptest.NewRequest("POST", "/api/v1/courses", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Idempotency-Key", uuid.NewString())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	created := decode(t, w)
	course := created["course"].(map[string]any)
	id, slug := course["id"].(string), course["slug"].(string)

	// The same key replays the first answer: one course, not two.
	req2 := httptest.NewRequest("POST", "/api/v1/courses", strings.NewReader(body))
	req2.Header = req.Header.Clone()
	w2 := httptest.NewRecorder()
	r.ServeHTTP(w2, req2)
	require.Equal(t, http.StatusCreated, w2.Code)
	require.Equal(t, id, decode(t, w2)["course"].(map[string]any)["id"])

	require.Equal(t, http.StatusBadRequest, call(r, "POST", "/api/v1/courses", tok, `{"title":"x","level":"expert","category_id":"`+coursetest.Engineering.String()+`"}`).Code)
	require.Equal(t, http.StatusNotFound, call(r, "POST", "/api/v1/courses", tok, `{"title":"x","level":"beginner","category_id":"`+uuid.NewString()+`"}`).Code)

	w = call(r, "POST", "/api/v1/courses/"+id+"/modules", tok, `{"title":"M1","position":0}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	moduleID := decode(t, w)["id"].(string)
	require.Equal(t, http.StatusNotFound, call(r, "POST", "/api/v1/courses/"+id+"/modules", other, `{"title":"M","position":0}`).Code)
	require.Equal(t, http.StatusBadRequest, call(r, "POST", "/api/v1/courses/not-a-uuid/modules", tok, `{"title":"M","position":0}`).Code)

	w = call(r, "POST", "/api/v1/modules/"+moduleID+"/lessons", tok, `{"title":"L1","content_type":"text","content":{"body":"secret"},"position":0}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	lessonID := decode(t, w)["id"].(string)
	require.Equal(t, http.StatusOK, call(r, "PATCH", "/api/v1/lessons/"+lessonID, tok, `{"title":"L1b"}`).Code)
	require.Equal(t, http.StatusOK, call(r, "PATCH", "/api/v1/modules/"+moduleID, tok, `{"title":"M1b"}`).Code)
	require.Equal(t, http.StatusOK, call(r, "PATCH", "/api/v1/courses/"+id+"/draft", tok, `{"title":"HTTP Course 2","level":"advanced"}`).Code)
	limit := call(r, "PATCH", "/api/v1/courses/"+id, tok, `{"category_id":"`+coursetest.Medical.String()+`","enrollment_limit":5}`)
	require.Equal(t, http.StatusOK, limit.Code, limit.Body.String())

	// The owner (and an admin) see the owner's view at /courses/{uuid}.
	w = call(r, "GET", "/api/v1/courses/"+id, tok, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, decode(t, w), "draft")
	require.Equal(t, http.StatusOK, call(r, "GET", "/api/v1/courses/"+id, admin, "").Code)
	require.Equal(t, http.StatusNotFound, call(r, "GET", "/api/v1/courses/"+id, other, "").Code)
	require.Equal(t, http.StatusNotFound, call(r, "GET", "/api/v1/courses/"+slug, "", "").Code, "not live yet")
	require.Equal(t, http.StatusConflict, call(r, "POST", "/api/v1/courses/"+id+"/draft", tok, "").Code, "a draft exists / not published")

	coursetest.GoLive(t, env.DB, uuid.MustParse(id))
	coursetest.Enroll(t, env.DB, uuid.MustParse(id), student)

	// The public outline hides content from visitors, shows it to the enrolled.
	w = call(r, "GET", "/api/v1/courses/"+slug, "", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "secret")
	w = call(r, "GET", "/api/v1/courses/"+slug, studentTok, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), "secret")
	require.Equal(t, http.StatusUnauthorized, call(r, "GET", "/api/v1/courses/"+slug, "not-a-token", "").Code, "a bad token is refused, not read as a visitor")

	require.Equal(t, http.StatusCreated, call(r, "POST", "/api/v1/courses/"+id+"/draft", tok, "").Code)
	require.Equal(t, http.StatusConflict, call(r, "POST", "/api/v1/courses/"+id+"/draft", tok, "").Code)

	w = call(r, "GET", "/api/v1/courses?limit=1", "", "")
	require.Equal(t, http.StatusOK, w.Code)
	page := decode(t, w)
	require.Len(t, page["items"], 1)
	require.NotEmpty(t, page["next_cursor"])
	require.Equal(t, http.StatusBadRequest, call(r, "GET", "/api/v1/courses?cursor=bm90LWpzb24", "", "").Code)
	require.Equal(t, http.StatusBadRequest, call(r, "GET", "/api/v1/courses?level=expert", "", "").Code)
	require.Equal(t, http.StatusBadRequest, call(r, "GET", "/api/v1/courses/search", "", "").Code)

	w = call(r, "GET", "/api/v1/courses/"+id+"/students", tok, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Len(t, decode(t, w)["items"], 1)

	// Prerequisites, then deletes.
	pre, _ := coursetest.Course(t, env.DB, owner, "Pre")
	coursetest.GoLive(t, env.DB, pre.ID)
	require.Equal(t, http.StatusCreated, call(r, "POST", "/api/v1/courses/"+id+"/prerequisites", tok, `{"prerequisite_id":"`+pre.ID.String()+`"}`).Code)
	require.Equal(t, http.StatusConflict, call(r, "POST", "/api/v1/courses/"+pre.ID.String()+"/prerequisites", tok, `{"prerequisite_id":"`+id+`"}`).Code, "cycle")
	require.Equal(t, http.StatusNoContent, call(r, "DELETE", "/api/v1/courses/"+id+"/prerequisites/"+pre.ID.String(), tok, "").Code)

	w = call(r, "GET", "/api/v1/courses/"+id+"/draft/changes", tok, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"lessons_added"`)
	require.Equal(t, http.StatusServiceUnavailable, call(r, "POST", "/api/v1/courses/"+id+"/publish", tok, "").Code, "no starter configured")
	w = call(r, "GET", "/api/v1/courses/"+id+"/publish-status", tok, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "live", decode(t, w)["status"])
	require.Equal(t, http.StatusNotFound, call(r, "GET", "/api/v1/courses/"+id+"/publish-status", other, "").Code)

	require.Equal(t, http.StatusServiceUnavailable, call(r, "POST", "/api/v1/assets/upload-url", tok, `{"course_id":"`+id+`","file_name":"a.mp4","content_type":"video/mp4","size":10}`).Code)

	w = call(r, "GET", "/api/v1/courses/"+id, tok, "")
	draft := decode(t, w)["draft"].(map[string]any)
	m := draft["modules"].([]any)[0].(map[string]any)
	l := m["lessons"].([]any)[0].(map[string]any)
	require.Equal(t, http.StatusNoContent, call(r, "DELETE", "/api/v1/lessons/"+l["id"].(string), tok, "").Code)
	require.Equal(t, http.StatusNoContent, call(r, "DELETE", "/api/v1/modules/"+m["id"].(string), tok, "").Code)
	require.Equal(t, http.StatusNotFound, call(r, "DELETE", "/api/v1/modules/"+m["id"].(string), tok, "").Code)

	require.Equal(t, http.StatusConflict, call(r, "POST", "/api/v1/admin/categories", admin, `{"name":"medical"}`).Code)
	require.Equal(t, http.StatusConflict, call(r, "DELETE", "/api/v1/admin/categories/"+coursetest.Misc.String(), admin, "").Code)
}

// Review fixes (PR #62, B1 and A2), the regression the deleted securitytest
// covered: a NUL or bytes that are not UTF-8 in a body, a query or a path are a
// 400 (or a 404 for a slug), never a 5xx; a course titled "Search" can be
// opened by its slug.
func TestBadTextOverHTTP_IsNeverA5xx(t *testing.T) {
	r, env := bootEngine(t)
	owner := uuid.New()
	tok := authtest.Token(t, env.RDB, owner, "instructor")
	cat := coursetest.Engineering.String()

	for name, body := range map[string]string{
		"nul in the title":       `{"title":"a\u0000b","level":"beginner","category_id":"` + cat + `"}`,
		"nul in the description": `{"title":"ok","description":"a\u0000b","level":"beginner","category_id":"` + cat + `"}`,
	} {
		w := call(r, "POST", "/api/v1/courses", tok, body)
		require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", name, w.Body.String())
	}
	for _, path := range []string{"/api/v1/courses/search?q=go%00lang", "/api/v1/courses/search?q=go%FFlang"} {
		w := call(r, "GET", path, "", "")
		require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", path, w.Body.String())
	}
	for _, path := range []string{"/api/v1/courses/a%00b", "/api/v1/courses/a%FFb"} {
		w := call(r, "GET", path, "", "")
		require.Equal(t, http.StatusNotFound, w.Code, "%s: %s", path, w.Body.String())
	}

	w := call(r, "POST", "/api/v1/courses", tok, `{"title":"Search","level":"beginner","category_id":"`+cat+`"}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	course := decode(t, w)["course"].(map[string]any)
	id, slug := course["id"].(string), course["slug"].(string)
	require.Equal(t, "search-course", slug)
	w = call(r, "POST", "/api/v1/courses/"+id+"/modules", tok, `{"title":"M"}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	moduleID := decode(t, w)["id"].(string)
	w = call(r, "POST", "/api/v1/modules/"+moduleID+"/lessons", tok, `{"title":"L","content_type":"text","content":{"body":"a\u0000b"}}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Equal(t, http.StatusBadRequest, call(r, "PATCH", "/api/v1/modules/"+uuid.NewString(), tok, `{"title":"a\u0000b"}`).Code,
		"the body is checked before the lookup")
	coursetest.GoLive(t, env.DB, uuid.MustParse(id))
	require.Equal(t, http.StatusOK, call(r, "GET", "/api/v1/courses/"+slug, "", "").Code)
}

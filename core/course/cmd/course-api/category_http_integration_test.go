//go:build integration

// What this file checks: DELETE /admin/categories/{id} end to end in one
// process: the public route starts DeleteCategoryWorkflow, whose one step is
// served by the internal route (courseia.RegisterCategory) the orchestrator
// calls; the delete answers 202 with the status read (GET
// /admin/categories/{id}) as its Location, 404 and 409 at once, with the
// course.category_deleted event the audit log is fed from.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	courseia "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/internalapi"
	categorysvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/category"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// internalStep runs the workflow's one activity as the orchestrator does: a
// POST of the input to the internal route with the flow identity headers. A
// 4xx comes back as the rejection it is.
func internalStep(internal *gin.Engine) eventflowtest.Step {
	return func(_ context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		req := httptest.NewRequest(http.MethodPost, courseflow.PathDeleteCategory, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(internalapi.HeaderWorkflowID, f.WorkflowID)
		req.Header.Set(internalapi.HeaderRunID, "run-1")
		req.Header.Set(internalapi.HeaderActivityID, "1")
		req.Header.Set(internalapi.HeaderStep, courseflow.ActivityDeleteCategory)
		w := httptest.NewRecorder()
		internal.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			var body struct{ Code, Message string }
			_ = json.Unmarshal(w.Body.Bytes(), &body)
			return eventflow.Outcome{}, apperrors.New(w.Code, body.Code, body.Message)
		}
		var out eventflow.Outcome
		return out, json.Unmarshal(w.Body.Bytes(), &out)
	}
}

func TestCategoryDeleteOverHTTP_ThroughTheInternalStep(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	gin.SetMode(gin.TestMode)
	deps := &infra.Dependencies{DB: env.DB, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB}
	cfg := &config.Config{JWT: authtest.JWT()}

	internal := gin.New()
	courseia.RegisterCategory(internal, newCategoryService(deps, cfg, nil))
	runner := eventflowtest.NewInline().On(courseflow.DeleteCategoryWorkflowName, internalStep(internal))
	r := gin.New()
	registerRoutes(r, deps, cfg, nil, nil, runner)

	adminID := uuid.New()
	admin := authtest.Token(t, env.RDB, adminID, "admin")
	instructor := authtest.Token(t, env.RDB, uuid.New(), "instructor")

	w := call(r, "POST", "/api/v1/admin/categories", admin, `{"name":"Law"}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	law := decode(t, w)["id"].(string)
	course, _ := coursetest.Course(t, env.DB, uuid.New(), "Contracts")
	require.NoError(t, env.DB.Exec(`UPDATE courses SET category_id = ? WHERE id = ?`, law, course.ID).Error)

	require.Equal(t, http.StatusForbidden, call(r, "DELETE", "/api/v1/admin/categories/"+law, instructor, "").Code)
	require.Equal(t, http.StatusBadRequest, call(r, "DELETE", "/api/v1/admin/categories/not-a-uuid", admin, "").Code)
	loc := "/api/v1/admin/categories/" + law
	w = call(r, "GET", loc, admin, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"id":"`+law+`","name":"Law","status":"active"}`, w.Body.String())
	require.Equal(t, http.StatusForbidden, call(r, "GET", loc, instructor, "").Code)
	w = call(r, "DELETE", loc, admin, "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, loc, w.Header().Get("Location"))
	require.JSONEq(t, `{"id":"`+law+`","status":"deleting"}`, w.Body.String())
	w = call(r, "GET", loc, admin, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"id":"`+law+`","status":"deleted"}`, w.Body.String())
	require.Equal(t, http.StatusNotFound, call(r, "GET", "/api/v1/admin/categories/"+uuid.NewString(), admin, "").Code, "never a category")
	var cat string
	require.NoError(t, env.DB.Raw(`SELECT category_id FROM courses WHERE id = ?`, course.ID).Scan(&cat).Error)
	require.Equal(t, coursetest.Misc.String(), cat)

	evs := runner.Events()
	require.Len(t, evs, 1)
	require.Equal(t, categorysvc.EventCategoryDeleted, evs[0].EventType)
	require.Equal(t, law, evs[0].AggregateID.String())
	require.NotNil(t, evs[0].ActorID)
	require.Equal(t, adminID, *evs[0].ActorID, "the actor is the admin who asked")

	w = call(r, "DELETE", "/api/v1/admin/categories/"+law, admin, "")
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Equal(t, "category_not_found", decode(t, w)["code"])
	w = call(r, "DELETE", "/api/v1/admin/categories/"+coursetest.Misc.String(), admin, "")
	require.Equal(t, http.StatusConflict, w.Code)
	require.Equal(t, "fallback_category", decode(t, w)["code"])
	require.Len(t, runner.Events(), 1)

	// Held: deleting, and a second click joins; refused once the admin is
	// demoted (the step re-reads the entry): active with the refusal; asked
	// again by an admin: deleted.
	w = call(r, "POST", "/api/v1/admin/categories", admin, `{"name":"Tax"}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	tax := decode(t, w)["id"].(string)
	taxLoc := "/api/v1/admin/categories/" + tax
	taxID := uuid.MustParse(tax)
	runner.Hold(courseflow.DeleteCategoryWorkflowName)
	demotedID := uuid.New()
	demotedTok := authtest.Token(t, env.RDB, demotedID, "admin")
	w = call(r, "DELETE", taxLoc, demotedTok, "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, taxLoc, w.Header().Get("Location"))
	require.JSONEq(t, `{"id":"`+tax+`","name":"Tax","status":"deleting"}`, call(r, "GET", taxLoc, admin, "").Body.String())
	require.Equal(t, http.StatusAccepted, call(r, "DELETE", taxLoc, demotedTok, "").Code, "a second click joins")
	authtest.Token(t, env.RDB, demotedID, "instructor")
	require.NoError(t, runner.Release(courseflow.DeleteCategoryWorkflowID(taxID)))
	w = call(r, "GET", taxLoc, admin, "")
	require.Equal(t, http.StatusOK, w.Code)
	got := decode(t, w)
	require.Equal(t, "active", got["status"])
	last, _ := got["last_request"].(map[string]any)
	require.Equal(t, "delete", last["action"])
	require.Equal(t, "rejected", last["status"])
	require.Equal(t, "not_authorized", last["reason"])
	require.NotEmpty(t, last["message"])
	w = call(r, "DELETE", taxLoc, admin, "")
	require.Equal(t, http.StatusAccepted, w.Code, "a refused delete can be asked again")
	require.NoError(t, runner.Release(courseflow.DeleteCategoryWorkflowID(taxID)))
	require.JSONEq(t, `{"id":"`+tax+`","status":"deleted"}`, call(r, "GET", taxLoc, admin, "").Body.String())
	require.Len(t, runner.Events(), 2)

	// The internal route refuses a call without the flow identity, and the
	// step's own refusal (an admin since demoted) is its 409 with the code.
	req := httptest.NewRequest(http.MethodPost, courseflow.PathDeleteCategory, bytes.NewReader([]byte(`{}`)))
	rec := httptest.NewRecorder()
	internal.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	demoted := uuid.New()
	authtest.Token(t, env.RDB, demoted, "student")
	body, _ := json.Marshal(courseflow.DeleteCategoryInput{ActorID: demoted, CategoryID: coursetest.Medical})
	_, err := internalStep(internal)(context.Background(), step.NewFlow(), body)
	var ae *apperrors.AppError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, http.StatusConflict, ae.HTTPStatus)
	require.Equal(t, "not_authorized", ae.Code)
}

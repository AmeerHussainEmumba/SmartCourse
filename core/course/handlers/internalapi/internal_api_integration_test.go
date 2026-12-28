//go:build integration

// What this file checks: every route of course's internal API (Register,
// RegisterStats, RegisterCategory) over a real database. The routes the
// end-to-end suite rarely drives (the recheck, the role change's withdraw
// and record steps, the stats steps, the category delete) answer with their
// result and events; a request without the flow identity is a 400 before any
// work; and a database failure inside any step is a 5xx (the client retries)
// whose body never carries the internal error text.
package internalapi_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/internalapi"
	categorysvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/category"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	libinternal "github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

func engine(env coursetest.Env, db *gorm.DB) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	entries := authtest.Entries(env.RDB)
	internalapi.Register(r, coursesvc.NewService(db).WithPublishing(coursesvc.Publishing{Cache: env.RDB}), enrollmentsvc.NewService(db).WithEntries(entries))
	internalapi.RegisterStats(r, statssvc.NewService(db))
	internalapi.RegisterCategory(r, categorysvc.NewService(db).WithEntries(entries))
	return r
}

// post calls path as the activity workflowID/step, with actor when set.
func post(r http.Handler, path, workflowID string, actor *uuid.UUID, body any) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(raw)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(libinternal.HeaderWorkflowID, workflowID)
	req.Header.Set(libinternal.HeaderRunID, "run-1")
	req.Header.Set(libinternal.HeaderActivityID, "1")
	req.Header.Set(libinternal.HeaderStep, "step")
	if actor != nil {
		req.Header.Set(libinternal.HeaderActor, actor.String())
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func outcome(t *testing.T, w *httptest.ResponseRecorder) eventflow.Outcome {
	t.Helper()
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var o eventflow.Outcome
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &o))
	return o
}

func TestInternalAPI_RoutesTheE2ESuiteRarelyDrives(t *testing.T) {
	env := coursetest.Setup(t)
	r := engine(env, env.DB)
	c, l := coursetest.Course(t, env.DB, uuid.New(), "Go")
	coursetest.GoLive(t, env.DB, c.ID)
	ann := uuid.New()
	coursetest.Name(t, env.DB, ann, "Ann")
	done := coursetest.Enroll(t, env.DB, c.ID, ann)
	require.NoError(t, env.DB.Exec(`INSERT INTO lesson_progress (enrollment_id, lesson_key) VALUES (?, ?)`, done, l.LessonKey).Error)

	// The recheck completes the student who has done every live lesson.
	o := outcome(t, post(r, courseflow.PathRecheck, "recheck-1", nil, courseflow.RecheckInput{CourseID: c.ID}))
	var rec courseflow.Rechecked
	require.NoError(t, json.Unmarshal(o.Result, &rec))
	require.Equal(t, 1, rec.Completed)
	require.Len(t, o.Events, 2, "course_completed and certificate_issued")

	// The role change of a suspended student withdraws their enrollments.
	bob := uuid.New()
	authtest.TokenWithStatus(t, env.RDB, bob, "student", "suspended")
	coursetest.Enroll(t, env.DB, c.ID, bob)
	o = outcome(t, post(r, courseflow.PathWithdrawStudent, "role-change-1", nil, courseflow.StudentBatchInput{StudentID: bob, Reason: courseflow.ReasonSuspended, Seq: 2}))
	var b courseflow.Batch
	require.NoError(t, json.Unmarshal(o.Result, &b))
	require.Equal(t, 1, b.Done)
	require.Len(t, o.Events, 1)

	// Recording an older change after a newer one says stopped.
	o = outcome(t, post(r, courseflow.PathRecordRoleChange, "role-change-0", nil, courseflow.RoleChangeSeqInput{UserID: bob, Seq: 1}))
	var rc courseflow.RoleChangeRecorded
	require.NoError(t, json.Unmarshal(o.Result, &rc))
	require.True(t, rc.Stopped, "an older role change is stopped")
	require.Empty(t, o.Events)

	// The stats steps.
	o = outcome(t, post(r, statsflow.PathCourseIDs, "stats", nil, statsflow.PageInput{Limit: 10}))
	var ids statsflow.IDs
	require.NoError(t, json.Unmarshal(o.Result, &ids))
	require.Equal(t, []uuid.UUID{c.ID}, ids.IDs)
	o = outcome(t, post(r, statsflow.PathCourseCounts, "stats", nil, statsflow.IDsInput{IDs: []uuid.UUID{c.ID}}))
	var counts statsflow.Counts
	require.NoError(t, json.Unmarshal(o.Result, &counts))
	require.Equal(t, int64(1), counts.Courses[0].Completed)
	o = outcome(t, post(r, statsflow.PathCourseDirectory, "stats", nil, statsflow.DigestInput{Salt: "s", Limit: 10}))
	var digests statsflow.Digests
	require.NoError(t, json.Unmarshal(o.Result, &digests))
	require.Len(t, digests.Rows, 1, "the one directory row")
	o = outcome(t, post(r, statsflow.PathCourseRepair, "stats", nil, statsflow.RepairInput{CourseID: c.ID, AnalyticsStatus: "archived", Last: true}))
	require.Len(t, o.Events, 3, "the course state and both enrollments")

	// The category delete by an active admin.
	admin := uuid.New()
	authtest.Token(t, env.RDB, admin, "admin")
	cat := uuid.New()
	require.NoError(t, env.DB.Exec(`INSERT INTO categories (id, name) VALUES (?, 'Doomed')`, cat).Error)
	o = outcome(t, post(r, courseflow.PathDeleteCategory, "cat-del", &admin, courseflow.DeleteCategoryInput{ActorID: admin, CategoryID: cat}))
	require.NotNil(t, o.Event)
	require.Equal(t, categorysvc.EventCategoryDeleted, o.Event.EventType)
}

func TestInternalAPI_MissingFlowIdentityIs400(t *testing.T) {
	env := coursetest.Setup(t)
	r := engine(env, env.DB)
	req := httptest.NewRequest(http.MethodPost, courseflow.PathRecheck, strings.NewReader(`{"course_id":"`+uuid.NewString()+`"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest, w.Code)
}

// Every step's database failure is a 5xx without the internal error's text:
// the first database call of each route fails.
func TestInternalAPI_ADatabaseFailureInAnyStepIs5xx(t *testing.T) {
	env := coursetest.Setup(t)
	fdb, faults := coursetest.Faulty(t, env.DB)
	r := engine(env, fdb)
	id := uuid.New()
	actor := uuid.New()
	routes := map[string]any{
		publishflow.PathStart:                  publishflow.Input{CourseID: id, VersionID: id},
		publishflow.PathValidate:               publishflow.Input{CourseID: id, VersionID: id},
		publishflow.PathVerifyAssets:           publishflow.Input{CourseID: id, VersionID: id},
		publishflow.PathBuildOutline:           publishflow.Input{CourseID: id, VersionID: id},
		publishflow.PathPromote:                publishflow.Input{CourseID: id, VersionID: id},
		publishflow.PathRefreshCache:           publishflow.CacheInput{CourseID: id, VersionID: id},
		publishflow.PathRelease:                publishflow.ReleaseInput{CourseID: id, VersionID: id, WorkflowID: "w", Step: "s", Reason: "r"},
		courseflow.PathEnroll:                  courseflow.EnrollInput{EnrollmentID: id, StudentID: id, CourseID: id},
		courseflow.PathWithdraw:                courseflow.WithdrawInput{EnrollmentID: id, Reason: courseflow.ReasonSelf},
		courseflow.PathCompleteCourse:          courseflow.CompleteInput{EnrollmentID: id, LessonKey: id},
		courseflow.PathRecheck:                 courseflow.RecheckInput{CourseID: id},
		courseflow.PathArchiveCourse:           courseflow.LifecycleInput{CourseID: id},
		courseflow.PathWithdrawBatch:           courseflow.BatchInput{CourseID: id, Reason: courseflow.ReasonArchived},
		courseflow.PathDeleteEnrollments:       courseflow.BatchInput{CourseID: id},
		courseflow.PathDeleteCourse:            courseflow.CourseInput{CourseID: id},
		courseflow.PathEndLifecycle:            courseflow.CourseInput{CourseID: id},
		courseflow.PathUnarchiveCourse:         courseflow.CourseInput{CourseID: id},
		courseflow.PathWithdrawStudent:         courseflow.StudentBatchInput{StudentID: id, Reason: courseflow.ReasonSuspended},
		courseflow.PathClaimInstructorArchives: courseflow.ClaimArchivesInput{InstructorID: id, RoleChangeWorkflow: "rc"},
		courseflow.PathUnarchiveDemoted:        courseflow.UnarchiveDemotedInput{InstructorID: id, RoleChangeWorkflow: "rc"},
		courseflow.PathRecordRoleChange:        courseflow.RoleChangeSeqInput{UserID: id},
		courseflow.PathDeleteCategory:          courseflow.DeleteCategoryInput{ActorID: actor, CategoryID: id},
		statsflow.PathCourseIDs:                statsflow.PageInput{Limit: 1},
		statsflow.PathCourseCounts:             statsflow.IDsInput{IDs: []uuid.UUID{id}},
		statsflow.PathCourseDirectory:          struct{}{},
		statsflow.PathCourseRepair:             statsflow.RepairInput{CourseID: id},
	}
	authtest.Token(t, env.RDB, actor, "admin")
	for path, body := range routes {
		t.Run(path, func(t *testing.T) {
			faults.FailAt(1)
			defer faults.FailAt(0)
			w := post(r, path, "wf-"+path, &actor, body)
			require.True(t, faults.Hit(), "the step reached the database")
			require.GreaterOrEqual(t, w.Code, 500, w.Body.String())
			require.NotContains(t, w.Body.String(), "injected", "the internal error is not shown")
		})
	}
	// Deleting files has no database call: without an object store it is
	// refused as unavailable.
	w := post(r, courseflow.PathDeleteFiles, "wf-files", nil, courseflow.CourseInput{CourseID: id})
	require.GreaterOrEqual(t, w.Code, 500, fmt.Sprint(w.Code, w.Body.String()))
}

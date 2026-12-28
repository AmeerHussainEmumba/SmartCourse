// Package enrollment holds the HTTP handlers of enrollments, progress and the
// instructor's removal of a student.
//
// The calls that start a workflow (enroll, withdraw, the last lesson, remove)
// answer 202 at once with a Location naming the status read; that read answers
// 200 with the current state (owner decision 2026-12-28).
package enrollment

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	handlersv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Handler serves the enrollment routes.
type Handler struct{ svc *enrollmentsvc.Service }

// NewHandler returns the handlers.
func NewHandler(svc *enrollmentsvc.Service) *Handler { return &Handler{svc: svc} }

// EnrollmentPath is the status read of an enrollment, the Location of enroll
// and withdraw.
func EnrollmentPath(id uuid.UUID) string { return "/api/v1/enrollments/" + id.String() }

// ProgressPath is the status read of lesson completion.
func ProgressPath(id uuid.UUID) string { return "/api/v1/enrollments/" + id.String() + "/progress" }

// StudentPath is the instructor's status read of a removal.
func StudentPath(courseID, studentID uuid.UUID) string {
	return "/api/v1/courses/" + courseID.String() + "/students/" + studentID.String()
}

// Enroll is POST /enrollments: 202 {id, course_id, status: pending} with
// Location GET /enrollments/{id}. The same Idempotency-Key answers the same id.
// A missing key or one over 200 characters (400 validation_failed) and a
// course that does not exist or is not live (409 course_unavailable) are
// refused at once; the seat, prerequisite and duplicate checks come back
// through the status read.
func (h *Handler) Enroll(c *gin.Context) {
	var req apiv1.EnrollRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	student := handlersv1.Caller(c).UserID
	out, err := h.svc.Enroll(c.Request.Context(), student, req.CourseID, c.GetHeader("Idempotency-Key"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	course := out.CourseID
	httpx.Accepted(c, EnrollmentPath(out.EnrollmentID), apiv1.AcceptedResponse{ID: out.EnrollmentID, CourseID: &course, Status: domain.EnrollmentPending})
}

// List is GET /enrollments.
func (h *Handler) List(c *gin.Context) {
	var cur enrollmentsvc.Cursor
	present, ok := handlersv1.DecodeCursor(c, &cur)
	if !ok {
		return
	}
	var after *enrollmentsvc.Cursor
	if present {
		after = &cur
	}
	limit := handlersv1.Limit(c)
	rows, err := h.svc.List(c.Request.Context(), handlersv1.Caller(c).UserID, after, limit)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	out := apiv1.EnrollmentPageResponse{Items: make([]apiv1.EnrollmentResponse, 0, len(rows))}
	for _, r := range rows {
		out.Items = append(out.Items, mappers.EnrollmentRow(r))
	}
	if len(rows) == limit {
		last := rows[len(rows)-1]
		out.NextCursor = handlersv1.EncodeCursor(enrollmentsvc.Cursor{EnrolledAt: last.EnrolledAt, ID: last.ID})
	}
	c.JSON(http.StatusOK, out)
}

// Get is GET /enrollments/{id}, the status read of enroll and withdraw: 200
// with pending, active, rejected (reason), failed, withdrawing, withdrawn or
// completed; 404 for an id that is not the caller's.
func (h *Handler) Get(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	v, err := h.svc.Get(c.Request.Context(), handlersv1.Caller(c).UserID, id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.EnrollmentView(v))
}

// Withdraw is POST /enrollments/{id}/withdraw: 202 {id, status: withdrawing}
// with Location GET /enrollments/{id}; 404 for another's enrollment, 409
// enrollment_not_active at once.
func (h *Handler) Withdraw(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	eid, err := h.svc.Withdraw(c.Request.Context(), handlersv1.Caller(c).UserID, id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	httpx.Accepted(c, EnrollmentPath(eid), apiv1.AcceptedResponse{ID: eid, Status: domain.EnrollmentWithdrawing})
}

// Progress is GET /enrollments/{id}/progress, the status read of lesson
// completion.
func (h *Handler) Progress(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	p, err := h.svc.Progress(c.Request.Context(), handlersv1.Caller(c).UserID, id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Progress(p))
}

// CompleteLesson is POST /enrollments/{id}/lessons/{lessonKey}/complete: 202
// {enrollment_id, lesson_key, status: recorded | completing | completed} with
// Location GET /enrollments/{id}/progress. The certificate is read from GET
// /certificates once progress shows course_completed.
func (h *Handler) CompleteLesson(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	key, ok := handlersv1.PathID(c, "lessonKey")
	if !ok {
		return
	}
	out, err := h.svc.CompleteLesson(c.Request.Context(), handlersv1.Caller(c).UserID, id, key)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	httpx.Accepted(c, ProgressPath(out.EnrollmentID), apiv1.LessonAcceptedResponse{EnrollmentID: out.EnrollmentID, LessonKey: out.LessonKey, Status: out.Status})
}

// Remove is DELETE /courses/{id}/students/{studentId} (the course's
// instructor): 202 {enrollment_id, course_id, student_id, status: withdrawing}
// with Location GET /courses/{id}/students/{studentId}.
func (h *Handler) Remove(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	student, ok := handlersv1.PathID(c, "studentId")
	if !ok {
		return
	}
	eid, err := h.svc.Remove(c.Request.Context(), handlersv1.Caller(c).UserID, id, student)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	httpx.Accepted(c, StudentPath(id, student), apiv1.RemoveAcceptedResponse{EnrollmentID: eid, CourseID: id, StudentID: student, Status: domain.EnrollmentWithdrawing})
}

// Student is GET /courses/{id}/students/{studentId} (the course's instructor),
// the status read of Remove.
func (h *Handler) Student(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	student, ok := handlersv1.PathID(c, "studentId")
	if !ok {
		return
	}
	v, err := h.svc.StudentStatus(c.Request.Context(), handlersv1.Caller(c).UserID, id, student)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.StudentStatus(v))
}

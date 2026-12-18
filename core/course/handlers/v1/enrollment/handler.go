// Package enrollment holds the HTTP handlers of enrollments, progress and the
// instructor's removal of a student.
package enrollment

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	handlersv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Handler serves the enrollment routes.
type Handler struct{ svc *enrollmentsvc.Service }

// NewHandler returns the handlers.
func NewHandler(svc *enrollmentsvc.Service) *Handler { return &Handler{svc: svc} }

// Enroll is POST /enrollments: 201, a refusal (409), or 202 while still being
// decided (retry with the same Idempotency-Key, or read GET /enrollments).
func (h *Handler) Enroll(c *gin.Context) {
	var req apiv1.EnrollRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	student := handlersv1.Caller(c).UserID
	out, err := h.svc.Enroll(c.Request.Context(), student, req.CourseID, c.GetHeader("Idempotency-Key"))
	if errors.Is(err, enrollmentsvc.ErrPending) {
		c.JSON(http.StatusAccepted, apiv1.PendingResponse{Status: "pending", Message: "Still being decided. Send the same request with the same Idempotency-Key to get the answer, or read GET /enrollments until the enrollment appears."})
		return
	}
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, apiv1.EnrollmentResponse{ID: out.EnrollmentID, CourseID: out.CourseID, Status: "active", EnrolledAt: out.EnrolledAt})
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

// Get is GET /enrollments/{id}.
func (h *Handler) Get(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	e, err := h.svc.Get(c.Request.Context(), handlersv1.Caller(c).UserID, id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Enrollment(e))
}

// Withdraw is POST /enrollments/{id}/withdraw.
func (h *Handler) Withdraw(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	w, err := h.svc.Withdraw(c.Request.Context(), handlersv1.Caller(c).UserID, id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"id": w.EnrollmentID, "status": "withdrawn", "withdrawn_at": w.WithdrawnAt})
}

// Progress is GET /enrollments/{id}/progress.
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
	c.JSON(http.StatusOK, apiv1.ProgressResponse{CompletedLessonKeys: p.Done, LessonsCompleted: len(p.Done), LessonsTotal: p.Total, Percent: p.Percent})
}

// CompleteLesson is POST /enrollments/{id}/lessons/{lessonKey}/complete.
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
	resp := apiv1.CompleteLessonResponse{CourseCompleted: out.Completed}
	if out.CertificateID != nil {
		resp.Certificate = &apiv1.CertificateResponse{ID: *out.CertificateID, VerificationCode: out.VerificationCode}
	}
	c.JSON(http.StatusOK, resp)
}

// Remove is DELETE /courses/{id}/students/{studentId} (the course's instructor).
func (h *Handler) Remove(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	student, ok := handlersv1.PathID(c, "studentId")
	if !ok {
		return
	}
	w, err := h.svc.Remove(c.Request.Context(), handlersv1.Caller(c).UserID, id, student)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"enrollment_id": w.EnrollmentID, "status": "withdrawn", "withdrawn_at": w.WithdrawnAt})
}

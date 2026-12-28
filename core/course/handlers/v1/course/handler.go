// Package course holds the HTTP handlers of course authoring: the course and
// its settings, the draft, modules, lessons, prerequisites, uploads and the
// owner's student list.
package course

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	handlersv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Handler serves the authoring routes.
type Handler struct {
	svc   *coursesvc.Service
	store objectstore.Store // nil: uploads answer 503
}

// NewHandler returns the handlers; store may be nil.
func NewHandler(svc *coursesvc.Service, store objectstore.Store) *Handler {
	return &Handler{svc: svc, store: store}
}

// Create is POST /courses.
func (h *Handler) Create(c *gin.Context) {
	var req apiv1.CreateCourseRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	course, draft, err := h.svc.Create(c.Request.Context(), handlersv1.Caller(c).UserID, coursesvc.NewCourse{
		Title: req.Title, Description: req.Description, Level: domain.Level(req.Level), CategoryID: req.CategoryID, EnrollmentLimit: req.EnrollmentLimit,
	})
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, apiv1.CreateCourseResponse{Course: mappers.Course(course), Draft: mappers.Version(draft)})
}

// UpdateSettings is PATCH /courses/{id}.
func (h *Handler) UpdateSettings(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var req apiv1.SettingsRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	course, err := h.svc.UpdateSettings(c.Request.Context(), handlersv1.Caller(c), id, coursesvc.Settings{CategoryID: req.CategoryID, EnrollmentLimit: req.EnrollmentLimit})
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Course(course))
}

// View is GET /courses/{id} (owner or admin). It shares its path with the
// public outline (GET /courses/{slug}); the controller sends a UUID from a
// signed-in caller here.
func (h *Handler) View(c *gin.Context, id uuid.UUID) {
	v, err := h.svc.View(c.Request.Context(), handlersv1.Caller(c), id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	out := apiv1.OwnerViewResponse{Course: mappers.Course(v.Course), Prerequisites: v.Prerequisites, LastRequest: mappers.Request(v.LastRequest)}
	if v.Live != nil {
		live := mappers.Outline(*v.Live, true)
		out.Live = &live
	}
	if v.Draft != nil {
		draft := mappers.Outline(*v.Draft, true)
		out.Draft = &draft
	}
	if out.Prerequisites == nil {
		out.Prerequisites = []uuid.UUID{}
	}
	c.JSON(http.StatusOK, out)
}

// CreateDraft is POST /courses/{id}/draft.
func (h *Handler) CreateDraft(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	o, err := h.svc.CreateDraft(c.Request.Context(), handlersv1.Caller(c), id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, mappers.Outline(o, true))
}

// UpdateDraft is PATCH /courses/{id}/draft.
func (h *Handler) UpdateDraft(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var req apiv1.DraftRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	v, err := h.svc.UpdateDraft(c.Request.Context(), handlersv1.Caller(c), id, coursesvc.DraftMeta{Title: req.Title, Description: req.Description, Level: domain.Level(req.Level)})
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Version(v))
}

// AddModule is POST /courses/{id}/modules.
func (h *Handler) AddModule(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var req apiv1.ModuleRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	m, err := h.svc.AddModule(c.Request.Context(), handlersv1.Caller(c), id, req.Title, req.Position)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, mappers.Module(m))
}

// UpdateModule is PATCH /modules/{id}.
func (h *Handler) UpdateModule(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var req apiv1.ModulePatch
	if !httpx.BindJSON(c, &req) {
		return
	}
	m, err := h.svc.UpdateModule(c.Request.Context(), handlersv1.Caller(c), id, coursesvc.ModuleChange{Title: req.Title, Position: req.Position})
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Module(m))
}

// DeleteModule is DELETE /modules/{id}.
func (h *Handler) DeleteModule(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	if err := h.svc.DeleteModule(c.Request.Context(), handlersv1.Caller(c), id); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

// AddLesson is POST /modules/{id}/lessons.
func (h *Handler) AddLesson(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var req apiv1.LessonRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	l, err := h.svc.AddLesson(c.Request.Context(), handlersv1.Caller(c), id, coursesvc.NewLesson{
		Title: req.Title, ContentType: domain.ContentType(req.ContentType), Content: req.Content, AssetKey: req.AssetKey, Position: req.Position,
	})
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, mappers.Lesson(l))
}

// UpdateLesson is PATCH /lessons/{id}.
func (h *Handler) UpdateLesson(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var req apiv1.LessonPatch
	if !httpx.BindJSON(c, &req) {
		return
	}
	in := coursesvc.LessonChange{Title: req.Title, Content: req.Content, ModuleID: req.ModuleID, Position: req.Position}
	if req.ContentType != nil {
		t := domain.ContentType(*req.ContentType)
		in.ContentType = &t
	}
	if req.AssetKey != nil {
		if *req.AssetKey == "" {
			in.ClearAsset = true
		} else {
			in.AssetKey = req.AssetKey
		}
	}
	l, err := h.svc.UpdateLesson(c.Request.Context(), handlersv1.Caller(c), id, in)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Lesson(l))
}

// DeleteLesson is DELETE /lessons/{id}.
func (h *Handler) DeleteLesson(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	if err := h.svc.DeleteLesson(c.Request.Context(), handlersv1.Caller(c), id); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

// AddPrerequisite is POST /courses/{id}/prerequisites.
func (h *Handler) AddPrerequisite(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var req apiv1.PrerequisiteRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	if err := h.svc.AddPrerequisite(c.Request.Context(), handlersv1.Caller(c), id, req.PrerequisiteID); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"course_id": id, "prerequisite_id": req.PrerequisiteID})
}

// RemovePrerequisite is DELETE /courses/{id}/prerequisites/{prerequisiteId}.
func (h *Handler) RemovePrerequisite(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	pid, ok := handlersv1.PathID(c, "prerequisiteId")
	if !ok {
		return
	}
	if err := h.svc.RemovePrerequisite(c.Request.Context(), handlersv1.Caller(c), id, pid); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

// UploadURL is POST /assets/upload-url.
func (h *Handler) UploadURL(c *gin.Context) {
	var req apiv1.UploadURLRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	up, err := h.svc.CreateUploadURL(c.Request.Context(), h.store, handlersv1.Caller(c), coursesvc.UploadRequest{
		CourseID: req.CourseID, FileName: req.FileName, ContentType: req.ContentType, SizeBytes: req.Size,
	})
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, apiv1.UploadURLResponse{UploadURL: up.URL, Method: up.Method, Headers: up.Headers, AssetKey: up.AssetKey, ExpiresAt: up.ExpiresAt, MaxSizeBytes: up.MaxSizeBytes})
}

// Students is GET /courses/{id}/students.
func (h *Handler) Students(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var cur coursesvc.StudentCursor
	present, ok := handlersv1.DecodeCursor(c, &cur)
	if !ok {
		return
	}
	var after *coursesvc.StudentCursor
	if present {
		after = &cur
	}
	limit := handlersv1.Limit(c)
	list, err := h.svc.Students(c.Request.Context(), handlersv1.Caller(c), id, after, limit)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	out := apiv1.StudentPageResponse{Items: make([]apiv1.StudentResponse, 0, len(list))}
	for _, s := range list {
		out.Items = append(out.Items, mappers.Student(s))
	}
	if len(list) == limit {
		last := list[len(list)-1]
		out.NextCursor = handlersv1.EncodeCursor(coursesvc.StudentCursor{EnrolledAt: last.EnrolledAt, ID: last.EnrollmentID})
	}
	c.JSON(http.StatusOK, out)
}

// Changes is GET /courses/{id}/draft/changes.
func (h *Handler) Changes(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	ch, err := h.svc.Changes(c.Request.Context(), handlersv1.Caller(c), id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Changes(ch))
}

// Publish is POST /courses/{id}/publish[?confirm_removals=true]: 202 with the
// run (the running one on a second click).
func (h *Handler) Publish(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	started, err := h.svc.Publish(c.Request.Context(), handlersv1.Caller(c), id, c.Query("confirm_removals") == "true")
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	httpx.Accepted(c, coursePath(id)+"/publish-status", apiv1.PublishResponse{Status: coursesvc.StatusPublishing, WorkflowID: started.WorkflowID, AlreadyRunning: started.AlreadyRunning})
}

// PublishStatus is GET /courses/{id}/publish-status.
func (h *Handler) PublishStatus(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	st, err := h.svc.Status(c.Request.Context(), handlersv1.Caller(c), id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, apiv1.PublishStatusResponse{Status: st.Status, StartedAt: st.StartedAt, FailedStep: st.Step, Reason: st.Reason})
}

// SetEnrollment is PUT /courses/{id}/enrollment.
func (h *Handler) SetEnrollment(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	var req apiv1.EnrollmentSwitchRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	course, err := h.svc.SetEnrollmentOpen(c.Request.Context(), handlersv1.Caller(c), id, *req.Open)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Course(course))
}

// Archive is POST /courses/{id}/archive: 202 archiving.
func (h *Handler) Archive(c *gin.Context) {
	h.lifecycle(c, false)
}

// Delete is DELETE /courses/{id}: 202 deleting; 409 while another course lists
// it as a prerequisite.
func (h *Handler) Delete(c *gin.Context) {
	h.lifecycle(c, true)
}

func (h *Handler) lifecycle(c *gin.Context, del bool) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	run := h.svc.Archive
	status := "archiving"
	if del {
		run, status = h.svc.Delete, "deleting"
	}
	started, err := run(c.Request.Context(), handlersv1.Caller(c), id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	httpx.Accepted(c, coursePath(id), apiv1.LifecycleResponse{Status: status, WorkflowID: started.WorkflowID, AlreadyRunning: started.AlreadyRunning})
}

// coursePath is the owner's view, the status read of archive, delete and
// unarchive.
func coursePath(id uuid.UUID) string { return "/api/v1/courses/" + id.String() }

// Unarchive is POST /courses/{id}/unarchive: 202 unarchiving with the run's
// id and Location GET /courses/{id} (course.archived turns false; a refusal is
// last_request). 404, 409 lifecycle_running and 409 not_archived at once.
func (h *Handler) Unarchive(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	started, err := h.svc.Unarchive(c.Request.Context(), handlersv1.Caller(c), id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	httpx.Accepted(c, coursePath(id), apiv1.LifecycleResponse{Status: "unarchiving", WorkflowID: started.WorkflowID})
}

// Package user holds the HTTP handlers of /me and /admin/users.
package user

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/identity/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/mappers"
	userrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/user"
	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	libauth "github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Handler serves /me and /admin/users.
type Handler struct{ svc *usersvc.Service }

// NewHandler returns the handlers.
func NewHandler(svc *usersvc.Service) *Handler { return &Handler{svc: svc} }

func (h *Handler) Me(c *gin.Context) {
	id, _ := libauth.FromContext(c.Request.Context())
	u, err := h.svc.Me(c.Request.Context(), id.UserID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.User(u))
}

// List is GET /admin/users?q=&cursor=&limit=: the ids the frontend's promote
// and demote buttons send.
func (h *Handler) List(c *gin.Context) {
	f := userrepo.ListFilter{Query: c.Query("q")}
	if len(f.Query) > 200 {
		httpx.Fail(c, apperrors.ErrValidation)
		return
	}
	n, _ := strconv.Atoi(c.Query("limit"))
	f.Limit = httpx.ClampLimit(n)
	if raw := c.Query("cursor"); raw != "" {
		cur, err := httpx.DecodeCursor(raw)
		id, perr := uuid.Parse(cur.ID)
		if err != nil || perr != nil {
			httpx.Fail(c, apperrors.ErrValidation)
			return
		}
		f.After = &id
	}
	users, err := h.svc.List(c.Request.Context(), f)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	resp := apiv1.UserListResponse{Items: make([]apiv1.UserResponse, 0, len(users))}
	for _, u := range users {
		resp.Items = append(resp.Items, mappers.User(u))
	}
	if len(users) == f.Limit {
		next, _ := httpx.EncodeCursor(httpx.Cursor{ID: users[len(users)-1].ID.String()})
		resp.NextCursor = next
	}
	c.JSON(http.StatusOK, resp)
}

// ChangeRole is PATCH /admin/users/{id}/role.
func (h *Handler) ChangeRole(c *gin.Context) {
	target, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	var req apiv1.ChangeRoleRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	caller, _ := libauth.FromContext(c.Request.Context())
	rc, err := h.svc.ChangeRole(c.Request.Context(), uuid.New(), caller.UserID, target, domain.Role(req.Role), domain.Status(req.Status))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	if !rc.Started {
		// Nothing to change, no workflow: the user as they are.
		c.JSON(http.StatusOK, mappers.User(rc.User))
		return
	}
	httpx.Accepted(c, roleChangePath(target, rc.RequestID), apiv1.RoleChangeAcceptedResponse{UserID: target, RequestID: rc.RequestID, Status: usersvc.RequestPending})
}

func roleChangePath(target, requestID uuid.UUID) string {
	return "/api/v1/admin/users/" + target.String() + "/role-changes/" + requestID.String()
}

// RoleChangeStatus is GET /admin/users/{id}/role-changes/{requestId}, the
// status read of ChangeRole: 200 pending, completed (with the user's role and
// status now), rejected (reason) or failed; 404 for a request that is not a
// role change of that user.
func (h *Handler) RoleChangeStatus(c *gin.Context) {
	target, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	requestID, err := uuid.Parse(c.Param("requestId"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	v, err := h.svc.RoleChangeStatus(c.Request.Context(), target, requestID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	out := apiv1.RoleChangeStatusResponse{UserID: target, RequestID: requestID, Status: v.State, Reason: v.Reason, Message: v.Message}
	if v.State == usersvc.RequestCompleted || v.State == usersvc.RequestFailed {
		out.Role, out.UserStatus = string(v.User.Role), string(v.User.Status)
	}
	c.JSON(http.StatusOK, out)
}

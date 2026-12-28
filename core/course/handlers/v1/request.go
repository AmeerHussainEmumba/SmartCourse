// Package v1 holds helpers shared by course's HTTP handlers: the caller, path
// ids, limits and opaque cursors.
package v1

import (
	"encoding/base64"
	"encoding/json"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Caller is the signed-in caller (the route runs Authenticator.Require).
func Caller(c *gin.Context) coursesvc.Caller {
	id, _ := auth.FromContext(c.Request.Context())
	return coursesvc.Caller{UserID: id.UserID, Admin: id.Role == "admin"}
}

// PathID parses a path id; a malformed one answers 400 and returns false.
func PathID(c *gin.Context, name string) (uuid.UUID, bool) {
	id, err := uuid.Parse(c.Param(name))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return uuid.Nil, false
	}
	return id, true
}

// Limit reads ?limit (20 by default, at most 100).
func Limit(c *gin.Context) int {
	n, _ := strconv.Atoi(c.Query("limit"))
	return httpx.ClampLimit(n)
}

// EncodeCursor makes an opaque cursor from v.
func EncodeCursor(v any) string {
	b, _ := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(b)
}

// DecodeCursor reads ?cursor into v. It returns false (after answering 400)
// for a malformed cursor, and true with v untouched when there is none.
func DecodeCursor(c *gin.Context, v any) (present, ok bool) {
	raw := c.Query("cursor")
	if raw == "" {
		return false, true
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil || json.Unmarshal(b, v) != nil {
		httpx.Fail(c, apperrors.ErrValidation)
		return false, false
	}
	return true, true
}

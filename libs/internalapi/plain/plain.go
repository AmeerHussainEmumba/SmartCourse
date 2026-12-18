// Package plain serves read-only or self-contained internal API steps without
// the workflow machinery: the token check and a JSON handler whose answer has
// the shape the orchestrator's client reads ({"Result": ...}). It does not
// link the Temporal SDK, so a service whose steps need no stored result (the
// stats check's reads on analytics and notification) stays small. Steps that
// change data and must answer a retry with the first result use package
// server.
package plain

import (
	"bytes"
	"context"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/token"
)

// RequireToken checks the request-bound service token: a bad or missing one is
// 401 before the handler runs.
func RequireToken(v *token.Verifier) gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.GetHeader("Authorization")
		const p = "Bearer "
		if len(h) <= len(p) || h[:len(p)] != p {
			httpx.Fail(c, apperrors.ErrUnauthorized)
			return
		}
		// The token is bound to this request: read the body (already capped by the
		// listener's body limit), hash it, and put it back for the handler.
		var body []byte
		if c.Request.Body != nil {
			b, err := io.ReadAll(c.Request.Body)
			if err != nil {
				httpx.Fail(c, apperrors.ErrUnauthorized)
				return
			}
			body = b
			c.Request.Body = io.NopCloser(bytes.NewReader(b))
		}
		if _, err := v.Verify(h[len(p):], token.Binding{Method: c.Request.Method, Path: c.Request.URL.Path, Body: body}); err != nil {
			httpx.Fail(c, apperrors.ErrUnauthorized)
			return
		}
		c.Next()
	}
}

// Handle adapts fn to a handler: the JSON body is decoded into In (an empty
// body is the zero In), fn runs, and its result is answered as {"Result": out}.
// An AppError keeps its status and code; anything else is a 500 without its
// text (the client retries it).
func Handle[In, Out any](fn func(ctx context.Context, in In) (Out, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		var in In
		if c.Request.ContentLength != 0 {
			if err := c.ShouldBindJSON(&in); err != nil && err != io.EOF {
				httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
				return
			}
		}
		out, err := fn(c.Request.Context(), in)
		if err != nil {
			httpx.Fail(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"Result": out})
	}
}

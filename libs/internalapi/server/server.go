// Package server is the service side of internalapi: a middleware that checks
// the service token, and Handle, which turns a business step into an HTTP handler
// that runs it under the identity of the calling activity.
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// RequireToken refuses every request that does not carry a valid service token
// for this service. The answer never says why.
func RequireToken(v *internalapi.Verifier) gin.HandlerFunc {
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
		// The flow identity and actor headers are bound too, so Handle may trust them.
		if _, err := v.Verify(h[len(p):], internalapi.BindingOf(c.Request, body)); err != nil {
			httpx.Fail(c, apperrors.ErrUnauthorized)
			return
		}
		c.Next()
	}
}

// StepFailed marks a failure of a step that the workflow may record: reason is a
// fixed-vocabulary text and failureType the Temporal error type the caller turns
// it into. The answer is 422 step_failed, which the client maps to a retryable
// ApplicationError (the activities' behaviour before they moved behind HTTP).
type StepFailed struct {
	Reason      string
	FailureType string
}

func (e *StepFailed) Error() string { return "step failed: " + e.Reason }

// Handle adapts a business step to a handler: it decodes the JSON body into In,
// builds the step.Flow from the identity headers (so step.Run's
// transaction, stored result and lock stay inside the service), restores the
// actor and the trace context, runs fn and writes its result as JSON (200). An
// *apperrors.AppError below 500 is written as its status and code (the client
// turns it into a non-retryable rejection); a *StepFailed as 422; anything else as
// 500 without its text.
func Handle[In, Out any](fn func(ctx context.Context, f step.Flow, in In) (Out, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := internalapi.Identity{
			WorkflowID: c.GetHeader(internalapi.HeaderWorkflowID),
			RunID:      c.GetHeader(internalapi.HeaderRunID),
			ActivityID: c.GetHeader(internalapi.HeaderActivityID),
			Step:       c.GetHeader(internalapi.HeaderStep),
		}
		if !id.Valid() {
			httpx.Fail(c, apperrors.ErrValidation.Wrap(errors.New("the flow identity headers are required")))
			return
		}
		var in In
		if !httpx.BindJSON(c, &in) {
			return
		}
		ctx := otel.GetTextMapPropagator().Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))
		if raw := c.GetHeader(internalapi.HeaderActor); raw != "" {
			if actor, err := uuid.Parse(raw); err == nil {
				ctx = eventflow.WithActor(ctx, actor)
			}
		}
		out, err := fn(ctx, step.Flow{Key: id.Key(), WorkflowID: id.WorkflowID, Step: id.Step}, in)
		if err != nil {
			fail(c, err)
			return
		}
		c.JSON(http.StatusOK, out)
	}
}

func fail(c *gin.Context, err error) {
	var sf *StepFailed
	if errors.As(err, &sf) {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
			"code": internalapi.CodeStepFailed, "message": sf.Reason,
			"details": gin.H{"failure_type": sf.FailureType},
		})
		return
	}
	var ae *apperrors.AppError
	if errors.As(err, &ae) && reservedStatus(ae.HTTPStatus) {
		// 401, 403, 408, 423, 425 and 429 mean something to the client about the
		// call itself (a key problem, "try later"). A step refusing for a business
		// reason with one of them would be retried forever or raise a false key
		// alert, so it is answered as a final 409 with its own code. The step's own
		// status rides along (original_status) so the client restores it.
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{
			"code": ae.Code, "message": ae.Message, "details": ae.Details,
			internalapi.FieldOriginalStatus: ae.HTTPStatus,
		})
		return
	}
	httpx.Fail(c, err) // an AppError keeps its status and code; anything else is a 500 without its text
}

// reservedStatus reports the statuses the internal-API client reads as about the
// transport, not the business step.
func reservedStatus(s int) bool {
	switch s {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout,
		http.StatusLocked, http.StatusTooEarly, http.StatusTooManyRequests:
		return true
	}
	return false
}

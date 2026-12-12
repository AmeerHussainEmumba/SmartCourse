package eventflow

import (
	"errors"

	"go.temporal.io/sdk/temporal"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// AppErrorType is the ApplicationError type that carries a rejection of the
// request across Temporal: the HTTP status, code and message of an AppError.
const AppErrorType = "RequestRejected"

// Fail is how an activity returns an error. A rejection of the request (an
// *AppError below 500: "course full", "not found", a validation failure) becomes
// a non-retryable ApplicationError carrying its status, code and message, so the
// workflow ends at once and the handler can answer exactly as it did before
// workflows. Anything else (a database error, a 5xx AppError) is returned as is,
// which Temporal retries.
func Fail(err error) error {
	var ae *apperrors.AppError
	if errors.As(err, &ae) && ae.HTTPStatus < 500 {
		return temporal.NewNonRetryableApplicationError(ae.Message, AppErrorType, nil, ae.HTTPStatus, ae.Code)
	}
	return err
}

// Decode turns an error that ended a workflow back into what the handler should
// answer: the rejection an activity returned through Fail becomes the same
// *AppError, and anything else (Temporal unreachable, a deadline, a failure that
// is not a rejection) becomes a 503, because the outcome of the change is then
// unknown and the caller may simply try again.
func Decode(err error) error {
	if err == nil {
		return nil
	}
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.Type() == AppErrorType {
		var status int
		var code string
		if appErr.Details(&status, &code) == nil && status > 0 && code != "" {
			return apperrors.New(status, code, appErr.Message())
		}
	}
	return apperrors.ErrUnavailable.Wrap(err)
}

// IsRejection reports whether err is the ApplicationError an activity returned
// through Fail: the request was refused (a 4xx), as opposed to the change failing.
func IsRejection(err error) bool {
	var appErr *temporal.ApplicationError
	return errors.As(err, &appErr) && appErr.Type() == AppErrorType
}

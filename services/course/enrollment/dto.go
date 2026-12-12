package enrollment

type EnrollRequest struct {
	CourseID string `json:"course_id" binding:"required,uuid"`
}

type EnrollmentResponse struct {
	ID          string  `json:"id"`
	CourseID    string  `json:"course_id"`
	Status      string  `json:"status"`
	EnrolledAt  string  `json:"enrolled_at,omitempty"`
	WithdrawnAt *string `json:"withdrawn_at,omitempty"`
	// Code and Message are the refusal of a rejected enrollment (status
	// "rejected"): the stable error code and message the request would have
	// answered with before enrollment became asynchronous.
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

func toEnrollmentResponse(e *Enrollment) EnrollmentResponse {
	resp := EnrollmentResponse{
		ID: e.ID.String(), CourseID: e.CourseID.String(), Status: string(e.Status),
		EnrolledAt: e.EnrolledAt.Format("2006-01-02T15:04:05Z07:00"),
	}
	if e.WithdrawnAt != nil {
		s := e.WithdrawnAt.Format("2006-01-02T15:04:05Z07:00")
		resp.WithdrawnAt = &s
	}
	return resp
}

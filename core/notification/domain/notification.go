// Package domain holds notification's business types: the kinds of mail, a
// delivery's key and its states.
package domain

import (
	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp"
)

// Kinds of mail (the template names).
const (
	KindWelcome           = "welcome"
	KindEnrollmentConfirm = "enrollment_confirmation"
	KindWithdrawn         = "withdrawn"
	KindCourseCompleted   = "course_completed"
	KindCoursePublished   = "course_published"
	KindCertificateIssued = "certificate_issued"
	KindPublishFailed     = "publish_failed"
)

// Delivery states.
const (
	StatusPending = "pending"
	StatusSent    = "sent"
	StatusFailed  = "failed"
)

// StatusActive is the recipient status that gets mail.
const StatusActive = "active"

// Key names a delivery: the event that caused it, its kind and its recipient.
type Key struct {
	EventID     uuid.UUID `json:"event_id"`
	Kind        string    `json:"kind"`
	RecipientID uuid.UUID `json:"recipient_id"`
}

// Recipient is a user's address.
type Recipient struct {
	UserID   uuid.UUID
	Email    string
	FullName string
	Status   string
}

// The mail transport.
type (
	Message  = smtp.Message
	Provider = smtp.Provider
)

// ErrPermanent marks a failure retrying cannot fix.
var ErrPermanent = smtp.ErrPermanent

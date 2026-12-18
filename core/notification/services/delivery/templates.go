package delivery

import (
	"bytes"
	"fmt"
	htmltemplate "html/template"
	"strings"
	texttemplate "text/template"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp/sanitize"
)

const (
	fallbackRecipientName = "there"
	fallbackCourseTitle   = "your course"
)

// TemplateData is everything a template may interpolate. Every field is
// untrusted (a user chose the name, an instructor chose the title); Render
// sanitises each one (DisplayName, SafeCourseTitle) before it is interpolated.
type TemplateData struct {
	Name        string
	CourseTitle string
	// WithdrawReason is self, removed, archived or deleted.
	WithdrawReason string
	// FailedActivity and Reason describe a failed publish (domain.KindPublishFailed
	// only). Both come from an activity's error text, so both are untrusted.
	FailedActivity string
	Reason         string
}

type tmpl struct {
	subject string // plain text; cleaned and encoded by the provider
	text    *texttemplate.Template
	html    *htmltemplate.Template
}

func newTmpl(subject, text, html string) tmpl {
	return tmpl{
		subject: subject,
		text:    texttemplate.Must(texttemplate.New("text").Parse(text)),
		html:    htmltemplate.Must(htmltemplate.New("html").Parse(html)),
	}
}

// The text templates use text/template and the HTML ones html/template, which
// escapes every interpolated value for its HTML context: a name like
// "<script>" is rendered inert in the HTML part. The plain-text part is not
// HTML, so it is left as typed; the provider is what guarantees header and
// line-ending safety (smtp.go).
var templates = map[string]tmpl{
	domain.KindWelcome: newTmpl(
		"Welcome to SmartCourse",
		"Hi {{.Name}},\n\nWelcome to SmartCourse. Your account is ready.\n",
		"<p>Hi {{.Name}},</p><p>Welcome to SmartCourse. Your account is ready.</p>",
	),
	domain.KindEnrollmentConfirm: newTmpl(
		"You are enrolled in {{SUBJECT_COURSE}}",
		"Hi {{.Name}},\n\nYou are now enrolled in {{.CourseTitle}}. Happy learning!\n",
		"<p>Hi {{.Name}},</p><p>You are now enrolled in <strong>{{.CourseTitle}}</strong>. Happy learning!</p>",
	),
	domain.KindCourseCompleted: newTmpl(
		"Congratulations on completing {{SUBJECT_COURSE}}",
		"Hi {{.Name}},\n\nCongratulations, you completed {{.CourseTitle}}.\n",
		"<p>Hi {{.Name}},</p><p>Congratulations, you completed <strong>{{.CourseTitle}}</strong>.</p>",
	),
	domain.KindCoursePublished: newTmpl(
		"{{SUBJECT_COURSE}} is now published",
		"Hi {{.Name}},\n\nYour course {{.CourseTitle}} is now published and open for enrollment.\n",
		"<p>Hi {{.Name}},</p><p>Your course <strong>{{.CourseTitle}}</strong> is now published and open for enrollment.</p>",
	),
	domain.KindWithdrawn: newTmpl(
		"You are no longer enrolled in {{SUBJECT_COURSE}}",
		"Hi {{.Name}},\n\n{{if eq .WithdrawReason \"removed\"}}The instructor removed you from {{.CourseTitle}}.{{else if eq .WithdrawReason \"archived\"}}{{.CourseTitle}} was archived, so your enrollment has ended.{{else if eq .WithdrawReason \"deleted\"}}{{.CourseTitle}} was deleted, so your enrollment has ended. Certificates you earned are kept.{{else}}You withdrew from {{.CourseTitle}}.{{end}} You may enroll again when the course is open.\n",
		"<p>Hi {{.Name}},</p><p>{{if eq .WithdrawReason \"removed\"}}The instructor removed you from <strong>{{.CourseTitle}}</strong>.{{else if eq .WithdrawReason \"archived\"}}<strong>{{.CourseTitle}}</strong> was archived, so your enrollment has ended.{{else if eq .WithdrawReason \"deleted\"}}<strong>{{.CourseTitle}}</strong> was deleted, so your enrollment has ended. Certificates you earned are kept.{{else}}You withdrew from <strong>{{.CourseTitle}}</strong>.{{end}} You may enroll again when the course is open.</p>",
	),
	domain.KindCertificateIssued: newTmpl(
		"Your certificate for {{SUBJECT_COURSE}}",
		"Hi {{.Name}},\n\nYour certificate for {{.CourseTitle}} has been issued. You can find it under your certificates in SmartCourse.\n",
		"<p>Hi {{.Name}},</p><p>Your certificate for <strong>{{.CourseTitle}}</strong> has been issued. You can find it under your certificates in SmartCourse.</p>",
	),
	domain.KindPublishFailed: newTmpl(
		"Publishing {{SUBJECT_COURSE}} failed",
		"Hi {{.Name}},\n\nPublishing {{.CourseTitle}} did not complete{{if .FailedActivity}} at step {{.FailedActivity}}{{end}}{{if .Reason}}: {{.Reason}}{{end}}.\n\nYour students are not affected: the version they see is unchanged. Fix the problem and publish again.\n",
		"<p>Hi {{.Name}},</p><p>Publishing <strong>{{.CourseTitle}}</strong> did not complete{{if .FailedActivity}} at step {{.FailedActivity}}{{end}}{{if .Reason}}: {{.Reason}}{{end}}.</p><p>Your students are not affected: the version they see is unchanged. Fix the problem and publish again.</p>",
	),
}

// Render builds the message content for kind. An unknown kind is a
// permanent error: retrying cannot make a template appear.
func Render(kind string, d TemplateData) (subject, text, html string, err error) {
	t, ok := templates[kind]
	if !ok {
		return "", "", "", fmt.Errorf("%w: no template for kind %q", domain.ErrPermanent, kind)
	}
	// Every user-controlled value is reduced to a conservative allowlist
	// first (sanitize.go, S-10): no URL, address, markup or control character
	// reaches a template, whatever the producer sent.
	d.Name = sanitize.DisplayName(d.Name)
	if d.Name == "" {
		d.Name = fallbackRecipientName
	}
	d.CourseTitle = sanitize.SafeCourseTitle(d.CourseTitle)
	if d.CourseTitle == "" {
		d.CourseTitle = fallbackCourseTitle
	}
	d.FailedActivity = sanitize.SafeActivity(d.FailedActivity)
	d.Reason = sanitize.SafeReason(d.Reason)
	switch d.WithdrawReason {
	case "self", "removed", "archived", "deleted":
	default:
		d.WithdrawReason = "self"
	}
	var tb, hb bytes.Buffer
	if err := t.text.Execute(&tb, d); err != nil {
		return "", "", "", fmt.Errorf("%w: render text: %v", domain.ErrPermanent, err)
	}
	if err := t.html.Execute(&hb, d); err != nil {
		return "", "", "", fmt.Errorf("%w: render html: %v", domain.ErrPermanent, err)
	}
	return strings.ReplaceAll(t.subject, "{{SUBJECT_COURSE}}", d.CourseTitle), tb.String(), hb.String(), nil
}

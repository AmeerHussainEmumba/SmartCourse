package linkmail_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp"
)

const (
	email = "victim@example.com"
	token = "raw-token-abc123"
)

func payload(t *testing.T) []byte {
	t.Helper()
	b, err := json.Marshal(mail.Link{Kind: mail.KindReset, Email: email, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func leaks(s string) bool { return strings.Contains(s, email) || strings.Contains(s, token) }

// A failed send returns an error without the token or the address (an SMTP
// refusal quotes the recipient); a transient one is retried, a permanent one
// discards the task (no archive copy) and still reaches the exhausted hook.
func TestSendLink_FailuresCarryNoSecret(t *testing.T) {
	for name, tc := range map[string]struct {
		err     error
		discard bool
	}{
		"transient": {fmt.Errorf("421 try later for <%s> link %s", email, token), false},
		"permanent": {fmt.Errorf("%w: 550 no such user <%s>", smtp.ErrPermanent, email), true},
	} {
		h := linkmail.SendLink(mail.SenderFunc(func(context.Context, mail.Link) error { return tc.err }))
		err := h(context.Background(), payload(t))
		if err == nil || leaks(err.Error()) {
			t.Fatalf("%s: error %v leaks the link", name, err)
		}
		if got := errors.Is(err, asynqx.ErrDiscard); got != tc.discard {
			t.Errorf("%s: discard = %v, want %v", name, got, tc.discard)
		}
	}
	h := linkmail.SendLink(mail.SenderFunc(func(context.Context, mail.Link) error { return nil }))
	if err := h(context.Background(), []byte(`{"Email":"`+email)); !errors.Is(err, asynqx.ErrDiscard) || leaks(err.Error()) {
		t.Errorf("undecodable payload: %v", err)
	}
}

// What is parked of a link mail that failed for good: its kind, nothing else.
func TestRedactAndScrub(t *testing.T) {
	got := string(linkmail.Redact(payload(t)))
	if got != `{"Kind":"reset","Redacted":true}` {
		t.Errorf("Redact = %s", got)
	}
	if got := string(linkmail.Redact([]byte("not json " + token))); leaks(got) {
		t.Errorf("Redact of a broken payload = %s", got)
	}
	if got := linkmail.Scrub(payload(t), "550 <"+email+"> "+token); leaks(got) || !strings.Contains(got, "[redacted]") {
		t.Errorf("Scrub = %q", got)
	}
}

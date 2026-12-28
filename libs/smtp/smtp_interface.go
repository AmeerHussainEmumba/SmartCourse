// Package smtp is the SMTP client both mail senders use (ADR-0014):
// notification-worker sends event mail and identity-worker sends the
// verification and reset links. It holds the Message, the Provider interface
// and Client, a pooled net/smtp provider; header values are cleaned by
// sanitize. It moved here from core/notification/clients/smtp because services
// may not import each other.
package smtp

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrPermanent marks a failure that retrying cannot fix (a rejected
// recipient, a malformed payload). The delivery handler returns it wrapped;
// the queue adapter should map it to "do not retry" (asynq.SkipRetry).
var ErrPermanent = errors.New("permanent delivery failure")

// Message is one outbound email, already rendered. Provider implementations
// own the wire format and must treat every field as untrusted text.
type Message struct {
	// ID is a stable identifier for this logical message (the delivery id).
	// SMTP puts it in Message-ID, so a rare duplicate send is recognisable.
	ID      string
	To      string // bare address
	ToName  string // display name, optional
	Subject string
	Text    string
	HTML    string // optional; sent as multipart/alternative when set

	// BeforeSend, when set, is called once the provider is ready to hand the
	// message over (a pool slot and a live connection in hand) and before the
	// first byte of it is sent. A non-nil error stops the send and is returned
	// unchanged. The caller uses it to re-check that the mail may still go:
	// a send can wait for a pool slot, and the recipient can be suspended or
	// deleted meanwhile.
	BeforeSend func(ctx context.Context) error
}

// Provider delivers one Message. A nil error means the provider accepted it.
// Errors wrapping ErrPermanent will not be retried; anything else will. A
// Provider must call msg.BeforeSend, when set, as late as it can before
// sending, and return its error unchanged.
type Provider interface {
	Send(ctx context.Context, msg Message) error
}

// ProviderFunc adapts a function to Provider (handy in tests).
type ProviderFunc func(ctx context.Context, msg Message) error

func (f ProviderFunc) Send(ctx context.Context, msg Message) error { return f(ctx, msg) }

// hasControl reports whether s contains any ASCII control character,
// including CR, LF, NUL and DEL: the raw material of header injection.
func hasControl(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0
}

// cleanLine makes untrusted text safe for a single header line: every
// control character (CR and LF included) becomes a space, then runs of
// whitespace collapse. It is applied to subjects and display names.
func cleanLine(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || r == 0x2028 || r == 0x2029 {
			return ' '
		}
		return r
	}, s)
	return strings.Join(strings.Fields(s), " ")
}

func (m Message) validate() error {
	if m.To == "" || hasControl(m.To) || strings.ContainsAny(m.To, "<>,;\" ") {
		return fmt.Errorf("%w: invalid recipient address", ErrPermanent)
	}
	if hasControl(m.ID) || strings.ContainsAny(m.ID, "<>@ ") {
		return fmt.Errorf("%w: invalid message id", ErrPermanent)
	}
	return nil
}

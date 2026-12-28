// Package linkmail is the queued job that sends a verification or reset link:
// identity-api queues it after the commit, identity-worker sends it. It is
// apart from the scheduled jobs so identity-api links only the queue client.
package linkmail

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp"
)

// TaskSendLink is the queued job that sends a link mail.
const TaskSendLink = "identity:send-link"

// linkRetention keeps a sent job's id in Redis, so a repeated enqueue of the
// same link (a retried request) sends nothing twice.
const linkRetention = time.Hour

// Enqueuer is what the API needs to queue a mail.
type Enqueuer interface {
	Enqueue(ctx context.Context, j asynqx.Job) (asynqx.Result, error)
}

// QueueLink queues the mail for l on the critical queue. Call it after the
// transaction that saved the link committed. The job id is derived from the
// token, so the same link is queued once.
//
// The payload carries the raw token (only its hash is in Postgres, so the worker
// could not rebuild it). It lives in the queues Redis, which is private, until
// the mail is sent, and the task is kept only as long as linkRetention.
func QueueLink(ctx context.Context, q Enqueuer, l mail.Link) error {
	body, err := json.Marshal(l)
	if err != nil {
		return err
	}
	sum := sha256.Sum256([]byte(l.Token))
	_, err = q.Enqueue(ctx, asynqx.Job{
		Type: TaskSendLink, Payload: body, Queue: asynqx.QueueCritical,
		ID: "link-" + hex.EncodeToString(sum[:16]), Retention: linkRetention, Timeout: 30 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("queue %s mail: %w", l.Kind, err)
	}
	return nil
}

// SendLink is the worker's handler of TaskSendLink. A permanent SMTP refusal
// (a bad address) is not retried.
//
// The raw token and the address must not outlive the job (zero privacy
// window), so a failure:
//   - never carries them: the error is scrubbed of both before it is returned,
//     logged or parked;
//   - ends, when it is the last attempt (or permanent), with asynqx.ErrDiscard: the
//     task is deleted, not kept in Asynq's archive, and the dead-letter sink
//     parks only Redact's copy.
//
// identity-worker registers it with asynqx.Servers.RegisterSensitive, so a
// panic or a timeout on the last attempt is discarded the same way. A lease
// expiry (worker killed, Redis lost longer than the lease) or a
// CancelProcessing can still let Asynq archive the task without this
// handler; identity-worker's identity:sweep-archived-links job deletes it
// within about a minute.
func SendLink(sender mail.Sender) func(ctx context.Context, payload []byte) error {
	return func(ctx context.Context, payload []byte) error {
		var l mail.Link
		if err := json.Unmarshal(payload, &l); err != nil {
			return fmt.Errorf("%w: decode link mail: %s", asynqx.ErrDiscard, scrubJSONError(err))
		}
		err := sender.Send(ctx, l)
		if err == nil {
			return nil
		}
		msg := Scrub(payload, err.Error())
		meta, inQueue := asynqx.MetaFrom(ctx)
		if errors.Is(err, smtp.ErrPermanent) || (inQueue && meta.Retried >= meta.MaxRetry) {
			return fmt.Errorf("%w: send %s link: %s", asynqx.ErrDiscard, l.Kind, msg)
		}
		return fmt.Errorf("send %s link: %s", l.Kind, msg)
	}
}

// redacted is what stays of a link mail once it failed for good: its kind.
type redacted struct {
	Kind     mail.Kind
	Redacted bool
}

// Redact returns the payload of a send-link job without the token and the
// address, for the failed-event record: {"Kind":"verify","Redacted":true}. A
// payload that does not decode keeps nothing.
func Redact(payload []byte) []byte {
	var l mail.Link
	_ = json.Unmarshal(payload, &l)
	out, _ := json.Marshal(redacted{Kind: l.Kind, Redacted: true})
	return out
}

// Scrub removes the token and the address of payload's link from msg (an SMTP
// refusal names the recipient).
func Scrub(payload []byte, msg string) string {
	var l mail.Link
	if json.Unmarshal(payload, &l) != nil {
		return msg
	}
	for _, secret := range []string{l.Token, l.Email} {
		if secret != "" {
			msg = strings.ReplaceAll(msg, secret, "[redacted]")
		}
	}
	return msg
}

// scrubJSONError keeps a decode error's type, never the bytes it quotes.
func scrubJSONError(err error) string {
	return fmt.Sprintf("%T", err)
}

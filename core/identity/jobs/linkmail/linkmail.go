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
func SendLink(sender mail.Sender) func(ctx context.Context, payload []byte) error {
	return func(ctx context.Context, payload []byte) error {
		var l mail.Link
		if err := json.Unmarshal(payload, &l); err != nil {
			return fmt.Errorf("%w: decode link mail: %v", asynqx.SkipRetry, err)
		}
		if err := sender.Send(ctx, l); err != nil {
			if errors.Is(err, smtp.ErrPermanent) {
				return fmt.Errorf("%w: %v", asynqx.SkipRetry, err)
			}
			return err
		}
		return nil
	}
}

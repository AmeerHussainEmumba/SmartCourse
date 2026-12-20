package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"time"
)

// mailpit reads the local stack's Mailpit API: the signup link (identity-worker
// mails it) and, for the sampled probes, the notification mails that close an
// event's path (Temporal -> Kafka -> notification-worker -> SMTP).
type mailpit struct {
	base string
	http *http.Client
	poll time.Duration
}

func newMailpit(base string, poll time.Duration) *mailpit {
	return &mailpit{base: base, http: &http.Client{Timeout: 10 * time.Second, Transport: sharedTransport}, poll: poll}
}

type mailList struct {
	Messages []struct {
		ID string `json:"ID"`
	} `json:"messages"`
}

func (m *mailpit) getJSON(ctx context.Context, u string, into any) error {
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := m.http.Do(r)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("mailpit GET: HTTP %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(into)
}

// waitFor polls until a mail to `to` whose subject contains `subject` exists,
// and returns its id.
func (m *mailpit) waitFor(ctx context.Context, to, subject string, wait time.Duration) (string, error) {
	q := url.QueryEscape(fmt.Sprintf("to:%q subject:%q", to, subject))
	deadline := time.Now().Add(wait)
	for {
		var l mailList
		if err := m.getJSON(ctx, m.base+"/api/v1/search?limit=1&query="+q, &l); err == nil && len(l.Messages) > 0 {
			return l.Messages[0].ID, nil
		}
		if time.Now().After(deadline) {
			return "", fail("mail_timeout", "no mail %q to %s within %s", subject, to, wait)
		}
		if err := sleepCtx(ctx, m.poll); err != nil {
			return "", err
		}
	}
}

var linkToken = regexp.MustCompile(`token=([A-Za-z0-9_%-]+)`)

// signupToken waits for the verification mail and returns its link's token.
func (m *mailpit) signupToken(ctx context.Context, to string, wait time.Duration) (string, error) {
	id, err := m.waitFor(ctx, to, "Confirm your SmartCourse account", wait)
	if err != nil {
		return "", err
	}
	var msg struct {
		Text string `json:"Text"`
	}
	if err := m.getJSON(ctx, m.base+"/api/v1/message/"+id, &msg); err != nil {
		return "", err
	}
	mm := linkToken.FindStringSubmatch(msg.Text)
	if mm == nil {
		return "", fail("mail_no_link", "no link in the verification mail")
	}
	return url.QueryUnescape(mm[1])
}

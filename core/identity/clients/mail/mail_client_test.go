package mail_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp"
)

// What this file checks: each kind of link becomes one mail to the address
// with the frontend page for that kind and the token query-escaped; an
// unknown kind sends nothing; the provider's error is returned unchanged.

func TestSMTPSender_RendersEachKindOfLink(t *testing.T) {
	cases := []struct {
		kind               mail.Kind
		path, subject, ttl string
	}{
		{mail.KindVerify, "/verify-email", "Confirm your SmartCourse account", "within 1 day"},
		{mail.KindReset, "/reset-password", "Reset your SmartCourse password", "within 1 hour"},
	}
	for _, tc := range cases {
		t.Run(string(tc.kind), func(t *testing.T) {
			var got []smtp.Message
			s := mail.NewSMTPSender(smtp.ProviderFunc(func(_ context.Context, m smtp.Message) error {
				got = append(got, m)
				return nil
			}), "https://app.example")
			require.NoError(t, s.Send(context.Background(), mail.Link{Kind: tc.kind, Email: "a@b.c", Token: "t/k+n=1&x"}))
			require.Len(t, got, 1)
			require.Equal(t, "a@b.c", got[0].To)
			require.Equal(t, tc.subject, got[0].Subject)
			require.Contains(t, got[0].Text, "https://app.example"+tc.path+"?token=t%2Fk%2Bn%3D1%26x", "the token is query-escaped")
			require.Contains(t, got[0].Text, tc.ttl)
			require.False(t, strings.Contains(got[0].Text, "%!"), "no formatting artefact")
		})
	}
}

func TestSMTPSender_AnUnknownKindSendsNothing(t *testing.T) {
	sent := 0
	s := mail.NewSMTPSender(smtp.ProviderFunc(func(context.Context, smtp.Message) error { sent++; return nil }), "https://x")
	err := s.Send(context.Background(), mail.Link{Kind: "welcome", Email: "a@b.c", Token: "t"})
	require.ErrorContains(t, err, `unknown kind "welcome"`)
	require.Zero(t, sent)
}

func TestSMTPSender_ReturnsTheProviderError(t *testing.T) {
	perm := errors.Join(smtp.ErrPermanent, errors.New("550 no such user"))
	s := mail.NewSMTPSender(smtp.ProviderFunc(func(context.Context, smtp.Message) error { return perm }), "https://x")
	err := s.Send(context.Background(), mail.Link{Kind: mail.KindReset, Email: "a@b.c", Token: "t"})
	require.ErrorIs(t, err, smtp.ErrPermanent, "a permanent refusal stays recognisable for the job")
}

func TestSenderFunc_CallsTheFunction(t *testing.T) {
	var got mail.Link
	var s mail.Sender = mail.SenderFunc(func(_ context.Context, l mail.Link) error { got = l; return errors.New("x") })
	require.EqualError(t, s.Send(context.Background(), mail.Link{Kind: mail.KindVerify, Token: "a"}), "x")
	require.Equal(t, "a", got.Token)
}

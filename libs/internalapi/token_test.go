package internalapi

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var (
	keyA = []byte("0123456789abcdef0123456789abcdef")
	keyB = []byte("fedcba9876543210fedcba9876543210")
)

func ring(id string, key []byte, prev map[string][]byte) KeyRing {
	return KeyRing{CurrentID: id, Current: key, Previous: prev}
}

func pair(t *testing.T) (*Signer, *Verifier) {
	t.Helper()
	s, err := NewSigner("orchestrator", map[string]KeyRing{"course": ring("k1", keyA, nil)}, 0)
	require.NoError(t, err)
	v, err := NewVerifier("course", ring("k1", keyA, nil), "orchestrator")
	require.NoError(t, err)
	return s, v
}

func TestToken_RoundTrip(t *testing.T) {
	s, v := pair(t)
	c, err := v.Verify(s.Token("course", bind), bind)
	require.NoError(t, err)
	require.Equal(t, "orchestrator", c.Issuer)
	require.Equal(t, "course", c.Audience)
}

// A token made for another service is refused: a leaked token for one service
// opens nothing else.
func TestToken_WrongAudienceIsRefused(t *testing.T) {
	_, v := pair(t)
	// Even signed with the course key, a token for identity is not for course.
	s, err := NewSigner("orchestrator", map[string]KeyRing{"identity": ring("k1", keyA, nil)}, 0)
	require.NoError(t, err)
	_, err = v.Verify(s.Token("identity", bind), bind)
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestToken_ExpiredAndFutureTokensAreRefused(t *testing.T) {
	s, v := pair(t)
	now := time.Now()
	s.now = func() time.Time { return now.Add(-2 * time.Minute) } // lived 1 minute, expired 1 minute ago
	_, err := v.Verify(s.Token("course", bind), bind)
	require.ErrorIs(t, err, ErrUnauthorized)
	s.now = func() time.Time { return now.Add(time.Hour) } // issued in the future
	_, err = v.Verify(s.Token("course", bind), bind)
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestToken_LifetimeIsCapped(t *testing.T) {
	_, err := NewSigner("orchestrator", map[string]KeyRing{"course": ring("k1", keyA, nil)}, time.Hour)
	require.Error(t, err)
}

func TestToken_TamperedPartsAreRefused(t *testing.T) {
	s, v := pair(t)
	parts := strings.Split(s.Token("course", bind), ".")
	other, _ := NewSigner("orchestrator", map[string]KeyRing{"course": ring("k1", keyA, nil)}, 4*time.Minute)
	otherParts := strings.Split(other.Token("course", bind), ".")
	for name, tok := range map[string]string{
		"payload swapped": parts[0] + "." + otherParts[1] + "." + parts[2],
		"signature cut":   parts[0] + "." + parts[1] + "." + parts[2][:10],
		"no signature":    parts[0] + "." + parts[1] + ".",
		"two parts":       parts[0] + "." + parts[1],
		"empty":           "",
		"garbage":         "a.b.c",
	} {
		_, err := v.Verify(tok, bind)
		require.ErrorIs(t, err, ErrUnauthorized, name)
	}
}

func TestToken_WrongKeyAndUnknownKeyIDAreRefusedAlike(t *testing.T) {
	_, v := pair(t)
	wrongKey, _ := NewSigner("orchestrator", map[string]KeyRing{"course": ring("k1", keyB, nil)}, 0)
	unknownID, _ := NewSigner("orchestrator", map[string]KeyRing{"course": ring("k9", keyA, nil)}, 0)
	e1 := func() error { _, err := v.Verify(wrongKey.Token("course", bind), bind); return err }()
	e2 := func() error { _, err := v.Verify(unknownID.Token("course", bind), bind); return err }()
	require.ErrorIs(t, e1, ErrUnauthorized)
	require.Equal(t, e1.Error(), e2.Error(), "the error must not say which part was wrong")
}

// Rotation: the verifier keeps the old key, so tokens signed before the change
// still pass and the signer moves to the new key without a window of refusals.
func TestToken_Rotation(t *testing.T) {
	oldSigner, _ := NewSigner("orchestrator", map[string]KeyRing{"course": ring("k1", keyA, nil)}, 0)
	newSigner, _ := NewSigner("orchestrator", map[string]KeyRing{"course": ring("k2", keyB, nil)}, 0)
	v, err := NewVerifier("course", ring("k2", keyB, map[string][]byte{"k1": keyA}), "orchestrator")
	require.NoError(t, err)
	_, err = v.Verify(oldSigner.Token("course", bind), bind)
	require.NoError(t, err)
	_, err = v.Verify(newSigner.Token("course", bind), bind)
	require.NoError(t, err)
	retired, _ := NewVerifier("course", ring("k2", keyB, nil), "orchestrator")
	_, err = retired.Verify(oldSigner.Token("course", bind), bind)
	require.ErrorIs(t, err, ErrUnauthorized, "a key that is no longer configured verifies nothing")
}

func TestKeyRing_ShortOrMalformedKeysAreRejected(t *testing.T) {
	_, err := NewSigner("o", map[string]KeyRing{"course": ring("k1", []byte("short"), nil)}, 0)
	require.Error(t, err)
	_, err = NewSigner("o", map[string]KeyRing{"course": ring("", keyA, nil)}, 0)
	require.Error(t, err)
	_, err = NewSigner("o", map[string]KeyRing{"course": ring("k.1", keyA, nil)}, 0)
	require.Error(t, err)
	_, err = NewSigner("o", map[string]KeyRing{"course": ring("k 1", keyA, nil)}, 0)
	require.Error(t, err)
	_, err = NewVerifier("course", ring("k1", keyA, map[string][]byte{"k.0": keyB}), "orchestrator")
	require.Error(t, err)
	_, err = NewVerifier("course", ring("k1", keyA, map[string][]byte{"k0": []byte("x")}), "orchestrator")
	require.Error(t, err)
	_, err = NewSigner("", map[string]KeyRing{"course": ring("k1", keyA, nil)}, 0)
	require.Error(t, err)
	_, err = NewVerifier("", ring("k1", keyA, nil), "orchestrator")
	require.Error(t, err)
}

// Each service has its own key: the token the orchestrator makes for identity is
// signed with identity's key, so course (holding only its own) refuses it even
// with the audience forged.
func TestToken_EachServiceHasItsOwnKey(t *testing.T) {
	s, err := NewSigner("orchestrator", map[string]KeyRing{"course": ring("k1", keyA, nil), "identity": ring("k1", keyB, nil)}, 0)
	require.NoError(t, err)
	course, _ := NewVerifier("course", ring("k1", keyA, nil), "orchestrator")
	identity, _ := NewVerifier("identity", ring("k1", keyB, nil), "orchestrator")
	_, err = course.Verify(s.Token("course", bind), bind)
	require.NoError(t, err)
	_, err = identity.Verify(s.Token("identity", bind), bind)
	require.NoError(t, err)
	// A well-formed course token (every claim right) signed with identity's key:
	// only the key is wrong, so the refusal is the key's doing. The same claims
	// signed with course's key pass, which proves the forgery is otherwise valid.
	forged, _ := json.Marshal(Claims{
		Version: claimsVersion, Issuer: "orchestrator", Audience: "course",
		IssuedAt: time.Now().Unix(), Expires: time.Now().Add(time.Minute).Unix(),
		Method: bind.Method, Path: bind.Path, BodyHash: bind.hash(),
		WorkflowID: bind.Flow.WorkflowID, RunID: bind.Flow.RunID, ActivityID: bind.Flow.ActivityID, Step: bind.Flow.Step,
		Actor: bind.Actor,
	})
	signed := "k1." + b64.EncodeToString(forged)
	_, err = course.Verify(signed+"."+b64.EncodeToString(mac(keyB, signed)), bind)
	require.ErrorIs(t, err, ErrUnauthorized, "signed with identity's key")
	_, err = course.Verify(signed+"."+b64.EncodeToString(mac(keyA, signed)), bind)
	require.NoError(t, err, "the same claims with course's key are valid")
	require.Empty(t, s.Token("analytics", bind), "no key, no token")
}

// The issuer is checked: a token signed with the right key by a service that is
// not allowed to call is refused.
func TestToken_IssuerNotAllowedIsRefused(t *testing.T) {
	s, err := NewSigner("analytics", map[string]KeyRing{"course": ring("k1", keyA, nil)}, 0)
	require.NoError(t, err)
	_, v := pair(t)
	_, err = v.Verify(s.Token("course", bind), bind)
	require.ErrorIs(t, err, ErrUnauthorized)
	_, err = NewVerifier("course", ring("k1", keyA, nil))
	require.Error(t, err, "a verifier with no allowed issuer is refused")
}

var bind = Binding{
	Method: "POST", Path: "/internal/v1/x", Body: []byte(`{"a":1}`),
	Flow:  Identity{WorkflowID: "wf", RunID: "run", ActivityID: "7", Step: "Enroll"},
	Actor: "0b7e1c52-6a43-4d0c-9a57-2f4f1f0d1e11",
}

// A token authorizes the one request it was made for: another method, path,
// body, flow identity or actor is refused, so a captured token cannot be
// replayed elsewhere, as another activity run (which would run the step again)
// or on behalf of someone else.
func TestToken_IsBoundToItsRequest(t *testing.T) {
	s, v := pair(t)
	tok := s.Token("course", bind)
	_, err := v.Verify(tok, bind)
	require.NoError(t, err)
	for name, b := range map[string]Binding{
		"method": {Method: "GET", Path: bind.Path, Body: bind.Body, Flow: bind.Flow, Actor: bind.Actor},
		"path":   {Method: bind.Method, Path: "/internal/v1/other", Body: bind.Body, Flow: bind.Flow, Actor: bind.Actor},
		"body":   {Method: bind.Method, Path: bind.Path, Body: []byte(`{"a":2}`), Flow: bind.Flow, Actor: bind.Actor},
	} {
		_, err := v.Verify(tok, b)
		require.ErrorIs(t, err, ErrUnauthorized, name)
	}
	flow := func(f func(*Identity)) Binding { b := bind; f(&b.Flow); return b }
	for name, b := range map[string]Binding{
		"workflow id": flow(func(i *Identity) { i.WorkflowID = "wf2" }),
		"run id":      flow(func(i *Identity) { i.RunID = "run2" }),
		"activity id": flow(func(i *Identity) { i.ActivityID = "8" }),
		"step":        flow(func(i *Identity) { i.Step = "Unenroll" }),
		"actor":       {Method: bind.Method, Path: bind.Path, Body: bind.Body, Flow: bind.Flow, Actor: "6f1d1c3e-0000-4000-8000-000000000000"},
		"no actor":    {Method: bind.Method, Path: bind.Path, Body: bind.Body, Flow: bind.Flow},
	} {
		_, err := v.Verify(tok, b)
		require.ErrorIs(t, err, ErrUnauthorized, name)
	}
}

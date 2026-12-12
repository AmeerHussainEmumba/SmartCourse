package internalapi

import (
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
	s, err := NewSigner("orchestrator", ring("k1", keyA, nil), 0)
	require.NoError(t, err)
	v, err := NewVerifier("course", ring("k1", keyA, nil))
	require.NoError(t, err)
	return s, v
}

func TestToken_RoundTrip(t *testing.T) {
	s, v := pair(t)
	c, err := v.Verify(s.Token("course"))
	require.NoError(t, err)
	require.Equal(t, "orchestrator", c.Issuer)
	require.Equal(t, "course", c.Audience)
}

// A token made for another service is refused: a leaked token for one service
// opens nothing else.
func TestToken_WrongAudienceIsRefused(t *testing.T) {
	s, v := pair(t)
	_, err := v.Verify(s.Token("identity"))
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestToken_ExpiredAndFutureTokensAreRefused(t *testing.T) {
	s, v := pair(t)
	now := time.Now()
	s.now = func() time.Time { return now.Add(-2 * time.Minute) } // lived 1 minute, expired 1 minute ago
	_, err := v.Verify(s.Token("course"))
	require.ErrorIs(t, err, ErrUnauthorized)
	s.now = func() time.Time { return now.Add(time.Hour) } // issued in the future
	_, err = v.Verify(s.Token("course"))
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestToken_LifetimeIsCapped(t *testing.T) {
	_, err := NewSigner("orchestrator", ring("k1", keyA, nil), time.Hour)
	require.Error(t, err)
}

func TestToken_TamperedPartsAreRefused(t *testing.T) {
	s, v := pair(t)
	parts := strings.Split(s.Token("course"), ".")
	other, _ := NewSigner("orchestrator", ring("k1", keyA, nil), 4*time.Minute)
	otherParts := strings.Split(other.Token("course"), ".")
	for name, tok := range map[string]string{
		"payload swapped": parts[0] + "." + otherParts[1] + "." + parts[2],
		"signature cut":   parts[0] + "." + parts[1] + "." + parts[2][:10],
		"no signature":    parts[0] + "." + parts[1] + ".",
		"two parts":       parts[0] + "." + parts[1],
		"empty":           "",
		"garbage":         "a.b.c",
	} {
		_, err := v.Verify(tok)
		require.ErrorIs(t, err, ErrUnauthorized, name)
	}
}

func TestToken_WrongKeyAndUnknownKeyIDAreRefusedAlike(t *testing.T) {
	_, v := pair(t)
	wrongKey, _ := NewSigner("orchestrator", ring("k1", keyB, nil), 0)
	unknownID, _ := NewSigner("orchestrator", ring("k9", keyA, nil), 0)
	e1 := func() error { _, err := v.Verify(wrongKey.Token("course")); return err }()
	e2 := func() error { _, err := v.Verify(unknownID.Token("course")); return err }()
	require.ErrorIs(t, e1, ErrUnauthorized)
	require.Equal(t, e1.Error(), e2.Error(), "the error must not say which part was wrong")
}

// Rotation: the verifier keeps the old key, so tokens signed before the change
// still pass and the signer moves to the new key without a window of refusals.
func TestToken_Rotation(t *testing.T) {
	oldSigner, _ := NewSigner("orchestrator", ring("k1", keyA, nil), 0)
	newSigner, _ := NewSigner("orchestrator", ring("k2", keyB, nil), 0)
	v, err := NewVerifier("course", ring("k2", keyB, map[string][]byte{"k1": keyA}))
	require.NoError(t, err)
	_, err = v.Verify(oldSigner.Token("course"))
	require.NoError(t, err)
	_, err = v.Verify(newSigner.Token("course"))
	require.NoError(t, err)
	retired, _ := NewVerifier("course", ring("k2", keyB, nil))
	_, err = retired.Verify(oldSigner.Token("course"))
	require.ErrorIs(t, err, ErrUnauthorized, "a key that is no longer configured verifies nothing")
}

func TestKeyRing_ShortOrMalformedKeysAreRejected(t *testing.T) {
	_, err := NewSigner("o", ring("k1", []byte("short"), nil), 0)
	require.Error(t, err)
	_, err = NewSigner("o", ring("", keyA, nil), 0)
	require.Error(t, err)
	_, err = NewSigner("o", ring("k.1", keyA, nil), 0)
	require.Error(t, err)
	_, err = NewVerifier("course", ring("k1", keyA, map[string][]byte{"k0": []byte("x")}))
	require.Error(t, err)
	_, err = NewSigner("", ring("k1", keyA, nil), 0)
	require.Error(t, err)
	_, err = NewVerifier("", ring("k1", keyA, nil))
	require.Error(t, err)
}

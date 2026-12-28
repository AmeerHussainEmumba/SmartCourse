package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// A refresh token is <payload>.<mac>: the payload is the session id and a
// random secret, the mac an HMAC-SHA256 of the payload under identity's refresh
// key. The signature tells a forged token (ignored: the session is left alone)
// from a genuine one; a genuine token whose secret is not the session's current
// one was already used, which means it was stolen or replayed, and ends the
// session (sequence doc, flow 2). Only the secret's SHA-256 is stored.
const refreshSecretLen = 32

var refreshB64 = base64.RawURLEncoding

// NewRefreshToken returns a refresh token for sessionID and the hash of its
// secret, to store as the session's current_hash.
func NewRefreshToken(key []byte, sessionID uuid.UUID) (token string, secretHash []byte, err error) {
	secret := make([]byte, refreshSecretLen)
	if _, err := rand.Read(secret); err != nil {
		return "", nil, fmt.Errorf("refresh secret: %w", err)
	}
	payload := refreshB64.EncodeToString(append(sessionID[:], secret...))
	sum := sha256.Sum256(secret)
	return payload + "." + refreshB64.EncodeToString(refreshMAC(key, payload)), sum[:], nil
}

// ParseRefreshToken checks the signature and returns the session id and the
// hash of the secret. ok is false for anything not signed with key: the caller
// answers 401 and touches nothing.
func ParseRefreshToken(key []byte, token string) (sessionID uuid.UUID, secretHash []byte, ok bool) {
	payload, mac, found := strings.Cut(token, ".")
	if !found {
		return uuid.Nil, nil, false
	}
	got, err := refreshB64.DecodeString(mac)
	if err != nil || !hmac.Equal(got, refreshMAC(key, payload)) {
		return uuid.Nil, nil, false
	}
	raw, err := refreshB64.DecodeString(payload)
	if err != nil || len(raw) != 16+refreshSecretLen {
		return uuid.Nil, nil, false
	}
	copy(sessionID[:], raw[:16])
	sum := sha256.Sum256(raw[16:])
	return sessionID, sum[:], true
}

func refreshMAC(key []byte, payload string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte("refresh.v1."))
	h.Write([]byte(payload))
	return h.Sum(nil)
}

// Package authtest signs in test users without identity: a fixed test key,
// and a token whose authorization entries are written to the given Redis, as
// identity's login would.
package authtest

import (
	"context"
	"crypto/ed25519"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// seed is the tests' fixed Ed25519 seed (never a real key).
var seed = []byte("authtest-fixed-ed25519-seed-32b!")

// JWT is the tests' token configuration (signer and verifier in one).
func JWT() config.JWTConfig {
	priv := ed25519.NewKeyFromSeed(seed)
	return config.JWTConfig{
		KeyID: "test", PrivateKey: priv, PublicKeys: map[string]ed25519.PublicKey{"test": priv.Public().(ed25519.PublicKey)},
		Issuer: "smartcourse", Audience: "smartcourse-api", AccessTokenTTL: 15 * time.Minute,
	}
}

// Entries are the entries over rdb, with no standby wait.
func Entries(rdb *redis.Client) *auth.Entries { return auth.NewEntries(rdb, config.AuthRedisConfig{}) }

// Authenticator verifies JWT() tokens against the entries in rdb.
func Authenticator(rdb *redis.Client) *auth.Authenticator {
	return auth.NewAuthenticator(JWT(), Entries(rdb))
}

// Token signs userID in with role (status active): it writes both entries to
// rdb and returns an access token for a new session.
func Token(t testing.TB, rdb *redis.Client, userID uuid.UUID, role string) string {
	t.Helper()
	return TokenWithStatus(t, rdb, userID, role, "active")
}

// TokenWithStatus is Token for a user with the given status.
func TokenWithStatus(t testing.TB, rdb *redis.Client, userID uuid.UUID, role, status string) string {
	t.Helper()
	sid := uuid.New()
	if err := Entries(rdb).Write(context.Background(), userID, auth.UserEntry{Role: role, Status: status}, sid, time.Hour); err != nil {
		t.Fatalf("authtest: write entries: %v", err)
	}
	tok, _, err := auth.IssueAccessToken(JWT(), userID, sid, time.Now())
	if err != nil {
		t.Fatalf("authtest: issue token: %v", err)
	}
	return tok
}

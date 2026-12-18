package config

import (
	"crypto/ed25519"
	"encoding/base64"
	"fmt"
	"os"
	"strings"
	"time"
)

// devJWTPublicKey is the public half of the published development seed
// (env.example, docker-compose.yml). Outside APP_ENV=development a verifier that
// trusts it is refused, as is the seed itself.
const devJWTPublicKey = "OvhepbGK7dEjh5MMQQP8t8eZY9OQk26QSBUCr2jzAUE="

// JWTConfig is how access tokens are signed and checked (system design,
// "Signing keys"): EdDSA (Ed25519), only identity holds the private key, every
// token carries kid and aud. The token says who and which session, nothing
// else: the role and status are read from the auth Redis on every request.
type JWTConfig struct {
	// KeyID is JWT_KEY_ID (default "k1"): the kid of the key PrivateKey signs with.
	KeyID string
	// PrivateKey is JWT_PRIVATE_KEY (base64 of a 32-byte Ed25519 seed). Only a
	// signer (identity-api) has it; nil everywhere else.
	PrivateKey ed25519.PrivateKey
	// PublicKeys are JWT_PUBLIC_KEYS ("kid=base64,..."), the keys a token may be
	// signed with. A signer adds its own public key, so identity needs no list
	// unless a key is rotating.
	PublicKeys map[string]ed25519.PublicKey
	// Issuer is JWT_ISSUER (default "smartcourse") and Audience JWT_AUDIENCE
	// (default "smartcourse-api"); both are checked on every token.
	Issuer   string
	Audience string
	// AccessTokenTTL is JWT_ACCESS_TTL (default 15m).
	AccessTokenTTL time.Duration
}

// SessionConfig is identity's session and authorization-entry settings (signer
// only).
type SessionConfig struct {
	// RefreshKey is REFRESH_TOKEN_KEY (base64, 32 bytes): the HMAC key that signs
	// refresh tokens, so a forged token is told apart from a reused one.
	RefreshKey []byte
	// IdleTTL and MaxTTL are fixed by the design: a session ends 7 days after its
	// last refresh and never later than 30 days after login.
	IdleTTL time.Duration
	MaxTTL  time.Duration
	// MaxPerUser is SESSION_MAX_PER_USER (default 10): a login beyond it ends the
	// user's oldest session.
	MaxPerUser int
	// RefreshConcurrency is REFRESH_CONCURRENCY (default 64): refreshes handled at
	// once; more answer 503 with a Retry-After.
	RefreshConcurrency int
}

// AuthRedisConfig is how deletes in the auth Redis are confirmed.
type AuthRedisConfig struct {
	// WaitReplicas is AUTH_REDIS_WAIT_REPLICAS (default 1): how many standbys must
	// confirm a delete (WAIT) before it counts. 0 skips the wait (a single
	// development Redis or a test).
	WaitReplicas int
	// WaitTimeout is AUTH_REDIS_WAIT_TIMEOUT (default 500ms, at most 2s: below
	// the Redis client's read timeout).
	WaitTimeout time.Duration
}

// loadJWT reads JWT_*: verify asks for the public keys, sign for the private key
// (and adds its public half to the trusted keys).
func loadJWT(env string, verify, sign bool) (JWTConfig, []string) {
	var errs []string
	c := JWTConfig{
		KeyID:      envOr("JWT_KEY_ID", "k1"),
		Issuer:     envOr("JWT_ISSUER", "smartcourse"),
		Audience:   envOr("JWT_AUDIENCE", "smartcourse-api"),
		PublicKeys: map[string]ed25519.PublicKey{},
	}
	c.AccessTokenTTL = 15 * time.Minute
	if raw := os.Getenv("JWT_ACCESS_TTL"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 || d > time.Hour {
			errs = append(errs, "JWT_ACCESS_TTL must be a duration above 0 and at most 1h")
		}
		c.AccessTokenTTL = d
	}
	if !verify && !sign {
		return c, errs
	}
	if !payloadKeyIDPattern.MatchString(c.KeyID) {
		errs = append(errs, "JWT_KEY_ID must be 1 to 32 characters of letters, digits, '.', '_' or '-'")
	}
	if raw := strings.TrimSpace(os.Getenv("JWT_PUBLIC_KEYS")); raw != "" {
		for _, item := range strings.Split(raw, ",") {
			kid, b64, ok := strings.Cut(strings.TrimSpace(item), "=")
			key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
			if !ok || kid == "" || err != nil || len(key) != ed25519.PublicKeySize {
				errs = append(errs, "JWT_PUBLIC_KEYS must be a comma-separated list of kid=base64 (32-byte Ed25519 public keys)")
				continue
			}
			if env != "development" && strings.TrimSpace(b64) == devJWTPublicKey {
				errs = append(errs, "JWT_PUBLIC_KEYS trusts the published development key, which is not acceptable outside APP_ENV=development")
			}
			c.PublicKeys[kid] = ed25519.PublicKey(key)
		}
	}
	if sign {
		raw := strings.TrimSpace(os.Getenv("JWT_PRIVATE_KEY"))
		seed, err := base64.StdEncoding.DecodeString(raw)
		switch {
		case raw == "":
			errs = append(errs, "JWT_PRIVATE_KEY is required")
		case err != nil || len(seed) != ed25519.SeedSize:
			errs = append(errs, "JWT_PRIVATE_KEY must be base64 of a 32-byte Ed25519 seed (generate one with: openssl rand -base64 32)")
		default:
			if env != "development" {
				if reason := weakPayloadKey(raw, seed); reason != "" {
					errs = append(errs, "JWT_PRIVATE_KEY is not acceptable outside APP_ENV=development: "+reason)
				}
			}
			c.PrivateKey = ed25519.NewKeyFromSeed(seed)
			c.PublicKeys[c.KeyID] = c.PrivateKey.Public().(ed25519.PublicKey)
		}
	} else if len(c.PublicKeys) == 0 {
		errs = append(errs, "JWT_PUBLIC_KEYS is required")
	}
	return c, errs
}

// loadSession reads identity's session settings (sign only).
func loadSession(env string, sign bool, optInt func(string, int) int) (SessionConfig, []string) {
	c := SessionConfig{
		IdleTTL: 7 * 24 * time.Hour, MaxTTL: 30 * 24 * time.Hour,
		MaxPerUser: optInt("SESSION_MAX_PER_USER", 10), RefreshConcurrency: optInt("REFRESH_CONCURRENCY", 64),
	}
	if !sign {
		return c, nil
	}
	var errs []string
	raw := strings.TrimSpace(os.Getenv("REFRESH_TOKEN_KEY"))
	key, err := base64.StdEncoding.DecodeString(raw)
	switch {
	case raw == "":
		errs = append(errs, "REFRESH_TOKEN_KEY is required")
	case err != nil || len(key) != 32:
		errs = append(errs, "REFRESH_TOKEN_KEY must be base64 of 32 bytes (generate one with: openssl rand -base64 32)")
	default:
		if env != "development" {
			if reason := weakPayloadKey(raw, key); reason != "" {
				errs = append(errs, "REFRESH_TOKEN_KEY is not acceptable outside APP_ENV=development: "+reason)
			}
		}
		c.RefreshKey = key
	}
	if c.MaxPerUser < 1 {
		errs = append(errs, "SESSION_MAX_PER_USER must be at least 1")
	}
	if c.RefreshConcurrency < 1 {
		errs = append(errs, "REFRESH_CONCURRENCY must be at least 1")
	}
	return c, errs
}

// loadAuthRedis reads AUTH_REDIS_WAIT_*. In staging and production an entry
// delete must be confirmed by at least one standby: 0 (no WAIT) is a
// single-Redis development setting and is refused there.
func loadAuthRedis(env string, optInt func(string, int) int) (AuthRedisConfig, []string) {
	c := AuthRedisConfig{WaitReplicas: optInt("AUTH_REDIS_WAIT_REPLICAS", 1), WaitTimeout: 500 * time.Millisecond}
	var errs []string
	if raw := os.Getenv("AUTH_REDIS_WAIT_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		// Below the Redis client's 3 s read timeout, so an unconfirmed delete is
		// reported as such (503 and an alert), not as a read timeout.
		if err != nil || d <= 0 || d > 2*time.Second {
			errs = append(errs, "AUTH_REDIS_WAIT_TIMEOUT must be a duration above 0 and at most 2s")
		}
		c.WaitTimeout = d
	}
	if c.WaitReplicas < 0 {
		errs = append(errs, fmt.Sprintf("AUTH_REDIS_WAIT_REPLICAS must be 0 or more, got %d", c.WaitReplicas))
	}
	if c.WaitReplicas == 0 && (env == "staging" || env == "production") {
		errs = append(errs, "AUTH_REDIS_WAIT_REPLICAS must be at least 1 in "+env+": a revoked entry must reach a standby before the delete is reported done")
	}
	return c, errs
}

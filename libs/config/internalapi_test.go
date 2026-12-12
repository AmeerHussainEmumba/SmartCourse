package config

import (
	"strings"
	"testing"
)

// The internal API settings (ADR-0039): the signing key follows the payload key's
// rules (required, 32 bytes of base64, the published placeholder refused outside
// development, no message carries a key), the server group validates the listener
// address and the client group requires the course URL.

// placeholderInternalKey is the value env.example and docker-compose.yml publish.
const placeholderInternalKey = "c21hcnRjb3Vyc2UtZGV2LWludGVybmFsLWFwaS1rZXk="

func internalEnv(t *testing.T, appEnv, key string) {
	t.Helper()
	t.Setenv("APP_ENV", appEnv)
	t.Setenv("INTERNAL_API_SIGNING_KEY", key)
	for _, k := range []string{"INTERNAL_API_KEY_ID", "INTERNAL_API_PREVIOUS_KEYS", "INTERNAL_API_ADDR", "INTERNAL_API_TIMEOUT", "INTERNAL_API_COURSE_URL", "INTERNAL_API_IDENTITY_URL"} {
		t.Setenv(k, "")
	}
}

func TestInternalAPI_NotRequestedMeansNotRequiredAndNotRead(t *testing.T) {
	t.Setenv("INTERNAL_API_SIGNING_KEY", "")
	cfg, err := LoadWith(Requirements{})
	if err != nil {
		t.Fatalf("a binary that has no internal API must not need the key: %v", err)
	}
	if len(cfg.InternalAPI.SigningKey) != 0 {
		t.Error("the key must stay empty when no internal API group is requested")
	}
}

func TestInternalAPI_ServerNeedsTheKey_ClientNeedsTheKeyAndTheCourseURL(t *testing.T) {
	internalEnv(t, "development", "")
	if _, err := LoadWith(Requirements{InternalAPIServer: true}); err == nil || !strings.Contains(err.Error(), "INTERNAL_API_SIGNING_KEY is required") {
		t.Fatalf("server without a key: %v", err)
	}
	internalEnv(t, "development", randomKey(t))
	if _, err := LoadWith(Requirements{InternalAPIClient: true}); err == nil || !strings.Contains(err.Error(), "INTERNAL_API_COURSE_URL is required") {
		t.Fatalf("client without the course URL: %v", err)
	}
	t.Setenv("INTERNAL_API_COURSE_URL", "http://course-api:8191")
	if _, err := LoadWith(Requirements{InternalAPIClient: true}); err == nil || !strings.Contains(err.Error(), "INTERNAL_API_IDENTITY_URL is required") {
		t.Fatalf("client without the identity URL: %v", err)
	}
	t.Setenv("INTERNAL_API_IDENTITY_URL", "http://identity-api:8190")
	cfg, err := LoadWith(Requirements{InternalAPIClient: true})
	if err != nil {
		t.Fatalf("valid client config: %v", err)
	}
	if cfg.InternalAPI.CourseURL != "http://course-api:8191" || cfg.InternalAPI.IdentityURL != "http://identity-api:8190" || len(cfg.InternalAPI.SigningKey) != 32 || cfg.InternalAPI.KeyID != "k1" {
		t.Errorf("config = %+v", cfg.InternalAPI)
	}
}

func TestInternalAPI_DefaultsAndValidation(t *testing.T) {
	internalEnv(t, "development", randomKey(t))
	cfg, err := LoadWith(Requirements{InternalAPIServer: true})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.InternalAPI.Addr != ":8191" || cfg.InternalAPI.Timeout.Seconds() != 20 {
		t.Errorf("defaults = %+v", cfg.InternalAPI)
	}
	for name, kv := range map[string][2]string{
		"bad address":    {"INTERNAL_API_ADDR", "8191"},
		"bad timeout":    {"INTERNAL_API_TIMEOUT", "5m"},
		"bad course URL": {"INTERNAL_API_COURSE_URL", "course-api:8191"},
		"bad identity":   {"INTERNAL_API_IDENTITY_URL", "ftp://identity"},
		"bad key id":     {"INTERNAL_API_KEY_ID", "has space"},
		"bad previous":   {"INTERNAL_API_PREVIOUS_KEYS", "k0"},
	} {
		internalEnv(t, "development", randomKey(t))
		t.Setenv("INTERNAL_API_COURSE_URL", "http://course-api:8191")
		t.Setenv(kv[0], kv[1])
		if _, err := LoadWith(Requirements{InternalAPIServer: true, InternalAPIClient: true}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestInternalAPI_PlaceholderIsAcceptedInDevelopmentOnly_AndNoMessageEchoesAKey(t *testing.T) {
	internalEnv(t, "development", placeholderInternalKey)
	if _, err := LoadWith(Requirements{InternalAPIServer: true}); err != nil {
		t.Fatalf("the published placeholder must work in development: %v", err)
	}
	internalEnv(t, "production", placeholderInternalKey)
	_, err := LoadWith(Requirements{InternalAPIServer: true})
	if err == nil || !strings.Contains(err.Error(), "INTERNAL_API_SIGNING_KEY is not acceptable outside APP_ENV=development") {
		t.Fatalf("placeholder in production: %v", err)
	}
	if strings.Contains(err.Error(), placeholderInternalKey) {
		t.Error("the message must not echo the key")
	}
}

func TestInternalAPI_PreviousKeysAreParsedForRotation(t *testing.T) {
	internalEnv(t, "development", randomKey(t))
	t.Setenv("INTERNAL_API_KEY_ID", "k2")
	t.Setenv("INTERNAL_API_PREVIOUS_KEYS", "k1="+randomKey(t))
	cfg, err := LoadWith(Requirements{InternalAPIServer: true})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.InternalAPI.KeyID != "k2" || len(cfg.InternalAPI.PreviousKeys["k1"]) != 32 {
		t.Errorf("config = %+v", cfg.InternalAPI)
	}
}

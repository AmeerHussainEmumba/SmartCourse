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
	for _, k := range []string{"INTERNAL_API_KEY_ID", "INTERNAL_API_PREVIOUS_KEYS", "INTERNAL_API_ADDR", "INTERNAL_API_TIMEOUT", "INTERNAL_API_ISSUERS"} {
		t.Setenv(k, "")
	}
	for _, name := range InternalAPITargets {
		p := "INTERNAL_API_" + strings.ToUpper(name) + "_"
		for _, k := range []string{"URL", "KEY_ID", "SIGNING_KEY", "PREVIOUS_KEYS"} {
			t.Setenv(p+k, "")
		}
	}
}

// clientEnv sets a valid URL and key for every target.
func clientEnv(t *testing.T) {
	t.Helper()
	for _, name := range InternalAPITargets {
		p := "INTERNAL_API_" + strings.ToUpper(name) + "_"
		t.Setenv(p+"URL", "http://"+name+"-api:8191")
		t.Setenv(p+"SIGNING_KEY", randomKey(t))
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

func TestInternalAPI_ServerNeedsItsKey_ClientNeedsEachTargetsURLAndKey(t *testing.T) {
	internalEnv(t, "development", "")
	if _, err := LoadWith(Requirements{InternalAPIServer: true}); err == nil || !strings.Contains(err.Error(), "INTERNAL_API_SIGNING_KEY is required") {
		t.Fatalf("server without a key: %v", err)
	}
	internalEnv(t, "development", "")
	for _, missing := range []string{"INTERNAL_API_COURSE_URL", "INTERNAL_API_COURSE_SIGNING_KEY", "INTERNAL_API_IDENTITY_URL", "INTERNAL_API_IDENTITY_SIGNING_KEY"} {
		clientEnv(t)
		t.Setenv(missing, "")
		if _, err := LoadWith(Requirements{InternalAPIClient: true}); err == nil || !strings.Contains(err.Error(), missing+" is required") {
			t.Fatalf("client without %s: %v", missing, err)
		}
	}
	clientEnv(t)
	cfg, err := LoadWith(Requirements{InternalAPIClient: true})
	if err != nil {
		t.Fatalf("valid client config (no INTERNAL_API_SIGNING_KEY needed): %v", err)
	}
	course := cfg.InternalAPI.Targets["course"]
	if course.URL != "http://course-api:8191" || len(course.SigningKey) != 32 || course.KeyID != "k1" {
		t.Errorf("course target = %+v", course)
	}
	if string(course.SigningKey) == string(cfg.InternalAPI.Targets["identity"].SigningKey) {
		t.Error("the test keys must differ per target")
	}
}

func TestInternalAPI_IssuersDefaultToTheOrchestrator(t *testing.T) {
	internalEnv(t, "development", randomKey(t))
	cfg, err := LoadWith(Requirements{InternalAPIServer: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.InternalAPI.Issuers) != 1 || cfg.InternalAPI.Issuers[0] != "orchestrator" {
		t.Errorf("issuers = %v", cfg.InternalAPI.Issuers)
	}
	t.Setenv("INTERNAL_API_ISSUERS", " , ")
	if _, err := LoadWith(Requirements{InternalAPIServer: true}); err == nil {
		t.Error("an empty issuer list was accepted")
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
		"bad course key": {"INTERNAL_API_COURSE_SIGNING_KEY", "short"},
		"bad identity":   {"INTERNAL_API_IDENTITY_URL", "ftp://identity"},
		"bad key id":     {"INTERNAL_API_KEY_ID", "has space"},
		"dotted key id":  {"INTERNAL_API_KEY_ID", "k.1"},
		"dotted target":  {"INTERNAL_API_COURSE_KEY_ID", "k.1"},
		"URL with path":  {"INTERNAL_API_COURSE_URL", "http://course-api:8191/prefix"},
		"URL with query": {"INTERNAL_API_IDENTITY_URL", "http://identity-api:8190?x=1"},
		"bad previous":   {"INTERNAL_API_PREVIOUS_KEYS", "k0"},
	} {
		internalEnv(t, "development", randomKey(t))
		clientEnv(t)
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

func TestInternalAPI_TargetsMustHaveTheirOwnKeysOutsideDevelopment(t *testing.T) {
	internalEnv(t, "production", "")
	clientEnv(t)
	same := randomKey(t)
	t.Setenv("INTERNAL_API_COURSE_SIGNING_KEY", same)
	t.Setenv("INTERNAL_API_IDENTITY_SIGNING_KEY", same)
	if _, err := LoadWith(Requirements{InternalAPIClient: true}); err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("one key for two services accepted: %v", err)
	}
}

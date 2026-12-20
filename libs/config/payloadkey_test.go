package config

import (
	"crypto/rand"
	"encoding/base64"
	"strings"
	"testing"
)

// The payload codec key (ADR-0038 (c)): required when a binary asks for
// TemporalCodec, 32 bytes of base64, the published placeholder refused outside
// development, previous keys parsed for rotation, and no message ever carries a key.

// placeholderKey is the value env.example and docker-compose.yml publish.
const placeholderKey = "c21hcnRjb3Vyc2UtZGV2LXBheWxvYWQta2V5LTAwMDE="

func randomKey(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

func codecEnv(t *testing.T, appEnv, key string) {
	t.Helper()
	t.Setenv("APP_ENV", appEnv)
	t.Setenv("TEMPORAL_PAYLOAD_KEY", key)
	t.Setenv("TEMPORAL_PAYLOAD_KEY_ID", "")
	t.Setenv("TEMPORAL_PAYLOAD_PREVIOUS_KEYS", "")
}

func loadCodec(t *testing.T) (*Config, error) {
	t.Helper()
	return LoadWith(Requirements{TemporalCodec: true})
}

func TestPayloadKey_NotRequestedMeansNotRequiredAndNotRead(t *testing.T) {
	t.Setenv("TEMPORAL_PAYLOAD_KEY", "")
	cfg, err := LoadWith(Requirements{})
	if err != nil {
		t.Fatalf("a binary that does not use Temporal must not need the key: %v", err)
	}
	if len(cfg.Temporal.PayloadKey) != 0 {
		t.Error("the key must stay empty when the group is not requested")
	}
}

func TestPayloadKey_MissingIsRequired_InEveryEnvironment(t *testing.T) {
	for _, env := range []string{"development", "production"} {
		t.Run(env, func(t *testing.T) {
			codecEnv(t, env, "")
			_, err := loadCodec(t)
			if err == nil || !strings.Contains(err.Error(), "TEMPORAL_PAYLOAD_KEY is required") {
				t.Fatalf("want 'TEMPORAL_PAYLOAD_KEY is required', got %v", err)
			}
		})
	}
}

func TestPayloadKey_ValidKeyIsDecodedAndTheIDDefaults(t *testing.T) {
	k := randomKey(t)
	codecEnv(t, "production", k)
	cfg, err := loadCodec(t)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := base64.StdEncoding.DecodeString(k)
	if string(cfg.Temporal.PayloadKey) != string(want) {
		t.Error("the key was not decoded as given")
	}
	if cfg.Temporal.PayloadKeyID != "k1" {
		t.Errorf("default key id = %q, want k1", cfg.Temporal.PayloadKeyID)
	}
}

func TestPayloadKey_PlaceholderIsAcceptedInDevelopmentAndRefusedElsewhere(t *testing.T) {
	codecEnv(t, "development", placeholderKey)
	if _, err := loadCodec(t); err != nil {
		t.Fatalf("development must accept the published key: %v", err)
	}
	for _, env := range []string{"production", "test", "staging"} {
		t.Run(env, func(t *testing.T) {
			codecEnv(t, env, placeholderKey)
			_, err := loadCodec(t)
			if err == nil || !strings.Contains(err.Error(), "not acceptable outside APP_ENV=development") {
				t.Fatalf("APP_ENV=%s must refuse the placeholder, got %v", env, err)
			}
			if strings.Contains(err.Error(), placeholderKey) {
				t.Error("the error echoes the key")
			}
		})
	}
}

func TestPayloadKey_LowEntropyIsRefusedOutsideDevelopment(t *testing.T) {
	flat := base64.StdEncoding.EncodeToString(make([]byte, 32)) // 32 zero bytes
	codecEnv(t, "production", flat)
	if _, err := loadCodec(t); err == nil || !strings.Contains(err.Error(), "too few distinct bytes") {
		t.Fatalf("want a low-entropy refusal, got %v", err)
	}
}

func TestPayloadKey_BadShapeIsReportedWithoutEchoingTheValue(t *testing.T) {
	for name, tc := range map[string]struct{ val, want string }{
		"not base64": {"%%%not-base64%%%", "not valid base64"},
		"16 bytes":   {base64.StdEncoding.EncodeToString(make([]byte, 16)), "must decode to 32 bytes, got 16"},
		"64 bytes":   {base64.StdEncoding.EncodeToString(make([]byte, 64)), "must decode to 32 bytes, got 64"},
	} {
		t.Run(name, func(t *testing.T) {
			codecEnv(t, "development", tc.val)
			_, err := loadCodec(t)
			if err == nil {
				t.Fatal("expected an error")
			}
			if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want it to contain %q", err, tc.want)
			}
			if strings.Contains(err.Error(), tc.val) {
				t.Error("the error echoes the configured value")
			}
		})
	}
}

func TestPayloadKey_KeyIDMustBeSafeMetadata(t *testing.T) {
	codecEnv(t, "development", randomKey(t))
	t.Setenv("TEMPORAL_PAYLOAD_KEY_ID", "bad id with spaces")
	if _, err := loadCodec(t); err == nil || !strings.Contains(err.Error(), "TEMPORAL_PAYLOAD_KEY_ID") {
		t.Fatalf("want a key id error, got %v", err)
	}
	t.Setenv("TEMPORAL_PAYLOAD_KEY_ID", "key.2")
	if _, err := loadCodec(t); err == nil || !strings.Contains(err.Error(), "TEMPORAL_PAYLOAD_KEY_ID") {
		t.Fatalf("a '.' must be refused (it separates the parts of an internal API token), got %v", err)
	}
	t.Setenv("TEMPORAL_PAYLOAD_KEY_ID", "key-2026-12_a")
	cfg, err := loadCodec(t)
	if err != nil || cfg.Temporal.PayloadKeyID != "key-2026-12_a" {
		t.Fatalf("a safe id must be accepted: %v", err)
	}
}

func TestPayloadKey_PreviousKeysAreParsedForRotation(t *testing.T) {
	cur, a, b := randomKey(t), randomKey(t), randomKey(t)
	codecEnv(t, "production", cur)
	t.Setenv("TEMPORAL_PAYLOAD_KEY_ID", "k3")
	t.Setenv("TEMPORAL_PAYLOAD_PREVIOUS_KEYS", "k1="+a+", k2="+b)
	cfg, err := loadCodec(t)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Temporal.PreviousPayloadKeys) != 2 {
		t.Fatalf("previous keys = %d, want 2", len(cfg.Temporal.PreviousPayloadKeys))
	}
	wantA, _ := base64.StdEncoding.DecodeString(a)
	if string(cfg.Temporal.PreviousPayloadKeys["k1"]) != string(wantA) {
		t.Error("previous key k1 was not decoded as given")
	}
}

func TestPayloadKey_PreviousKeysErrors(t *testing.T) {
	cur, a := randomKey(t), randomKey(t)
	short := base64.StdEncoding.EncodeToString(make([]byte, 8))
	for name, tc := range map[string]struct{ prev, want string }{
		"no separator":     {a, "id=base64key"},
		"empty id":         {"=" + a, "id=base64key"},
		"bad id":           {"bad id=" + a, "has an id with characters"},
		"current id again": {"k1=" + a, "current key id"},
		"same id twice":    {"k0=" + a + ",k0=" + a, "twice"},
		"bad length":       {"k0=" + short, "must decode to 32 bytes"},
		"bad base64":       {"k0=@@@", "not valid base64"},
	} {
		t.Run(name, func(t *testing.T) {
			codecEnv(t, "development", cur)
			t.Setenv("TEMPORAL_PAYLOAD_PREVIOUS_KEYS", tc.prev)
			_, err := loadCodec(t)
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.want)) {
				t.Errorf("error = %v, want it to contain %q", err, tc.want)
			}
			for _, secret := range []string{cur, a, short} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("the error echoes a configured key")
				}
			}
		})
	}
}

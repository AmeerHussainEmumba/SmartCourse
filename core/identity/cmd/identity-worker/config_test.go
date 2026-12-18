// What this checks: identity-worker loads its configuration with only the variables of
// the groups it needs (requirements), and names the missing variable of each of
// them at startup; the variables of the groups it does not need are never
// required. It hosts no Temporal worker and publishes no event (ADR-0039), so it
// needs neither Kafka nor the Schema Registry.
package main

import (
	"strings"
	"testing"
)

// ownEnv is the minimal environment of this binary.
var ownEnv = map[string]string{
	"TEMPORAL_PAYLOAD_KEY": "bW90LWEtcmVhbC1rZXktanVzdC0zMi1ieXRlcy0hISE=", // 32 bytes, base64
	"POSTGRES_DSN":         "postgres://u:p@127.0.0.1:1/db",
	"POSTGRES_SEARCH_PATH": "x,public",
	"REDIS_AUTH_ADDR":      "127.0.0.1:1", "REDIS_QUEUES_ADDR": "127.0.0.1:1", "REDIS_CACHE_ADDR": "127.0.0.1:1",
}

// allGroupVars are the variables of every group some binary requires.
var allGroupVars = []string{"POSTGRES_DSN", "POSTGRES_SEARCH_PATH", "REDIS_AUTH_ADDR", "REDIS_QUEUES_ADDR", "REDIS_CACHE_ADDR", "MINIO_ENDPOINT", "MINIO_ACCESS_KEY_ID", "MINIO_SECRET_ACCESS_KEY", "JWT_PRIVATE_KEY", "JWT_PUBLIC_KEYS", "KAFKA_BROKERS", "SCHEMA_REGISTRY_URL", "MONGO_URI", "TEMPORAL_PAYLOAD_KEY"}

func setOnly(t *testing.T, env map[string]string, skip string) {
	t.Helper()
	for _, k := range allGroupVars {
		t.Setenv(k, "")
	}
	for k, v := range env {
		if k != skip {
			t.Setenv(k, v)
		}
	}
}

func TestLoadConfig_OnlyOwnVariables(t *testing.T) {
	setOnly(t, ownEnv, "")
	if _, err := loadConfig(); err != nil {
		t.Fatalf("identity-worker must start with only its own variables set: %v", err)
	}
}

// The worker needs no Kafka: dropping its variables must not stop it.
func TestLoadConfig_NeedsNoKafka(t *testing.T) {
	setOnly(t, ownEnv, "")
	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("SCHEMA_REGISTRY_URL", "")
	if _, err := loadConfig(); err != nil {
		t.Fatalf("identity-worker must start without Kafka settings: %v", err)
	}
}

func TestLoadConfig_MissingVariableIsNamed(t *testing.T) {
	for k := range ownEnv {
		t.Run(k, func(t *testing.T) {
			setOnly(t, ownEnv, k)
			_, err := loadConfig()
			if err == nil || !strings.Contains(err.Error(), k+" is required") {
				t.Fatalf("without %s want %q, got %v", k, k+" is required", err)
			}
		})
	}
}

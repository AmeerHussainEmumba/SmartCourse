// What this checks: course-worker loads its configuration with only the variables of
// the groups it needs (requirements), and names the missing variable of each of
// them at startup; the variables of the groups it does not need are never
// required.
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
	"KAFKA_BROKERS":  "127.0.0.1:1",
	"MINIO_ENDPOINT": "127.0.0.1:1", "MINIO_ACCESS_KEY_ID": "k", "MINIO_SECRET_ACCESS_KEY": "s",
}

// allGroupVars are the variables of every group some binary requires.
var allGroupVars = []string{"POSTGRES_DSN", "POSTGRES_SEARCH_PATH", "REDIS_AUTH_ADDR", "REDIS_QUEUES_ADDR", "REDIS_CACHE_ADDR", "JWT_PUBLIC_KEYS", "KAFKA_BROKERS", "SCHEMA_REGISTRY_URL", "MONGO_URI", "TEMPORAL_PAYLOAD_KEY", "MINIO_ENDPOINT", "MINIO_ACCESS_KEY_ID", "MINIO_SECRET_ACCESS_KEY"}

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
		t.Fatalf("course-worker must start with only its own variables set: %v", err)
	}
}

// course-worker publishes nothing (the orchestrator is the one publisher of events,
// ADR-0039), so it needs no Schema Registry: it starts without SCHEMA_REGISTRY_URL.
func TestLoadConfig_NeedsNoSchemaRegistry(t *testing.T) {
	setOnly(t, ownEnv, "")
	t.Setenv("SCHEMA_REGISTRY_URL", "")
	if _, err := loadConfig(); err != nil {
		t.Fatalf("course-worker must start without SCHEMA_REGISTRY_URL: %v", err)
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

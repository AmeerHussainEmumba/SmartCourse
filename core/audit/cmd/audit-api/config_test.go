package main

import (
	"strings"
	"testing"
)

// audit-api needs Redis, the JWT public keys, MongoDB, Kafka and the Temporal
// payload key (a replay of a parked workflow starts it) and nothing else: no
// POSTGRES_*, MINIO_* or SCHEMA_REGISTRY_URL has to be set.
func TestLoadConfig_NeedsNoPostgresOrMinIO(t *testing.T) {
	for _, k := range []string{"POSTGRES_DSN", "POSTGRES_SEARCH_PATH", "MINIO_ENDPOINT", "MINIO_ACCESS_KEY_ID",
		"MINIO_SECRET_ACCESS_KEY", "SCHEMA_REGISTRY_URL"} {
		t.Setenv(k, "")
	}
	t.Setenv("REDIS_AUTH_ADDR", "127.0.0.1:6379")
	t.Setenv("REDIS_QUEUES_ADDR", "127.0.0.1:6379")
	t.Setenv("REDIS_CACHE_ADDR", "127.0.0.1:6379")
	t.Setenv("JWT_PUBLIC_KEYS", "k1=OvhepbGK7dEjh5MMQQP8t8eZY9OQk26QSBUCr2jzAUE=")
	t.Setenv("MONGO_URI", "mongodb://127.0.0.1:27017")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	t.Setenv("TEMPORAL_PAYLOAD_KEY", "")
	if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), "TEMPORAL_PAYLOAD_KEY") {
		t.Errorf("without TEMPORAL_PAYLOAD_KEY: %v, want an error naming it", err)
	}
	t.Setenv("TEMPORAL_PAYLOAD_KEY", "c21hcnRjb3Vyc2UtZGV2LXBheWxvYWQta2V5LTAwMDE=")
	t.Setenv("APP_ENV", "development")
	if _, err := loadConfig(); err != nil {
		t.Fatalf("loadConfig without POSTGRES_*, MINIO_* and SCHEMA_REGISTRY_URL: %v", err)
	}

	t.Setenv("REDIS_AUTH_ADDR", "")
	t.Setenv("REDIS_QUEUES_ADDR", "")
	t.Setenv("REDIS_CACHE_ADDR", "")
	if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), "REDIS_AUTH_ADDR") {
		t.Errorf("without REDIS_AUTH_ADDR: %v, want an error naming it", err)
	}
	t.Setenv("REDIS_AUTH_ADDR", "127.0.0.1:6379")
	t.Setenv("REDIS_QUEUES_ADDR", "127.0.0.1:6379")
	t.Setenv("REDIS_CACHE_ADDR", "127.0.0.1:6379")
	t.Setenv("JWT_PUBLIC_KEYS", "k1=dG9vc2hvcnQ=") // not a 32-byte Ed25519 public key
	if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), "JWT_PUBLIC_KEYS") {
		t.Errorf("a malformed JWT_PUBLIC_KEYS must be refused, naming it: %v", err)
	}
}

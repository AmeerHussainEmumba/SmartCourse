package config

import (
	"encoding/base64"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
)

// payloadKeySize is the AES-256 key length in bytes (libs/temporal.KeySize).
const payloadKeySize = 32

// payloadKeyIDPattern is what a key id may look like: it travels in the
// metadata of every encrypted payload.
var payloadKeyIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,32}$`)

// publishedPayloadKeyMarkers are fragments of the TEMPORAL_PAYLOAD_KEY values
// published in env.example and docker-compose.yml (lowercase; the check lowers
// the key). The placeholder is base64 of readable text ("smartcourse-dev-..."), so
// its prefix is the marker: any key that starts that way is a public value.
var publishedPayloadKeyMarkers = []string{
	"c21hcnrjb3vyc2ut", // base64("smartcourse-")
}

// weakPayloadKey returns a non-empty reason when the base64 text raw, decoding
// to key, is a published placeholder or obviously low-entropy. It never echoes
// the key.
func weakPayloadKey(raw string, key []byte) string {
	lower := strings.ToLower(raw)
	for _, m := range publishedPayloadKeyMarkers {
		if strings.Contains(lower, m) {
			return "it is the published placeholder key"
		}
	}
	distinct := map[byte]bool{}
	for _, b := range key {
		distinct[b] = true
	}
	if len(distinct) < 8 {
		return "it has too few distinct bytes"
	}
	return ""
}

// loadPayloadKeys reads and validates TEMPORAL_PAYLOAD_KEY_ID, TEMPORAL_PAYLOAD_KEY
// and TEMPORAL_PAYLOAD_PREVIOUS_KEYS into cfg.Temporal and returns the problems it
// found. No message contains a key or any part of one.
func loadPayloadKeys(cfg *Config) []string {
	var errs []string
	id := envOr("TEMPORAL_PAYLOAD_KEY_ID", "k1")
	cfg.Temporal.PayloadKeyID = id
	if !payloadKeyIDPattern.MatchString(id) {
		errs = append(errs, "TEMPORAL_PAYLOAD_KEY_ID must be 1 to 32 characters of letters, digits, '.', '_' or '-'")
	}

	decode := func(name, raw string) []byte {
		key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
		if err != nil {
			errs = append(errs, name+" is not valid base64 (generate one with: openssl rand -base64 32)")
			return nil
		}
		if len(key) != payloadKeySize {
			errs = append(errs, fmt.Sprintf("%s must decode to %d bytes, got %d (generate one with: openssl rand -base64 32)", name, payloadKeySize, len(key)))
			return nil
		}
		return key
	}

	raw := os.Getenv("TEMPORAL_PAYLOAD_KEY")
	if raw == "" {
		errs = append(errs, "TEMPORAL_PAYLOAD_KEY is required")
	} else if key := decode("TEMPORAL_PAYLOAD_KEY", raw); key != nil {
		cfg.Temporal.PayloadKey = key
		if cfg.Env != "development" {
			if reason := weakPayloadKey(raw, key); reason != "" {
				errs = append(errs, "TEMPORAL_PAYLOAD_KEY is not acceptable outside APP_ENV=development: "+reason)
			}
		}
	}

	if prev := strings.TrimSpace(os.Getenv("TEMPORAL_PAYLOAD_PREVIOUS_KEYS")); prev != "" {
		cfg.Temporal.PreviousPayloadKeys = map[string][]byte{}
		for _, item := range strings.Split(prev, ",") {
			pid, praw, ok := strings.Cut(strings.TrimSpace(item), "=")
			if !ok || pid == "" || praw == "" {
				errs = append(errs, "TEMPORAL_PAYLOAD_PREVIOUS_KEYS must be a comma-separated list of id=base64key")
				continue
			}
			if !payloadKeyIDPattern.MatchString(pid) {
				errs = append(errs, "TEMPORAL_PAYLOAD_PREVIOUS_KEYS has an id with characters outside letters, digits, '.', '_' and '-' (or longer than 32)")
				continue
			}
			if pid == id {
				errs = append(errs, fmt.Sprintf("TEMPORAL_PAYLOAD_PREVIOUS_KEYS lists the current key id %q", pid))
				continue
			}
			if _, dup := cfg.Temporal.PreviousPayloadKeys[pid]; dup {
				errs = append(errs, fmt.Sprintf("TEMPORAL_PAYLOAD_PREVIOUS_KEYS lists id %q twice", pid))
				continue
			}
			if key := decode(fmt.Sprintf("TEMPORAL_PAYLOAD_PREVIOUS_KEYS key %q", pid), praw); key != nil {
				cfg.Temporal.PreviousPayloadKeys[pid] = key
			}
		}
	}
	sort.Strings(errs) // stable order for the same input
	return errs
}

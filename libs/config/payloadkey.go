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
// metadata of every encrypted payload and is the first part of an internal API
// token, whose parts are separated by '.', so a '.' is not allowed. It is the
// same rule as libs/internalapi's KeyRing check.
var payloadKeyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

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

// keyRing is a current key with its id and the previous keys that only decrypt
// or verify, as read from three environment variables.
type keyRing struct {
	ID       string
	Key      []byte
	Previous map[string][]byte
}

// loadKeyRing reads and validates one key family: the id (default "k1"), the
// current key (base64, 32 bytes, required, the published placeholder refused
// outside development) and the previous keys ("id=base64,..."). No message
// contains a key or any part of one. It serves the Temporal payload codec and the
// internal API signing key alike, so both follow one rule.
func loadKeyRing(env, idVar, keyVar, prevVar string) (keyRing, []string) {
	var errs []string
	var out keyRing
	id := envOr(idVar, "k1")
	out.ID = id
	if !payloadKeyIDPattern.MatchString(id) {
		errs = append(errs, idVar+" must be 1 to 32 characters of letters, digits, '_' or '-'")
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

	raw := os.Getenv(keyVar)
	if raw == "" {
		errs = append(errs, keyVar+" is required")
	} else if key := decode(keyVar, raw); key != nil {
		out.Key = key
		if env != "development" {
			if reason := weakPayloadKey(raw, key); reason != "" {
				errs = append(errs, keyVar+" is not acceptable outside APP_ENV=development: "+reason)
			}
		}
	}

	if prev := strings.TrimSpace(os.Getenv(prevVar)); prev != "" {
		out.Previous = map[string][]byte{}
		for _, item := range strings.Split(prev, ",") {
			pid, praw, ok := strings.Cut(strings.TrimSpace(item), "=")
			if !ok || pid == "" || praw == "" {
				errs = append(errs, prevVar+" must be a comma-separated list of id=base64key")
				continue
			}
			if !payloadKeyIDPattern.MatchString(pid) {
				errs = append(errs, prevVar+" has an id with characters outside letters, digits, '_' and '-' (or longer than 32)")
				continue
			}
			if pid == id {
				errs = append(errs, fmt.Sprintf("%s lists the current key id %q", prevVar, pid))
				continue
			}
			if _, dup := out.Previous[pid]; dup {
				errs = append(errs, fmt.Sprintf("%s lists id %q twice", prevVar, pid))
				continue
			}
			if key := decode(fmt.Sprintf("%s key %q", prevVar, pid), praw); key != nil {
				out.Previous[pid] = key
			}
		}
	}
	return out, errs
}

// loadPayloadKeys reads and validates TEMPORAL_PAYLOAD_KEY_ID, TEMPORAL_PAYLOAD_KEY
// and TEMPORAL_PAYLOAD_PREVIOUS_KEYS into cfg.Temporal and returns the problems it
// found.
func loadPayloadKeys(cfg *Config) []string {
	ring, errs := loadKeyRing(cfg.Env, "TEMPORAL_PAYLOAD_KEY_ID", "TEMPORAL_PAYLOAD_KEY", "TEMPORAL_PAYLOAD_PREVIOUS_KEYS")
	cfg.Temporal.PayloadKeyID, cfg.Temporal.PayloadKey, cfg.Temporal.PreviousPayloadKeys = ring.ID, ring.Key, ring.Previous
	sort.Strings(errs) // stable order for the same input
	return errs
}

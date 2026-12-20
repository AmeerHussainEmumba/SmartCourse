package config

import (
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

// InternalAPITargets are the services the orchestrator calls, in the order their
// settings are read. Each has its own URL and its own signing key.
var InternalAPITargets = []string{"course", "identity", "analytics", "notification"}

// InternalAPIConfig is the settings of the internal API between the orchestrator
// and the services (ADR-0039). A service that exposes steps asks for the server
// group; the orchestrator asks for the client group.
//
// Every service has its own key: the orchestrator holds one per service it
// calls, a service holds only its own, so a key that leaks from one service
// cannot forge calls to another. The service also checks the token's issuer
// against the services allowed to call it.
type InternalAPIConfig struct {
	// Addr is INTERNAL_API_ADDR (default per service: ":8191" for course-api,
	// ":8190" for identity-api, see Requirements.InternalAPIAddr): where a service's
	// internal listener binds. It is never published to the host in compose.
	Addr string
	// KeyID, SigningKey and PreviousKeys are INTERNAL_API_KEY_ID (default "k1"),
	// INTERNAL_API_SIGNING_KEY (base64, 32 bytes) and INTERNAL_API_PREVIOUS_KEYS
	// ("id=base64,..."): this service's own key, which verifies the tokens it
	// receives (server group only).
	KeyID        string
	SigningKey   []byte
	PreviousKeys map[string][]byte
	// Issuers is INTERNAL_API_ISSUERS (default "orchestrator"): the services
	// allowed to call this one.
	Issuers []string
	// Targets are the services the orchestrator calls (client group only), keyed
	// by name (see InternalAPITargets).
	Targets map[string]InternalAPITarget
	// Timeout is INTERNAL_API_TIMEOUT (default 20s): one call of the orchestrator.
	Timeout time.Duration
}

// InternalAPITarget is one service the orchestrator calls: INTERNAL_API_<NAME>_URL
// and that service's key, INTERNAL_API_<NAME>_KEY_ID (default "k1"),
// INTERNAL_API_<NAME>_SIGNING_KEY and INTERNAL_API_<NAME>_PREVIOUS_KEYS.
type InternalAPITarget struct {
	URL          string
	KeyID        string
	SigningKey   []byte
	PreviousKeys map[string][]byte
}

// loadInternalAPI reads INTERNAL_API_* into cfg.InternalAPI and returns the
// problems it found. server asks for the listener address (defaultAddr is the
// service's own default), its own key and the allowed issuers; client for every
// target's URL and key.
func loadInternalAPI(cfg *Config, server, client bool, defaultAddr string) []string {
	var errs []string
	c := &cfg.InternalAPI
	if server {
		ring, rerrs := loadKeyRing(cfg.Env, "INTERNAL_API_KEY_ID", "INTERNAL_API_SIGNING_KEY", "INTERNAL_API_PREVIOUS_KEYS")
		errs = append(errs, rerrs...)
		c.KeyID, c.SigningKey, c.PreviousKeys = ring.ID, ring.Key, ring.Previous
		if defaultAddr == "" {
			defaultAddr = ":8191"
		}
		c.Addr = envOr("INTERNAL_API_ADDR", defaultAddr)
		if !strings.Contains(c.Addr, ":") {
			errs = append(errs, "INTERNAL_API_ADDR must be a host:port or :port address")
		}
		c.Issuers = nil
		for _, iss := range strings.Split(envOr("INTERNAL_API_ISSUERS", "orchestrator"), ",") {
			if iss = strings.TrimSpace(iss); iss != "" {
				c.Issuers = append(c.Issuers, iss)
			}
		}
		if len(c.Issuers) == 0 {
			errs = append(errs, "INTERNAL_API_ISSUERS must name at least one calling service")
		}
	}
	if d := os.Getenv("INTERNAL_API_TIMEOUT"); d != "" {
		t, err := time.ParseDuration(d)
		if err != nil || t <= 0 || t > 25*time.Second {
			errs = append(errs, "INTERNAL_API_TIMEOUT must be a duration above 0 and at most 25s (the activity limit is 30s)")
		}
		c.Timeout = t
	} else {
		c.Timeout = 20 * time.Second
	}
	if client {
		c.Targets = map[string]InternalAPITarget{}
		for _, name := range InternalAPITargets {
			prefix := "INTERNAL_API_" + strings.ToUpper(name) + "_"
			ring, rerrs := loadKeyRing(cfg.Env, prefix+"KEY_ID", prefix+"SIGNING_KEY", prefix+"PREVIOUS_KEYS")
			errs = append(errs, rerrs...)
			t := InternalAPITarget{URL: os.Getenv(prefix + "URL"), KeyID: ring.ID, SigningKey: ring.Key, PreviousKeys: ring.Previous}
			if t.URL == "" {
				errs = append(errs, prefix+"URL is required")
			} else if u, err := url.Parse(t.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				errs = append(errs, fmt.Sprintf("%sURL must be an http(s) URL", prefix))
			} else if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
				// The token is bound to the request path; a prefix here would be
				// sent but not signed, and every call would be refused (401).
				errs = append(errs, fmt.Sprintf("%sURL must be scheme://host:port only, with no path, query or credentials", prefix))
			}
			c.Targets[name] = t
		}
		if cfg.Env != "development" {
			seen := map[string]string{}
			for _, name := range InternalAPITargets {
				k := string(c.Targets[name].SigningKey)
				if other, ok := seen[k]; ok && k != "" {
					errs = append(errs, fmt.Sprintf("INTERNAL_API_%s_SIGNING_KEY and INTERNAL_API_%s_SIGNING_KEY must differ outside APP_ENV=development (each service has its own key)", strings.ToUpper(other), strings.ToUpper(name)))
				}
				seen[k] = name
			}
		}
	}
	sort.Strings(errs)
	return errs
}

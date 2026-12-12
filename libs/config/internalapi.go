package config

import (
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

// InternalAPIConfig is the settings of the internal API between the orchestrator
// and the services (ADR-0039). A service that exposes steps asks for the server
// group; the orchestrator asks for the client group.
type InternalAPIConfig struct {
	// Addr is INTERNAL_API_ADDR (default per service: ":8191" for course-api,
	// ":8190" for identity-api, see Requirements.InternalAPIAddr): where a service's
	// internal listener binds. It is never published to the host in compose.
	Addr string
	// KeyID, SigningKey and PreviousKeys are INTERNAL_API_KEY_ID (default "k1"),
	// INTERNAL_API_SIGNING_KEY (base64, 32 bytes) and INTERNAL_API_PREVIOUS_KEYS
	// ("id=base64,..."): the shared key that signs and verifies service tokens.
	KeyID        string
	SigningKey   []byte
	PreviousKeys map[string][]byte
	// CourseURL and IdentityURL are INTERNAL_API_COURSE_URL and
	// INTERNAL_API_IDENTITY_URL: where the orchestrator reaches each service.
	CourseURL   string
	IdentityURL string
	// Timeout is INTERNAL_API_TIMEOUT (default 20s): one call of the orchestrator.
	Timeout time.Duration
}

// loadInternalAPI reads INTERNAL_API_* into cfg.InternalAPI and returns the
// problems it found. server asks for the listener address (defaultAddr is the
// service's own default), client for both service URLs. Both need the signing key.
func loadInternalAPI(cfg *Config, server, client bool, defaultAddr string) []string {
	ring, errs := loadKeyRing(cfg.Env, "INTERNAL_API_KEY_ID", "INTERNAL_API_SIGNING_KEY", "INTERNAL_API_PREVIOUS_KEYS")
	c := &cfg.InternalAPI
	c.KeyID, c.SigningKey, c.PreviousKeys = ring.ID, ring.Key, ring.Previous
	if defaultAddr == "" {
		defaultAddr = ":8191"
	}
	c.Addr = envOr("INTERNAL_API_ADDR", defaultAddr)
	if server && !strings.Contains(c.Addr, ":") {
		errs = append(errs, "INTERNAL_API_ADDR must be a host:port or :port address")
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
	c.CourseURL, c.IdentityURL = os.Getenv("INTERNAL_API_COURSE_URL"), os.Getenv("INTERNAL_API_IDENTITY_URL")
	if client && c.CourseURL == "" {
		errs = append(errs, "INTERNAL_API_COURSE_URL is required")
	}
	if client && c.IdentityURL == "" {
		errs = append(errs, "INTERNAL_API_IDENTITY_URL is required")
	}
	for name, raw := range map[string]string{"INTERNAL_API_COURSE_URL": c.CourseURL, "INTERNAL_API_IDENTITY_URL": c.IdentityURL} {
		if raw == "" {
			continue
		}
		if u, err := url.Parse(raw); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Sprintf("%s must be an http(s) URL", name))
		}
	}
	sort.Strings(errs)
	return errs
}

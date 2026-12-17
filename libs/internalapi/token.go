package internalapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	// DefaultTokenTTL is how long a token the Signer makes stays valid. Each call
	// makes its own, so it only has to outlive the request.
	DefaultTokenTTL = time.Minute
	// maxTokenLifetime is the longest exp-iat a Verifier accepts, so a token that
	// leaks cannot be used for long even if its signer was misconfigured.
	maxTokenLifetime = 5 * time.Minute
	leeway           = 5 * time.Second
	minKeyLen        = 32
)

// Claims are what a token says: who made the call (the calling service), for
// which service it is meant, and when.
type Claims struct {
	Issuer   string `json:"iss"`
	Audience string `json:"aud"`
	IssuedAt int64  `json:"iat"`
	Expires  int64  `json:"exp"`
}

// KeyRing is the signing keys: the current one signs and verifies, previous ones
// only verify, so a key rotates without a window in which calls fail.
type KeyRing struct {
	CurrentID string
	Current   []byte
	Previous  map[string][]byte
}

func (k KeyRing) validate() error {
	if k.CurrentID == "" || strings.ContainsAny(k.CurrentID, ". ") {
		return fmt.Errorf("internalapi: the current key id must be set and contain no '.' or space")
	}
	if len(k.Current) < minKeyLen {
		return fmt.Errorf("internalapi: the signing key must be at least %d bytes", minKeyLen)
	}
	for id, key := range k.Previous {
		if id == "" || strings.ContainsAny(id, ". ") || len(key) < minKeyLen {
			return fmt.Errorf("internalapi: a previous key is malformed")
		}
	}
	return nil
}

func (k KeyRing) key(id string) ([]byte, bool) {
	if id == k.CurrentID {
		return k.Current, true
	}
	key, ok := k.Previous[id]
	return key, ok
}

// Signer makes the tokens a service sends. Each receiving service has its own
// key (rings, keyed by audience), so a key that leaks from one service cannot
// forge calls to another.
type Signer struct {
	issuer string
	rings  map[string]KeyRing
	ttl    time.Duration
	now    func() time.Time
}

// NewSigner returns a Signer for the calling service issuer, holding one key ring
// per service it calls. A zero ttl means DefaultTokenTTL.
func NewSigner(issuer string, rings map[string]KeyRing, ttl time.Duration) (*Signer, error) {
	if issuer == "" {
		return nil, fmt.Errorf("internalapi: the issuer (the calling service) must be set")
	}
	if len(rings) == 0 {
		return nil, fmt.Errorf("internalapi: the signer needs the key of at least one service")
	}
	for aud, ring := range rings {
		if aud == "" {
			return nil, fmt.Errorf("internalapi: a key ring has no audience")
		}
		if err := ring.validate(); err != nil {
			return nil, fmt.Errorf("%w (audience %s)", err, aud)
		}
	}
	if ttl <= 0 {
		ttl = DefaultTokenTTL
	}
	if ttl > maxTokenLifetime {
		return nil, fmt.Errorf("internalapi: the token lifetime is capped at %s", maxTokenLifetime)
	}
	return &Signer{issuer: issuer, rings: rings, ttl: ttl, now: time.Now}, nil
}

// Signs reports whether s holds the key of the service audience.
func (s *Signer) Signs(audience string) bool {
	_, ok := s.rings[audience]
	return ok
}

func mac(key []byte, signed string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(signed))
	return h.Sum(nil)
}

var b64 = base64.RawURLEncoding

// Token returns a token for a call to the service audience, signed with that
// service's current key: <key id>.<claims>.<HMAC-SHA256 over the first two
// parts>. It returns "" when s has no key for audience (NewClient refuses that
// case up front).
func (s *Signer) Token(audience string) string {
	ring, ok := s.rings[audience]
	if !ok {
		return ""
	}
	now := s.now()
	claims, _ := json.Marshal(Claims{Issuer: s.issuer, Audience: audience, IssuedAt: now.Unix(), Expires: now.Add(s.ttl).Unix()})
	signed := ring.CurrentID + "." + b64.EncodeToString(claims)
	return signed + "." + b64.EncodeToString(mac(ring.Current, signed))
}

// Verifier checks the tokens a service receives.
type Verifier struct {
	audience string
	ring     KeyRing
	issuers  map[string]bool
	now      func() time.Time
}

// NewVerifier returns a Verifier for the service audience: only a token made for
// that service, signed with its own key and issued by one of issuers (the
// services allowed to call it, normally only the orchestrator), is accepted.
func NewVerifier(audience string, ring KeyRing, issuers ...string) (*Verifier, error) {
	if audience == "" {
		return nil, fmt.Errorf("internalapi: the audience (this service) must be set")
	}
	if err := ring.validate(); err != nil {
		return nil, err
	}
	if len(issuers) == 0 {
		return nil, fmt.Errorf("internalapi: the verifier needs at least one allowed issuer")
	}
	allowed := make(map[string]bool, len(issuers))
	for _, iss := range issuers {
		if iss == "" {
			return nil, fmt.Errorf("internalapi: an allowed issuer is empty")
		}
		allowed[iss] = true
	}
	return &Verifier{audience: audience, ring: ring, issuers: allowed, now: time.Now}, nil
}

// Verify returns the token's claims, or ErrUnauthorized.
func (v *Verifier) Verify(token string) (Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Claims{}, ErrUnauthorized
	}
	key, ok := v.ring.key(parts[0])
	if !ok {
		return Claims{}, ErrUnauthorized
	}
	sig, err := b64.DecodeString(parts[2])
	if err != nil || !hmac.Equal(sig, mac(key, parts[0]+"."+parts[1])) {
		return Claims{}, ErrUnauthorized
	}
	raw, err := b64.DecodeString(parts[1])
	if err != nil {
		return Claims{}, ErrUnauthorized
	}
	var c Claims
	if err := json.Unmarshal(raw, &c); err != nil {
		return Claims{}, ErrUnauthorized
	}
	now := v.now()
	issued, expires := time.Unix(c.IssuedAt, 0), time.Unix(c.Expires, 0)
	switch {
	case c.Audience != v.audience, !v.issuers[c.Issuer]:
		return Claims{}, ErrUnauthorized
	case now.After(expires.Add(leeway)), issued.After(now.Add(leeway)):
		return Claims{}, ErrUnauthorized
	case expires.Sub(issued) > maxTokenLifetime:
		return Claims{}, ErrUnauthorized
	}
	return c, nil
}

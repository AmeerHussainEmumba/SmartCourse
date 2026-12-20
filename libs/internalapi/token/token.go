package token

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// ErrUnauthorized is what token verification returns for any bad token. It never
// says why (a wrong signature, an unknown key id, an expired token, a wrong
// audience look the same to the caller), so it is no oracle.
var ErrUnauthorized = errors.New("internalapi: unauthorized")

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
// which service it is meant, when, and which request it is for. The request
// binding (method, path, SHA-256 of the body, the flow identity headers and the
// actor header) means a token captured in flight authorizes that one call only:
// not any route of the service for its minute, and not the same route replayed
// under another activity id (which would run the step again) or another actor.
type Claims struct {
	Version    int    `json:"v"`
	Issuer     string `json:"iss"`
	Audience   string `json:"aud"`
	IssuedAt   int64  `json:"iat"`
	Expires    int64  `json:"exp"`
	Method     string `json:"mth"`
	Path       string `json:"pth"`
	BodyHash   string `json:"bh"`
	WorkflowID string `json:"wid"`
	RunID      string `json:"rid"`
	ActivityID string `json:"aid"`
	Step       string `json:"stp"`
	Actor      string `json:"act"`
}

// claimsVersion is the Claims shape this package makes and accepts. Version 2
// added the flow identity and the actor; a version 1 token is refused.
const claimsVersion = 2

// Request headers of an internal call: the identity of the workflow activity
// making it and the actor. internalapi re-exports them.
const (
	HeaderWorkflowID = "X-Flow-Workflow-Id"
	HeaderRunID      = "X-Flow-Run-Id"
	HeaderActivityID = "X-Flow-Activity-Id"
	// HeaderStep is the activity's type name (the step), part of every event id.
	HeaderStep  = "X-Flow-Step"
	HeaderActor = "X-Actor-Id"
)

// Identity is who is calling: one run of one activity of one workflow.
type Identity struct {
	WorkflowID string
	RunID      string
	ActivityID string
	// Step is the activity's type name; with WorkflowID it names the events.
	Step string
}

// Valid reports whether every part is set.
func (i Identity) Valid() bool {
	return i.WorkflowID != "" && i.RunID != "" && i.ActivityID != "" && i.Step != ""
}

// Key is the identity of the activity run: the same on every retry of it.
func (i Identity) Key() string { return i.WorkflowID + "/" + i.RunID + "/" + i.ActivityID }

// Binding is the request a token is made for: the method, path and body, and the
// values of the flow identity headers and of the actor header (empty when the
// request has none).
type Binding struct {
	Method string
	Path   string
	Body   []byte
	Flow   Identity
	Actor  string
}

// BindingOf is the Binding of the received request r whose body is body: what
// the server verifies the token against.
func BindingOf(r *http.Request, body []byte) Binding {
	return Binding{
		Method: r.Method, Path: r.URL.Path, Body: body,
		Flow: Identity{
			WorkflowID: r.Header.Get(HeaderWorkflowID), RunID: r.Header.Get(HeaderRunID),
			ActivityID: r.Header.Get(HeaderActivityID), Step: r.Header.Get(HeaderStep),
		},
		Actor: r.Header.Get(HeaderActor),
	}
}

func (b Binding) hash() string {
	sum := sha256.Sum256(b.Body)
	return b64.EncodeToString(sum[:])
}

// KeyRing is the signing keys: the current one signs and verifies, previous ones
// only verify, so a key rotates without a window in which calls fail.
type KeyRing struct {
	CurrentID string
	Current   []byte
	Previous  map[string][]byte
}

// keyIDPattern is what a key id may look like: the first part of a token, so no
// '.'. libs/config applies the same rule to the configured ids.
var keyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

func (k KeyRing) validate() error {
	if !keyIDPattern.MatchString(k.CurrentID) {
		return fmt.Errorf("internalapi: the current key id must be 1 to 32 letters, digits, '_' or '-'")
	}
	if len(k.Current) < minKeyLen {
		return fmt.Errorf("internalapi: the signing key must be at least %d bytes", minKeyLen)
	}
	for id, key := range k.Previous {
		if !keyIDPattern.MatchString(id) || len(key) < minKeyLen {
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

// Token returns a token for the request b to the service audience, signed with
// that service's current key: <key id>.<claims>.<HMAC-SHA256 over the first two
// parts>. It returns "" when s has no key for audience (NewClient refuses that
// case up front).
func (s *Signer) Token(audience string, b Binding) string {
	ring, ok := s.rings[audience]
	if !ok {
		return ""
	}
	now := s.now()
	claims, _ := json.Marshal(Claims{
		Version: claimsVersion, Issuer: s.issuer, Audience: audience, IssuedAt: now.Unix(), Expires: now.Add(s.ttl).Unix(),
		Method: b.Method, Path: b.Path, BodyHash: b.hash(),
		WorkflowID: b.Flow.WorkflowID, RunID: b.Flow.RunID, ActivityID: b.Flow.ActivityID, Step: b.Flow.Step,
		Actor: b.Actor,
	})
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

// Verify returns the token's claims if it is valid and made for the request b,
// or ErrUnauthorized.
func (v *Verifier) Verify(token string, b Binding) (Claims, error) {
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
	case c.Version != claimsVersion, c.Method != b.Method, c.Path != b.Path,
		!hmac.Equal([]byte(c.BodyHash), []byte(b.hash())):
		return Claims{}, ErrUnauthorized
	case c.WorkflowID != b.Flow.WorkflowID, c.RunID != b.Flow.RunID,
		c.ActivityID != b.Flow.ActivityID, c.Step != b.Flow.Step, c.Actor != b.Actor:
		return Claims{}, ErrUnauthorized
	}
	return c, nil
}

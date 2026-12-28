// Access tokens (system design, "Signing keys"): EdDSA (Ed25519), 15 minutes,
// carrying the kid of the key that signed them and the audience. Only identity
// holds the private key; every other API verifies with the public keys. The
// token says who (sub) and which session (sid), nothing more: the role and status
// are read from the auth Redis on every request, so a change counts at once.
//
// The signing method is asserted on parse: accepting the alg header unchecked
// permits alg:none and algorithm-confusion attacks.
package auth

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// Claims are an access token's claims.
type Claims struct {
	SessionID string `json:"sid"`
	jwt.RegisteredClaims
}

// ErrInvalidToken is every reason an access token is refused.
var ErrInvalidToken = errors.New("invalid or expired token")

// IssueAccessToken signs a token for userID's session sessionID with the
// configured private key. It returns the token and when it expires.
func IssueAccessToken(cfg config.JWTConfig, userID, sessionID uuid.UUID, now time.Time) (string, time.Time, error) {
	if cfg.PrivateKey == nil {
		return "", time.Time{}, errors.New("auth: no private key: only identity issues tokens")
	}
	exp := now.Add(cfg.AccessTokenTTL)
	claims := Claims{
		SessionID: sessionID.String(),
		RegisteredClaims: jwt.RegisteredClaims{
			Subject: userID.String(), Issuer: cfg.Issuer, Audience: jwt.ClaimStrings{cfg.Audience},
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(exp),
		},
	}
	t := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	t.Header["kid"] = cfg.KeyID
	signed, err := t.SignedString(cfg.PrivateKey)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign access token: %w", err)
	}
	return signed, exp, nil
}

// ParseAccessToken verifies the signature (EdDSA only, with the key its kid
// names), issuer, audience and expiry, and returns the user and session ids.
func ParseAccessToken(cfg config.JWTConfig, raw string) (userID, sessionID uuid.UUID, err error) {
	claims := &Claims{}
	tok, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodEdDSA {
			return nil, fmt.Errorf("unexpected signing method %v", t.Header["alg"])
		}
		kid, _ := t.Header["kid"].(string)
		key, ok := cfg.PublicKeys[kid]
		if !ok {
			return nil, errors.New("unknown key id")
		}
		return ed25519.PublicKey(key), nil
	}, jwt.WithIssuer(cfg.Issuer), jwt.WithAudience(cfg.Audience), jwt.WithExpirationRequired(),
		jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}))
	if err != nil || !tok.Valid {
		return uuid.Nil, uuid.Nil, ErrInvalidToken
	}
	if userID, err = uuid.Parse(claims.Subject); err != nil {
		return uuid.Nil, uuid.Nil, ErrInvalidToken
	}
	if sessionID, err = uuid.Parse(claims.SessionID); err != nil {
		return uuid.Nil, uuid.Nil, ErrInvalidToken
	}
	return userID, sessionID, nil
}

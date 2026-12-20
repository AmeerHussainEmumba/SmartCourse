package auth

import (
	"crypto/ed25519"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

func testJWT(t *testing.T) config.JWTConfig {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return config.JWTConfig{
		KeyID: "k1", PrivateKey: priv, PublicKeys: map[string]ed25519.PublicKey{"k1": priv.Public().(ed25519.PublicKey)},
		Issuer: "smartcourse", Audience: "smartcourse-api", AccessTokenTTL: 15 * time.Minute,
	}
}

func TestAccessToken_RoundTripCarriesOnlyUserAndSession(t *testing.T) {
	cfg := testJWT(t)
	uid, sid := uuid.New(), uuid.New()
	tok, exp, err := IssueAccessToken(cfg, uid, sid, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if time.Until(exp) > 15*time.Minute || time.Until(exp) < 14*time.Minute {
		t.Errorf("expiry %v", exp)
	}
	gu, gs, err := ParseAccessToken(cfg, tok)
	if err != nil || gu != uid || gs != sid {
		t.Fatalf("parse = %v %v %v", gu, gs, err)
	}
	// The verifier needs only the public key.
	verify := cfg
	verify.PrivateKey = nil
	if _, _, err := ParseAccessToken(verify, tok); err != nil {
		t.Fatalf("a verifier with the public key only: %v", err)
	}
}

func TestAccessToken_Refusals(t *testing.T) {
	cfg := testJWT(t)
	uid, sid := uuid.New(), uuid.New()
	good, _, _ := IssueAccessToken(cfg, uid, sid, time.Now())
	expired, _, _ := IssueAccessToken(cfg, uid, sid, time.Now().Add(-time.Hour))
	other := testJWT(t)
	foreign, _, _ := IssueAccessToken(other, uid, sid, time.Now()) // same kid, other key
	wrongAud := cfg
	wrongAud.Audience = "elsewhere"
	aud, _, _ := IssueAccessToken(wrongAud, uid, sid, time.Now())
	unknownKid := cfg
	unknownKid.KeyID = "k9"
	kid, _, _ := IssueAccessToken(unknownKid, uid, sid, time.Now())
	hs, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"sub": uid.String(), "sid": sid.String(), "iss": "smartcourse", "aud": "smartcourse-api", "exp": time.Now().Add(time.Hour).Unix()}).SignedString([]byte("k"))
	none, _ := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{"sub": uid.String(), "sid": sid.String(), "exp": time.Now().Add(time.Hour).Unix()}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	for name, tok := range map[string]string{
		"expired": expired, "signed by another key": foreign, "wrong audience": aud, "unknown kid": kid,
		"HS256": hs, "alg none": none, "garbage": "a.b.c", "tampered": tamper(good),
	} {
		if _, _, err := ParseAccessToken(cfg, tok); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if !strings.Contains(good, ".") {
		t.Fatal("not a JWT")
	}
}

func TestIssueAccessToken_NeedsThePrivateKey(t *testing.T) {
	cfg := testJWT(t)
	cfg.PrivateKey = nil
	if _, _, err := IssueAccessToken(cfg, uuid.New(), uuid.New(), time.Now()); err == nil {
		t.Fatal("a service without the private key issued a token")
	}
}

// tamper changes one character well inside the signature (the last characters
// of a base64url signature can carry padding bits, so changing them may leave
// the decoded signature as it was).
func tamper(tok string) string {
	i := len(tok) - 10
	c := byte('A')
	if tok[i] == 'A' {
		c = 'B'
	}
	return tok[:i] + string(c) + tok[i+1:]
}

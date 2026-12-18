package config

import (
	"strings"
	"testing"
)

const devJWTSeed = "c21hcnRjb3Vyc2UtZGV2LWp3dC1lZDI1NTE5LXNlZWQ="

func authEnv(t *testing.T, appEnv string) {
	t.Helper()
	t.Setenv("APP_ENV", appEnv)
	for _, k := range []string{"JWT_KEY_ID", "JWT_PRIVATE_KEY", "JWT_PUBLIC_KEYS", "JWT_ISSUER", "JWT_AUDIENCE", "JWT_ACCESS_TTL",
		"REFRESH_TOKEN_KEY", "SESSION_MAX_PER_USER", "REFRESH_CONCURRENCY", "AUTH_REDIS_WAIT_REPLICAS", "AUTH_REDIS_WAIT_TIMEOUT"} {
		t.Setenv(k, "")
	}
}

// A verifier needs the public keys; a signer needs the private key and the
// refresh key, and trusts its own public key without a list.
func TestJWT_VerifierNeedsPublicKeys_SignerNeedsPrivateAndRefreshKeys(t *testing.T) {
	authEnv(t, "development")
	if _, err := LoadWith(Requirements{JWT: true}); err == nil || !strings.Contains(err.Error(), "JWT_PUBLIC_KEYS is required") {
		t.Fatalf("verifier without keys: %v", err)
	}
	_, err := LoadWith(Requirements{JWTSigner: true})
	if err == nil || !strings.Contains(err.Error(), "JWT_PRIVATE_KEY is required") || !strings.Contains(err.Error(), "REFRESH_TOKEN_KEY is required") {
		t.Fatalf("signer without keys: %v", err)
	}
	t.Setenv("JWT_PRIVATE_KEY", devJWTSeed)
	t.Setenv("REFRESH_TOKEN_KEY", randomKey(t))
	cfg, err := LoadWith(Requirements{JWTSigner: true})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.JWT.PrivateKey == nil || !cfg.JWT.PublicKeys["k1"].Equal(cfg.JWT.PrivateKey.Public()) {
		t.Fatal("the signer must hold its private key and trust its own public key")
	}
	if cfg.JWT.Audience != "smartcourse-api" || cfg.JWT.Issuer != "smartcourse" || cfg.JWT.AccessTokenTTL.Minutes() != 15 {
		t.Errorf("defaults = %+v", cfg.JWT)
	}
	if cfg.Session.IdleTTL.Hours() != 7*24 || cfg.Session.MaxTTL.Hours() != 30*24 || cfg.Session.MaxPerUser != 10 {
		t.Errorf("session = %+v", cfg.Session)
	}
	if cfg.AuthRedis.WaitReplicas != 1 {
		t.Errorf("auth redis = %+v", cfg.AuthRedis)
	}
}

func TestJWT_PublishedDevelopmentKeysAreRefusedOutsideDevelopment(t *testing.T) {
	authEnv(t, "production")
	t.Setenv("JWT_PUBLIC_KEYS", "k1="+devJWTPublicKey)
	if _, err := LoadWith(Requirements{JWT: true}); err == nil || !strings.Contains(err.Error(), "published development key") {
		t.Fatalf("dev public key in production: %v", err)
	}
	t.Setenv("JWT_PRIVATE_KEY", devJWTSeed)
	t.Setenv("REFRESH_TOKEN_KEY", "c21hcnRjb3Vyc2UtZGV2LXJlZnJlc2gtdG9rZW4tazE=")
	_, err := LoadWith(Requirements{JWTSigner: true})
	if err == nil || !strings.Contains(err.Error(), "JWT_PRIVATE_KEY is not acceptable") || !strings.Contains(err.Error(), "REFRESH_TOKEN_KEY is not acceptable") {
		t.Fatalf("dev seeds in production: %v", err)
	}
	if strings.Contains(err.Error(), devJWTSeed) {
		t.Error("the message must not echo a key")
	}
}

func TestJWT_MalformedValuesAreRefused(t *testing.T) {
	for name, kv := range map[string][2]string{
		"public list": {"JWT_PUBLIC_KEYS", "k1"},
		"public size": {"JWT_PUBLIC_KEYS", "k1=c2hvcnQ="},
		"ttl":         {"JWT_ACCESS_TTL", "2h"},
		"key id":      {"JWT_KEY_ID", "has space"},
		"wait":        {"AUTH_REDIS_WAIT_TIMEOUT", "3s"},
		"replicas":    {"AUTH_REDIS_WAIT_REPLICAS", "-1"},
	} {
		authEnv(t, "development")
		t.Setenv("JWT_PUBLIC_KEYS", "k1="+devJWTPublicKey)
		t.Setenv(kv[0], kv[1])
		if _, err := LoadWith(Requirements{JWT: true}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// No WAIT (0 standbys) is a development setting for one local Redis: staging and
// production refuse it, development and test accept it.
func TestAuthRedis_ZeroWaitReplicasOnlyOutsideStagingAndProduction(t *testing.T) {
	for _, tc := range []struct {
		env string
		ok  bool
	}{{"development", true}, {"test", true}, {"staging", false}, {"production", false}} {
		authEnv(t, tc.env)
		t.Setenv("AUTH_REDIS_WAIT_REPLICAS", "0")
		cfg, errs := loadAuthRedis(tc.env, func(k string, d int) int {
			if k == "AUTH_REDIS_WAIT_REPLICAS" {
				return 0
			}
			return d
		})
		if got := len(errs) == 0; got != tc.ok {
			t.Errorf("%s: errors %v, want ok=%v", tc.env, errs, tc.ok)
		}
		if !tc.ok && !strings.Contains(strings.Join(errs, ";"), "AUTH_REDIS_WAIT_REPLICAS must be at least 1") {
			t.Errorf("%s: message %v", tc.env, errs)
		}
		if cfg.WaitReplicas != 0 {
			t.Errorf("%s: WaitReplicas = %d", tc.env, cfg.WaitReplicas)
		}
		if _, errs := loadAuthRedis(tc.env, func(_ string, d int) int { return d }); len(errs) != 0 {
			t.Errorf("%s: the default (1) is refused: %v", tc.env, errs)
		}
	}
}

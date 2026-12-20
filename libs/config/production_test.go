package config

import (
	"strings"
	"testing"
)

func prodCfg() *Config {
	c := &Config{Env: "production"}
	c.Postgres.DSN = "postgres://svc_course:Str0ng-pw@pgbouncer:6432/smartcourse?sslmode=verify-full"
	c.Redis.Auth = RedisEndpoint{Addr: "a:6379", Password: "a-strong-one"}
	c.MinIO.Endpoint, c.MinIO.SecretAccessKey = "https://s3.example", "s3cr3t-long"
	c.Mongo.URI = "mongodb://audit:M0ngo-pw@m:27017/?TLS=true"
	c.SMTP.Host, c.SMTP.StartTLS = "smtp.example", true
	return c
}

func TestProduction_AGoodConfigPasses(t *testing.T) {
	if errs := productionErrs(prodCfg()); len(errs) != 0 {
		t.Fatalf("errs = %v", errs)
	}
}

func TestProduction_EachWeaknessIsRefused(t *testing.T) {
	cases := map[string]func(*Config){
		"sslmode":                 func(c *Config) { c.Postgres.DSN = strings.Replace(c.Postgres.DSN, "verify-full", "disable", 1) },
		"POSTGRES_DSN must carry": func(c *Config) { c.Postgres.DSN = strings.Replace(c.Postgres.DSN, "Str0ng-pw", "svc_course_dev", 1) },
		"REDIS_AUTH_PASSWORD":     func(c *Config) { c.Redis.Auth.Password = "redis_auth_dev" },
		"MINIO_SECRET_ACCESS_KEY": func(c *Config) { c.MinIO.SecretAccessKey = "svc-assets-dev-secret" },
		"MONGO_URI must enable":   func(c *Config) { c.Mongo.URI = "mongodb+srv://audit:M0ngo-pw@m/?tls=false" },
		"certificate checks":      func(c *Config) { c.Mongo.URI = "mongodb://audit:M0ngo-pw@m:27017/?TLS=true&tlsInsecure=true" },
		"MONGO_URI must carry":    func(c *Config) { c.Mongo.URI = "mongodb://smartcourse:smartcourse@m:27017/?tls=true" },
		"MINIO_PUBLIC_ENDPOINT":   func(c *Config) { c.MinIO.PublicEndpoint = "http://cdn.example" },
		"MINIO_ENDPOINT must":     func(c *Config) { c.MinIO.Endpoint, c.MinIO.UseSSL = "http://s3.example", true },
		"APP_ENV must":            func(c *Config) { c.Env = "prod" },
		"SMTP_STARTTLS":           func(c *Config) { c.SMTP.StartTLS = false },
	}
	for want, breakIt := range cases {
		c := prodCfg()
		breakIt(c)
		errs := productionErrs(c)
		if len(errs) != 1 || !strings.Contains(errs[0], want) {
			t.Errorf("%s: errs = %v", want, errs)
		}
	}
}

// A MONGO_URI with no credential at all connects unauthenticated: refused,
// unless the client certificate is the credential (MONGODB-X509).
func TestProduction_MongoNeedsAuthentication(t *testing.T) {
	for uri, ok := range map[string]bool{
		"mongodb://m:27017/?tls=true":                              false,
		"mongodb://audit@m:27017/?tls=true":                        false,
		"mongodb://audit:@m:27017/?tls=true":                       false,
		"mongodb+srv://m/":                                         false,
		"mongodb://m:27017/?tls=true&authMechanism=MONGODB-X509":   true,
		"mongodb+srv://m/?authMechanism=MONGODB-X509":              true,
		"mongodb://audit:M0ngo-pw@m:27017/?tls=true":               true,
		"mongodb://audit:M0ngo-pw@m:27017/?tls=true&authSource=db": true,
	} {
		c := prodCfg()
		c.Mongo.URI = uri
		errs := productionErrs(c)
		if ok && len(errs) != 0 {
			t.Errorf("%s: errs = %v", uri, errs)
		}
		if !ok && (len(errs) != 1 || !strings.Contains(errs[0], "MONGO_URI must carry a user")) {
			t.Errorf("%s: errs = %v, want the credential error", uri, errs)
		}
	}
}

// test runs on real infrastructure, not the local stack: checked like
// staging. Only development is exempt.
func TestProduction_TestIsChecked(t *testing.T) {
	c := prodCfg()
	c.Env = "test"
	c.Postgres.DSN = strings.Replace(c.Postgres.DSN, "Str0ng-pw", "svc_course_dev", 1)
	if errs := productionErrs(c); len(errs) != 1 || !strings.Contains(errs[0], "POSTGRES_DSN must carry") {
		t.Fatalf("errs = %v", errs)
	}
}

func TestProduction_OnlyInProduction(t *testing.T) {
	c := prodCfg()
	c.Env, c.Postgres.DSN = "development", "postgres://u:smartcourse@h/db?sslmode=disable"
	if errs := productionErrs(c); errs != nil {
		t.Fatalf("development must not be checked: %v", errs)
	}
}

// staging is checked like production; an unknown APP_ENV is refused.
func TestProduction_StagingIsChecked(t *testing.T) {
	c := prodCfg()
	c.Env = "staging"
	c.Redis.Auth.Password = ""
	if errs := productionErrs(c); len(errs) != 1 {
		t.Fatalf("errs = %v", errs)
	}
}

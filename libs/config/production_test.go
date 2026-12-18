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
	c.Mongo.URI = "mongodb://m:27017/?tls=true"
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
		"MINIO_ENDPOINT":          func(c *Config) { c.MinIO.Endpoint = "http://s3.example" },
		"MINIO_SECRET_ACCESS_KEY": func(c *Config) { c.MinIO.SecretAccessKey = "svc-assets-dev-secret" },
		"MONGO_URI":               func(c *Config) { c.Mongo.URI = "mongodb://m:27017" },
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

func TestProduction_OnlyInProduction(t *testing.T) {
	c := prodCfg()
	c.Env, c.Postgres.DSN = "development", "postgres://u:smartcourse@h/db?sslmode=disable"
	if errs := productionErrs(c); errs != nil {
		t.Fatalf("development must not be checked: %v", errs)
	}
}

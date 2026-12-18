package config

import (
	"net/url"
	"strings"
)

// devSecrets are the development defaults of docker-compose.yml and
// env.example. None may be used when APP_ENV is production.
var devSecrets = []string{
	"smartcourse", "smartcourse123",
	"svc_identity_dev", "svc_course_dev", "svc_analytics_dev", "svc_notification_dev",
	"redis_auth_dev", "redis_queues_dev", "redis_cache_dev",
	"svc-assets-dev-secret",
}

func isDevSecret(s string) bool {
	for _, d := range devSecrets {
		if s == d {
			return true
		}
	}
	return false
}

// productionErrs are the checks APP_ENV=production adds (schema redesign
// 0.7, R1 3.11): every connection that carries data or credentials is
// encrypted, and no password is empty or a development default. Only what
// the binary configured is checked.
func productionErrs(cfg *Config) []string {
	if cfg.Env != "production" {
		return nil
	}
	var errs []string
	if dsn := cfg.Postgres.DSN; dsn != "" {
		u, err := url.Parse(dsn)
		switch {
		case err != nil:
			errs = append(errs, "POSTGRES_DSN is not a URL")
		default:
			switch u.Query().Get("sslmode") {
			case "require", "verify-ca", "verify-full":
			default:
				errs = append(errs, "POSTGRES_DSN must set sslmode=require, verify-ca or verify-full in production")
			}
			if p, _ := u.User.Password(); p == "" || isDevSecret(p) {
				errs = append(errs, "POSTGRES_DSN must carry a non-default password in production")
			}
		}
	}
	for _, r := range []struct {
		name string
		ep   RedisEndpoint
	}{{"AUTH", cfg.Redis.Auth}, {"QUEUES", cfg.Redis.Queues}, {"CACHE", cfg.Redis.Cache}} {
		if r.ep.Addr != "" && (r.ep.Password == "" || isDevSecret(r.ep.Password)) {
			errs = append(errs, "REDIS_"+r.name+"_PASSWORD must be set to a non-default password in production")
		}
	}
	if cfg.MinIO.Endpoint != "" {
		if !cfg.MinIO.UseSSL && !strings.HasPrefix(cfg.MinIO.Endpoint, "https://") {
			errs = append(errs, "MINIO_ENDPOINT must use TLS (https or MINIO_USE_SSL=true) in production")
		}
		if cfg.MinIO.SecretAccessKey == "" || isDevSecret(cfg.MinIO.SecretAccessKey) {
			errs = append(errs, "MINIO_SECRET_ACCESS_KEY must be a non-default secret in production")
		}
	}
	if m := cfg.Mongo.URI; m != "" && !strings.Contains(m, "tls=true") && !strings.Contains(m, "ssl=true") && !strings.HasPrefix(m, "mongodb+srv://") {
		errs = append(errs, "MONGO_URI must enable TLS (tls=true or mongodb+srv) in production")
	}
	if cfg.SMTP.Host != "" && !cfg.SMTP.StartTLS {
		errs = append(errs, "SMTP_STARTTLS must be true in production")
	}
	return errs
}

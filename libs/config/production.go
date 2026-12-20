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

// productionErrs are the checks every environment but development adds
// (schema redesign 0.7, R1 3.11): Postgres, MinIO, MongoDB and SMTP
// connections are encrypted, and no password is empty or a development
// default. test is checked like staging: only development, the local stack,
// may run on its published defaults. Redis has no TLS setting here: its
// passwords are checked, its transport is the network's (a private network,
// or TLS at a proxy). Kafka and Temporal have neither a credential nor a TLS
// setting in this config: their transport and authentication are the
// network's alone. Only what the binary configured is checked.
func productionErrs(cfg *Config) []string {
	var errs []string
	switch cfg.Env {
	case "development":
		return nil
	case "production", "staging", "test":
	default:
		return []string{"APP_ENV must be development, test, staging or production"}
	}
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
		for key, ep := range map[string]string{"MINIO_ENDPOINT": cfg.MinIO.Endpoint, "MINIO_PUBLIC_ENDPOINT": cfg.MinIO.PublicEndpoint} {
			if ep != "" && !tlsEndpoint(ep, cfg.MinIO.UseSSL) {
				errs = append(errs, key+" must use TLS (https, or no scheme with MINIO_USE_SSL=true) in production")
			}
		}
		if cfg.MinIO.SecretAccessKey == "" || isDevSecret(cfg.MinIO.SecretAccessKey) {
			errs = append(errs, "MINIO_SECRET_ACCESS_KEY must be a non-default secret in production")
		}
	}
	if m := cfg.Mongo.URI; m != "" {
		errs = append(errs, mongoErrsProd(m)...)
	}
	if cfg.SMTP.Host != "" && !cfg.SMTP.StartTLS {
		errs = append(errs, "SMTP_STARTTLS must be true in production")
	}
	return errs
}

// tlsEndpoint reports whether a MinIO endpoint resolves to TLS: an explicit
// scheme wins (the client keeps it), otherwise MINIO_USE_SSL decides.
func tlsEndpoint(ep string, useSSL bool) bool {
	switch {
	case strings.HasPrefix(strings.ToLower(ep), "https://"):
		return true
	case strings.HasPrefix(strings.ToLower(ep), "http://"):
		return false
	default:
		return useSSL
	}
}

// mongoErrsProd checks MONGO_URI: TLS on (tls/ssl=true, or mongodb+srv with
// TLS not turned off), certificate checks not disabled, and authentication:
// a user with a non-default password, or authMechanism=MONGODB-X509 (the
// client certificate is the credential). A URI with neither would connect
// unauthenticated.
func mongoErrsProd(uri string) []string {
	u, err := url.Parse(uri)
	if err != nil {
		return []string{"MONGO_URI is not a URL"}
	}
	q := map[string]string{}
	for k, v := range u.Query() {
		if len(v) > 0 {
			q[strings.ToLower(k)] = strings.ToLower(v[0])
		}
	}
	var errs []string
	tls := q["tls"]
	if tls == "" {
		tls = q["ssl"]
	}
	if tls != "true" && (u.Scheme != "mongodb+srv" || tls == "false") {
		errs = append(errs, "MONGO_URI must enable TLS (tls=true or mongodb+srv) in production")
	}
	if q["tlsinsecure"] == "true" || q["tlsallowinvalidcertificates"] == "true" || q["tlsallowinvalidhostnames"] == "true" {
		errs = append(errs, "MONGO_URI must not disable TLS certificate checks in production")
	}
	if q["authmechanism"] != "mongodb-x509" {
		if p, _ := u.User.Password(); u.User == nil || u.User.Username() == "" || p == "" || isDevSecret(p) {
			errs = append(errs, "MONGO_URI must carry a user with a non-default password (or authMechanism=MONGODB-X509) in production")
		}
	}
	return errs
}

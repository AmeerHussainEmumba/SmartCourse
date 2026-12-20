// Package db owns the PostgreSQL connection (RFC §5.1 — PostgreSQL is the
// single system of record). GORM provides the connection pool, transactions
// (db.Transaction) and query logging; every query in core/ is hand-written SQL
// through tx.Raw / tx.Exec inside those transactions, and none uses GORM's
// model CRUD or associations (RFC §5.9, differences-from-requirements.md
// DR-004 and its 2026-12-18 update).
package db

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"os"
	"strings"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// Open connects to PostgreSQL and sizes the connection pool against the
// configured budget (RFC §13.2 — pool sizing is a hard rule, not a tuning
// afterthought: MaxOpenConns × replicas must stay under Postgres's
// max_connections, with headroom for migrations and operators).
func Open(cfg config.PostgresConfig) (*gorm.DB, error) {
	dsn, err := dsnWithSearchPath(cfg.DSN, cfg.SearchPath)
	if err != nil {
		return nil, fmt.Errorf("build DSN: %w", err)
	}

	gdb, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger:                                   queryLogger(),
		DisableForeignKeyConstraintWhenMigrating: true, // schema is owned by migrations/, not AutoMigrate (RFC §19.15)
	})
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}

	sqlDB, err := gdb.DB()
	if err != nil {
		return nil, fmt.Errorf("get underlying sql.DB: %w", err)
	}
	sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
	sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
	sqlDB.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	// Behind PgBouncer the search_path startup parameter is ignored and the
	// role's default applies: refuse to start when the two differ, rather
	// than query the wrong schema.
	if cfg.SearchPath != "" {
		var got string
		if err := sqlDB.QueryRowContext(ctx, "SHOW search_path").Scan(&got); err != nil {
			return nil, fmt.Errorf("read search_path: %w", err)
		}
		if err := searchPathErr(got, cfg.SearchPath); err != nil {
			return nil, err
		}
	}

	return gdb, nil
}

// dsnWithSearchPath adds search_path as a connection parameter (schema-per-
// service, ADR-0024) rather than running `SET search_path` after connecting
// — the pool opens multiple physical connections, and a single SET only
// affects the one connection that ran it. Setting it in the DSN makes
// pgx (gorm.io/driver/postgres's driver) apply it as a startup parameter on
// every connection the pool opens, pooled or not. No-op if searchPath is
// empty (e.g. a caller that only ever queries fully-qualified names).
func dsnWithSearchPath(dsn, searchPath string) (string, error) {
	if searchPath == "" {
		return dsn, nil
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return "", fmt.Errorf("parse DSN: %w", err)
	}
	q := u.Query()
	q.Set("search_path", searchPath)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// searchPathErr refuses a session search_path that is not the configured
// one (compared by normPath).
func searchPathErr(got, want string) error {
	if normPath(got) != normPath(want) {
		return fmt.Errorf("search_path is %q, want %q: set the role's default (scripts/db-roles.sh) to POSTGRES_SEARCH_PATH", got, want)
	}
	return nil
}

// normPath compares search_path values without spaces or quotes.
func normPath(p string) string {
	return strings.NewReplacer(" ", "", `"`, "").Replace(p)
}

// Ping is used by the readiness probe (RFC §12.5) — a lightweight,
// context-bounded check, never a query against a real table.
func Ping(ctx context.Context, gdb *gorm.DB) error {
	sqlDB, err := gdb.DB()
	if err != nil {
		return err
	}
	return sqlDB.PingContext(ctx)
}

// queryLogger is GORM's default logger at Warn, except that a First/Take that
// finds no row is not logged: the repositories map gorm.ErrRecordNotFound to
// their own not-found errors, so the line was noise (and printed an error-looking
// trace on a normal first run of identity-admin).
func queryLogger() gormlogger.Interface {
	return gormlogger.New(log.New(os.Stdout, "\r\n", log.LstdFlags), gormlogger.Config{
		SlowThreshold:             200 * time.Millisecond,
		LogLevel:                  gormlogger.Warn,
		IgnoreRecordNotFoundError: true,
	})
}

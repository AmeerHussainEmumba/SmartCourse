package coursetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"gorm.io/gorm"
)

// ErrInjected is the error a Faults pool returns for the call it fails.
var ErrInjected = errors.New("coursetest: injected database fault")

// Faults is a connection pool that fails one chosen database call: every
// begin, statement and commit, on the pool or inside a transaction, is
// counted, and the call numbered by FailAt fails (a begin, an exec or a query
// with ErrInjected, a single-row query with a cancelled context, a commit by
// rolling back and returning ErrInjected). It is how the integration tests
// reach the error path after each database call of a transaction and check
// that nothing of the failed transaction stays.
type Faults struct {
	mu    sync.Mutex
	db    *sql.DB
	count int
	at    int
	hit   bool
}

// Faulty returns a handle on db's pool whose calls go through a Faults, and
// the Faults (off until FailAt is called with n > 0).
func Faulty(t *testing.T, db *gorm.DB) (*gorm.DB, *Faults) {
	t.Helper()
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("faults: %v", err)
	}
	f := &Faults{db: sqlDB}
	fdb := db.Session(&gorm.Session{NewDB: true, Context: context.Background()})
	fdb.Statement.ConnPool = f
	return fdb, f
}

// FailAt makes the n-th call from now fail (0: none) and resets the counter.
func (f *Faults) FailAt(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at, f.count, f.hit = n, 0, false
}

// Hit reports whether the chosen call was reached since FailAt.
func (f *Faults) Hit() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hit
}

// Calls is the number of calls counted since FailAt.
func (f *Faults) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.count
}

func (f *Faults) fail() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.count++
	if f.at > 0 && f.count == f.at {
		f.hit = true
		return true
	}
	return false
}

// Sweep runs op once with each of its database calls failing in turn (call 1,
// then call 2, ...) and hands every faulted run's error to check, until a run
// ends before reaching the chosen call. It returns the number of faulted runs and
// that last, unfaulted run's error. op must leave the database as it found
// it when it fails, so that every run starts from the same state.
func (f *Faults) Sweep(t *testing.T, op func() error, check func(n int, err error)) (int, error) {
	t.Helper()
	defer f.FailAt(0)
	for n := 1; n < 1000; n++ {
		f.FailAt(n)
		err := op()
		if !f.Hit() {
			return n - 1, err
		}
		check(n, err)
	}
	t.Fatal("faults: op never finished below 1000 calls")
	return 0, nil
}

func cancelled(ctx context.Context) context.Context {
	c, cancel := context.WithCancel(ctx)
	cancel()
	return c
}

// PrepareContext implements gorm.ConnPool.
func (f *Faults) PrepareContext(ctx context.Context, q string) (*sql.Stmt, error) {
	if f.fail() {
		return nil, ErrInjected
	}
	return f.db.PrepareContext(ctx, q)
}

// ExecContext implements gorm.ConnPool.
func (f *Faults) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	if f.fail() {
		return nil, ErrInjected
	}
	return f.db.ExecContext(ctx, q, args...)
}

// QueryContext implements gorm.ConnPool.
func (f *Faults) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	if f.fail() {
		return nil, ErrInjected
	}
	return f.db.QueryContext(ctx, q, args...)
}

// QueryRowContext implements gorm.ConnPool; a failed call's row holds
// context.Canceled (database/sql offers no other way to build a failed row).
func (f *Faults) QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row {
	if f.fail() {
		return f.db.QueryRowContext(cancelled(ctx), q, args...)
	}
	return f.db.QueryRowContext(ctx, q, args...)
}

// BeginTx implements gorm.ConnPoolBeginner.
func (f *Faults) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	if f.fail() {
		return nil, ErrInjected
	}
	tx, err := f.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &faultTx{f: f, tx: tx}, nil
}

type faultTx struct {
	f  *Faults
	tx *sql.Tx
}

func (t *faultTx) PrepareContext(ctx context.Context, q string) (*sql.Stmt, error) {
	if t.f.fail() {
		return nil, ErrInjected
	}
	return t.tx.PrepareContext(ctx, q)
}

func (t *faultTx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	if t.f.fail() {
		return nil, ErrInjected
	}
	return t.tx.ExecContext(ctx, q, args...)
}

func (t *faultTx) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	if t.f.fail() {
		return nil, ErrInjected
	}
	return t.tx.QueryContext(ctx, q, args...)
}

func (t *faultTx) QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row {
	if t.f.fail() {
		return t.tx.QueryRowContext(cancelled(ctx), q, args...)
	}
	return t.tx.QueryRowContext(ctx, q, args...)
}

func (t *faultTx) Commit() error {
	if t.f.fail() {
		_ = t.tx.Rollback()
		return ErrInjected
	}
	return t.tx.Commit()
}

func (t *faultTx) Rollback() error { return t.tx.Rollback() }

// Snapshot is a digest of the rows of the named tables of the course schema
// (as db sees them), to show that a failed transaction left nothing behind.
func Snapshot(t *testing.T, db *gorm.DB, tables ...string) string {
	t.Helper()
	var parts []string
	for _, table := range tables {
		var digest sql.NullString
		q := fmt.Sprintf(`SELECT md5(string_agg(r::text, ',' ORDER BY r::text)) FROM %s r`, table)
		if err := db.Raw(q).Row().Scan(&digest); err != nil {
			t.Fatalf("snapshot %s: %v", table, err)
		}
		parts = append(parts, table+"="+digest.String)
	}
	return strings.Join(parts, " ")
}

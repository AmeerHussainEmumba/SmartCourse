// Package dbfault makes a chosen SQL statement fail on a test's own *gorm.DB,
// so a test can check what a service does when one statement in the middle
// of its transaction fails (it answers 503 and commits nothing), which a
// healthy database never shows. The faults are gorm callbacks registered on
// that one connection; other connections are not affected.
//
// A matching statement is replaced by one Postgres refuses (a division by
// zero), so the failure comes from the database through the driver exactly as
// a real one does: Row().Scan, Rows and Exec all see an error, and a
// statement inside a transaction aborts it.
package dbfault

import (
	"strings"
	"sync"
	"testing"

	"gorm.io/gorm"
)

// failing is what a matching statement is replaced with.
const failing = "SELECT 1/0 AS dbfault_injected_failure"

// Faults is the set of statements to fail on one *gorm.DB.
type Faults struct {
	mu       sync.Mutex
	patterns []string
	hits     int
	before   []hook
}

// hook runs fn once, just before the first statement containing pattern.
type hook struct {
	pattern string
	fn      func()
	done    bool
}

// Install registers the fault callbacks on db (raw statements, row queries
// and scans) and returns the empty fault set. Call it once per *gorm.DB.
func Install(t testing.TB, db *gorm.DB) *Faults {
	t.Helper()
	f := &Faults{}
	cb := func(tx *gorm.DB) {
		for _, fn := range f.hooks(tx.Statement.SQL.String()) {
			fn()
		}
		if f.match(tx.Statement.SQL.String()) {
			tx.Statement.SQL.Reset()
			tx.Statement.SQL.WriteString(failing)
			tx.Statement.Vars = nil
		}
	}
	c := db.Callback()
	for _, err := range []error{
		c.Raw().Before("gorm:raw").Register("dbfault:raw", cb),
		c.Row().Before("gorm:row").Register("dbfault:row", cb),
		c.Query().Before("gorm:query").Register("dbfault:query", cb),
	} {
		if err != nil {
			t.Fatalf("dbfault: register callback: %v", err)
		}
	}
	return f
}

// Fail makes every statement containing any of the substrings fail from now
// on (until Clear). Matching ignores case and runs of whitespace.
func (f *Faults) Fail(substrings ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range substrings {
		f.patterns = append(f.patterns, norm(s))
	}
}

// Before runs fn once, just before the first statement containing substring
// is sent, to make a concurrent change land at an exact point of a flow (a
// row deleted between a read and the lock that follows it). fn must use
// another connection: this one may be inside a transaction.
func (f *Faults) Before(substring string, fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.before = append(f.before, hook{pattern: norm(substring), fn: fn})
}

// Clear removes every fault and hook and resets the hit count.
func (f *Faults) Clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.patterns, f.hits, f.before = nil, 0, nil
}

// hooks returns the not yet run hooks matching sql and marks them run.
func (f *Faults) hooks(sql string) []func() {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []func()
	s := norm(sql)
	for i := range f.before {
		if h := &f.before[i]; !h.done && strings.Contains(s, h.pattern) {
			h.done = true
			out = append(out, h.fn)
		}
	}
	return out
}

// Hits is how many statements failed since the last Clear.
func (f *Faults) Hits() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits
}

func (f *Faults) match(sql string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.patterns) == 0 {
		return false
	}
	s := norm(sql)
	for _, p := range f.patterns {
		if strings.Contains(s, p) {
			f.hits++
			return true
		}
	}
	return false
}

func norm(s string) string { return strings.Join(strings.Fields(strings.ToLower(s)), " ") }

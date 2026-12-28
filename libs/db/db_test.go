package db

import (
	"strings"
	"testing"
)

// SHOW search_path prints the list with spaces after commas and quotes
// around names that need them; the configured value is usually bare.
func TestNormPath(t *testing.T) {
	for in, want := range map[string]string{
		"identity,public":      "identity,public",
		"identity, public":     "identity,public",
		`"identity", public`:   "identity,public",
		` "$user", public `:    "$user,public",
		`"Mixed Case", public`: "MixedCase,public",
		"":                     "",
	} {
		if got := normPath(in); got != want {
			t.Errorf("normPath(%q) = %q, want %q", in, got, want)
		}
	}
}

// Behind PgBouncer the startup search_path is ignored and the role's default
// applies: a different list (or order) is refused, a cosmetic difference is
// not.
func TestSearchPathErr(t *testing.T) {
	for _, tc := range []struct {
		got, want string
		ok        bool
	}{
		{"identity, public", "identity,public", true},
		{`"identity", public`, "identity,public", true},
		{`"$user", public`, "identity,public", false},  // role default never set
		{"public, identity", "identity,public", false}, // order matters
		{"course, public", "identity,public", false},   // another service's role
		{"identity", "identity,public", false},
	} {
		err := searchPathErr(tc.got, tc.want)
		if tc.ok && err != nil {
			t.Errorf("%q vs %q: %v", tc.got, tc.want, err)
		}
		if !tc.ok && (err == nil || !strings.Contains(err.Error(), "scripts/db-roles.sh")) {
			t.Errorf("%q vs %q: err = %v, want a refusal naming the fix", tc.got, tc.want, err)
		}
	}
}

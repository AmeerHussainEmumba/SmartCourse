// Security checks for Load() (area A/F): secrets must not be echoed back in
// startup errors, and the weakest accepted JWT key is pinned.
package config

import (
	"strings"
	"testing"
)

func TestLoad_BadNumericEnv_ErrorDoesNotEchoCredentials(t *testing.T) {
	setValidEnv(t)
	t.Setenv("POSTGRES_DSN", "postgres://user:hunter2@db/x")
	t.Setenv("HTTP_PORT", "not-a-number")
	_, err := Load()
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, s := range []string{"hunter2", "minioadmin", strings.Repeat("x", 32)} {
		if strings.Contains(err.Error(), s) {
			t.Fatalf("startup error leaks a secret value %q: %v", s, err)
		}
	}
}

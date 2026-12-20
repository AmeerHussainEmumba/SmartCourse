// Regression tests for config-validation gaps (originally failing reproducers).
package config

import "testing"

// uint32(optInt(...)) wraps negatives and accepts zero: ARGON2_MEMORY_KIB=-1
// asks argon2 for ~4 TiB on the first login (OOM kill); ARGON2_ITERATIONS=0
// makes argon2.IDKey panic on every register/login (500s, recovered).
func TestBug_Load_AcceptsNonsensicalArgon2Parameters(t *testing.T) {
	for _, kv := range [][2]string{
		{"ARGON2_MEMORY_KIB", "-1"},
		{"ARGON2_MEMORY_KIB", "0"},
		{"ARGON2_ITERATIONS", "0"},
		{"ARGON2_PARALLELISM", "0"},
		{"ARGON2_PARALLELISM", "300"}, // wraps to uint8(44)
	} {
		setValidEnv(t)
		t.Setenv(kv[0], kv[1])
		if _, err := Load(); err == nil {
			t.Errorf("Load accepted %s=%s", kv[0], kv[1])
		}
	}
}

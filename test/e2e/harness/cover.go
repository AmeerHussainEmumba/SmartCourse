package harness

import (
	"os"
	"path/filepath"
)

// Coverage of the service binaries under the E2E suite (Go 1.20+ integration
// coverage, docs/guides/testing.md "E2E coverage").
//
// E2E_COVER=1 builds every core/ binary with -cover -coverpkg=./... (all the
// packages of its own module); E2E_COVERDIR names the directory the binaries
// write their counters to (GOCOVERDIR). Off by default: a normal run builds
// and runs the plain binaries.
//
// A binary writes its counters when it exits through main's return or
// os.Exit, so only a graceful stop (Proc.Stop, SIGTERM; libs/runtime exits 0
// after the drain) counts. A SIGKILL (Proc.Kill, the crash scenarios) loses the
// counters of that process run; the run after the restart is counted.
//
// `make test-e2e-cover` sets both and builds the report with
// scripts/e2e-coverage-report.sh.

// CoverEnabled reports whether the suite builds instrumented binaries.
func CoverEnabled() bool { return os.Getenv("E2E_COVER") != "" }

// coverEnv is the GOCOVERDIR entry for a subprocess environment, or nothing
// when coverage is off. The directory is created here: a binary whose
// GOCOVERDIR does not exist only warns and writes nothing.
func coverEnv() []string {
	if !CoverEnabled() {
		return nil
	}
	dir := os.Getenv("E2E_COVERDIR")
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "smartcourse-e2e-cover")
	}
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	_ = os.MkdirAll(dir, 0o755)
	return []string{"GOCOVERDIR=" + dir}
}

package tlsscanner

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFIPSEnabled(t *testing.T) {
	origPath := fipsEnabledPath
	origLookup := lookupEnv
	t.Cleanup(func() {
		fipsEnabledPath = origPath
		lookupEnv = origLookup
	})

	writeProc := func(t *testing.T, contents string) {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, "fips_enabled")
		if err := os.WriteFile(path, []byte(contents), 0o644); err != nil {
			t.Fatal(err)
		}
		fipsEnabledPath = path
	}

	t.Run("env overrides proc", func(t *testing.T) {
		writeProc(t, "0")
		lookupEnv = func(key string) (string, bool) {
			if key == "FIPS_ENABLED" {
				return "1", true
			}
			return "", false
		}
		if !FIPSEnabled() {
			t.Fatal("FIPS_ENABLED=1 should win over proc 0")
		}
	})

	t.Run("env false", func(t *testing.T) {
		writeProc(t, "1")
		lookupEnv = func(string) (string, bool) { return "false", true }
		if FIPSEnabled() {
			t.Fatal("FIPS_ENABLED=false should be off")
		}
	})

	t.Run("unparseable env is FIPS", func(t *testing.T) {
		lookupEnv = func(string) (string, bool) { return "maybe", true }
		if !FIPSEnabled() {
			t.Fatal("unparseable FIPS_ENABLED should be treated as FIPS")
		}
	})

	t.Run("proc 0", func(t *testing.T) {
		lookupEnv = func(string) (string, bool) { return "", false }
		writeProc(t, "0\n")
		if FIPSEnabled() {
			t.Fatal("proc 0 should be off")
		}
	})

	t.Run("proc 1", func(t *testing.T) {
		lookupEnv = func(string) (string, bool) { return "", false }
		writeProc(t, "1\n")
		if !FIPSEnabled() {
			t.Fatal("proc 1 should be on")
		}
	})

	t.Run("missing proc is FIPS", func(t *testing.T) {
		lookupEnv = func(string) (string, bool) { return "", false }
		fipsEnabledPath = filepath.Join(t.TempDir(), "missing")
		if !FIPSEnabled() {
			t.Fatal("missing proc file should be treated as FIPS")
		}
	})
}

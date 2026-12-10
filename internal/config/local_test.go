package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestServiceEnvironmentRoundTripPreservesLiteralPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "siphon.env")
	value := "/data/a \"quote\" 'apostrophe' $literal `backtick` \\backslash"
	if err := StoreEnvironment(path, map[string]string{"SIPHON_FILE_DIR": value}, 0o600); err != nil {
		t.Fatal(err)
	}
	values, err := ReadEnvironment(path)
	if err != nil {
		t.Fatal(err)
	}
	if values["SIPHON_FILE_DIR"] != value {
		t.Fatalf("file directory changed: %q", values["SIPHON_FILE_DIR"])
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("environment is not private: %v", info.Mode())
	}
}

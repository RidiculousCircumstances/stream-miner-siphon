package state

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStateSaveLoadRoundTripWithPrivatePermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "node-state.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(path), 0o777); err != nil {
		t.Fatal(err)
	}
	expected := NodeState{
		NodeID:        7,
		NodeAlias:     "node-a",
		ConsumerAlias: "warehouse",
		Destination:   "main",
		FeedAlias:     "orders",
		RuntimeToken:  "runtime-token",
		ConfigVersion: 3,
	}
	if err := Save(path, expected); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.RuntimeToken != expected.RuntimeToken || loaded.ConfigVersion != expected.ConfigVersion {
		t.Fatalf("unexpected loaded state: %+v", loaded)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("state file must be 0600, got %o", info.Mode().Perm())
	}
	dirInfo, err := os.Stat(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("state directory must be 0700, got %o", dirInfo.Mode().Perm())
	}
}

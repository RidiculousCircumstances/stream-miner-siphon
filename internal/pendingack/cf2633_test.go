package pendingack

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenNonemptyCF2633DatabaseAndRecoverBothTables(t *testing.T) {
	path := filepath.Join(t.TempDir(), Filename)
	script, err := os.ReadFile("testdata/cf2633.sql")
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(script)); err != nil {
		t.Fatal(err)
	}
	db.Close()
	j, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	rows, err := j.List(testInstallation, "feed", "target", 4)
	if err != nil || len(rows) != 1 || rows[0].IdempotencyKey != "fixture-key-1" {
		t.Fatalf("old pending changed: %v %v", rows, err)
	}
	if count, _ := j.SinkAttemptCount(); count != 1 {
		t.Fatal("old intent lost")
	}
	two := NewRecord(testInstallation, 2, "fixture-key-2", "feed", "target", nil, "fixture.bin", "fixture-sha", 1000000, nil, "fixture-token-2")
	if err := j.BeginSinkAttempt(two); err != nil {
		t.Fatal(err)
	}
	if err := j.CompleteSinkAttempt(two); err != nil {
		t.Fatal(err)
	}
	outcomes := j.DeleteAcknowledged(context.Background(), []Acknowledged{acknowledged(rows[0]), acknowledged(two)})
	for _, e := range outcomes {
		if e != nil {
			t.Fatal(e)
		}
	}
	if count, _ := j.Count(); count != 0 {
		t.Fatal("old pending not settled")
	}
	if count, _ := j.SinkAttemptCount(); count != 0 {
		t.Fatal("old intent not settled")
	}
}

package pendingack

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestLegacyMetadataSurvivesOpenAndRetiresOnlyAfterDiscovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), Filename)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE pending_ack (
 delivery_id INTEGER PRIMARY KEY, idempotency_key TEXT NOT NULL,
 feed_alias TEXT NOT NULL, destination_alias TEXT NOT NULL, dataset_id INTEGER,
 dataset_name TEXT NOT NULL, sha256 TEXT NOT NULL, size_bytes INTEGER NOT NULL,
 external_ref TEXT, claim_token TEXT NOT NULL, created_at TEXT NOT NULL,
 last_attempt_at TEXT, attempt_count INTEGER NOT NULL DEFAULT 0);
 INSERT INTO pending_ack VALUES (1,'legacy-key','orders','warehouse-main',NULL,'legacy.json','sha',7,'legacy-file','old-claim','time',NULL,0);
 CREATE TABLE sink_attempt (
 delivery_id INTEGER PRIMARY KEY, idempotency_key TEXT NOT NULL,
 feed_alias TEXT NOT NULL, destination_alias TEXT NOT NULL, dataset_id INTEGER,
 dataset_name TEXT NOT NULL, sha256 TEXT NOT NULL, size_bytes INTEGER NOT NULL,
 claim_token TEXT NOT NULL, created_at TEXT NOT NULL, last_attempt_at TEXT,
 attempt_count INTEGER NOT NULL DEFAULT 0);
 INSERT INTO sink_attempt VALUES (2,'legacy-attempt','orders','warehouse-main',NULL,'old.json','sha',7,'old-claim','time',NULL,0);`)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if count, _ := journal.Count(); count != 1 {
		t.Fatalf("legacy pending metadata lost during open: %d", count)
	}
	if count, _ := journal.SinkAttemptCount(); count != 1 {
		t.Fatalf("legacy attempt lost during open: %d", count)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	// Same numeric delivery from the discovered installation coexists with legacy ID1.
	record := NewRecord(testInstallation, 1, "new-key", "orders", "warehouse-main", nil, "new.json", "new-sha", 9, nil, "new-claim")
	if err := journal.Upsert(record); err != nil {
		t.Fatal(err)
	}
	if count, _ := journal.Count(); count != 2 {
		t.Fatalf("composite identity collided: %d", count)
	}
	retired, err := journal.RetireOtherInstallations(testInstallation)
	if err != nil || retired != 2 {
		t.Fatalf("retired=%d error=%v", retired, err)
	}
	rows, err := journal.List(testInstallation, "orders", "warehouse-main", 10)
	if err != nil || len(rows) != 1 || rows[0].ClaimToken != "new-claim" {
		t.Fatalf("current-source metadata changed: %+v %v", rows, err)
	}
	retired, err = journal.RetireOtherInstallations(testInstallation)
	if err != nil || retired != 0 {
		t.Fatalf("retirement replay=%d %v", retired, err)
	}
}

func TestInstallationScopedDeleteKeepsSameDeliveryFromAnotherSource(t *testing.T) {
	journal, err := OpenInSpoolDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	first := NewRecord(testInstallation, 1, "key-a", "orders", "warehouse-main", nil, "data.json", "sha", 1, nil, "claim-a")
	second := first
	second.InstallationID = "22222222-2222-4222-8222-222222222222"
	second.ClaimToken = "claim-b"
	for _, record := range []Record{first, second} {
		if err := journal.Upsert(record); err != nil {
			t.Fatal(err)
		}
	}
	if err := journal.DeleteAcknowledged(context.Background(), []Acknowledged{{testInstallation, 1, "claim-a", "warehouse-main"}})[0]; err != nil {
		t.Fatal(err)
	}
	rows, err := journal.List(second.InstallationID, "orders", "warehouse-main", 10)
	if err != nil || len(rows) != 1 || rows[0].ClaimToken != "claim-b" {
		t.Fatalf("wrong source deleted: %+v %v", rows, err)
	}
}

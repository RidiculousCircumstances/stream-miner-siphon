package pendingack

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestJournalPersistsPendingAckLifecycle(t *testing.T) {
	journal, err := OpenInSpoolDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	externalRef := "file:///dataset.json"
	record := NewRecord(testInstallation, 1, "key", "orders", "warehouse-main", nil, "orders.json", "sha", 7, &externalRef, "claim")
	if err := journal.Upsert(record); err != nil {
		t.Fatal(err)
	}
	if err := journal.MarkAttempt(context.Background(), record, "2026-06-02T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	rows, err := journal.List(testInstallation, "orders", "warehouse-main", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].AttemptCount != 1 || rows[0].ExternalRef == nil {
		t.Fatalf("unexpected rows: %+v", rows)
	}
	if err := journal.ReplaceClaimToken(context.Background(), record, "new-claim"); err != nil {
		t.Fatal(err)
	}
	rows, err = journal.List(testInstallation, "orders", "warehouse-main", 10)
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].ClaimToken != "new-claim" {
		t.Fatalf("expected updated claim token, got %q", rows[0].ClaimToken)
	}
	if err := journal.DeleteAcknowledged(context.Background(), []Acknowledged{{testInstallation, 1, "new-claim", "warehouse-main"}})[0]; err != nil {
		t.Fatal(err)
	}
	count, err := journal.Count()
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("expected empty journal, got %d", count)
	}
}

func TestJournalPersistsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), Filename)
	journal, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	externalRef := "file:///dataset.json"
	record := NewRecord(testInstallation, 2, "key-2", "orders", "warehouse-main", nil, "orders.json", "sha", 7, &externalRef, "claim")
	if err := journal.Upsert(record); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rows, err := reopened.List(testInstallation, "orders", "warehouse-main", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].DeliveryID != 2 || rows[0].ClaimToken != "claim" {
		t.Fatalf("unexpected reopened rows: %+v", rows)
	}
	if rows[0].ExternalRef == nil || *rows[0].ExternalRef != externalRef {
		t.Fatalf("expected external ref to persist, got %+v", rows[0].ExternalRef)
	}
}

func TestJournalReplaysIdenticalSinkAttemptUntilCompleted(t *testing.T) {
	path := filepath.Join(t.TempDir(), Filename)
	journal, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	record := NewRecord(testInstallation, 5, "key-5", "orders", "warehouse-main", nil, "orders.json", "sha", 7, nil, "claim")
	if err := journal.BeginSinkAttempt(record); err != nil {
		t.Fatal(err)
	}
	if err := journal.BeginSinkAttempt(record); err != nil {
		t.Fatalf("expected idempotent sink replay, got %v", err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	record.ClaimToken = "fresh-claim"
	if err := reopened.BeginSinkAttempt(record); err != nil {
		t.Fatalf("expected replay after restart with a new claim, got %v", err)
	}
	attempts, err := reopened.SinkAttemptCount()
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("expected sink attempt to persist, got %d", attempts)
	}
	externalRef := "sink://orders/5"
	record.ExternalRef = &externalRef
	if err := reopened.CompleteSinkAttempt(record); err != nil {
		t.Fatal(err)
	}
	attempts, err = reopened.SinkAttemptCount()
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 0 {
		t.Fatalf("expected sink attempt to clear after completion, got %d", attempts)
	}
	rows, err := reopened.List(testInstallation, "orders", "warehouse-main", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].DeliveryID != 5 || rows[0].ExternalRef == nil || *rows[0].ExternalRef != externalRef {
		t.Fatalf("expected completed sink attempt to become pending ack, got %+v", rows)
	}
}

func TestJournalRejectsChangedSinkReplay(t *testing.T) {
	changes := map[string]func(*Record){
		"key":         func(r *Record) { r.IdempotencyKey = "another" },
		"feed":        func(r *Record) { r.FeedAlias = "another" },
		"destination": func(r *Record) { r.DestinationAlias = "another" },
		"dataset":     func(r *Record) { id := 1; r.DatasetID = &id },
		"name":        func(r *Record) { r.DatasetName = "another.json" },
		"checksum":    func(r *Record) { r.SHA256 = "different" },
		"size":        func(r *Record) { r.SizeBytes++ },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			journal, err := OpenInSpoolDir(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer journal.Close()
			original := NewRecord(testInstallation, 5, "key", "feed", "destination", nil, "data.json", "sha", 7, nil, "claim")
			if err := journal.BeginSinkAttempt(original); err != nil {
				t.Fatal(err)
			}
			changed := original
			change(&changed)
			if err := journal.BeginSinkAttempt(changed); !errors.Is(err, ErrSinkAttemptConflict) {
				t.Fatalf("expected immutable replay conflict, got %v", err)
			}
			if err := journal.BeginSinkAttempt(original); err != nil {
				t.Fatalf("conflict changed original: %v", err)
			}
		})
	}
}

func TestJournalUsesPrivatePermissions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "spool")
	if err := os.MkdirAll(dir, 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, Filename)
	journal, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	externalRef := "file:///dataset.json"
	if err := journal.Upsert(NewRecord(testInstallation, 3, "key-3", "orders", "warehouse-main", nil, "orders.json", "sha", 7, &externalRef, "claim")); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	assertMode(t, dir, 0o700)
	assertMode(t, path, 0o600)
	for _, sidecar := range []string{path + "-wal", path + "-shm"} {
		if _, err := os.Stat(sidecar); err == nil {
			assertMode(t, sidecar, 0o600)
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
	}
}

func assertMode(t *testing.T, path string, expected os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != expected {
		t.Fatalf("%s mode: expected %o, got %o", path, expected, info.Mode().Perm())
	}
}

func TestCheckSettledBlocksOutputMovesWhileDeliveryNeedsRecovery(t *testing.T) {
	dir := t.TempDir()
	if err := CheckSettled(dir); err != nil {
		t.Fatal(err)
	}
	journal, err := OpenInSpoolDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	source := testInstallation
	record := NewRecord(source, 1, "test-delivery", "feed", "destination", nil, "dataset",
		"sha", 1024, nil, "claim-fixture")
	if err := journal.BeginSinkAttempt(record); err != nil {
		t.Fatal(err)
	}
	if err := CheckSettled(dir); err == nil {
		t.Fatal("ignored an unfinished publication")
	}
	if err := journal.CompleteSinkAttempt(record); err != nil {
		t.Fatal(err)
	}
	if err := CheckSettled(dir); err == nil {
		t.Fatal("ignored a pending acknowledgement")
	}
	if err := journal.DeleteAcknowledged(context.Background(), []Acknowledged{{source, 1, "claim-fixture", "destination"}})[0]; err != nil {
		t.Fatal(err)
	}
	if err := CheckSettled(dir); err != nil {
		t.Fatal(err)
	}
}

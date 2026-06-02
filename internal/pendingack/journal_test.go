package pendingack

import "testing"

func TestJournalPersistsPendingAckLifecycle(t *testing.T) {
	journal, err := OpenInSpoolDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	externalRef := "file:///dataset.json"
	record := NewRecord(1, "key", "orders", "warehouse-main", nil, "orders.json", "sha", 7, &externalRef, "claim")
	if err := journal.Upsert(record); err != nil {
		t.Fatal(err)
	}
	if err := journal.MarkAttempt(1, "2026-06-02T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	rows, err := journal.List("orders", "warehouse-main", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].AttemptCount != 1 || rows[0].ExternalRef == nil {
		t.Fatalf("unexpected rows: %+v", rows)
	}
	if err := journal.UpdateClaimToken(1, "new-claim"); err != nil {
		t.Fatal(err)
	}
	rows, err = journal.List("orders", "warehouse-main", 10)
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].ClaimToken != "new-claim" {
		t.Fatalf("expected updated claim token, got %q", rows[0].ClaimToken)
	}
	if err := journal.Delete(1); err != nil {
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

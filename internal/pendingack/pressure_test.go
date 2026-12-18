package pendingack

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func waitDiagnostic(t *testing.T, j *Journal, condition func(Diagnostics) bool) Diagnostics {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		s := j.Snapshot()
		if condition(s) {
			return s
		}
		time.Sleep(10 * time.Millisecond)
	}
	s := j.Snapshot()
	t.Fatalf("diagnostic wait timed out reason=%s rows=%d/%d WAL=%d frames=%d/%d error=%s", s.Reason, s.Pending, s.SinkAttempts, s.WALBytes, s.CheckpointedFrames, s.WALFrames, s.InspectionError)
	return s
}
func TestRecordAndFreeSpaceAdmissionHysteresisKeepsRecovery(t *testing.T) {
	j := batchJournal(t, Options{1, 0})
	var available atomic.Uint64
	available.Store(1 << 30)
	j.statusMu.Lock()
	j.policy.records = 8
	j.freeSpace = func(string) (uint64, error) { return available.Load(), nil }
	j.statusMu.Unlock()
	for cycle := range 3 {
		for id := 1; id <= 8; id++ {
			r := batchRecord(cycle*100 + id)
			r.CreatedAt = time.Now().Add(-2 * time.Hour).UTC().Format(time.RFC3339Nano)
			if err := j.Upsert(r); err != nil {
				t.Fatal(err)
			}
		}
		sample := waitDiagnostic(t, j, func(s Diagnostics) bool { return s.Reason == pressureRecords })
		if sample.OldestPendingAgeSec < 7190 {
			t.Fatalf("oldest age %d", sample.OldestPendingAgeSec)
		}
		if err := j.AllowClaim(); err == nil {
			t.Fatal("new Claim admitted above row limit")
		}
		for id := 1; id <= 8; id++ {
			r := batchRecord(cycle*100 + id)
			if err := j.DeleteAcknowledged(context.Background(), []Acknowledged{acknowledged(r)})[0]; err != nil {
				t.Fatalf("recovery blocked by admission pressure: %v", err)
			}
		}
		waitDiagnostic(t, j, func(s Diagnostics) bool { return !s.AdmissionStopped && s.Pending == 0 })
	}
	available.Store(reserveBytes)
	low := waitDiagnostic(t, j, func(s Diagnostics) bool { return s.Reason == pressureSpace })
	available.Store(low.ReserveBytes + reserveBytes/2)
	newer := waitDiagnostic(t, j, func(s Diagnostics) bool { return s.ObservedAt.After(low.ObservedAt) })
	if !newer.AdmissionStopped {
		t.Fatal("hysteresis resumed too early")
	}
	available.Store(1 << 30)
	waitDiagnostic(t, j, func(s Diagnostics) bool { return !s.AdmissionStopped })
}
func TestLongWALReaderPausesClaimsThenCheckpointsWithoutLosingRows(t *testing.T) {
	j := batchJournal(t, Options{1, 0})
	j.statusMu.Lock()
	j.policy.walHigh = 64 << 10
	j.policy.walResume = 32 << 10
	j.statusMu.Unlock()
	if err := j.Upsert(batchRecord(1)); err != nil {
		t.Fatal(err)
	}
	reader, err := sql.Open("sqlite", j.path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	tx, err := reader.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var initial int
	if err := tx.QueryRow("SELECT count(*) FROM pending_ack").Scan(&initial); err != nil {
		t.Fatal(err)
	}
	for id := 2; id <= 40; id++ {
		if err := j.Upsert(batchRecord(id)); err != nil {
			t.Fatal(err)
		}
	}
	sample := waitDiagnostic(t, j, func(s Diagnostics) bool { return s.AdmissionStopped && s.Reason == pressureWAL })
	if sample.WALFrames <= sample.CheckpointedFrames {
		t.Fatal("long reader did not pin frames")
	}
	if err := j.AllowClaim(); err == nil {
		t.Fatal("unbounded WAL still admits new Claims")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	final := waitDiagnostic(t, j, func(s Diagnostics) bool { return !s.AdmissionStopped && s.WALBytes < 32<<10 })
	if final.Pending != 40 {
		t.Fatal("checkpoint discarded live rows")
	}
	fmt.Printf("wal-growth-proof peak=%d frames=%d/%d after=%d rows=%d\n", sample.WALBytes, sample.CheckpointedFrames, sample.WALFrames, final.WALBytes, final.Pending)
}
func TestReadOnlyDiagnosticsDoNotLaunchWriterOrCheckpoint(t *testing.T) {
	j := batchJournal(t, DefaultOptions())
	r := batchRecord(1)
	if err := j.BeginSinkAttempt(r); err != nil {
		t.Fatal(err)
	}
	s, err := InspectInSpoolDir(context.Background(), filepath.Dir(j.path))
	if err != nil {
		t.Fatal(err)
	}
	if s.WriterObserved || s.SinkAttempts != 1 || s.Pending != 0 {
		t.Fatalf("invalid read-only sample %+v", s)
	}
	if err := j.CompleteSinkAttempt(r); err != nil {
		t.Fatal(err)
	}
}

func TestFreeSpaceSampleCannotBeOverspentBetweenObservations(t *testing.T) {
	j := batchJournal(t, Options{1, 0})
	var available atomic.Uint64
	available.Store(2*reserveBytes + 4<<20)
	j.statusMu.Lock()
	j.freeSpace = func(string) (uint64, error) { return available.Load(), nil }
	j.statusMu.Unlock()
	waitDiagnostic(t, j, func(s Diagnostics) bool { return s.FreeBytes == available.Load() })
	for id := 1; id <= 2; id++ {
		r := batchRecord(id)
		r.SizeBytes = 3 << 20
		if err := j.BeginSinkAttempt(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.AllowClaim(); err == nil {
		t.Fatal("cached free bytes admitted more work after its budget was consumed")
	}
	snapshot := j.Snapshot()
	if snapshot.Reason != pressureSpace || snapshot.CommittedBytesSinceSample != 6<<20 {
		t.Fatalf("wrong reservation state reason%s bytes%d", snapshot.Reason, snapshot.CommittedBytesSinceSample)
	}
	available.Store(1 << 30)
	waitDiagnostic(t, j, func(s Diagnostics) bool { return !s.AdmissionStopped && s.CommittedBytesSinceSample == 0 })
}

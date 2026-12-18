package pendingack

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func batchJournal(t *testing.T, options Options) *Journal {
	t.Helper()
	j, err := OpenWithOptions(filepath.Join(t.TempDir(), Filename), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := j.Close(); err != nil {
			t.Error(err)
		}
	})
	return j
}
func batchRecord(id int) Record {
	return NewRecord(testInstallation, id, fmt.Sprintf("key-%d", id), "feed", "target", nil, "body", "sha", 1000000, nil, fmt.Sprintf("token-%d", id))
}
func acknowledged(r Record) Acknowledged {
	return Acknowledged{r.InstallationID, r.DeliveryID, r.ClaimToken, r.DestinationAlias}
}
func TestStageGroupCommitIsolatesBadRecordAndFlushesSparseTail(t *testing.T) {
	j := batchJournal(t, Options{8, 10 * time.Millisecond})
	const total = 17
	gate := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, total)
	for i := range total {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-gate
			r := batchRecord(i + 1)
			if i == 3 {
				r.SizeBytes = -1
			}
			errs[i] = j.BeginSinkAttemptContext(context.Background(), r)
		}(i)
	}
	close(gate)
	wg.Wait()
	for i, e := range errs {
		if (i == 3) != (e != nil) {
			t.Fatalf("item%d error %v", i, e)
		}
	}
	count, err := j.SinkAttemptCount()
	if err != nil || count != total-1 {
		t.Fatalf("committed neighbors %d %v", count, err)
	}
	stats := j.Snapshot().Stages[stageIndex(StageBegin)]
	if stats.Groups >= total || stats.Operations != total || stats.Errors != 1 {
		t.Fatalf("no grouping/isolation: groups=%d operations=%d errors=%d", stats.Groups, stats.Operations, stats.Errors)
	}
	start := time.Now()
	if err := j.BeginSinkAttempt(batchRecord(100)); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("sparse tail stalled")
	}
}
func TestStaleCompletionAndAckCannotDeleteNewClaim(t *testing.T) {
	j := batchJournal(t, DefaultOptions())
	old := batchRecord(1)
	fresh := old
	fresh.ClaimToken = "fresh"
	if err := j.BeginSinkAttempt(old); err != nil {
		t.Fatal(err)
	}
	if err := j.BeginSinkAttempt(fresh); err != nil {
		t.Fatal(err)
	}
	if err := j.CompleteSinkAttempt(old); !errors.Is(err, ErrStaleRecord) {
		t.Fatalf("stale complete %v", err)
	}
	if err := j.CompleteSinkAttempt(fresh); err != nil {
		t.Fatal(err)
	}
	if err := j.DeleteAcknowledged(context.Background(), []Acknowledged{acknowledged(old)})[0]; !errors.Is(err, ErrStaleRecord) {
		t.Fatalf("stale ack deleted new pending: %v", err)
	}
	if err := j.ReplaceClaimToken(context.Background(), old, "late"); !errors.Is(err, ErrStaleRecord) {
		t.Fatalf("stale token update: %v", err)
	}
	rows, err := j.List(testInstallation, "feed", "target", 1)
	if err != nil || len(rows) != 1 || rows[0].ClaimToken != "fresh" {
		t.Fatalf("new attempt lost: %v %v", rows, err)
	}
	if err := j.DeleteAcknowledged(context.Background(), []Acknowledged{acknowledged(fresh)})[0]; err != nil {
		t.Fatal(err)
	}
	if err := j.DeleteAcknowledged(context.Background(), []Acknowledged{acknowledged(fresh)})[0]; err != nil {
		t.Fatalf("lost delete response not replayable: %v", err)
	}
}
func TestConfirmedDeleteIsOneTransactionAndKeepsPartialFailures(t *testing.T) {
	j := batchJournal(t, DefaultOptions())
	var confirmed []Acknowledged
	for id := 1; id <= 24; id++ {
		r := batchRecord(id)
		if err := j.Upsert(r); err != nil {
			t.Fatal(err)
		}
		confirmed = append(confirmed, acknowledged(r))
	}
	confirmed[7].ClaimToken = "stale"
	outcomes := j.DeleteAcknowledged(context.Background(), confirmed)
	for i, e := range outcomes {
		if (i == 7) != errors.Is(e, ErrStaleRecord) {
			t.Fatalf("item%d outcome %v", i, e)
		}
	}
	rows, err := j.List(testInstallation, "feed", "target", 32)
	if err != nil || len(rows) != 1 || rows[0].DeliveryID != 8 {
		t.Fatalf("wrong retained rows %v %v", rows, err)
	}
	stats := j.Snapshot().Stages[stageIndex(StageDelete)]
	if stats.Groups != 1 || stats.GroupItems[23] != 1 || stats.Operations != 24 {
		t.Fatalf("delete groups=%d items23=%d operations=%d", stats.Groups, stats.GroupItems[23], stats.Operations)
	}
}
func TestCancelledSubmissionDoesNotWriteAndCloseJoinsSparseCommit(t *testing.T) {
	j := batchJournal(t, DefaultOptions())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := j.BeginSinkAttemptContext(ctx, batchRecord(1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel result %v", err)
	}
	if count, _ := j.SinkAttemptCount(); count != 0 {
		t.Fatal("cancelled write persisted")
	}
	if err := j.BeginSinkAttempt(batchRecord(2)); err != nil {
		t.Fatal(err)
	}
	path := j.path
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if count, _ := reopened.SinkAttemptCount(); count != 1 {
		t.Fatal("tail missing after reopen")
	}
	if err := j.BeginSinkAttempt(batchRecord(3)); err == nil {
		t.Fatal("write after close accepted")
	}
}
func TestWriterFullOnReplacementConnection(t *testing.T) {
	j := batchJournal(t, DefaultOptions())
	j.db.SetConnMaxLifetime(time.Nanosecond)
	for range 3 {
		if err := j.Upsert(batchRecord(1)); err != nil {
			t.Fatal(err)
		}
		var sync int
		if err := j.db.QueryRow("PRAGMA synchronous").Scan(&sync); err != nil || sync != 2 {
			t.Fatalf("synchronous=%d err=%v", sync, err)
		}
	}
}
func TestSQLiteFullLeavesExistingIntentRecoverable(t *testing.T) {
	j := batchJournal(t, Options{1, 0})
	old := batchRecord(1)
	if err := j.BeginSinkAttempt(old); err != nil {
		t.Fatal(err)
	}
	var pages int
	if err := j.db.QueryRow("PRAGMA page_count").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := j.db.Exec(fmt.Sprintf("PRAGMA max_page_count=%d", pages)); err != nil {
		t.Fatal(err)
	}
	large := batchRecord(2)
	large.DatasetName = strings.Repeat("x", 1<<20)
	if err := j.BeginSinkAttempt(large); err == nil {
		t.Fatal("SQLite full not observable")
	}
	if count, _ := j.SinkAttemptCount(); count != 1 {
		t.Fatalf("old intent lost %d", count)
	}
	if _, err := j.db.Exec("PRAGMA max_page_count=100000"); err != nil {
		t.Fatal(err)
	}
	if err := j.CompleteSinkAttempt(old); err != nil {
		t.Fatalf("recovery after capacity returns %v", err)
	}
	if err := j.DeleteAcknowledged(context.Background(), []Acknowledged{acknowledged(old)})[0]; err != nil {
		t.Fatal(err)
	}
}

type pausedCommit struct {
	mutation
	entered chan struct{}
	release chan struct{}
}

func (p pausedCommit) apply(tx *sql.Tx) error {
	if err := p.mutation.apply(tx); err != nil {
		return err
	}
	close(p.entered)
	<-p.release
	return nil
}
func TestCancellationAfterAcceptanceJoinsDefiniteCommitBeforeReturning(t *testing.T) {
	j := batchJournal(t, DefaultOptions())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- j.write(ctx, pausedCommit{beginSink{batchRecord(1)}, entered, release}) }()
	<-entered
	cancel()
	select {
	case e := <-done:
		t.Fatalf("returned before COMMIT outcome %v", e)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if count, _ := j.SinkAttemptCount(); count != 1 {
		t.Fatal("definite commit not durable")
	}
}

func TestExclusiveWriteOwnerAllowsReadOnlyInspectionAndReopen(t *testing.T) {
	j := batchJournal(t, DefaultOptions())
	if other, err := Open(j.path); err == nil {
		other.Close()
		t.Fatal("second journal writer acquired ownership")
	}
	if _, err := InspectInSpoolDir(context.Background(), filepath.Dir(j.path)); err != nil {
		t.Fatalf("read-only inspection blocked: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := Open(j.path)
	if err != nil {
		t.Fatalf("writer ownership leaked after close: %v", err)
	}
	defer next.Close()
}

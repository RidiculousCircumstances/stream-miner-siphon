package pendingack

import (
	"context"
	"testing"
	"time"
)

func readyRequest(op mutation) writeRequest {
	return writeRequest{ctx: context.Background(), op: op, arrived: time.Now(), result: make(chan error, 1)}
}
func TestReadyStageGroupsPassIndependentStages(t *testing.T) {
	j := batchJournal(t, Options{8, 10 * time.Millisecond})
	for id := 2; id <= 16; id += 2 {
		if err := j.BeginSinkAttempt(batchRecord(id)); err != nil {
			t.Fatal(err)
		}
	}
	before := j.Snapshot().Stages[stageIndex(StageBegin)].Groups
	var jobs []writeRequest
	for id := 1; id <= 16; id++ {
		var op mutation = beginSink{batchRecord(id)}
		if id%2 == 0 {
			op = completeSink{batchRecord(id)}
		}
		jobs = append(jobs, readyRequest(op))
	}
	for _, r := range jobs {
		j.writer.queue <- r
	}
	for _, r := range jobs {
		if err := <-r.result; err != nil {
			t.Fatal(err)
		}
	}
	s := j.Snapshot()
	begin, complete := s.Stages[stageIndex(StageBegin)], s.Stages[stageIndex(StageComplete)]
	if begin.Groups-before != 1 || complete.Groups != 1 || complete.GroupItems[8] != 1 {
		t.Fatalf("ready work fragmented: begin groups%d complete%d", begin.Groups-before, complete.Groups)
	}
	if pending, _ := j.Count(); pending != 8 {
		t.Fatalf("completed identities %d", pending)
	}
}
func TestReadyGroupingPreservesPerRecordDependency(t *testing.T) {
	j := batchJournal(t, Options{8, 10 * time.Millisecond})
	old := batchRecord(2)
	if err := j.BeginSinkAttempt(old); err != nil {
		t.Fatal(err)
	}
	fresh := old
	fresh.ClaimToken = "replacement"
	jobs := []writeRequest{readyRequest(beginSink{batchRecord(1)}), readyRequest(completeSink{old}), readyRequest(beginSink{fresh})}
	for _, r := range jobs {
		j.writer.queue <- r
	}
	for _, r := range jobs {
		if err := <-r.result; err != nil {
			t.Fatalf("same-record operations reordered: %v", err)
		}
	}
	rows, err := j.List(testInstallation, "feed", "target", 4)
	if err != nil || len(rows) != 1 || rows[0].ClaimToken != old.ClaimToken {
		t.Fatalf("old completion lost: %v %v", rows, err)
	}
}
func TestReadyGroupingDoesNotCrossInstallationRetirement(t *testing.T) {
	j := batchJournal(t, Options{8, 10 * time.Millisecond})
	var retired int64
	jobs := []writeRequest{readyRequest(beginSink{batchRecord(1)}), readyRequest(retireOld{"22222222-2222-4222-8222-222222222222", &retired}), readyRequest(beginSink{batchRecord(2)})}
	for _, r := range jobs {
		j.writer.queue <- r
	}
	for _, r := range jobs {
		if err := <-r.result; err != nil {
			t.Fatal(err)
		}
	}
	if count, _ := j.SinkAttemptCount(); count != 1 || retired != 1 {
		t.Fatalf("retirement barrier reordered: left%d retired%d", count, retired)
	}
}

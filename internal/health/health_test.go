package health

import "testing"

func TestUnfinishedSinkReplayIsDegradedNotBlocked(t *testing.T) {
	s := SnapshotFromChecks(SourceDoctor, map[string]CheckState{"pending_ack_journal": CheckWarning}).WithPendingSinkAttemptCount(1)
	if s.Status != StatusDegraded || s.ReasonCode != ReasonSinkAttemptBlocked || s.NextAction == nil {
		t.Fatalf("expected automatic recovery diagnostic, got %+v", s)
	}
}

func TestUnfinishedReplayPreservesInfrastructureFailure(t *testing.T) {
	for _, check := range []string{"pending_ack_journal", "http_sink", "control_plane"} {
		t.Run(check, func(t *testing.T) {
			original := SnapshotFromChecks(SourceDoctor, map[string]CheckState{check: CheckFailed})
			actual := original.WithPendingSinkAttemptCount(1)
			if actual.Status != StatusBlocked || actual.ReasonCode != original.ReasonCode || *actual.PendingSinkAttemptCount != 1 {
				t.Fatalf("recovery count masked blocking failure: %+v", actual)
			}
		})
	}
}

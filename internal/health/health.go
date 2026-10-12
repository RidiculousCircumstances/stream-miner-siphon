package health

import "time"

type Status string

const (
	StatusHealthy  Status = "healthy"
	StatusDegraded Status = "degraded"
	StatusBlocked  Status = "blocked"
	StatusUnknown  Status = "unknown"
)

type Reason string

const (
	ReasonOK                      Reason = "ok"
	ReasonConfigInvalid           Reason = "config_invalid"
	ReasonControlPlaneUnreachable Reason = "control_plane_unreachable"
	ReasonDataPlaneUnreachable    Reason = "data_plane_unreachable"
	ReasonSubscriptionMissing     Reason = "subscription_missing"
	ReasonSinkUnavailable         Reason = "sink_unavailable"
	ReasonSpoolPressure           Reason = "spool_pressure"
	ReasonJournalUnwritable       Reason = "journal_unwritable"
	ReasonPendingAckBlocked       Reason = "pending_ack_blocked"
	ReasonSinkAttemptBlocked      Reason = "sink_attempt_blocked"
	ReasonRateLimited             Reason = "rate_limited"
	ReasonUnknown                 Reason = "unknown"
)

type Source string

const (
	SourceHeartbeat Source = "heartbeat"
	SourceReadiness Source = "readiness"
	SourceDoctor    Source = "doctor"
	SourceRunLoop   Source = "run_loop"
)

type CheckState string

const (
	CheckOK      CheckState = "ok"
	CheckWarning CheckState = "warning"
	CheckFailed  CheckState = "failed"
	CheckUnknown CheckState = "unknown"
)

type Snapshot struct {
	Status                  Status                `json:"status"`
	ReasonCode              Reason                `json:"reason_code"`
	ObservedAt              time.Time             `json:"observed_at"`
	Source                  Source                `json:"source"`
	Summary                 string                `json:"summary"`
	NextAction              *string               `json:"next_action,omitempty"`
	Checks                  map[string]CheckState `json:"checks"`
	PendingAckCount         *int                  `json:"pending_ack_count,omitempty"`
	PendingAckOldestAgeSec  *int                  `json:"pending_ack_oldest_age_sec,omitempty"`
	PendingSinkAttemptCount *int                  `json:"pending_sink_attempt_count,omitempty"`
	SpoolUsedBytes          *int64                `json:"spool_used_bytes,omitempty"`
	SpoolLimitBytes         *int64                `json:"spool_limit_bytes,omitempty"`
}

func NewSnapshot(source Source, status Status, reason Reason, checks map[string]CheckState) Snapshot {
	summary, nextAction := message(reason)
	return Snapshot{
		Status:     status,
		ReasonCode: reason,
		ObservedAt: time.Now().UTC(),
		Source:     source,
		Summary:    summary,
		NextAction: nextAction,
		Checks:     copyChecks(checks),
	}
}

func SnapshotFromChecks(source Source, checks map[string]CheckState) Snapshot {
	reason := ReasonOK
	status := StatusHealthy
	for _, candidate := range []struct {
		check  string
		reason Reason
		status Status
	}{
		{"config", ReasonConfigInvalid, StatusBlocked},
		{"spool", ReasonSpoolPressure, StatusBlocked},
		{"pending_ack_journal", ReasonJournalUnwritable, StatusBlocked},
		{"file_sink", ReasonSinkUnavailable, StatusBlocked},
		{"http_sink", ReasonSinkUnavailable, StatusBlocked},
		{"control_plane", ReasonControlPlaneUnreachable, StatusBlocked},
		{"data_plane", ReasonDataPlaneUnreachable, StatusBlocked},
	} {
		if checks[candidate.check] == CheckFailed {
			reason = candidate.reason
			status = candidate.status
			break
		}
	}
	if reason == ReasonOK && checks["pending_ack_journal"] == CheckWarning {
		reason = ReasonPendingAckBlocked
		status = StatusDegraded
	}
	return NewSnapshot(source, status, reason, checks)
}

func (s Snapshot) WithPendingAckCount(count int) Snapshot {
	s.PendingAckCount = intPtr(count)
	if count > 0 && s.Status == StatusHealthy {
		s.Status = StatusDegraded
		s.ReasonCode = ReasonPendingAckBlocked
		s.Summary, s.NextAction = message(ReasonPendingAckBlocked)
	}
	return s
}

func (s Snapshot) WithPendingSinkAttemptCount(count int) Snapshot {
	s.PendingSinkAttemptCount = intPtr(count)
	if count > 0 && (s.Status == StatusHealthy || s.Status == StatusDegraded) {
		s.Status = StatusDegraded
		s.ReasonCode = ReasonSinkAttemptBlocked
		s.Summary, s.NextAction = message(ReasonSinkAttemptBlocked)
	}
	return s
}

func (s Snapshot) WithSpoolUsage(usedBytes int64, limitBytes int64) Snapshot {
	s.SpoolUsedBytes = int64Ptr(usedBytes)
	s.SpoolLimitBytes = int64Ptr(limitBytes)
	return s
}

func message(reason Reason) (string, *string) {
	switch reason {
	case ReasonOK:
		return "Consumer node checks are passing.", nil
	case ReasonConfigInvalid:
		return "Consumer node configuration is invalid.", optional("Fix the node configuration and rerun readiness-check.")
	case ReasonControlPlaneUnreachable:
		return "Control Plane cannot be reached from the consumer node.", optional("Check network access and runtime token configuration.")
	case ReasonDataPlaneUnreachable:
		return "Data Plane cannot be reached from the consumer node.", optional("Check network access to the export data plane.")
	case ReasonSubscriptionMissing:
		return "The consumer node route has no active subscription.", optional("Enable the export subscription for this consumer, destination, and feed.")
	case ReasonSinkUnavailable:
		return "The configured sink is not available.", optional("Check file sink permissions or HTTP sink URL reachability.")
	case ReasonSpoolPressure:
		return "The local spool is not writable or is over pressure.", optional("Check spool permissions and configured capacity.")
	case ReasonJournalUnwritable:
		return "The pending acknowledgement journal is not writable.", optional("Check local state permissions and disk health.")
	case ReasonPendingAckBlocked:
		return "Pending acknowledgements are waiting to be flushed.", optional("Check Control Plane reachability and ack endpoint health.")
	case ReasonSinkAttemptBlocked:
		return "A sink delivery is awaiting automatic idempotent replay.", optional("Restore journal and sink availability; the node retries the same delivery without manual resolution.")
	case ReasonRateLimited:
		return "Consumer node traffic is being rate limited.", optional("Wait for retry-after or adjust export consumer limits.")
	default:
		return "Consumer node health is unknown.", optional("Run doctor --json on the consumer node.")
	}
}

func copyChecks(checks map[string]CheckState) map[string]CheckState {
	result := make(map[string]CheckState, len(checks))
	for key, value := range checks {
		result[key] = value
	}
	return result
}

func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func intPtr(value int) *int {
	return &value
}

func int64Ptr(value int64) *int64 {
	return &value
}

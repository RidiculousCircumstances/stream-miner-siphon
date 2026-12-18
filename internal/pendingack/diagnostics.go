package pendingack

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

const (
	diagnosticInterval = time.Second
	reserveBytes       = uint64(64 << 20)
	walHighBytes       = int64(32 << 20)
	walResumeBytes     = int64(16 << 20)
	minimumRecordLimit = 1024
	latencyBuckets     = 1001
)

type admissionPolicy struct {
	records   int
	reserve   uint64
	walHigh   int64
	walResume int64
}

func defaultAdmissionPolicy() admissionPolicy {
	return admissionPolicy{minimumRecordLimit, 2 * reserveBytes, walHighBytes, walResumeBytes}
}
func (j *Journal) SetAdmissionBudget(prefetch int, bodyBytes int64) {
	j.statusMu.Lock()
	defer j.statusMu.Unlock()
	j.policy = admissionPolicy{max(minimumRecordLimit, 4*prefetch), reserveBytes + uint64(max(0, bodyBytes)), walHighBytes, walResumeBytes}
}

type HistogramBucket struct {
	Overflow          bool   `json:"overflow,omitempty"`
	UpperMilliseconds int    `json:"upper_ms"`
	Count             uint64 `json:"count"`
}
type StageStats struct {
	WaitHistogram      []HistogramBucket            `json:"wait_histogram"`
	CommitHistogram    []HistogramBucket            `json:"commit_histogram"`
	Stage              Stage                        `json:"stage"`
	Operations         uint64                       `json:"operations"`
	Groups             uint64                       `json:"groups"`
	GroupItems         [MaximumBatchSize + 1]uint64 `json:"group_items"`
	Errors             uint64                       `json:"errors"`
	WaitMilliseconds   [latencyBuckets]uint64       `json:"-"`
	CommitMilliseconds [latencyBuckets]uint64       `json:"-"`
}
type Diagnostics struct {
	CommittedBytesSinceSample uint64        `json:"committed_bytes_since_sample"`
	WriterObserved            bool          `json:"writer_observed"`
	WALHighBytes              int64         `json:"wal_high_bytes"`
	WALResumeBytes            int64         `json:"wal_resume_bytes"`
	ObservedAt                time.Time     `json:"observed_at"`
	Pending                   int           `json:"pending_ack_count"`
	SinkAttempts              int           `json:"sink_attempt_count"`
	OldestPendingAgeSec       int64         `json:"pending_ack_oldest_age_sec"`
	OldestSinkAgeSec          int64         `json:"sink_attempt_oldest_age_sec"`
	DatabaseBytes             int64         `json:"database_file_bytes"`
	WALBytes                  int64         `json:"wal_file_bytes"`
	FreeBytes                 uint64        `json:"free_bytes"`
	ReusablePages             int64         `json:"reusable_pages"`
	WALFrames                 int           `json:"wal_frames"`
	CheckpointedFrames        int           `json:"checkpointed_frames"`
	Synchronous               int           `json:"synchronous"`
	AdmissionStopped          bool          `json:"admission_stopped"`
	Reason                    string        `json:"admission_reason"`
	RecordLimit               int           `json:"record_limit"`
	ReserveBytes              uint64        `json:"reserve_bytes"`
	QueueDepth                int           `json:"queue_depth"`
	QueueLimit                int           `json:"queue_limit"`
	BatchSize                 int           `json:"batch_size"`
	MaxWaitMilliseconds       float64       `json:"max_wait_milliseconds"`
	WriteErrors               uint64        `json:"write_errors"`
	LastWriteError            string        `json:"last_write_error,omitempty"`
	InspectionError           string        `json:"inspection_error,omitempty"`
	Stages                    [4]StageStats `json:"stages"`
}

const (
	pressureNone       = "none"
	pressureRecords    = "records"
	pressureSpace      = "free_space"
	pressureWAL        = "wal"
	pressureInspection = "inspection"
	pressureWrite      = "write_error"
)

func (j *Journal) Snapshot() Diagnostics {
	j.statusMu.Lock()
	defer j.statusMu.Unlock()
	s := j.status
	if j.writer != nil {
		s.QueueDepth = len(j.writer.queue)
		s.QueueLimit = QueueLimit
		s.BatchSize = j.writer.options.BatchSize
		s.MaxWaitMilliseconds = float64(j.writer.options.MaxWait) / float64(time.Millisecond)
	}
	for i := range s.Stages {
		for ms, count := range s.Stages[i].WaitMilliseconds {
			if count > 0 {
				s.Stages[i].WaitHistogram = append(s.Stages[i].WaitHistogram, HistogramBucket{UpperMilliseconds: ms, Count: count, Overflow: ms == latencyBuckets-1})
			}
		}
		for ms, count := range s.Stages[i].CommitMilliseconds {
			if count > 0 {
				s.Stages[i].CommitHistogram = append(s.Stages[i].CommitHistogram, HistogramBucket{UpperMilliseconds: ms, Count: count, Overflow: ms == latencyBuckets-1})
			}
		}
	}
	return s
}
func (j *Journal) AllowClaim() error {
	j.statusMu.Lock()
	defer j.statusMu.Unlock()
	s := &j.status
	if s.AdmissionStopped {
		return fmt.Errorf("journal admission paused: %s", s.Reason)
	}
	if s.ObservedAt.IsZero() || time.Since(s.ObservedAt) > 3*diagnosticInterval {
		s.AdmissionStopped = true
		s.Reason = pressureInspection
		return fmt.Errorf("journal admission paused: diagnostics are stale")
	}
	if s.FreeBytes < s.ReserveBytes || s.CommittedBytesSinceSample > s.FreeBytes-s.ReserveBytes {
		s.AdmissionStopped = true
		s.Reason = pressureSpace
		return fmt.Errorf("journal admission paused: free-space sample budget consumed")
	}
	return nil
}

func statSize(path string) (int64, error) {
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}
func ageSeconds(value sql.NullString) int64 {
	if !value.Valid {
		return 0
	}
	t, err := time.Parse(time.RFC3339Nano, value.String)
	if err != nil {
		return -1
	}
	return max(0, int64(time.Since(t).Seconds()))
}

// Called only by the write owner (and once before it starts). No per-object SQL
// or network telemetry; file size is not confused with live rows/reusable pages.
func (j *Journal) refreshDiagnostics() {
	j.statusMu.Lock()
	sample := j.status
	policy := j.policy
	free := j.freeSpace
	j.statusMu.Unlock()
	sample.ObservedAt = time.Now()
	sample.CommittedBytesSinceSample = 0
	sample.WriterObserved = true
	sample.WALHighBytes = policy.walHigh
	sample.WALResumeBytes = policy.walResume
	sample.InspectionError = ""
	sample.RecordLimit = policy.records
	sample.ReserveBytes = policy.reserve
	err := j.inspect(&sample, free)
	if err == nil && j.needsWriteProbe {
		if err = j.probeWrite(); err == nil {
			j.needsWriteProbe = false
		}
	}
	if err != nil {
		sample.InspectionError = err.Error()
		sample.AdmissionStopped = true
		sample.Reason = pressureInspection
	} else {
		sample.evaluate(policy)
	}
	j.statusMu.Lock()
	// Preserve counters changed only by this owner, while configuration may change.
	sample.Stages = j.status.Stages
	sample.WriteErrors = j.status.WriteErrors
	sample.LastWriteError = j.status.LastWriteError
	j.status = sample
	j.statusMu.Unlock()
}
func (j *Journal) inspect(s *Diagnostics, free func(string) (uint64, error)) error {
	for i, table := range []string{"pending_ack", "sink_attempt"} {
		var count int
		var oldest sql.NullString
		if err := j.db.QueryRow("SELECT count(*),min(created_at) FROM "+table).Scan(&count, &oldest); err != nil {
			return err
		}
		if i == 0 {
			s.Pending = count
			s.OldestPendingAgeSec = ageSeconds(oldest)
		} else {
			s.SinkAttempts = count
			s.OldestSinkAgeSec = ageSeconds(oldest)
		}
	}
	if err := j.db.QueryRow("PRAGMA synchronous").Scan(&s.Synchronous); err != nil {
		return err
	}
	if s.Synchronous != 2 {
		return fmt.Errorf("journal writer requires synchronous=FULL (2), got %d", s.Synchronous)
	}
	if err := j.db.QueryRow("PRAGMA freelist_count").Scan(&s.ReusablePages); err != nil {
		return err
	}
	var err error
	if s.DatabaseBytes, err = statSize(j.path); err != nil {
		return err
	}
	if s.WALBytes, err = statSize(j.path + "-wal"); err != nil {
		return err
	}
	if s.FreeBytes, err = free(filepath.Dir(j.path)); err != nil {
		return err
	}
	return j.checkpoint(s)
}
func (j *Journal) checkpoint(s *Diagnostics) error {
	var busy int
	if err := j.db.QueryRow("PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &s.WALFrames, &s.CheckpointedFrames); err != nil {
		return err
	}
	if s.WALBytes >= s.WALHighBytes && s.WALFrames == s.CheckpointedFrames {
		// Never wait for a long reader. Reclaim a completed WAL at a sampled boundary,
		// not by unlink/VACUUM; busy=1 is observable and retried on the next sample.
		conn, err := j.db.Conn(context.Background())
		if err != nil {
			return err
		}
		if _, err = conn.ExecContext(context.Background(), "PRAGMA busy_timeout=0"); err == nil {
			err = conn.QueryRowContext(context.Background(), "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &s.WALFrames, &s.CheckpointedFrames)
		}
		_, restoreErr := conn.ExecContext(context.Background(), "PRAGMA busy_timeout=5000")
		conn.Close()
		if err != nil {
			return err
		}
		if restoreErr != nil {
			return restoreErr
		}
		if size, err := statSize(j.path + "-wal"); err != nil {
			return err
		} else {
			s.WALBytes = size
		}
	}
	return nil
}
func (s *Diagnostics) evaluate(p admissionPolicy) {
	rows := s.Pending + s.SinkAttempts
	stopped := s.AdmissionStopped
	switch {
	case s.FreeBytes < p.reserve || (stopped && s.FreeBytes < p.reserve+reserveBytes):
		s.AdmissionStopped = true
		s.Reason = pressureSpace
	case rows >= p.records || (stopped && rows > p.records/2):
		s.AdmissionStopped = true
		s.Reason = pressureRecords
	case s.WALBytes >= p.walHigh || (stopped && s.WALBytes > p.walResume):
		s.AdmissionStopped = true
		s.Reason = pressureWAL
	default:
		s.AdmissionStopped = false
		s.Reason = pressureNone
	}
}
func stageIndex(s Stage) int {
	switch s {
	case StageBegin:
		return 0
	case StageComplete:
		return 1
	case StageDelete:
		return 2
	default:
		return 3
	}
}
func latencyBucket(d time.Duration) int {
	return min(latencyBuckets-1, max(0, int((d+time.Millisecond-1)/time.Millisecond)))
}
func (j *Journal) recordOutcome(stage Stage, group int, wait, commit time.Duration, err error) {
	j.statusMu.Lock()
	defer j.statusMu.Unlock()
	s := &j.status.Stages[stageIndex(stage)]
	s.Stage = stage
	s.Operations++
	s.WaitMilliseconds[latencyBucket(wait)]++
	if err != nil {
		s.Errors++
		j.status.WriteErrors++
		j.status.LastWriteError = err.Error()
	}
}
func (j *Journal) recordGroup(stage Stage, items int, duration time.Duration, err error) {
	j.statusMu.Lock()
	defer j.statusMu.Unlock()
	s := &j.status.Stages[stageIndex(stage)]
	s.Stage = stage
	if err != nil {
		j.needsWriteProbe = true
		j.status.AdmissionStopped = true
		j.status.Reason = pressureWrite
	}
	s.Groups++
	s.CommitMilliseconds[latencyBucket(duration)]++
	s.GroupItems[min(items, MaximumBatchSize)]++
}

// A failed/uncertain write blocks new work until a sampled, definite FULL
// COMMIT succeeds. Rewriting the unchanged SQLite application version probes
// the same WAL without adding another delivery table or changing schema state.
func (j *Journal) probeWrite() error {
	var version int
	if err := j.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	tx, err := j.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(fmt.Sprintf("PRAGMA user_version=%d", version)); err != nil {
		return err
	}
	return tx.Commit()
}

func (j *Journal) reserveCommittedBody(r Record) {
	j.statusMu.Lock()
	defer j.statusMu.Unlock()
	size := uint64(max(0, r.SizeBytes))
	previous := j.status.CommittedBytesSinceSample
	if ^uint64(0)-previous < size {
		j.status.CommittedBytesSinceSample = ^uint64(0)
	} else {
		j.status.CommittedBytesSinceSample += size
	}
}

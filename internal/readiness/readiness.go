package readiness

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/health"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
)

type ControlPlane interface {
	Readiness(ctx context.Context, feedAlias string, destinationAlias string) (api.ConsumerReadiness, error)
}

type DataPlane interface {
	Readiness(ctx context.Context) (api.SourceIdentity, error)
}

func Check(ctx context.Context, cfg config.Config, cp ControlPlane, dp DataPlane, source health.Source) (health.Snapshot, error) {
	checks := map[string]health.CheckState{}
	checks["spool"] = directoryCheck(cfg.SpoolDir)
	pendingAckCount := 0
	pendingSinkAttemptCount := 0
	checks["pending_ack_journal"], pendingAckCount, pendingSinkAttemptCount = pendingAckJournalCheck(cfg.SpoolDir)
	if cfg.Sink == config.SinkFile || cfg.Sink == config.SinkDirectory {
		checks["file_sink"] = directoryCheck(cfg.FileDir)
	} else if cfg.Sink == config.SinkHTTP {
		checks["http_sink"] = httpSinkCheck(cfg.HTTPSinkURL)
	} else {
		checks["config"] = health.CheckFailed
	}
	cpReady, cpErr := cp.Readiness(ctx, cfg.FeedAlias, cfg.DestinationAlias)
	if cpErr != nil {
		checks["control_plane"] = health.CheckFailed
	} else {
		checks["control_plane"] = health.CheckOK
	}
	dpReady, dpErr := dp.Readiness(ctx)
	if dpErr != nil {
		checks["data_plane"] = health.CheckFailed
	} else if cpErr != nil {
		checks["data_plane"] = health.CheckUnknown
	} else if dpReady.Require(cpReady.InstallationID) != nil {
		checks["data_plane"] = health.CheckFailed
	} else {
		checks["data_plane"] = health.CheckOK
	}
	snapshot := health.SnapshotFromChecks(source, checks).
		WithPendingAckCount(pendingAckCount).
		WithPendingSinkAttemptCount(pendingSinkAttemptCount)
	if failed(checks) {
		return snapshot, fmt.Errorf("export consumer node is not ready")
	}
	return snapshot, nil
}

func directoryCheck(path string) health.CheckState {
	if path == "" {
		return health.CheckFailed
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return health.CheckFailed
	}
	probe := filepath.Join(path, fmt.Sprintf(".stream-miner-siphon-ready-%d.tmp", os.Getpid()))
	if err := os.WriteFile(probe, []byte("ok"), 0o600); err != nil {
		return health.CheckFailed
	}
	if err := os.Remove(probe); err != nil {
		return health.CheckFailed
	}
	return health.CheckOK
}

func pendingAckJournalCheck(spoolDir string) (health.CheckState, int, int) {
	journal, err := pendingack.OpenInSpoolDir(spoolDir)
	if err != nil {
		return health.CheckFailed, 0, 0
	}
	defer journal.Close()
	if err := journal.EnsureWritable(); err != nil {
		return health.CheckFailed, 0, 0
	}
	count, err := journal.Count()
	if err != nil {
		return health.CheckFailed, 0, 0
	}
	sinkAttemptCount, err := journal.SinkAttemptCount()
	if err != nil {
		return health.CheckFailed, 0, 0
	}
	if count > 0 || sinkAttemptCount > 0 {
		return health.CheckWarning, count, sinkAttemptCount
	}
	return health.CheckOK, count, sinkAttemptCount
}

func httpSinkCheck(raw string) health.CheckState {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return health.CheckFailed
	}
	return health.CheckOK
}

func failed(checks map[string]health.CheckState) bool {
	for _, value := range checks {
		if value == health.CheckFailed {
			return true
		}
	}
	return false
}

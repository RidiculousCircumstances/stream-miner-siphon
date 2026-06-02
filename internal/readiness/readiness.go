package readiness

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/config"
)

type ControlPlane interface {
	Readiness(ctx context.Context, feedAlias string, destinationAlias string) (any, error)
}

type DataPlane interface {
	Readiness(ctx context.Context) error
}

func Check(ctx context.Context, cfg config.Config, cp ControlPlane, dp DataPlane) (map[string]string, error) {
	checks := map[string]string{}
	checks["spool"] = directoryCheck(cfg.SpoolDir)
	if cfg.Sink == config.SinkFile {
		checks["file_sink"] = directoryCheck(cfg.FileDir)
	} else if cfg.Sink == config.SinkHTTP {
		checks["http_sink"] = httpSinkCheck(cfg.HTTPSinkURL)
	} else {
		checks["sink"] = "sink must be file or http"
	}
	if _, err := cp.Readiness(ctx, cfg.FeedAlias, cfg.DestinationAlias); err != nil {
		checks["control_plane"] = failure(err)
	} else {
		checks["control_plane"] = "ok"
	}
	if err := dp.Readiness(ctx); err != nil {
		checks["data_plane"] = failure(err)
	} else {
		checks["data_plane"] = "ok"
	}
	if failed(checks) {
		return checks, fmt.Errorf("export consumer node is not ready")
	}
	return checks, nil
}

func directoryCheck(path string) string {
	if path == "" {
		return "directory is required"
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return failure(err)
	}
	probe := filepath.Join(path, fmt.Sprintf(".stream-miner-export-consumer-ready-%d.tmp", os.Getpid()))
	if err := os.WriteFile(probe, []byte("ok"), 0o600); err != nil {
		return failure(err)
	}
	if err := os.Remove(probe); err != nil {
		return failure(err)
	}
	return "ok"
}

func httpSinkCheck(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "HTTP sink URL must be absolute"
	}
	return "ok"
}

func failed(checks map[string]string) bool {
	for _, value := range checks {
		if value != "ok" {
			return true
		}
	}
	return false
}

func failure(err error) string {
	if err == nil {
		return "ok"
	}
	if err.Error() == "" {
		return fmt.Sprintf("%T", err)
	}
	return fmt.Sprintf("%T: %s", err, err.Error())
}

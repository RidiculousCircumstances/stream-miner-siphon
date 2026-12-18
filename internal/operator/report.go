package operator

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/durablefs"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/health"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/observation"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/state"
)

type Snapshot struct {
	Service            install.ServiceStatus `json:"service"`
	Workspace          config.LocalPaths     `json:"workspace"`
	RetainedConfig     bool                  `json:"retained_service_configuration,omitempty"`
	Managed            *config.LocalPaths    `json:"managed_settings,omitempty"`
	Registered         bool                  `json:"registered"`
	Node               string                `json:"node,omitempty"`
	Feed               string                `json:"feed,omitempty"`
	Destination        string                `json:"destination,omitempty"`
	Runtime            *observation.Snapshot `json:"runtime,omitempty"`
	SavedConfigVersion int                   `json:"saved_config_version,omitempty"`
	UpdateRunning      bool                  `json:"update_running,omitempty"`
	LastUpdate         string                `json:"last_update,omitempty"`
	UpdatePhase        string                `json:"update_phase,omitempty"`
	NextUpdateRecovery bool                  `json:"update_recovery_required,omitempty"`
}

type Diagnostic struct {
	Journal      *pendingack.Diagnostics `json:"journal,omitempty"`
	JournalError string                  `json:"journal_error,omitempty"`
	Health       health.Snapshot         `json:"health"`
	FreeBytes    *uint64                 `json:"output_free_bytes,omitempty"`
	Problem      string                  `json:"problem,omitempty"`
}

func Observe(status install.ServiceStatus, cfg config.Config, installed bool) Snapshot {
	paths := cfg.LocalPaths()
	paths.ControlPlaneURL = Origin(paths.ControlPlaneURL)
	report := Snapshot{Service: status}
	if !status.Installed && status.Available {
		_, err := os.Lstat(config.ServiceEnv)
		report.RetainedConfig = err == nil
	}
	if status.Installed {
		report.UpdateRunning = install.UpdateRunning()
		update := install.LastUpdate()
		report.LastUpdate, report.UpdatePhase = update.Status, update.Phase
		report.NextUpdateRecovery = install.UpdatePending() && !report.UpdateRunning
	}
	if installed {
		report.Managed = &paths
	} else {
		report.Workspace = paths
	}
	if node, err := state.Load(cfg.StatePath); err == nil {
		report.Registered = true
		report.Node, report.Feed, report.Destination = node.NodeAlias, node.FeedAlias, node.Destination
		report.SavedConfigVersion = node.ConfigVersion
	} else if cfg.HasRuntimeConfig() {
		report.Registered = true
		report.Node, report.Feed, report.Destination = cfg.ConsumerAlias, cfg.FeedAlias, cfg.DestinationAlias
	}
	if runtime, err := observation.Load(cfg.StatePath); err == nil {
		runtime.Applied.ControlPlaneURL = ""
		report.Runtime = &runtime
	}
	return report
}

func Origin(raw string) string {
	uri, err := url.Parse(raw)
	if err != nil || uri.Host == "" {
		return ""
	}
	return uri.Scheme + "://" + uri.Host
}

func SaveReport(path string, report Snapshot, diagnostic Diagnostic) error {
	if path == "" {
		return fmt.Errorf("report path is required")
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("diagnostic report destination must be new")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(struct {
		Dashboard  Snapshot   `json:"snapshot"`
		Diagnostic Diagnostic `json:"diagnostics"`
	}{report, diagnostic}, "", "  ")
	if err != nil {
		return err
	}
	return durablefs.Write(path, append(data, '\n'), 0o600)
}

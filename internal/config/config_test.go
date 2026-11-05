package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

func TestLoadUsesFileAndEnvOverride(t *testing.T) {
	clearEnv(t)
	path := filepath.Join(t.TempDir(), "node.yaml")
	err := os.WriteFile(path, []byte(`
control_plane_url: https://cp.example.com
data_plane_url: https://dp.example.com
consumer_token: file-token
feed_alias: orders
destination_alias: warehouse-main
sink: file
spool_dir: /tmp/spool
file_dir: /tmp/output
batch_size: 5
`), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("SIPHON_TOKEN", "env-token")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConsumerToken != "env-token" {
		t.Fatalf("expected env token override, got %q", cfg.ConsumerToken)
	}
	if cfg.BatchSize != 5 {
		t.Fatalf("expected file batch size, got %d", cfg.BatchSize)
	}
}

func TestLoadRejectsInvalidScalar(t *testing.T) {
	clearEnv(t)
	t.Setenv("SIPHON_CONTROL_PLANE_URL", "https://cp.example.com")
	t.Setenv("SIPHON_DATA_PLANE_URL", "https://dp.example.com")
	t.Setenv("SIPHON_TOKEN", "token")
	t.Setenv("SIPHON_FEED_ALIAS", "orders")
	t.Setenv("SIPHON_DESTINATION_ALIAS", "warehouse-main")
	t.Setenv("SIPHON_BATCH_SIZE", "many")
	if _, err := Load(""); err == nil {
		t.Fatal("expected invalid integer error")
	}
}

func TestApplyRemoteConfigKeepsLocalSinkEndpoint(t *testing.T) {
	local := Config{
		ControlPlaneURL: "https://cp.example.com",
		SpoolDir:        "/tmp/spool",
		FileDir:         "/tmp/output",
		HTTPSinkURL:     "https://local-sink.example.com/datasets",
		StatePath:       "/tmp/state.json",
	}
	runtime := api.NodeRuntimeConfigResponse{
		ConsumerAlias:    "warehouse",
		DestinationAlias: "main",
		FeedAlias:        "orders",
		ConfigVersion:    2,
		Config: api.NodeConfig{
			DataPlaneURL:           "https://dp.example.com",
			Sink:                   SinkHTTP,
			MaxObjectSizeBytes:     100,
			SpoolMaxBytes:          1000,
			BatchSize:              5,
			DownloadConcurrency:    4,
			PollIntervalSec:        2,
			RetryAttempts:          3,
			RetryBackoffSec:        1,
			DrainTimeoutSec:        30,
			ControlPlaneTimeoutSec: 5,
			DataPlaneTimeoutSec:    10,
			HTTPSinkTimeoutSec:     11,
			RefreshAfterSec:        60,
		},
	}
	cfg, err := ApplyRemoteConfig(local, "runtime-token", runtime)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConsumerToken != "runtime-token" || cfg.FeedAlias != "orders" || cfg.DestinationAlias != "main" {
		t.Fatalf("remote route/token was not applied: %+v", cfg)
	}
	if cfg.HTTPSinkURL != "https://local-sink.example.com/datasets" {
		t.Fatalf("remote config must not replace local sink URL, got %q", cfg.HTTPSinkURL)
	}
	if cfg.PollInterval != 2*time.Second || cfg.RefreshAfter != 60*time.Second {
		t.Fatalf("remote timings were not applied: poll=%s refresh=%s", cfg.PollInterval, cfg.RefreshAfter)
	}
}

func TestValidateEnrollmentRequiresBootstrapTokenOnly(t *testing.T) {
	cfg := Config{
		ControlPlaneURL:     "https://cp.example.com",
		EnrollmentToken:     "enroll-token",
		StatePath:           filepath.Join(t.TempDir(), "node-state.json"),
		ControlPlaneTimeout: time.Second,
	}
	if err := cfg.ValidateEnrollment(); err != nil {
		t.Fatal(err)
	}
}

func clearEnv(t *testing.T) {
	t.Helper()
	names := []string{
		"SIPHON_CONTROL_PLANE_URL",
		"SIPHON_DATA_PLANE_URL",
		"SIPHON_TOKEN",
		"SIPHON_ENROLLMENT_TOKEN",
		"SIPHON_STATE_PATH",
		"SIPHON_FEED_ALIAS",
		"SIPHON_DESTINATION_ALIAS",
		"SIPHON_ALIAS",
		"SIPHON_SINK",
		"SIPHON_SPOOL_DIR",
		"SIPHON_FILE_DIR",
		"SIPHON_HTTP_SINK_URL",
		"SIPHON_BATCH_SIZE",
	}
	for _, name := range names {
		t.Setenv(name, "")
	}
}

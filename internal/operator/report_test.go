package operator

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/state"
)

func TestDiagnosticReportOmitsCredentials(t *testing.T) {
	dir := t.TempDir()
	cfg := config.Config{
		ControlPlaneURL: "https://operator:secret-user@platform.example/path?token=secret-query",
		ConsumerToken:   "secret-consumer", EnrollmentToken: "secret-enrollment", StatePath: filepath.Join(dir, "node.json"),
	}
	if err := state.Save(cfg.StatePath, state.NodeState{RuntimeToken: "secret-runtime", NodeAlias: "node-fixture"}); err != nil {
		t.Fatal(err)
	}
	snapshot := Observe(install.ServiceStatus{}, cfg, false)
	path := filepath.Join(dir, "report.json")
	if err := SaveReport(path, snapshot, Diagnostic{}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "secret-") || !strings.Contains(string(raw), "https://platform.example") {
		t.Fatalf("report contains credentials or lost platform origin: %s", raw)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("report access = %v", info.Mode())
	}
	if err := SaveReport(path, snapshot, Diagnostic{}); err == nil {
		t.Fatal("report replaced an existing file")
	}
}

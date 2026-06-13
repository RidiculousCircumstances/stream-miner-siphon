package install

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWriteSystemdUnitUsesEnvFileServiceAccountAndPrivateUmask(t *testing.T) {
	unitPath := filepath.Join(t.TempDir(), "stream-miner-export-consumer.service")

	path, err := WriteSystemdUnit(SystemdOptions{
		BinaryPath: "/usr/local/bin/stream-miner-export-consumer",
		EnvPath:    "/etc/stream-miner/export-consumer.env",
		UnitPath:   unitPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	if path != unitPath {
		t.Fatalf("unexpected unit path %q", path)
	}
	raw, err := os.ReadFile(unitPath)
	if err != nil {
		t.Fatal(err)
	}
	unit := string(raw)
	for _, expected := range []string{
		"User=stream-miner-export",
		"Group=stream-miner-export",
		"EnvironmentFile=/etc/stream-miner/export-consumer.env",
		"ExecStartPre=/usr/local/bin/stream-miner-export-consumer readiness-check",
		"ExecStart=/usr/local/bin/stream-miner-export-consumer run",
		"UMask=0077",
		"NoNewPrivileges=true",
	} {
		if !strings.Contains(unit, expected) {
			t.Fatalf("unit missing %q:\n%s", expected, unit)
		}
	}
	if strings.Contains(unit, "--config") {
		t.Fatalf("systemd unit must use env-file flow, got:\n%s", unit)
	}
}

func TestInstallLinuxScriptDocumentsWorkingEnrollmentFlow(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "scripts", "install-linux.sh"))
	if err != nil {
		t.Fatal(err)
	}
	script := string(raw)
	for _, expected := range []string{
		"chmod 640 \"$ENV_PATH\"",
		"chmod 700 \"$WORK_DIR\" \"$WORK_DIR/spool\" \"$WORK_DIR/output\"",
		"ARTIFACT_SHA256 is required when ARTIFACT_URL is set",
		"sha256sum -c -",
		"EXPORT_CONSUMER_CONTROL_PLANE_URL",
		"UMask=0077",
		"set -a; . $ENV_PATH; set +a; exec $BIN_PATH enroll",
		"set -a; . $ENV_PATH; set +a; exec $BIN_PATH readiness-check",
		"ENROLL_AFTER_INSTALL",
		"remove EXPORT_CONSUMER_ENROLLMENT_TOKEN",
		"grep -v '^EXPORT_CONSUMER_ENROLLMENT_TOKEN='",
	} {
		if !strings.Contains(script, expected) {
			t.Fatalf("install script missing %q", expected)
		}
	}
	if strings.Contains(script, ". $ENV_PATH; exec $BIN_PATH enroll'") {
		t.Fatalf("install script still documents non-exported env sourcing")
	}
}

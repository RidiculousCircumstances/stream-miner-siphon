package install

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const defaultUnitPath = "/etc/systemd/system/stream-miner-export-consumer.service"
const defaultEnvPath = "/etc/stream-miner/export-consumer.env"

type SystemdOptions struct {
	BinaryPath string
	EnvPath    string
	UnitPath   string
	User       string
	Group      string
}

func WriteSystemdUnit(options SystemdOptions) (string, error) {
	if strings.TrimSpace(options.BinaryPath) == "" {
		return "", fmt.Errorf("binary path is required")
	}
	if options.EnvPath == "" {
		options.EnvPath = defaultEnvPath
	}
	if strings.TrimSpace(options.EnvPath) == "" {
		return "", fmt.Errorf("environment file path is required")
	}
	if options.UnitPath == "" {
		options.UnitPath = defaultUnitPath
	}
	if options.User == "" {
		options.User = "stream-miner-export"
	}
	if options.Group == "" {
		options.Group = options.User
	}
	unit := fmt.Sprintf(`[Unit]
Description=Stream Miner Export Consumer Node
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=%s
Group=%s
EnvironmentFile=%s
ExecStartPre=%s readiness-check
ExecStart=%s run
Restart=always
RestartSec=5
TimeoutStopSec=330
KillSignal=SIGTERM
UMask=0077
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
`, options.User, options.Group, options.EnvPath, options.BinaryPath, options.BinaryPath)
	if err := os.MkdirAll(filepath.Dir(options.UnitPath), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(options.UnitPath, []byte(unit), 0o644); err != nil {
		return "", err
	}
	return options.UnitPath, nil
}

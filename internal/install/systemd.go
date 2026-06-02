package install

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const defaultUnitPath = "/etc/systemd/system/stream-miner-export-consumer.service"

type SystemdOptions struct {
	BinaryPath string
	ConfigPath string
	UnitPath   string
	User       string
	Group      string
}

func WriteSystemdUnit(options SystemdOptions) (string, error) {
	if strings.TrimSpace(options.BinaryPath) == "" {
		return "", fmt.Errorf("binary path is required")
	}
	if strings.TrimSpace(options.ConfigPath) == "" {
		return "", fmt.Errorf("config path is required")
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
ExecStartPre=%s --config %s readiness-check
ExecStart=%s --config %s run
Restart=always
RestartSec=5
TimeoutStopSec=330
KillSignal=SIGTERM
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
`, options.User, options.Group, options.BinaryPath, options.ConfigPath, options.BinaryPath, options.ConfigPath)
	if err := os.MkdirAll(filepath.Dir(options.UnitPath), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(options.UnitPath, []byte(unit), 0o644); err != nil {
		return "", err
	}
	return options.UnitPath, nil
}

package install

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
)

const ServiceName = "stream-miner-siphon.service"
const BinaryPath = "/usr/local/bin/stream-miner-siphon"
const ServiceUser = "stream-miner-siphon"
const WorkDir = "/var/lib/stream-miner-siphon"

type ServiceStatus struct {
	Available     bool   `json:"systemd_available"`
	Installed     bool   `json:"installed"`
	Active        string `json:"active_state"`
	Sub           string `json:"sub_state"`
	Autostart     string `json:"autostart"`
	User          string `json:"user"`
	Group         string `json:"group"`
	PID           string `json:"pid"`
	UnitPath      string `json:"unit_path"`
	ManagedBinary bool   `json:"managed_binary"`
}

type Plan struct {
	Binary    string `json:"binary"`
	User      string `json:"user"`
	Group     string `json:"group"`
	Config    string `json:"config"`
	Unit      string `json:"unit"`
	State     string `json:"state"`
	Spool     string `json:"spool"`
	Output    string `json:"output"`
	Staging   string `json:"staging"`
	Autostart bool   `json:"autostart"`
}

func InstallationPlan(output string, autostart bool) Plan {
	stage := filepath.Join(filepath.Dir(output), "."+filepath.Base(output)+".siphon-stage")
	return Plan{BinaryPath, ServiceUser, ServiceUser, config.ServiceEnv, defaultUnitPath,
		filepath.Join(WorkDir, "node-state.json"), filepath.Join(WorkDir, "spool"), output, stage, autostart}
}

func Status(ctx context.Context) (ServiceStatus, error) {
	if runtime.GOOS != "linux" {
		return ServiceStatus{}, nil
	}
	if _, err := os.Stat("/run/systemd/system"); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ServiceStatus{}, nil
		}
		return ServiceStatus{}, err
	}
	data, err := command(ctx, "systemctl", "show", "--no-pager", "--property=LoadState,FragmentPath,ActiveState,SubState,UnitFileState,User,Group,MainPID,ExecStart", "--", ServiceName)
	status := ServiceStatus{Available: true}
	if err != nil {
		return status, err
	}
	properties := map[string]string{}
	for line := range strings.SplitSeq(data, "\n") {
		if key, value, ok := strings.Cut(line, "="); ok {
			properties[key] = value
		}
	}
	status.Installed = properties["LoadState"] == "loaded"
	status.Active, status.Sub, status.Autostart = properties["ActiveState"], properties["SubState"], properties["UnitFileState"]
	status.User, status.Group, status.PID = properties["User"], properties["Group"], properties["MainPID"]
	status.UnitPath = properties["FragmentPath"]
	status.ManagedBinary = strings.HasPrefix(properties["ExecStart"], "{ path="+BinaryPath+" ;")
	return status, nil
}

func ServiceAction(ctx context.Context, action string) error {
	switch action {
	case "start", "stop", "restart", "enable", "disable":
	default:
		return fmt.Errorf("unsupported service action")
	}
	status, err := Status(ctx)
	if err != nil {
		return err
	}
	if !status.Installed {
		return fmt.Errorf("Siphon systemd service is unavailable")
	}
	_, err = command(ctx, "systemctl", action, "--", ServiceName)
	return err
}

func RemoveService(ctx context.Context) error {
	status, err := Status(ctx)
	if err != nil {
		return err
	}
	if !status.Installed || status.UnitPath != defaultUnitPath {
		return fmt.Errorf("the system unit is not a managed Siphon installation")
	}
	if err := ServiceAction(ctx, "stop"); err != nil {
		return err
	}
	if err := ServiceAction(ctx, "disable"); err != nil {
		return err
	}
	if err := os.Remove(defaultUnitPath); err != nil {
		return err
	}
	_, err = command(ctx, "systemctl", "daemon-reload")
	return err
}

func VerifyService(ctx context.Context) error {
	// systemd waits for the readiness ExecStartPre before reporting a
	// successful start. Confirm a real worker survives startup afterwards.
	started := time.Now()
	for {
		status, err := Status(ctx)
		if err != nil {
			return err
		}
		pid, _ := strconv.Atoi(status.PID)
		if status.Active != "active" || status.Sub != "running" || pid <= 0 {
			return fmt.Errorf("Siphon service did not stay running")
		}
		if time.Since(started) >= 3*time.Second {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func command(ctx context.Context, program string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, program, args...)
	data, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s failed: %w", program, err)
	}
	return string(data), nil
}

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/operator"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/state"
)

func runHost(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("host requires a service action")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	action := args[0]
	switch action {
	case "start", "stop", "restart", "enable", "disable", "remove", "install", "settings", "update", "recover-update":
		if os.Geteuid() != 0 || runtime.GOOS != "linux" {
			return fmt.Errorf("this host action requires administrator privileges on Linux")
		}
		release, err := state.AcquireRuntime("/run/lock/stream-miner-siphon-operation")
		if err != nil {
			return fmt.Errorf("another Siphon service operation is running: %w", err)
		}
		defer release()
		if install.UpdateRunning() {
			return fmt.Errorf("a Siphon update is currently running")
		}
		if action != "recover-update" && install.UpdatePending() {
			return fmt.Errorf("recover the interrupted Siphon update first")
		}
	}
	switch action {
	case "status":
		status, err := install.Status(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(status)
	case "inspect":
		status, err := install.Status(ctx)
		if err != nil {
			return err
		}
		cfg, err := config.ReadServiceEnv(config.ServiceEnv)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(operator.Observe(status, cfg, true))
	case "start", "stop", "restart", "enable", "disable":
		return install.ServiceAction(ctx, action)
	case "remove":
		return install.RemoveService(ctx)
	case "logs":
		return serviceLogs(ctx)
	case "doctor":
		return serviceUserCommand(ctx, "doctor", "--details")
	case "test-delivery":
		return serviceTestDelivery(ctx)
	}
	if os.Geteuid() != 0 || runtime.GOOS != "linux" {
		return fmt.Errorf("this host action requires administrator privileges on Linux")
	}
	flags := flag.NewFlagSet("host "+action, flag.ContinueOnError)
	switch action {
	case "authorize":
		return nil
	case "install", "settings":
		var desired config.LocalPaths
		bindOutput(flags, &desired)
		if action == "settings" {
			if err := flags.Parse(args[1:]); err != nil {
				return err
			}
			return install.SaveOutput(ctx, desired.FileDir, desired)
		}
		flags.StringVar(&desired.ControlPlaneURL, "platform", "", "Platform URL")
		flags.StringVar(&desired.StatePath, "enrollment", "", "private local node state")
		flags.StringVar(&desired.SpoolDir, "spool", "", "local workspace spool")
		autostart := flags.Bool("autostart", false, "enable autostart")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		exe, err := os.Executable()
		if err != nil {
			return err
		}
		return install.Provision(ctx, exe, desired, *autostart)
	case "update":
		program := flags.String("artifact", "", "verified artifact file")
		digest := flags.String("sha256", "", "trusted artifact digest")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		exe, err := os.Executable()
		if err != nil {
			return err
		}
		return install.ScheduleUpgrade(ctx, exe, install.UpdatePlan{Path: *program, SHA256: *digest})
	case "apply-update":
		return install.ApplyScheduledUpgrade(ctx)
	case "recover-update":
		return install.RecoverUpgrade(ctx)
	default:
		return fmt.Errorf("unknown host action")
	}
}

func serviceUserCommand(ctx context.Context, args ...string) error {
	return runServiceUserCommand(ctx, os.Stdout, args...)
}

func runServiceUserCommand(ctx context.Context, output io.Writer, args ...string) error {
	status, err := install.Status(ctx)
	if err != nil {
		return err
	}
	if !status.Installed || status.User == "" || status.User == "root" {
		return fmt.Errorf("an installed unprivileged Siphon service is required")
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	values := append([]string{"--env-file", config.ServiceEnv}, args...)
	if os.Geteuid() == 0 {
		dir, err := os.MkdirTemp("", "siphon-service-tool-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		if err := os.Chmod(dir, 0o755); err != nil {
			return err
		}
		tool := filepath.Join(dir, "stream-miner-siphon")
		if err := install.CopyTool(exe, tool); err != nil {
			return err
		}
		settings, err := config.ReadEnvironment(config.ServiceEnv)
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, "runuser", append([]string{"-u", status.User, "--", tool}, args...)...)
		cmd.Env = []string{"PATH=/usr/bin:/bin"}
		for key, value := range settings {
			if strings.HasPrefix(key, "SIPHON_") {
				cmd.Env = append(cmd.Env, key+"="+value)
			}
		}
		cmd.Stdout, cmd.Stderr = output, os.Stderr
		return cmd.Run()
	}
	cmd := exec.CommandContext(ctx, exe, values...)
	cmd.Stdout, cmd.Stderr = output, os.Stderr
	return cmd.Run()
}

func serviceTestDelivery(ctx context.Context) error {
	cfg, err := config.ReadServiceEnv(config.ServiceEnv)
	if err != nil {
		return err
	}
	if os.Geteuid() != 0 {
		return serviceUserCommand(ctx, "doctor-delivery")
	}
	status, err := install.Status(ctx)
	if err != nil {
		return err
	}
	// Use the destination volume without placing a probe inside the watched root.
	userID, err := exec.CommandContext(ctx, "id", "-u", "--", status.User).Output()
	if err != nil {
		return fmt.Errorf("Siphon service user unavailable")
	}
	uid, err := strconv.Atoi(strings.TrimSpace(string(userID)))
	if err != nil {
		return err
	}
	private, err := os.MkdirTemp(filepath.Dir(cfg.FileDir), ".siphon-diagnostic-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(private)
	if err := os.Chown(private, uid, -1); err != nil {
		return err
	}
	var output bytes.Buffer
	if err := runServiceUserCommand(ctx, &output, "doctor-delivery", "--workspace", private); err != nil {
		return err
	}
	var result operator.TestResult
	if err := json.Unmarshal(output.Bytes(), &result); err != nil {
		return err
	}
	if err := os.RemoveAll(private); err != nil {
		return err
	}
	result.Removed = true
	return json.NewEncoder(os.Stdout).Encode(result)
}

func serviceLogs(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "journalctl", "--unit", install.ServiceName, "--lines", "80", "--output=json", "--no-pager")
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	var entries []map[string]any
	scanner := bufio.NewScanner(io.LimitReader(pipe, 512*1024))
	scanner.Buffer(make([]byte, 4096), 64*1024)
	keys := []string{"time", "msg", "operation", "outcome", "reason", "delivery_id", "dataset", "size_bytes", "path"}
	for scanner.Scan() {
		var row struct {
			Message string `json:"MESSAGE"`
		}
		if json.Unmarshal(scanner.Bytes(), &row) != nil {
			continue
		}
		var fields map[string]any
		if json.Unmarshal([]byte(row.Message), &fields) != nil {
			continue
		}
		if fields["msg"] != "siphon_event" && fields["msg"] != "siphon_delivery" {
			continue
		}
		safe := make(map[string]any, len(keys))
		for _, key := range keys {
			if value, exists := fields[key]; exists {
				safe[key] = value
			}
		}
		entries = append(entries, safe)
	}
	_ = pipe.Close()
	if err := errors.Join(scanner.Err(), cmd.Wait()); err != nil {
		return fmt.Errorf("unable to read the service journal")
	}
	return json.NewEncoder(os.Stdout).Encode(entries)
}

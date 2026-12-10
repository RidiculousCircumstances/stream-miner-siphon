package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/term"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/console"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/health"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/operator"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/state"
)

type consoleBackend struct {
	path       string
	executable string
	mu         sync.Mutex
	unlocked   bool
	downloads  []string
	diagnostic operator.Diagnostic
}

func runConsole(path string, args []string) error {
	flags := flag.NewFlagSet("tui", flag.ContinueOnError)
	language := flags.String("lang", "", "interface language: en or ru")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *language == "" {
		locale := os.Getenv("LC_ALL")
		if locale == "" {
			locale = os.Getenv("LANG")
		}
		if strings.HasPrefix(strings.ToLower(locale), "ru") {
			*language = "ru"
		} else {
			*language = "en"
		}
	}
	if *language != "en" && *language != "ru" {
		return fmt.Errorf("interface language must be en or ru")
	}
	if !term.IsTerminal(os.Stdin.Fd()) || !term.IsTerminal(os.Stdout.Fd()) {
		return fmt.Errorf("tui requires an interactive terminal")
	}
	path, _, err := workspaceConfig(path)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	backend := &consoleBackend{path: path, executable: exe}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	// In raw mode Bubble Tea receives Ctrl-C as a key. During ExecProcess
	// the terminal sends SIGINT to both processes, and the child owns it.
	// Subscribe here so canceling sudo or a foreground worker leaves the TUI alive.
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	defer func() {
		cancel()
		backend.mu.Lock()
		defer backend.mu.Unlock()
		for _, file := range backend.downloads {
			_ = os.Remove(file)
		}
	}()
	_, err = tea.NewProgram(console.New(ctx, backend, *language, version), tea.WithContext(ctx), tea.WithoutSignalHandler()).Run()
	if errors.Is(err, tea.ErrInterrupted) || ctx.Err() != nil {
		return nil
	}
	return err
}

func (b *consoleBackend) Inspect(ctx context.Context) (operator.Snapshot, error) {
	status, err := install.Status(ctx)
	if err != nil {
		return operator.Snapshot{}, err
	}
	_, local, err := workspaceConfig(b.path)
	if err != nil {
		return operator.Snapshot{}, err
	}
	overview := operator.Observe(status, local, false)
	if !status.Installed && !overview.RetainedConfig {
		return overview, nil
	}
	if local, err := config.ReadServiceEnv(config.ServiceEnv); err == nil {
		managed := operator.Observe(status, local, true)
		managed.Workspace = overview.Workspace
		return managed, nil
	}
	b.mu.Lock()
	allowed := b.unlocked
	b.mu.Unlock()
	if allowed {
		output, err := b.host(ctx, "inspect")
		var managed operator.Snapshot
		if err == nil && json.Unmarshal(output, &managed) == nil {
			managed.Workspace = overview.Workspace
			return managed, nil
		}
		b.mu.Lock()
		b.unlocked = false
		b.mu.Unlock()
	}
	return overview, nil
}

func (b *consoleBackend) NeedsPrivilege(request console.Request) bool {
	if os.Geteuid() == 0 {
		return false
	}
	switch request.Action {
	case console.Install, console.Inspect, console.Start, console.Stop, console.Restart, console.Enable, console.Disable, console.Remove, console.Recover, console.Logs:
		return true
	case console.Save, console.Check, console.Test, console.Update:
		return request.Installed
	}
	return false
}

func (b *consoleBackend) Authorize() *exec.Cmd {
	return exec.Command("sudo", "--", b.executable, "host", "authorize")
}

func (b *consoleBackend) Manual() (*exec.Cmd, error) {
	return exec.Command(b.executable, "--config", b.path, "run-manual"), nil
}

func (b *consoleBackend) Execute(ctx context.Context, request console.Request) (console.Result, error) {
	status, err := install.Status(ctx)
	if err != nil {
		return console.Result{}, err
	}
	_, local, err := workspaceConfig(b.path)
	if err != nil {
		return console.Result{}, err
	}
	switch request.Action {
	case console.Setup:
		if status.Installed {
			return console.Result{}, fmt.Errorf("the host already has an installed service")
		}
		if err := saveConfiguration(b.path, request.Paths); err != nil {
			return console.Result{}, err
		}
		cfg, err := config.LoadLocal(b.path)
		if err != nil {
			return console.Result{}, err
		}
		cfg.EnrollmentToken = request.Token
		if _, err := enroll(ctx, cfg); err != nil {
			return console.Result{}, fmt.Errorf("enrollment unsuccessful (%s)", connectionProblem(err))
		}
	case console.Save:
		if status.Installed {
			_, err = b.host(ctx, "settings", outputArgs(request.Paths)...)
		} else {
			request.Paths.ControlPlaneURL = local.ControlPlaneURL
			err = saveConfiguration(b.path, request.Paths)
		}
	case console.Install:
		if status.Installed {
			return console.Result{}, fmt.Errorf("the host already has an installed service")
		}
		request.Paths.ControlPlaneURL = local.ControlPlaneURL
		args := append(outputArgs(request.Paths), "--platform", request.Paths.ControlPlaneURL, "--enrollment", request.Paths.StatePath,
			"--spool", request.Paths.SpoolDir, "--autostart="+strconv.FormatBool(request.Autostart))
		_, err = b.host(ctx, "install", args...)
	case console.Inspect:
		var raw []byte
		raw, err = b.host(ctx, "inspect")
		if err == nil {
			var snapshot operator.Snapshot
			if err := json.Unmarshal(raw, &snapshot); err != nil {
				return console.Result{}, err
			}
			snapshot.Workspace = local.LocalPaths()
			snapshot.Workspace.ControlPlaneURL = operator.Origin(snapshot.Workspace.ControlPlaneURL)
			return console.Result{Snapshot: &snapshot}, nil
		}
	case console.Check:
		var diagnostic operator.Diagnostic
		if status.Installed {
			raw, hostErr := b.host(ctx, "doctor")
			err = hostErr
			if decodeErr := json.Unmarshal(raw, &diagnostic); decodeErr != nil && err == nil {
				err = decodeErr
			}
		} else {
			diagnostic, err = diagnose(ctx, local, health.SourceDoctor)
		}
		b.mu.Lock()
		b.diagnostic = diagnostic
		b.mu.Unlock()
		return console.Result{Diagnostic: &diagnostic}, err
	case console.Test:
		var probe operator.TestResult
		if status.Installed {
			var raw []byte
			raw, err = b.host(ctx, "test-delivery")
			if err == nil {
				err = json.Unmarshal(raw, &probe)
			}
		} else {
			probe, err = testConfiguredDelivery(ctx, local, "")
		}
		return console.Result{Test: &probe}, err
	case console.Report:
		snapshot, err := b.Inspect(ctx)
		if err != nil {
			return console.Result{}, err
		}
		b.mu.Lock()
		last := b.diagnostic
		b.mu.Unlock()
		err = operator.SaveReport(request.ReportPath, snapshot, last)
		return console.Result{}, err
	case console.FindUpdate:
		plan, err := install.StageUpdate(ctx, request.Artifact, request.Digest)
		if err == nil && plan.Path != request.Artifact {
			b.mu.Lock()
			b.downloads = append(b.downloads, plan.Path)
			b.mu.Unlock()
		}
		return console.Result{Update: &plan}, err
	case console.Update:
		if status.Installed {
			_, err = b.host(ctx, "update", "--artifact", request.Update.Path, "--sha256", request.Update.SHA256)
		} else {
			unlock, lockErr := state.AcquireRuntime(local.StatePath)
			if lockErr != nil {
				return console.Result{}, lockErr
			}
			defer unlock()
			err = install.UpgradeLocal(ctx, b.executable, request.Update)
		}
	case console.Logs:
		raw, err := b.host(ctx, "logs")
		var entries []map[string]any
		if err == nil {
			err = json.Unmarshal(raw, &entries)
		}
		var lines []string
		for _, line := range entries {
			lines = append(lines, fmt.Sprintf("%v  %v  %v  #%v  %v", line["time"], line["operation"], line["outcome"], line["delivery_id"], line["reason"]))
		}
		return console.Result{Logs: strings.Join(lines, "\n")}, err
	case console.Start, console.Stop, console.Restart, console.Enable, console.Disable, console.Remove, console.Recover:
		_, err = b.host(ctx, string(request.Action))
	default:
		err = fmt.Errorf("unknown operation")
	}
	if err != nil {
		return console.Result{}, err
	}
	snapshot, err := b.Inspect(ctx)
	return console.Result{Snapshot: &snapshot}, err
}

func outputArgs(paths config.LocalPaths) []string {
	return []string{"--root", paths.FileDir, "--template", paths.Layout.Template, "--existing", paths.Layout.Conflict, "--access", paths.Layout.Access}
}

func (b *consoleBackend) host(ctx context.Context, action string, args ...string) ([]byte, error) {
	parameters := append([]string{"host", action}, args...)
	cmd := exec.CommandContext(ctx, b.executable, parameters...)
	if os.Geteuid() != 0 {
		cmd = exec.CommandContext(ctx, "sudo", append([]string{"-n", "--", b.executable}, parameters...)...)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if err != nil {
		detail := strings.TrimSpace(stderr.String())
		if len(detail) > 512 {
			detail = detail[:512]
		}
		if detail != "" {
			return raw, errors.New(detail)
		}
		return raw, fmt.Errorf("service action failed: %w", err)
	}
	b.mu.Lock()
	b.unlocked = true
	b.mu.Unlock()
	return raw, nil
}

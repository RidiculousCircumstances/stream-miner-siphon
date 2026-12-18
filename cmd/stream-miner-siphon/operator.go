package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/health"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/operator"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/readiness"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/state"
)

func loadSettings(configPath, envPath string) (config.Config, error) {
	if envPath != "" {
		if configPath != "" {
			return config.Config{}, fmt.Errorf("choose a YAML config or a service environment file")
		}
		return config.ReadServiceEnv(envPath)
	}
	return config.LoadLocal(configPath)
}

func diagnose(ctx context.Context, local config.Config, source health.Source) (operator.Diagnostic, error) {
	out := operator.Diagnostic{FreeBytes: operator.FreeBytes(local.FileDir)}
	if snapshot, err := pendingack.InspectInSpoolDir(ctx, local.SpoolDir); err != nil {
		out.JournalError = err.Error()
	} else {
		out.Journal = &snapshot
	}
	cfg, _, err := fetchRuntimeConfig(ctx, local, false)
	if err != nil {
		out.Problem = connectionProblem(err)
		out.Health = readiness.Disconnected(local, source)
		return out, errors.New(out.Problem)
	}
	cp, err := client.NewControlPlane(cfg.ControlPlaneURL, cfg.ConsumerToken, cfg.ControlPlaneTimeout)
	if err != nil {
		return out, fmt.Errorf("invalid platform connection")
	}
	dp, err := client.NewDataPlane(cfg.DataPlaneURL, cfg.ConsumerToken, cfg.DataPlaneTimeout)
	if err != nil {
		return out, fmt.Errorf("invalid data plane connection")
	}
	out.Health, err = readiness.Check(ctx, cfg, cp, dp, source)
	if err != nil {
		out.Problem = "readiness_failed"
	}
	return out, err
}

func connectionProblem(err error) string {
	var response client.APIError
	if errors.As(err, &response) && (response.StatusCode == 401 || response.StatusCode == 403) {
		return "authorization_failed"
	}
	return "platform_configuration_unavailable"
}

func workspaceConfig(path string) (string, config.Config, error) {
	defaultPath, defaults, err := config.NewWorkspace()
	if err != nil {
		return "", config.Config{}, err
	}
	if path == "" {
		path = defaultPath
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		cfg, err := config.LoadLocal("")
		if err != nil {
			return "", config.Config{}, err
		}
		if os.Getenv("SIPHON_STATE_PATH") == "" {
			cfg.StatePath = defaults.StatePath
		}
		if os.Getenv("SIPHON_SPOOL_DIR") == "" {
			cfg.SpoolDir = defaults.SpoolDir
		}
		if os.Getenv("SIPHON_FILE_DIR") == "" {
			cfg.FileDir = defaults.FileDir
		}
		return path, cfg, nil
	}
	cfg, err := config.LoadLocal(path)
	return path, cfg, err
}

func runConfigure(path string, args []string) error {
	path, cfg, err := workspaceConfig(path)
	if err != nil {
		return err
	}
	flags := flag.NewFlagSet("configure", flag.ContinueOnError)
	settings := cfg.LocalPaths()
	flags.StringVar(&settings.ControlPlaneURL, "platform", settings.ControlPlaneURL, "Platform URL")
	bindOutput(flags, &settings)
	if err := flags.Parse(args); err != nil {
		return err
	}
	return saveConfiguration(path, settings)
}

func bindOutput(flags *flag.FlagSet, settings *config.LocalPaths) {
	flags.StringVar(&settings.FileDir, "root", settings.FileDir, "output directory")
	flags.StringVar(&settings.Layout.Template, "template", settings.Layout.Template, "relative directory template")
	flags.StringVar(&settings.Layout.Conflict, "existing", settings.Layout.Conflict, "reject or replace existing directory")
	flags.StringVar(&settings.Layout.Access, "access", settings.Layout.Access, "private or group")
}

func saveConfiguration(path string, p config.LocalPaths) error {
	if p.ControlPlaneURL != "" {
		uri, err := url.Parse(p.ControlPlaneURL)
		if err != nil || (uri.Scheme != "http" && uri.Scheme != "https") || uri.Host == "" ||
			uri.User != nil || uri.RawQuery != "" || uri.Fragment != "" {
			return fmt.Errorf("use a Platform HTTP(S) URL without embedded credentials")
		}
	}
	if err := p.Validate(); err != nil {
		return err
	}
	release, err := state.AcquireRuntime(p.StatePath)
	if err != nil {
		return err
	}
	defer release()
	if current, err := config.LoadLocal(path); err == nil {
		if current.LocalPaths() != p {
			if err := pendingack.CheckSettled(current.SpoolDir); err != nil {
				return err
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return config.SaveWorkspace(path, p)
}

func runTestDelivery(configPath, envPath string, args []string) error {
	flags := flag.NewFlagSet("doctor-delivery", flag.ContinueOnError)
	workspace := flags.String("workspace", "", "private isolated test workspace")
	if err := flags.Parse(args); err != nil {
		return err
	}
	cfg, err := loadSettings(configPath, envPath)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := testConfiguredDelivery(ctx, cfg, *workspace)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func previewPath(p config.LocalPaths) (string, error) {
	if !p.Layout.Configured() {
		return filepath.Join(p.FileDir, "<installation>", "<feed>", "source-avito", "<delivery>-8499450280"), nil
	}
	source := "avito"
	parts, err := p.Layout.Resolve(p.FileDir, &source, "8499450280")
	if err != nil {
		return "", err
	}
	return filepath.Join(append([]string{p.FileDir}, parts...)...), nil
}

func readPayload(r io.Reader, target any) error {
	return json.NewDecoder(io.LimitReader(r, 1<<20)).Decode(target)
}

func normalizeLayout(p *config.LocalPaths) {
	if p.Layout.Conflict == "" {
		p.Layout.Conflict = layout.Reject
	}
	if p.Layout.Access == "" {
		p.Layout.Access = layout.Private
	}
}

func runLocalUpdate(configPath string, args []string) error {
	flags := flag.NewFlagSet("update", flag.ContinueOnError)
	artifact := flags.String("artifact", "", "local file or HTTPS URL")
	digest := flags.String("sha256", "", "trusted SHA-256 checksum")
	apply := flags.Bool("apply", false, "replace the running program file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	plan, err := install.StageUpdate(ctx, *artifact, *digest)
	if err != nil {
		return err
	}
	if plan.Path != *artifact {
		defer os.Remove(plan.Path)
	}
	if !*apply {
		fmt.Println("Artifact verified")
		return nil
	}
	status, err := install.Status(ctx)
	if err != nil {
		return err
	}
	if status.Installed {
		return fmt.Errorf("apply an installed service update from the TUI or host update")
	}
	_, local, err := workspaceConfig(configPath)
	if err != nil {
		return err
	}
	release, err := state.AcquireRuntime(local.StatePath)
	if err != nil {
		return err
	}
	defer release()
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	return install.UpgradeLocal(ctx, executable, plan)
}

func testConfiguredDelivery(ctx context.Context, cfg config.Config, workspace string) (operator.TestResult, error) {
	if cfg.Layout.Configured() {
		cfg.Sink = config.SinkDirectory
	} else if runtimeConfig, _, err := fetchRuntimeConfig(ctx, cfg, false); err == nil {
		cfg = runtimeConfig
	}
	return operator.TestDelivery(ctx, cfg, workspace)
}

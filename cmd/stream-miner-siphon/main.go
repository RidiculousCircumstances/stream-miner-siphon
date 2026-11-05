package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/health"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/node"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/readiness"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/state"
)

var version = "0.1.0-dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	global := flag.NewFlagSet("stream-miner-siphon", flag.ContinueOnError)
	configPath := global.String("config", "", "path to YAML config")
	legacyOnce := global.Bool("once", false, "process one polling batch and exit")
	legacyReadiness := global.Bool("readiness-check", false, "run readiness check and exit")
	global.SetOutput(os.Stderr)
	if err := global.Parse(args); err != nil {
		return err
	}
	remaining := global.Args()
	command := "run"
	if *legacyReadiness {
		command = "readiness-check"
	} else if *legacyOnce {
		command = "once"
	} else if len(remaining) > 0 {
		command = remaining[0]
		remaining = remaining[1:]
	}

	switch command {
	case "enroll":
		return runEnroll(*configPath)
	case "run":
		return runNode(*configPath, false)
	case "once":
		return runNode(*configPath, true)
	case "readiness-check":
		return runReadiness(*configPath, true)
	case "doctor":
		return runDoctor(*configPath, remaining)
	case "version":
		fmt.Println(version)
		return nil
	case "install-systemd":
		return runInstallSystemd(remaining)
	case "help", "-h", "--help":
		printHelp()
		return nil
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

func runNode(configPath string, once bool) error {
	local, err := config.LoadLocal(configPath)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if once {
		cfg, _, err := resolveRuntimeConfig(ctx, local)
		if err != nil {
			return err
		}
		runner, err := buildRunner(cfg, logger)
		if err != nil {
			return err
		}
		defer runner.Close()
		result, err := runner.RunOnce(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if local.HasRuntimeConfig() {
		if err := local.Validate(); err != nil {
			return err
		}
		runner, err := buildRunner(local, logger)
		if err != nil {
			return err
		}
		defer runner.Close()
		err = runner.RunForever(ctx)
		if err == context.Canceled {
			return nil
		}
		return err
	}
	err = runManagedForever(ctx, local, logger)
	if err == context.Canceled {
		return nil
	}
	return err
}

func runReadiness(configPath string, machineReadable bool) error {
	local, err := config.LoadLocal(configPath)
	if err != nil {
		return err
	}
	cfg, _, err := resolveRuntimeConfig(context.Background(), local)
	if err != nil {
		return err
	}
	cp, err := client.NewControlPlane(cfg.ControlPlaneURL, cfg.ConsumerToken, cfg.ControlPlaneTimeout)
	if err != nil {
		return err
	}
	dp, err := client.NewDataPlane(cfg.DataPlaneURL, cfg.ConsumerToken, cfg.DataPlaneTimeout)
	if err != nil {
		return err
	}
	snapshot, checkErr := readiness.Check(context.Background(), cfg, cp, dp, health.SourceReadiness)
	if machineReadable {
		status := "ready"
		if checkErr != nil {
			status = "failed"
		}
		_ = json.NewEncoder(os.Stdout).Encode(map[string]any{
			"status":      status,
			"node_health": snapshot,
			"checks":      snapshot.Checks,
		})
	} else {
		for key, value := range snapshot.Checks {
			fmt.Printf("%s: %s\n", key, value)
		}
	}
	return checkErr
}

func runDoctor(configPath string, args []string) error {
	flags := flag.NewFlagSet("doctor", flag.ContinueOnError)
	jsonOutput := flags.Bool("json", false, "emit typed node health JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	local, err := config.LoadLocal(configPath)
	if err != nil {
		return err
	}
	cfg, _, err := resolveRuntimeConfig(context.Background(), local)
	if err != nil {
		return err
	}
	cp, err := client.NewControlPlane(cfg.ControlPlaneURL, cfg.ConsumerToken, cfg.ControlPlaneTimeout)
	if err != nil {
		return err
	}
	dp, err := client.NewDataPlane(cfg.DataPlaneURL, cfg.ConsumerToken, cfg.DataPlaneTimeout)
	if err != nil {
		return err
	}
	snapshot, checkErr := readiness.Check(context.Background(), cfg, cp, dp, health.SourceDoctor)
	if *jsonOutput {
		_ = json.NewEncoder(os.Stdout).Encode(snapshot)
	} else {
		for key, value := range snapshot.Checks {
			fmt.Printf("%s: %s\n", key, value)
		}
		fmt.Printf("health: %s (%s)\n", snapshot.Status, snapshot.ReasonCode)
	}
	return checkErr
}

func runEnroll(configPath string) error {
	cfg, err := config.LoadLocal(configPath)
	if err != nil {
		return err
	}
	if err := cfg.ValidateEnrollment(); err != nil {
		return err
	}
	cp, err := client.NewBootstrapControlPlane(cfg.ControlPlaneURL, cfg.ControlPlaneTimeout)
	if err != nil {
		return err
	}
	runtimeToken, err := generateRuntimeToken()
	if err != nil {
		return err
	}
	result, err := cp.EnrollNode(context.Background(), cfg.EnrollmentToken, runtimeToken, nodeMetadata())
	if err != nil {
		return err
	}
	runtime := api.NodeRuntimeConfigResponse{
		Node:             result.Node,
		ConsumerAlias:    result.Node.ConsumerAlias,
		DestinationAlias: result.Node.DestinationAlias,
		FeedAlias:        result.Node.FeedAlias,
		ConfigVersion:    result.Node.ConfigVersion,
		SourceIdentity:   result.SourceIdentity,
		RefreshAfterSec:  result.Config.RefreshAfterSec,
		Config:           result.Config,
	}
	if _, err := config.ApplyRemoteConfig(cfg, runtimeToken, runtime); err != nil {
		return err
	}
	nodeState := stateFromRuntime(runtime, runtimeToken)
	if err := state.Save(cfg.StatePath, nodeState); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"status":          "enrolled",
		"node_id":         nodeState.NodeID,
		"node_alias":      nodeState.NodeAlias,
		"consumer_alias":  nodeState.ConsumerAlias,
		"destination":     nodeState.Destination,
		"feed_alias":      nodeState.FeedAlias,
		"config_version":  nodeState.ConfigVersion,
		"state_path":      cfg.StatePath,
		"runtime_token":   "saved",
		"refresh_after_s": int(runtime.RefreshAfterSec),
	})
}

func generateRuntimeToken() (string, error) {
	const runtimeTokenBytes = 32
	value := make([]byte, runtimeTokenBytes)
	if _, err := rand.Read(value); err != nil {
		return "", fmt.Errorf("generate node runtime token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(value), nil
}

func buildRunner(cfg config.Config, logger *slog.Logger) (*node.Node, error) {
	cp, dp, spooler, journal, writer, err := buildDependencies(cfg)
	if err != nil {
		return nil, err
	}
	consumer, err := node.New(cfg, cp, dp, writer, spooler, journal, logger)
	if err != nil {
		_ = writer.Close()
		_ = journal.Close()
		return nil, err
	}
	return consumer, nil
}

func runManagedForever(ctx context.Context, local config.Config, logger *slog.Logger) error {
	var running *runningRunner
	defer func() {
		if running != nil {
			_ = running.stop()
		}
	}()
	var current state.NodeState
	nextRefresh := time.NewTimer(0)
	defer nextRefresh.Stop()
	for {
		var stopped <-chan struct{}
		if running != nil {
			stopped = running.done
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-stopped:
			return running.err
		case <-nextRefresh.C:
			cfg, nodeState, err := resolveRuntimeConfig(ctx, local)
			if err != nil {
				return err
			}
			if running == nil || nodeState.ConfigVersion != current.ConfigVersion || nodeState.InstallationID != current.InstallationID {
				if running != nil {
					if err := running.stop(); err != nil {
						return err
					}
					running = nil
				}
				runner, err := buildRunner(cfg, logger)
				if err != nil {
					return err
				}
				running = startRunner(ctx, runner)
				current = nodeState
			}
			nextRefresh.Reset(cfg.RefreshAfter)
			if err := heartbeat(ctx, cfg, nodeState.InstallationID); err != nil {
				logger.Warn("export consumer node heartbeat failed", "error", err)
			}
		}
	}
}

type runningRunner struct {
	runner *node.Node
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func startRunner(ctx context.Context, runner *node.Node) *runningRunner {
	work, cancel := context.WithCancel(ctx)
	running := &runningRunner{runner: runner, cancel: cancel, done: make(chan struct{})}
	go func() {
		running.err = runner.RunForever(work)
		close(running.done)
	}()
	return running
}

func (r *runningRunner) stop() error {
	r.cancel()
	<-r.done
	return r.runner.Close()
}

func resolveRuntimeConfig(ctx context.Context, local config.Config) (config.Config, state.NodeState, error) {
	if local.HasRuntimeConfig() {
		if err := local.Validate(); err != nil {
			return config.Config{}, state.NodeState{}, err
		}
		return local, state.NodeState{}, nil
	}
	if strings.TrimSpace(local.ControlPlaneURL) == "" {
		return config.Config{}, state.NodeState{}, fmt.Errorf("control_plane_url is required")
	}
	nodeState, err := state.Load(local.StatePath)
	if err != nil {
		if state.IsNotFound(err) {
			return config.Config{}, state.NodeState{}, fmt.Errorf("node is not enrolled; run enroll first")
		}
		return config.Config{}, state.NodeState{}, err
	}
	cp, err := client.NewControlPlane(local.ControlPlaneURL, nodeState.RuntimeToken, local.ControlPlaneTimeout)
	if err != nil {
		return config.Config{}, state.NodeState{}, err
	}
	runtime, err := cp.NodeConfig(ctx)
	if err != nil {
		return config.Config{}, state.NodeState{}, err
	}
	cfg, err := config.ApplyRemoteConfig(local, nodeState.RuntimeToken, runtime)
	if err != nil {
		return config.Config{}, state.NodeState{}, err
	}
	nextState := stateFromRuntime(runtime, nodeState.RuntimeToken)
	if nodeStateChanged(nodeState, nextState) {
		if err := state.Save(local.StatePath, nextState); err != nil {
			return config.Config{}, state.NodeState{}, err
		}
	}
	return cfg, nextState, nil
}

func heartbeat(ctx context.Context, cfg config.Config, installationID api.InstallationID) error {
	cp, err := client.NewControlPlane(cfg.ControlPlaneURL, cfg.ConsumerToken, cfg.ControlPlaneTimeout)
	if err != nil {
		return err
	}
	dp, err := client.NewDataPlane(cfg.DataPlaneURL, cfg.ConsumerToken, cfg.DataPlaneTimeout)
	if err != nil {
		return err
	}
	snapshot, _ := readiness.Check(ctx, cfg, cp, dp, health.SourceHeartbeat)
	_, err = cp.Heartbeat(ctx, installationID, nodeMetadata(), snapshot)
	return err
}

func stateFromRuntime(runtime api.NodeRuntimeConfigResponse, token string) state.NodeState {
	return state.NodeState{
		NodeID:         runtime.Node.ID,
		NodeAlias:      runtime.Node.Alias,
		ConsumerAlias:  runtime.ConsumerAlias,
		Destination:    runtime.DestinationAlias,
		FeedAlias:      runtime.FeedAlias,
		RuntimeToken:   token,
		ConfigVersion:  runtime.ConfigVersion,
		InstallationID: runtime.InstallationID,
	}
}

func nodeStateChanged(left state.NodeState, right state.NodeState) bool {
	return left.InstallationID != right.InstallationID ||
		left.NodeID != right.NodeID ||
		left.NodeAlias != right.NodeAlias ||
		left.ConsumerAlias != right.ConsumerAlias ||
		left.Destination != right.Destination ||
		left.FeedAlias != right.FeedAlias ||
		left.RuntimeToken != right.RuntimeToken ||
		left.ConfigVersion != right.ConfigVersion
}

func nodeMetadata() map[string]string {
	return map[string]string{
		"runtime": "go",
		"version": version,
	}
}

func runInstallSystemd(args []string) error {
	flags := flag.NewFlagSet("install-systemd", flag.ContinueOnError)
	envPath := flags.String("env", "/etc/stream-miner/siphon.env", "systemd EnvironmentFile path")
	binaryPath := flags.String("binary", "/usr/local/bin/stream-miner-siphon", "binary path")
	unitPath := flags.String("unit", "", "systemd unit path")
	user := flags.String("user", "", "service user")
	group := flags.String("group", "", "service group")
	if err := flags.Parse(args); err != nil {
		return err
	}
	path, err := install.WriteSystemdUnit(install.SystemdOptions{
		BinaryPath: *binaryPath,
		EnvPath:    *envPath,
		UnitPath:   *unitPath,
		User:       *user,
		Group:      *group,
	})
	if err != nil {
		return err
	}
	fmt.Println(path)
	return nil
}

func buildDependencies(cfg config.Config) (
	*client.ControlPlane,
	*client.DataPlane,
	*spool.Spool,
	*pendingack.Journal,
	sink.Sink,
	error,
) {
	cp, err := client.NewControlPlane(cfg.ControlPlaneURL, cfg.ConsumerToken, cfg.ControlPlaneTimeout)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	dp, err := client.NewDataPlane(cfg.DataPlaneURL, cfg.ConsumerToken, cfg.DataPlaneTimeout)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	spooler, err := spool.New(cfg.SpoolDir, cfg.MaxObjectSizeBytes, cfg.SpoolMaxBytes)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	journal, err := pendingack.OpenInSpoolDir(cfg.SpoolDir)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	writer, err := buildSink(cfg)
	if err != nil {
		_ = journal.Close()
		return nil, nil, nil, nil, nil, err
	}
	return cp, dp, spooler, journal, writer, nil
}

func buildSink(cfg config.Config) (sink.Sink, error) {
	switch cfg.Sink {
	case config.SinkDirectory:
		return sink.NewDirectory(cfg.FileDir, cfg.MaxObjectSizeBytes)
	case config.SinkFile:
		return sink.NewFile(cfg.FileDir)
	case config.SinkHTTP:
		return sink.NewHTTP(cfg.HTTPSinkURL, cfg.HTTPSinkTimeout)
	default:
		return nil, fmt.Errorf("unsupported sink %q", cfg.Sink)
	}
}

func printHelp() {
	fmt.Println(strings.TrimSpace(`
Usage:
  stream-miner-siphon [--config node.yaml] enroll
  stream-miner-siphon [--config node.yaml] run
  stream-miner-siphon [--config node.yaml] once
  stream-miner-siphon [--config node.yaml] readiness-check
  stream-miner-siphon [--config node.yaml] doctor [--json]
  stream-miner-siphon version
  stream-miner-siphon install-systemd --env /etc/stream-miner/siphon.env

Legacy flags:
  stream-miner-siphon --once
  stream-miner-siphon --readiness-check
`))
}

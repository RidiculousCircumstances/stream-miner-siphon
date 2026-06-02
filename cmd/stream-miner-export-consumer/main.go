package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/node"
	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/readiness"
	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/spool"
)

var version = "0.1.0-dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	global := flag.NewFlagSet("stream-miner-export-consumer", flag.ContinueOnError)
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
	case "run":
		return runNode(*configPath, false)
	case "once":
		return runNode(*configPath, true)
	case "readiness-check":
		return runReadiness(*configPath, true)
	case "doctor":
		return runReadiness(*configPath, false)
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
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	cp, dp, spooler, journal, writer, err := buildDependencies(cfg)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	consumer, err := node.New(cfg, cp, dp, writer, spooler, journal, logger)
	if err != nil {
		return err
	}
	defer consumer.Close()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if once {
		result, err := consumer.RunOnce(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	err = consumer.RunForever(ctx)
	if err == context.Canceled {
		return nil
	}
	return err
}

func runReadiness(configPath string, machineReadable bool) error {
	cfg, err := config.Load(configPath)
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
	checks, checkErr := readiness.Check(context.Background(), cfg, readinessControlPlane{cp}, dp)
	if machineReadable {
		status := "ready"
		if checkErr != nil {
			status = "failed"
		}
		_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"status": status, "checks": checks})
	} else {
		for key, value := range checks {
			fmt.Printf("%s: %s\n", key, value)
		}
	}
	return checkErr
}

func runInstallSystemd(args []string) error {
	flags := flag.NewFlagSet("install-systemd", flag.ContinueOnError)
	configPath := flags.String("config", "/etc/stream-miner/export-consumer.yaml", "config file path")
	binaryPath := flags.String("binary", "/usr/local/bin/stream-miner-export-consumer", "binary path")
	unitPath := flags.String("unit", "", "systemd unit path")
	user := flags.String("user", "", "service user")
	group := flags.String("group", "", "service group")
	if err := flags.Parse(args); err != nil {
		return err
	}
	path, err := install.WriteSystemdUnit(install.SystemdOptions{
		BinaryPath: *binaryPath,
		ConfigPath: *configPath,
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
	case config.SinkFile:
		return sink.NewFile(cfg.FileDir)
	case config.SinkHTTP:
		return sink.NewHTTP(cfg.HTTPSinkURL, cfg.HTTPSinkTimeout)
	default:
		return nil, fmt.Errorf("unsupported sink %q", cfg.Sink)
	}
}

type readinessControlPlane struct {
	cp *client.ControlPlane
}

func (c readinessControlPlane) Readiness(ctx context.Context, feedAlias string, destinationAlias string) (any, error) {
	return c.cp.Readiness(ctx, feedAlias, destinationAlias)
}

func printHelp() {
	fmt.Println(strings.TrimSpace(`
Usage:
  stream-miner-export-consumer [--config node.yaml] run
  stream-miner-export-consumer [--config node.yaml] once
  stream-miner-export-consumer [--config node.yaml] readiness-check
  stream-miner-export-consumer [--config node.yaml] doctor
  stream-miner-export-consumer version
  stream-miner-export-consumer install-systemd --config /etc/stream-miner/export-consumer.yaml

Legacy flags:
  stream-miner-export-consumer --once
  stream-miner-export-consumer --readiness-check
`))
}

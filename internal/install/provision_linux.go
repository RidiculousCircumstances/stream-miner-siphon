package install

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/durablefs"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/state"
)

func Provision(ctx context.Context, executable string, local config.LocalPaths, autostart bool) error {
	if err := local.Validate(); err != nil {
		return err
	}
	current, err := Status(ctx)
	if err != nil {
		return err
	}
	if !current.Available {
		return fmt.Errorf("systemd is unavailable")
	}
	if current.Installed {
		return fmt.Errorf("Siphon is already installed")
	}
	plan := InstallationPlan(local.FileDir, autostart)
	values, err := config.ReadEnvironment(plan.Config)
	switch {
	case errors.Is(err, os.ErrNotExist):
		registration, err := readRegistration(local.StatePath)
		if err != nil {
			return err
		}
		// A manual worker may still be using this enrollment and its own
		// recovery journal. Install only after its deliveries are settled.
		release, err := state.AcquireRuntime(local.StatePath)
		if err != nil {
			return err
		}
		defer release()
		if err := pendingack.CheckSettled(local.SpoolDir); err != nil {
			return err
		}
		if _, err := user.Lookup(plan.User); err != nil {
			if _, err := command(ctx, "useradd", "--system", "--user-group", "--home-dir", WorkDir, "--shell", "/usr/sbin/nologin", plan.User); err != nil {
				return err
			}
		}
		uid, gid, err := identity(plan.User, plan.Group)
		if err != nil {
			return err
		}
		if err := ensureOutput(local, uid, gid); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(WorkDir), 0o755); err != nil {
			return err
		}
		for _, path := range []string{WorkDir, plan.Spool} {
			if err := ensureDirectory(path, uid, gid, 0o700); err != nil {
				return err
			}
		}
		if state.Exists(plan.State) {
			previous, err := state.Load(plan.State)
			if err != nil || previous.RuntimeToken != registration.RuntimeToken || previous.InstallationID != registration.InstallationID {
				return fmt.Errorf("the existing service enrollment differs from this workspace")
			}
		} else if err := state.Save(plan.State, registration); err != nil {
			return err
		}
		if err := os.Chown(plan.State, uid, gid); err != nil {
			return err
		}
		values = map[string]string{
			"SIPHON_CONTROL_PLANE_URL": local.ControlPlaneURL,
			"SIPHON_STATE_PATH":        plan.State,
			"SIPHON_SPOOL_DIR":         plan.Spool,
		}
		config.SetOutput(values, local)
		if err := writeServiceEnv(values); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		// Re-install a removed unit without overwriting its state or configuration.
		_ = values
	}
	if err := copyProgram(executable, plan.Binary, ""); err != nil {
		return err
	}
	if _, err := WriteSystemdUnit(SystemdOptions{BinaryPath: plan.Binary, EnvPath: plan.Config, UnitPath: plan.Unit, User: plan.User, Group: plan.Group}); err != nil {
		return err
	}
	if _, err := command(ctx, "systemctl", "daemon-reload"); err != nil {
		return err
	}
	if autostart {
		if err := ServiceAction(ctx, "enable"); err != nil {
			return err
		}
	}
	if err := ServiceAction(ctx, "start"); err != nil {
		return err
	}
	return VerifyService(ctx)
}

func SaveOutput(ctx context.Context, root string, settings config.LocalPaths) (resultErr error) {
	current, err := Status(ctx)
	if err != nil {
		return err
	}
	if !current.Installed || current.UnitPath != defaultUnitPath {
		return fmt.Errorf("Siphon systemd service is unavailable")
	}
	cfg, err := config.ReadServiceEnv(config.ServiceEnv)
	if err != nil {
		return err
	}
	values, err := config.ReadEnvironment(config.ServiceEnv)
	if err != nil {
		return err
	}
	prior := cfg.LocalPaths()
	candidate := prior
	candidate.FileDir, candidate.Layout = root, settings.Layout
	if err := candidate.Validate(); err != nil {
		return err
	}
	if candidate == prior {
		return nil
	}
	restorePrevious := true
	if current.Active != "inactive" && current.Active != "failed" {
		if err := ServiceAction(ctx, "stop"); err != nil {
			return err
		}
		defer func() {
			if resultErr != nil && restorePrevious {
				restore, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				resultErr = errors.Join(resultErr, ServiceAction(restore, "start"))
			}
		}()
	}
	if err := pendingack.CheckSettled(prior.SpoolDir); err != nil {
		return err
	}
	uid, gid, err := identity(current.User, current.Group)
	if err != nil {
		return err
	}
	if err := ensureOutput(candidate, uid, gid); err != nil {
		return err
	}
	updated := maps.Clone(values)
	config.SetOutput(updated, candidate)
	if err := writeServiceEnv(updated); err != nil {
		if rollback := writeServiceEnv(values); rollback != nil {
			restorePrevious = false
			return errors.Join(err, fmt.Errorf("could not restore the previous service configuration: %w", rollback))
		}
		return err
	}
	return nil
}

func writeServiceEnv(values map[string]string) error {
	if err := os.MkdirAll(filepath.Dir(config.ServiceEnv), 0o755); err != nil {
		return err
	}
	// PID 1 loads EnvironmentFile before switching users. A shared results
	// group must not inherit access to configuration or credentials.
	return config.StoreEnvironment(config.ServiceEnv, values, 0o600)
}

func ensureOutput(local config.LocalPaths, uid, gid int) error {
	mode := os.FileMode(0o700)
	if local.Layout.Shared() {
		mode = 0o770 | os.ModeSetgid
		if info, err := os.Lstat(local.FileDir); err == nil {
			account, err := user.LookupId(strconv.Itoa(uid))
			if err != nil {
				return err
			}
			groups, err := account.GroupIds()
			if err != nil {
				return err
			}
			outputGroup := strconv.FormatUint(uint64(info.Sys().(*syscall.Stat_t).Gid), 10)
			if !slices.Contains(groups, outputGroup) {
				return fmt.Errorf("add the service user to the existing output group before enabling shared access")
			}
		}
	}
	if err := ensureDirectory(local.FileDir, uid, gid, mode); err != nil {
		return err
	}
	stage := filepath.Join(filepath.Dir(local.FileDir), "."+filepath.Base(local.FileDir)+".siphon-stage")
	return ensureDirectory(stage, uid, gid, 0o700)
}

func ensureDirectory(path string, uid, gid int, mode os.FileMode) error {
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("directory parent is unavailable: %w", err)
	}
	if parent != filepath.Dir(path) {
		return fmt.Errorf("directory parent contains a symbolic link")
	}
	if err := os.Mkdir(path, mode); err == nil {
		if err := os.Chown(path, uid, gid); err != nil {
			return err
		}
		if err := os.Chmod(path, mode); err != nil {
			return err
		}
		return durablefs.File(parent)
	} else if !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || int(info.Sys().(*syscall.Stat_t).Uid) != uid || info.Mode().Perm()&0o077 != mode.Perm()&0o077 {
		return fmt.Errorf("existing directory %s requires matching service ownership and access", path)
	}
	return nil
}

func identity(name, group string) (int, int, error) {
	account, err := user.Lookup(name)
	if err != nil {
		return 0, 0, err
	}
	uid, err := strconv.Atoi(account.Uid)
	if err != nil {
		return 0, 0, err
	}
	text := account.Gid
	if group != "" {
		value, err := user.LookupGroup(group)
		if err != nil {
			return 0, 0, err
		}
		text = value.Gid
	}
	gid, err := strconv.Atoi(text)
	return uid, gid, err
}

func readRegistration(path string) (state.NodeState, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return state.NodeState{}, fmt.Errorf("enroll this local workspace first")
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > 16*1024 {
		return state.NodeState{}, fmt.Errorf("registration must be a small private file")
	}
	if sudoUID := os.Getenv("SUDO_UID"); sudoUID != "" && strconv.FormatUint(uint64(info.Sys().(*syscall.Stat_t).Uid), 10) != strings.TrimSpace(sudoUID) {
		return state.NodeState{}, fmt.Errorf("registration does not belong to the invoking operator")
	}
	return state.Load(path)
}

package install

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/durablefs"
)

const updateReceipt = "/var/lib/stream-miner-siphon-update.json"

type updateState struct {
	Phase      string `json:"phase"`
	WasRunning bool   `json:"was_running"`
}

func saveUpdateState(state updateState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if err := durablefs.Write(updateReceipt, raw, 0o644); err != nil {
		return err
	}
	if state.Phase == "ready" {
		return nil
	}
	return saveUpdateProgress("in_progress", state.Phase)
}

func UpgradeService(ctx context.Context, plan UpdatePlan) error {
	if err := validateDigest(plan.SHA256); err != nil {
		return err
	}
	status, err := Status(ctx)
	if err != nil {
		return err
	}
	if !status.Installed || status.UnitPath != defaultUnitPath || !status.ManagedBinary {
		return fmt.Errorf("the systemd unit does not use the managed Siphon binary")
	}
	if _, err := os.Stat(updateReceipt); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("finish or recover the previous Siphon update first")
	}
	if _, err := os.Lstat(BinaryPath + ".previous"); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("previous Siphon binary requires operator recovery")
	}
	if err := copyProgram(plan.Path, BinaryPath+".next", plan.SHA256); err != nil {
		return err
	}
	defer os.Remove(BinaryPath + ".next")
	if err := verifyProgram(BinaryPath+".next", plan.SHA256); err != nil {
		return err
	}
	state := updateState{Phase: "preparing", WasRunning: status.Active == "active" || status.Active == "activating"}
	if err := saveUpdateState(state); err != nil {
		return err
	}
	if err := copyProgram(BinaryPath, BinaryPath+".previous", ""); err != nil {
		return err
	}
	if err := applyUpgrade(ctx, state); err != nil {
		failed := LastUpdate()
		// An interrupted caller may already have canceled ctx. Recovery has its own budget.
		recovery, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
		defer cancel()
		if recoverErr := recoverUpgrade(recovery); recoverErr != nil {
			_ = saveUpdateProgress("failed", "recovery_required")
			return errors.Join(err, fmt.Errorf("updates require recovery: %w", recoverErr))
		}
		_ = saveUpdateProgress("failed", failed.Phase+"_rolled_back")
		return fmt.Errorf("update failed and the previous binary was restored: %w", err)
	}
	return commitUpgrade(state)
}

func applyUpgrade(ctx context.Context, state updateState) error {
	state.Phase = "draining"
	if err := saveUpdateState(state); err != nil {
		return err
	}
	if err := ServiceAction(ctx, "stop"); err != nil {
		return err
	}
	state.Phase = "replacing"
	if err := saveUpdateState(state); err != nil {
		return err
	}
	if err := os.Rename(BinaryPath+".next", BinaryPath); err != nil {
		return err
	}
	if err := durablefs.File(filepath.Dir(BinaryPath)); err != nil {
		return err
	}
	state.Phase = "starting"
	if err := saveUpdateState(state); err != nil {
		return err
	}
	if state.WasRunning {
		if err := ServiceAction(ctx, "start"); err != nil {
			return err
		}
		state.Phase = "verifying"
		if err := saveUpdateState(state); err != nil {
			return err
		}
		return VerifyService(ctx)
	}
	_, err := command(ctx, BinaryPath, "version")
	return err
}

func RecoverUpgrade(ctx context.Context) error {
	if UpdateRunning() {
		return fmt.Errorf("Siphon update is still running")
	}
	if !UpdateReceiptPresent() {
		if err := os.RemoveAll(maintenanceDir); err != nil {
			return err
		}
		return saveUpdateResult("failed")
	}
	if err := recoverUpgrade(ctx); err != nil {
		return err
	}
	if err := os.RemoveAll(maintenanceDir); err != nil {
		return err
	}
	return saveUpdateResult("failed")
}

func recoverUpgrade(ctx context.Context) error {
	raw, err := os.ReadFile(updateReceipt)
	if err != nil {
		return err
	}
	var state updateState
	if err := json.Unmarshal(raw, &state); err != nil {
		return err
	}
	if state.Phase == "ready" || state.Phase == "preparing" {
		return finishUpgrade()
	}
	if _, err := os.Stat(BinaryPath + ".previous"); err != nil {
		return fmt.Errorf("previous Siphon program is unavailable")
	}
	if err := ServiceAction(ctx, "stop"); err != nil {
		return err
	}
	if err := copyProgram(BinaryPath+".previous", BinaryPath, ""); err != nil {
		return err
	}
	if state.WasRunning {
		if err := ServiceAction(ctx, "start"); err != nil {
			return err
		}
		if err := VerifyService(ctx); err != nil {
			return err
		}
	}
	return commitUpgrade(state)
}

func UpdateReceiptPresent() bool {
	_, err := os.Lstat(updateReceipt)
	return err == nil
}

func UpdatePending() bool {
	_, err := os.Stat(maintenanceDir)
	return UpdateReceiptPresent() || (err == nil && !UpdateRunning())
}

func commitUpgrade(state updateState) error {
	state.Phase = "ready"
	if err := saveUpdateState(state); err != nil {
		return err
	}
	return finishUpgrade()
}

func finishUpgrade() error {
	if err := os.Remove(BinaryPath + ".previous"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := durablefs.File(filepath.Dir(BinaryPath)); err != nil {
		return err
	}
	if err := os.Remove(updateReceipt); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return durablefs.File(filepath.Dir(updateReceipt))
}

const maintenanceDir = "/var/lib/stream-miner-siphon-maintenance"
const maintenanceUnit = "stream-miner-siphon-update"
const updateResult = "/var/lib/stream-miner-siphon-update-result.json"

func CopyTool(source, target string) error { return copyProgram(source, target, "") }

func ScheduleUpgrade(ctx context.Context, executable string, plan UpdatePlan) error {
	if err := validateDigest(plan.SHA256); err != nil {
		return err
	}
	if err := os.Mkdir(maintenanceDir, 0o700); err != nil {
		return fmt.Errorf("a Siphon maintenance operation already exists or cannot be prepared")
	}
	dispatched := false
	defer func() {
		if !dispatched {
			_ = os.RemoveAll(maintenanceDir)
		}
	}()
	tool := filepath.Join(maintenanceDir, "maintenance-tool")
	artifact := filepath.Join(maintenanceDir, "candidate")
	if err := copyProgram(executable, tool, ""); err != nil {
		return err
	}
	if err := copyProgram(plan.Path, artifact, plan.SHA256); err != nil {
		return err
	}
	if err := verifyProgram(artifact, plan.SHA256); err != nil {
		return err
	}
	if err := durablefs.Write(filepath.Join(maintenanceDir, "sha256"), []byte(plan.SHA256), 0o600); err != nil {
		return err
	}
	if err := saveUpdateResult("queued"); err != nil {
		return err
	}
	// After dispatch starts, a lost response does not prove systemd rejected the
	// job. Keep the private candidate for the worker or explicit recovery.
	dispatched = true
	_, err := command(ctx, "systemd-run", "--unit", maintenanceUnit, "--collect", "--property=Type=oneshot", "--no-block", "--", tool, "host", "apply-update")
	if err != nil {
		return fmt.Errorf("systemd update dispatch could not be confirmed; inspect its status before retrying: %w", err)
	}
	return nil
}

func ApplyScheduledUpgrade(ctx context.Context) (resultErr error) {
	exe, err := os.Executable()
	if err != nil || exe != filepath.Join(maintenanceDir, "maintenance-tool") {
		return fmt.Errorf("an authorized systemd update is required")
	}
	defer os.RemoveAll(maintenanceDir)
	defer func() {
		outcome := "succeeded"
		if resultErr != nil {
			outcome = "failed"
		}
		phase := LastUpdate().Phase
		resultErr = errors.Join(resultErr, saveUpdateProgress(outcome, phase))
	}()
	if err := saveUpdateResult("in_progress"); err != nil {
		return err
	}
	raw, err := os.ReadFile(filepath.Join(maintenanceDir, "sha256"))
	if err != nil {
		return err
	}
	return UpgradeService(ctx, UpdatePlan{Path: filepath.Join(maintenanceDir, "candidate"), SHA256: string(raw)})
}

func UpdateRunning() bool {
	info, err := os.Stat(maintenanceDir)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	phase, err := command(ctx, "systemctl", "show", "--property=ActiveState", "--value", "--", maintenanceUnit)
	if err != nil {
		return time.Since(info.ModTime()) < 30*time.Second
	}
	switch strings.TrimSpace(phase) {
	case "active", "activating", "deactivating", "reloading":
		return true
	default:
		// The privileged launcher stages its candidate before queuing systemd.
		return time.Since(info.ModTime()) < 30*time.Second
	}
}

func UpgradeLocal(ctx context.Context, executable string, plan UpdatePlan) error {
	if err := validateDigest(plan.SHA256); err != nil {
		return err
	}
	next, previous := executable+".siphon-next", executable+".siphon-previous"
	if _, err := os.Stat(previous); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("a previous program backup already exists")
	}
	if err := copyProgram(plan.Path, next, plan.SHA256); err != nil {
		return err
	}
	defer os.Remove(next)
	if err := verifyProgram(next, plan.SHA256); err != nil {
		return err
	}
	if err := copyProgram(executable, previous, ""); err != nil {
		return err
	}
	if err := os.Rename(next, executable); err != nil {
		return err
	}
	if err := durablefs.File(filepath.Dir(executable)); err != nil {
		return err
	}
	if _, err := command(ctx, executable, "version"); err != nil {
		return errors.Join(fmt.Errorf("updated program did not start"), os.Rename(previous, executable))
	}
	return os.Remove(previous)
}

type UpdateResult struct {
	Status    string    `json:"status"`
	Phase     string    `json:"phase,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
}

func saveUpdateResult(status string) error { return saveUpdateProgress(status, "") }

func saveUpdateProgress(status, phase string) error {
	raw, err := json.Marshal(UpdateResult{Status: status, Phase: phase, UpdatedAt: time.Now().UTC()})
	if err != nil {
		return err
	}
	return durablefs.Write(updateResult, raw, 0o644)
}

func LastUpdate() UpdateResult {
	var result UpdateResult
	data, err := os.ReadFile(updateResult)
	if err != nil || len(data) > 1024 || json.Unmarshal(data, &result) != nil {
		return UpdateResult{}
	}
	switch result.Status {
	case "queued", "in_progress", "succeeded", "failed":
		return result
	}
	return UpdateResult{}
}

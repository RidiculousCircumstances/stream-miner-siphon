package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

type NodeState struct {
	InstallationID api.InstallationID `json:"installation_id"`
	NodeID         int                `json:"node_id"`
	NodeAlias      string             `json:"node_alias"`
	ConsumerAlias  string             `json:"consumer_alias"`
	Destination    string             `json:"destination_alias"`
	FeedAlias      string             `json:"feed_alias"`
	RuntimeToken   string             `json:"runtime_token"`
	ConfigVersion  int                `json:"config_version"`
	UpdatedAt      time.Time          `json:"updated_at"`
}

func Load(path string) (NodeState, error) {
	if strings.TrimSpace(path) == "" {
		return NodeState{}, fmt.Errorf("state path is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return NodeState{}, err
	}
	var state NodeState
	if err := json.Unmarshal(raw, &state); err != nil {
		return NodeState{}, fmt.Errorf("parse node state: %w", err)
	}
	if strings.TrimSpace(state.RuntimeToken) == "" {
		return NodeState{}, fmt.Errorf("node state runtime token is missing")
	}
	return state, nil
}

func Save(path string, state NodeState) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("state path is required")
	}
	state.UpdatedAt = time.Now().UTC()
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := chmodStateDir(dir); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".node-state-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	removeTemp := true
	defer func() {
		if removeTemp {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write([]byte("\n")); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	removeTemp = false
	return nil
}

func chmodStateDir(dir string) error {
	if dir == "." || dir == string(filepath.Separator) {
		return nil
	}
	return os.Chmod(dir, 0o700)
}

func Exists(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

func IsNotFound(err error) bool {
	return errors.Is(err, os.ErrNotExist)
}

//go:build linux || darwin

package sink

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"golang.org/x/sys/unix"
)

const (
	publicationFilename = "intent.json"
	publicationPayload  = "payload"
)

type publicationIntent struct {
	Target      string `json:"target"`
	SHA256      string `json:"sha256"`
	SizeBytes   int64  `json:"size_bytes"`
	Destination string `json:"destination"`
}

func (s *Directory) RetireOtherInstallations(installation api.InstallationID) error {
	if err := installation.Validate(); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stageFD < 0 {
		return fmt.Errorf("directory sink is closed")
	}
	entries, err := os.ReadDir(s.stage)
	if err != nil {
		return err
	}
	changed := false
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "delivery-"+string(installation)+"-") {
			continue
		}
		if !strings.HasPrefix(entry.Name(), "delivery-") || !entry.IsDir() {
			return fmt.Errorf("unrecognized directory staging entry")
		}
		if err := os.RemoveAll(filepath.Join(s.stage, entry.Name())); err != nil {
			return err
		}
		changed = true
	}
	if changed {
		return unix.Fsync(s.stageFD)
	}
	return nil
}

func readPublication(attempt string) (publicationIntent, error) {
	var intent publicationIntent
	data, err := os.ReadFile(filepath.Join(attempt, publicationFilename))
	if err != nil {
		return intent, err
	}
	if len(data) > 16*1024 {
		return intent, fmt.Errorf("directory publication intent exceeds bounds")
	}
	err = json.Unmarshal(data, &intent)
	if err == nil && (intent.Target == "" || intent.SHA256 == "" || intent.SizeBytes <= 0) {
		err = fmt.Errorf("directory publication intent is incomplete")
	}
	return intent, err
}

func writePublication(attempt string, intent publicationIntent) error {
	data, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	path := filepath.Join(attempt, publicationFilename)
	temporary := path + ".tmp"
	f, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		return err
	}
	fd, err := openPrivateDirectory(attempt)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	return unix.Fsync(fd)
}

func (s *Directory) attemptPath(installation api.InstallationID, deliveryID int) string {
	return filepath.Join(s.stage, fmt.Sprintf("delivery-%s-%d", installation, deliveryID))
}

func (s *Directory) acquireAttempt(path string) bool {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.active[path] {
		return false
	}
	s.active[path] = true
	return true
}

func (s *Directory) releaseAttempt(path string) {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	delete(s.active, path)
}

func (s *Directory) publishDirectory(attempt string, parent int, name, target string) (string, error) {
	fd, err := openPrivateDirectory(attempt)
	if err != nil {
		return "", err
	}
	defer unix.Close(fd)
	var payload unix.Stat_t
	err = unix.Fstatat(fd, publicationPayload, &payload, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil && !errors.Is(err, unix.ENOENT) {
		return "", err
	}
	if err == nil {
		if payload.Mode&unix.S_IFMT != unix.S_IFDIR {
			return "", invalidDirectory("prepared publication payload is not a directory")
		}
		err = renameDirectoryNoReplace(fd, publicationPayload, parent, name)
		if errors.Is(err, unix.EEXIST) {
			return "", invalidDirectory("directory target already exists without a completed publication")
		}
		if err != nil {
			return "", err
		}
	}
	// A durable intent precedes rename. Only that rename removes the private
	// payload; the consumer is free to change or remove the published tree.
	if err := unix.Fsync(fd); err != nil {
		return "", err
	}
	if err := syncDirectoryChain(parent); err != nil {
		return "", err
	}
	return target, nil
}

// ForgetPublication follows durable SQLite acceptance or deterministic refusal.
// It removes only private staging metadata, never published consumer files.
func (s *Directory) ForgetPublication(installation api.InstallationID, deliveryID int) error {
	if err := installation.Validate(); err != nil {
		return err
	}
	if deliveryID <= 0 {
		return fmt.Errorf("directory delivery ID must be positive")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stageFD < 0 {
		return fmt.Errorf("directory sink is closed")
	}
	attempt := s.attemptPath(installation, deliveryID)
	if !s.acquireAttempt(attempt) {
		return fmt.Errorf("directory delivery is still active")
	}
	defer s.releaseAttempt(attempt)
	if err := os.RemoveAll(attempt); err != nil {
		return err
	}
	return unix.Fsync(s.stageFD)
}

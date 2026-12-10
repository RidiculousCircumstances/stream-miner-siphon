//go:build linux || darwin

package sink

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const publicationTargets = "targets"
const targetRecordLimit = 16 * 1024

// One durable record per final path fences a later publication until the
// filesystem result of the preceding operation is known.
type targetState struct {
	Latest  *publicationIntent `json:"latest,omitempty"`
	Pending *publicationIntent `json:"pending,omitempty"`
}

func (s *Directory) prepareTargetRecords() error {
	path := filepath.Join(s.stage, publicationTargets)
	if err := os.Mkdir(path, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	fd, err := openPrivateDirectory(path)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	return unix.Fsync(s.stageFD)
}

func targetDigest(target string) [sha256.Size]byte {
	// Serialize case aliases on both case-sensitive and case-insensitive mounts.
	return sha256.Sum256([]byte(strings.ToLower(target)))
}

func (s *Directory) targetRecord(target string) string {
	return filepath.Join(s.stage, publicationTargets, fmt.Sprintf("%x.json", targetDigest(target)))
}

func (s *Directory) readTargetState(path string) (targetState, error) {
	var state targetState
	fd, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	defer fd.Close()
	data, err := io.ReadAll(io.LimitReader(fd, targetRecordLimit+1))
	if err != nil {
		return state, err
	}
	if len(data) > targetRecordLimit {
		return state, fmt.Errorf("directory publication record exceeds size limit")
	}
	err = json.Unmarshal(data, &state)
	if err != nil {
		return state, fmt.Errorf("invalid directory publication record: %w", err)
	}
	for _, publication := range []*publicationIntent{state.Pending, state.Latest} {
		if publication != nil && (publication.InstallationID.Validate() != nil || publication.DeliveryID <= 0 ||
			publication.Inode == 0 || s.targetRecord(publication.Target) != path) {
			return targetState{}, fmt.Errorf("directory publication record has invalid identity")
		}
	}
	return state, nil
}

func writeTargetState(path string, state targetState) error {
	dir := filepath.Dir(path)
	temporary := path + ".tmp"
	// A previous process may have crashed while writing this private file.
	if err := os.Remove(temporary); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer os.Remove(temporary)
	writeErr := json.NewEncoder(file).Encode(state)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		return err
	}
	fd, err := openPrivateDirectory(dir)
	if err != nil {
		return err
	}
	return errors.Join(unix.Fsync(fd), unix.Close(fd))
}

func (s *Directory) priorPublication(intent publicationIntent) (bool, error) {
	lock := &s.targetLocks[int(targetDigest(intent.Target)[0])%len(s.targetLocks)]
	lock.Lock()
	defer lock.Unlock()
	state, err := s.readTargetState(s.targetRecord(intent.Target))
	if err != nil {
		return false, err
	}
	latest := state.Latest
	if latest == nil {
		return false, nil
	}
	if latest.InstallationID != intent.InstallationID || latest.Target != intent.Target {
		return false, Error{Code: "directory_target_fenced", Message: "directory target belongs to another installation or casing"}
	}
	switch {
	case latest.DeliveryID > intent.DeliveryID:
		return false, Error{Code: "directory_delivery_superseded", Message: "directory delivery was superseded by a newer delivery"}
	case latest.DeliveryID < intent.DeliveryID:
		return false, nil
	case !samePublication(*latest, intent):
		return false, invalidDirectory("directory publication replay has different identity or content")
	default:
		return true, nil
	}
}

func (s *Directory) publishPrepared(attempt string, parent int, name string, intent publicationIntent) (string, error) {
	if intent.DeliveryID == 0 {
		return s.publishDirectory(attempt, parent, name, intent.Target)
	}
	lock := &s.targetLocks[int(targetDigest(intent.Target)[0])%len(s.targetLocks)]
	lock.Lock()
	defer lock.Unlock()
	record := s.targetRecord(intent.Target)
	state, err := s.readTargetState(record)
	if err != nil {
		return "", err
	}
	for _, stored := range []*publicationIntent{state.Pending, state.Latest} {
		if stored != nil && (stored.InstallationID != intent.InstallationID || stored.Target != intent.Target) {
			return "", Error{Code: "directory_target_fenced", Message: "directory target belongs to another installation or casing"}
		}
	}
	if state.Pending != nil {
		pending := *state.Pending
		if err := s.completeTarget(record, &state, parent, name, pending); err != nil {
			var failure Error
			if pending == intent || !errors.As(err, &failure) || failure.Retryable {
				return "", err
			}
			// A deterministic rejection left the old target intact and cleared the pending record.
		}
	}
	if state.Latest != nil {
		switch {
		case state.Latest.DeliveryID == intent.DeliveryID:
			if !samePublication(*state.Latest, intent) {
				return "", invalidDirectory("directory publication replay has different identity or content")
			}
			return intent.Target, nil
		case state.Latest.DeliveryID > intent.DeliveryID:
			moved, err := publicationMoved(attempt, intent)
			if err != nil {
				return "", err
			}
			if moved {
				return intent.Target, nil
			}
			return "", Error{Code: "directory_delivery_superseded", Message: "directory delivery was superseded by a newer delivery"}
		}
	}
	state.Pending = &intent
	if err := writeTargetState(record, state); err != nil {
		return "", err
	}
	if err := s.completeTarget(record, &state, parent, name, intent); err != nil {
		return "", err
	}
	return intent.Target, nil
}

func publicationMoved(attempt string, intent publicationIntent) (bool, error) {
	fd, err := openPrivateDirectory(attempt)
	if err != nil {
		return false, err
	}
	defer unix.Close(fd)
	return payloadMoved(fd, intent)
}

func payloadMoved(fd int, intent publicationIntent) (bool, error) {
	var info unix.Stat_t
	err := unix.Fstatat(fd, publicationPayload, &info, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return uint64(info.Dev) != intent.Device || info.Ino != intent.Inode, nil
}

func (s *Directory) completeTarget(record string, state *targetState, parent int, name string, intent publicationIntent) error {
	attempt := s.attemptPath(intent.InstallationID, intent.DeliveryID)
	fd, err := openPrivateDirectory(attempt)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	moved, err := payloadMoved(fd, intent)
	if err != nil {
		return err
	}
	if !moved {
		if err := placeDirectory(fd, parent, name, intent.Replace); err != nil {
			var failure Error
			if errors.As(err, &failure) && !failure.Retryable {
				state.Pending = nil
				// On journal errors the attempt must remain available for reconciliation.
				if recordErr := writeTargetState(record, *state); recordErr != nil {
					return recordErr
				}
			}
			return err
		}
	}
	if err := unix.Fsync(fd); err != nil {
		return err
	}
	if err := syncDirectoryChain(parent); err != nil {
		return err
	}
	state.Latest, state.Pending = &intent, nil
	return writeTargetState(record, *state)
}

func placeDirectory(stage, parent int, name string, replace bool) error {
	for range 4 {
		err := renameDirectoryNoReplace(stage, publicationPayload, parent, name)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EEXIST) {
			return publicationRenameError(err)
		}
		if !replace {
			return Error{Code: "directory_target_exists", Message: "directory target already exists"}
		}
		var target unix.Stat_t
		err = unix.Fstatat(parent, name, &target, unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return err
		}
		if target.Mode&unix.S_IFMT != unix.S_IFDIR {
			return invalidDirectory("directory target already exists and is not a directory")
		}
		err = exchangeDirectories(stage, publicationPayload, parent, name)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		return publicationRenameError(err)
	}
	return fmt.Errorf("directory target changed during atomic publication")
}

func publicationRenameError(err error) error {
	if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EXDEV) {
		return Error{Code: "directory_atomic_replacement_unsupported", Message: "filesystem does not support the required atomic directory operation"}
	}
	return err
}

func samePublication(a, b publicationIntent) bool {
	a.Device, a.Inode, b.Device, b.Inode = 0, 0, 0, 0
	return a == b
}

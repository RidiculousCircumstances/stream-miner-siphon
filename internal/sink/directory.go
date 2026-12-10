//go:build linux || darwin

package sink

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
	"golang.org/x/sys/unix"
)

// Directory owns a private sibling staging area, outside the watched output root.
// Its inode lock grants one process ownership; writers use independent trees.
type Directory struct {
	root        string
	stage       string
	rootFD      int
	stageFD     int
	maxBytes    int64
	layout      layout.Settings
	groupID     int
	targetLocks [64]sync.Mutex
	mu          sync.RWMutex
	activeMu    sync.Mutex
	active      map[string]bool
	closeOnce   sync.Once
	closeErr    error
}

func NewDirectory(root string, maxBytes int64) (*Directory, error) {
	return NewDirectoryWithLayout(root, maxBytes, layout.Settings{})
}

func NewDirectoryWithLayout(root string, maxBytes int64, settings layout.Settings) (*Directory, error) {
	if err := settings.Validate(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(root) == "" || maxBytes <= 0 {
		return nil, fmt.Errorf("directory sink requires output root and positive maximum bytes")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if root == string(os.PathSeparator) {
		return nil, fmt.Errorf("directory sink root cannot be filesystem root")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	stage := filepath.Join(filepath.Dir(root), "."+filepath.Base(root)+".siphon-stage")
	if err := os.MkdirAll(stage, 0o700); err != nil {
		return nil, err
	}
	rootFD, err := openOutputRoot(root, settings.Shared())
	if err != nil {
		return nil, err
	}
	stageFD, err := openPrivateDirectory(stage)
	if err != nil {
		_ = unix.Close(rootFD)
		return nil, err
	}
	s := &Directory{root: root, stage: stage, rootFD: rootFD, stageFD: stageFD, maxBytes: maxBytes, layout: settings, groupID: -1, active: make(map[string]bool)}
	if err := unix.Flock(stageFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("directory sink staging is already owned: %w", err)
	}
	var targetInfo, stageInfo unix.Stat_t
	if err := unix.Fstat(rootFD, &targetInfo); err != nil {
		_ = s.Close()
		return nil, err
	}
	if err := unix.Fstat(stageFD, &stageInfo); err != nil {
		_ = s.Close()
		return nil, err
	}
	if targetInfo.Dev != stageInfo.Dev {
		_ = s.Close()
		return nil, fmt.Errorf("directory sink staging and destination must share a filesystem")
	}
	if settings.Shared() {
		s.groupID = int(targetInfo.Gid)
	}
	if settings.Configured() {
		if err := s.prepareTargetRecords(); err != nil {
			_ = s.Close()
			return nil, err
		}
	}
	if err := s.removeInterrupted(); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

// CheckDirectoryLayout checks access and the publication mount without probing
// inside the directory a recipient is watching.
func CheckDirectoryLayout(root string, settings layout.Settings) error {
	fd, err := openOutputRoot(root, settings.Shared())
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	if err := unix.Access(root, unix.W_OK|unix.X_OK); err != nil {
		return err
	}
	stage := filepath.Join(filepath.Dir(root), "."+filepath.Base(root)+".siphon-stage")
	stageFD, err := openPrivateDirectory(stage)
	if errors.Is(err, os.ErrNotExist) {
		stage = filepath.Dir(stage)
		if err := unix.Access(stage, unix.W_OK|unix.X_OK); err != nil {
			return err
		}
		stageFD, err = unix.Open(stage, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	}
	if err != nil {
		return err
	}
	defer unix.Close(stageFD)
	var outputInfo, stageInfo unix.Stat_t
	if err := errors.Join(unix.Fstat(fd, &outputInfo), unix.Fstat(stageFD, &stageInfo)); err != nil {
		return err
	}
	if outputInfo.Dev != stageInfo.Dev {
		return fmt.Errorf("directory sink staging and destination must share a filesystem")
	}
	return nil
}

func openPrivateDirectory(path string) (int, error) {
	return openOutputRoot(path, false)
}

func openOutputRoot(path string, shared bool) (int, error) {
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return -1, err
	}
	if real != path {
		return -1, fmt.Errorf("directory sink paths must not contain symbolic links")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	var info unix.Stat_t
	if err := unix.Fstat(fd, &info); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	if info.Uid != uint32(os.Geteuid()) || (!shared && info.Mode&0o077 != 0) || (shared && info.Mode&0o077 != 0o070) {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("directory sink requires service ownership and the configured directory access")
	}
	return fd, nil
}

func (s *Directory) removeInterrupted() error {
	entries, err := os.ReadDir(s.stage)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() == publicationTargets && entry.IsDir() {
			continue
		}
		if !strings.HasPrefix(entry.Name(), "delivery-") || !entry.IsDir() {
			return fmt.Errorf("directory sink staging contains an unrecognized entry")
		}
		if _, err := readPublication(filepath.Join(s.stage, entry.Name())); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.RemoveAll(filepath.Join(s.stage, entry.Name())); err != nil {
			return err
		}
	}
	if len(entries) == 0 {
		return nil
	}
	return unix.Fsync(s.stageFD)
}

func (s *Directory) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.closeErr = errors.Join(unix.Close(s.stageFD), unix.Close(s.rootFD))
		s.rootFD, s.stageFD = -1, -1
	})
	return s.closeErr
}

func (s *Directory) WriteStream(ctx context.Context, envelope api.DeliveryEnvelope, grant api.DownloadGrant, open OpenGrant) (externalRef string, resultErr error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.rootFD < 0 {
		return "", fmt.Errorf("directory sink is closed")
	}
	if err := envelope.SourceIdentity.Validate(); err != nil {
		return "", err
	}
	if err := grant.SourceIdentity.Require(envelope.InstallationID); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if grant.Format != api.FormatDirectoryTarV1 {
		return "", Error{Message: "directory sink requires directory_tar_v1 Dataset format", Retryable: false}
	}
	if grant.SizeBytes < tarFooterSize || grant.SizeBytes > s.maxBytes || grant.SizeBytes%tarBlockSize != 0 {
		return "", Error{Message: "directory archive size is outside the configured bounds", Retryable: false}
	}
	if envelope.Delivery.ID <= 0 {
		return "", invalidDirectory("directory delivery ID is invalid")
	}
	targetParts, err := s.deliveryPath(envelope, grant)
	if err != nil {
		return "", Error{Code: "directory_path_invalid", Message: err.Error()}
	}
	parentParts, name := targetParts[:len(targetParts)-1], targetParts[len(targetParts)-1]
	parent, err := openDeliveryParentWithGroup(s.rootFD, s.groupID, parentParts...)
	if err != nil {
		return "", err
	}
	defer unix.Close(parent)
	target := filepath.Join(append([]string{s.root}, targetParts...)...)
	attempt := s.attemptPath(envelope.InstallationID, envelope.Delivery.ID)
	if !s.acquireAttempt(attempt) {
		return "", fmt.Errorf("directory delivery is already being written")
	}
	defer s.releaseAttempt(attempt)
	intent := publicationIntent{Target: target, SHA256: grant.SHA256, SizeBytes: grant.SizeBytes, Destination: envelope.DestinationAlias}
	if s.layout.Configured() {
		intent.InstallationID, intent.DeliveryID = envelope.InstallationID, envelope.Delivery.ID
		intent.Replace = s.layout.Conflict == layout.Replace
	}
	if previous, err := readPublication(attempt); err == nil {
		intent.Device, intent.Inode = previous.Device, previous.Inode
		if previous != intent {
			return "", invalidDirectory("directory publication replay has different identity or content")
		}
		return s.publishPrepared(attempt, parent, name, intent)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if intent.DeliveryID != 0 {
		accepted, err := s.priorPublication(intent)
		if err != nil {
			return "", err
		}
		if accepted {
			return target, nil
		}
	}
	if err := os.Mkdir(attempt, 0o700); err != nil {
		return "", err
	}
	stage := filepath.Join(attempt, publicationPayload)
	err = os.Mkdir(stage, 0o700)
	if err != nil {
		return "", err
	}
	prepared := false
	defer func() {
		if prepared {
			return
		}
		if err := os.RemoveAll(attempt); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("remove directory staging: %w", err))
			return
		}
		resultErr = errors.Join(resultErr, unix.Fsync(s.stageFD))
	}()
	stream, err := open(ctx, grant)
	if err != nil {
		return "", err
	}
	_, extractErr := extractDirectory(ctx, stream, stage, grant)
	closeErr := stream.Close()
	if err := errors.Join(extractErr, closeErr); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.groupID >= 0 {
		if err := shareTree(stage, s.groupID); err != nil {
			return "", err
		}
	}
	if s.layout.Configured() {
		var info unix.Stat_t
		if err := unix.Lstat(stage, &info); err != nil {
			return "", err
		}
		intent.Device, intent.Inode = uint64(info.Dev), info.Ino
	}
	if err := writePublication(attempt, intent); err != nil {
		return "", err
	}
	prepared = true
	if err := unix.Fsync(s.stageFD); err != nil {
		return "", err
	}
	return s.publishPrepared(attempt, parent, name, intent)
}

func (s *Directory) deliveryPath(envelope api.DeliveryEnvelope, grant api.DownloadGrant) ([]string, error) {
	if s.layout.Configured() {
		return s.layout.Resolve(s.root, envelope.SourceKey, envelope.DatasetName)
	}
	if !safeFilename(envelope.FeedAlias) || !safeFilename(grant.SuggestedFilename) {
		return nil, fmt.Errorf("directory delivery path is invalid")
	}
	sourceParts, err := SourcePathSegments(envelope.SourceKey)
	if err != nil {
		return nil, err
	}
	parts := append([]string{string(envelope.InstallationID), envelope.FeedAlias}, sourceParts...)
	return append(parts, fmt.Sprintf("%d-%s", envelope.Delivery.ID, grant.SuggestedFilename)), nil
}

func openDeliveryParent(root int, names ...string) (int, error) {
	return openDeliveryParentWithGroup(root, -1, names...)
}

func openDeliveryParentWithGroup(root, group int, names ...string) (int, error) {
	current, err := unix.Dup(root)
	if err != nil {
		return -1, err
	}
	for _, name := range names {
		err := unix.Mkdirat(current, name, 0o700)
		if err != nil && !errors.Is(err, unix.EEXIST) {
			_ = unix.Close(current)
			return -1, err
		}
		child, err := unix.Openat(current, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		_ = unix.Close(current)
		if err != nil {
			return -1, err
		}
		if group >= 0 {
			if err := setSharedFD(child, group, 0o2770); err != nil {
				_ = unix.Close(child)
				return -1, err
			}
		}
		current = child
	}
	return current, nil
}

func syncDirectoryChain(fd int) error {
	current, err := unix.Dup(fd)
	if err != nil {
		return err
	}
	for {
		var before, parentInfo unix.Stat_t
		if err := unix.Fstat(current, &before); err != nil {
			_ = unix.Close(current)
			return err
		}
		if err := unix.Fsync(current); err != nil {
			_ = unix.Close(current)
			return err
		}
		parent, err := unix.Openat(current, "..", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		_ = unix.Close(current)
		if err != nil {
			return err
		}
		if err := unix.Fstat(parent, &parentInfo); err != nil {
			_ = unix.Close(parent)
			return err
		}
		if before.Dev == parentInfo.Dev && before.Ino == parentInfo.Ino {
			return unix.Close(parent)
		}
		current = parent
	}
}

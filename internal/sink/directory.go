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
	"golang.org/x/sys/unix"
)

// Directory owns a private sibling staging area, outside the watched output root.
// Its inode lock serializes startup cleanup and delivery across processes.
type Directory struct {
	root      string
	stage     string
	rootFD    int
	stageFD   int
	maxBytes  int64
	mu        sync.Mutex
	closeOnce sync.Once
	closeErr  error
}

func NewDirectory(root string, maxBytes int64) (*Directory, error) {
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
	rootFD, err := openPrivateDirectory(root)
	if err != nil {
		return nil, err
	}
	stageFD, err := openPrivateDirectory(stage)
	if err != nil {
		_ = unix.Close(rootFD)
		return nil, err
	}
	s := &Directory{root: root, stage: stage, rootFD: rootFD, stageFD: stageFD, maxBytes: maxBytes}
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
	if err := s.removeInterrupted(); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func openPrivateDirectory(path string) (int, error) {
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
	if info.Uid != uint32(os.Geteuid()) || info.Mode&0o077 != 0 {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("directory sink requires a private directory owned by the current user")
	}
	return fd, nil
}

func (s *Directory) removeInterrupted() error {
	entries, err := os.ReadDir(s.stage)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "delivery-") || !entry.IsDir() {
			return fmt.Errorf("directory sink staging contains an unrecognized entry")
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
	s.mu.Lock()
	defer s.mu.Unlock()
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
	if err := s.removeInterrupted(); err != nil {
		return "", err
	}
	if grant.Format != api.FormatDirectoryTarV1 {
		return "", Error{Message: "directory sink requires directory_tar_v1 Dataset format", Retryable: false}
	}
	if grant.SizeBytes < tarFooterSize || grant.SizeBytes > s.maxBytes || grant.SizeBytes%tarBlockSize != 0 {
		return "", Error{Message: "directory archive size is outside the configured bounds", Retryable: false}
	}
	if !safeFilename(envelope.FeedAlias) || !safeFilename(grant.SuggestedFilename) || envelope.Delivery.ID <= 0 {
		return "", Error{Message: "directory delivery path is invalid", Retryable: false}
	}
	parent, err := openDeliveryParent(s.rootFD, string(envelope.InstallationID), envelope.FeedAlias)
	if err != nil {
		return "", err
	}
	defer unix.Close(parent)
	stage, err := os.MkdirTemp(s.stage, "delivery-")
	if err != nil {
		return "", err
	}
	defer func() {
		if err := os.RemoveAll(stage); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("remove directory staging: %w", err))
			return
		}
		resultErr = errors.Join(resultErr, unix.Fsync(s.stageFD))
	}()
	stream, err := open(ctx, grant)
	if err != nil {
		return "", err
	}
	manifest, extractErr := extractDirectory(ctx, stream, stage, grant)
	closeErr := stream.Close()
	if err := errors.Join(extractErr, closeErr); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name := fmt.Sprintf("%d-%s", envelope.Delivery.ID, grant.SuggestedFilename)
	target := filepath.Join(s.root, string(envelope.InstallationID), envelope.FeedAlias, name)
	err = renameDirectoryNoReplace(s.stageFD, filepath.Base(stage), parent, name)
	if errors.Is(err, unix.EEXIST) {
		if err := verifyPublishedDirectory(ctx, parent, name, manifest); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", err
	}
	if err := unix.Fsync(s.stageFD); err != nil {
		return "", err
	}
	if err := syncDirectoryChain(parent); err != nil {
		return "", err
	}
	return target, nil
}

func openDeliveryParent(root int, installation, feed string) (int, error) {
	current, err := unix.Dup(root)
	if err != nil {
		return -1, err
	}
	for _, name := range []string{installation, feed} {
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

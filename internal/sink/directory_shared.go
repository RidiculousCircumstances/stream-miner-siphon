//go:build linux || darwin

package sink

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func shareTree(root string, group int) error {
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		mode := uint32(0o640)
		if entry.IsDir() {
			mode = 0o2770
		}
		return errors.Join(setSharedFD(fd, group, mode), unix.Close(fd))
	})
}

func setSharedFD(fd, group int, mode uint32) error {
	var info unix.Stat_t
	if err := unix.Fstat(fd, &info); err != nil {
		return err
	}
	if info.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("shared output must be owned by the service user")
	}
	if int(info.Gid) != group {
		if err := unix.Fchown(fd, -1, group); err != nil {
			return err
		}
	}
	if uint32(info.Mode)&0o7777 != mode {
		if err := unix.Fchmod(fd, mode); err != nil {
			return err
		}
	}
	return unix.Fsync(fd)
}

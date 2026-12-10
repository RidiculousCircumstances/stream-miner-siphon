//go:build linux || darwin

package operator

import "golang.org/x/sys/unix"

func FreeBytes(path string) *uint64 {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return nil
	}
	free := uint64(stat.Bavail) * uint64(stat.Bsize)
	return &free
}

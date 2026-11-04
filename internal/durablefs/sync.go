package durablefs

import (
	"errors"
	"os"
	"path/filepath"
)

// Directories persists directory entries through the filesystem root, including
// parents created by an earlier interrupted publication.
func Directories(path string) error {
	current, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	for {
		handle, err := os.Open(current)
		if err != nil {
			return err
		}
		syncErr := handle.Sync()
		if err := errors.Join(syncErr, handle.Close()); err != nil {
			return err
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
		current = parent
	}
}

func File(path string) error {
	handle, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := handle.Sync()
	return errors.Join(syncErr, handle.Close())
}

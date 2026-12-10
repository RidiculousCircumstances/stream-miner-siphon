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

// Write persists a new file beside its destination and atomically installs it.
func Write(path string, data []byte, permission os.FileMode) error {
	parent := filepath.Dir(path)
	temp, err := os.CreateTemp(parent, ".siphon-write-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if err := temp.Chmod(permission); err != nil {
		temp.Close()
		return err
	}
	_, writeErr := temp.Write(data)
	if writeErr == nil {
		writeErr = temp.Sync()
	}
	if err := errors.Join(writeErr, temp.Close()); err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return err
	}
	return File(parent)
}

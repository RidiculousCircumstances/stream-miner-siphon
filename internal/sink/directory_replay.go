//go:build linux || darwin

package sink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func verifyPublishedDirectory(ctx context.Context, parent int, name string, expected directoryContents) error {
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return invalidDirectory("directory sink target already exists with an incompatible type")
	}
	defer unix.Close(fd)
	seen := 0
	var walk func(int, string) error
	walk = func(current int, prefix string) error {
		scan, err := unix.Openat(current, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		handle := os.NewFile(uintptr(scan), "published-directory")
		entries, readErr := handle.ReadDir(directoryReadBatchSize)
		for {
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				_ = handle.Close()
				return readErr
			}
			for _, entry := range entries {
				if err := ctx.Err(); err != nil {
					_ = handle.Close()
					return err
				}
				path := prefix + entry.Name()
				want, ok := expected[path]
				if !ok {
					_ = handle.Close()
					return invalidDirectory("directory sink target contains different entries")
				}
				seen++
				if seen > directoryMaxEntries {
					_ = handle.Close()
					return invalidDirectory("directory sink target exceeds entry limit")
				}
				flags := unix.O_RDONLY | unix.O_NONBLOCK | unix.O_NOFOLLOW | unix.O_CLOEXEC
				if want.directory {
					flags |= unix.O_DIRECTORY
				}
				child, err := unix.Openat(current, entry.Name(), flags, 0)
				if err != nil {
					_ = handle.Close()
					return invalidDirectory("directory sink target contains an unsafe entry")
				}
				err = verifyPublishedEntry(ctx, child, want, func() error { return walk(child, path+"/") })
				_ = unix.Close(child)
				if err != nil {
					_ = handle.Close()
					return err
				}
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			entries, readErr = handle.ReadDir(directoryReadBatchSize)
		}
		_ = handle.Close()
		return unix.Fsync(current)
	}
	if err := walk(fd, ""); err != nil {
		return err
	}
	if seen != len(expected) {
		return invalidDirectory("directory sink target is missing entries")
	}
	return nil
}

const directoryReadBatchSize = 128

func verifyPublishedEntry(ctx context.Context, fd int, expected extractedEntry, directory func() error) error {
	var before unix.Stat_t
	if err := unix.Fstat(fd, &before); err != nil {
		return err
	}
	if expected.directory {
		if before.Mode&unix.S_IFMT != unix.S_IFDIR {
			return invalidDirectory("directory sink target has a different entry type")
		}
		return directory()
	}
	if before.Mode&unix.S_IFMT != unix.S_IFREG || before.Nlink != 1 || before.Size != expected.size {
		return invalidDirectory("directory sink target has different file metadata")
	}
	copied, err := unix.Dup(fd)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(copied), "published-file")
	digest := sha256.New()
	source := &archiveReader{ctx: ctx, reader: io.LimitReader(file, expected.size+1), digest: digest}
	size, copyErr := io.Copy(io.Discard, source)
	closeErr := file.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		return err
	}
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		return err
	}
	before.Atim, after.Atim = unix.Timespec{}, unix.Timespec{}
	if size != expected.size || hex.EncodeToString(digest.Sum(nil)) != expected.sha256 || before != after {
		return invalidDirectory("directory sink target differs from the accepted archive")
	}

	return unix.Fsync(fd)
}

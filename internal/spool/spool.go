package spool

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

const pendingAckDBFilename = "pending-ack.sqlite3"
const verifiedPayloadGlob = "delivery-*-*.payload"

type CapacityError struct {
	Message string
}

func (e CapacityError) Error() string { return e.Message }

type PayloadValidationError struct {
	Message string
}

func (e PayloadValidationError) Error() string { return e.Message }

type Payload struct {
	Path      string
	SizeBytes int64
	SHA256    string
}

type Spool struct {
	rootDir            string
	maxObjectSizeBytes int64
	maxSpoolBytes      int64
	payloadBytes       int64
	reservedBytes      int64
	mu                 sync.Mutex
}

func New(rootDir string, maxObjectSizeBytes int64, maxSpoolBytes int64) (*Spool, error) {
	if strings.TrimSpace(rootDir) == "" {
		return nil, fmt.Errorf("spool root directory is required")
	}
	if maxObjectSizeBytes <= 0 {
		return nil, fmt.Errorf("max object size must be positive")
	}
	if maxSpoolBytes <= 0 {
		return nil, fmt.Errorf("max spool size must be positive")
	}
	rootDir = filepath.Clean(rootDir)
	if err := os.MkdirAll(rootDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(rootDir, 0o700); err != nil {
		return nil, err
	}
	if err := cleanupTemporaryPayloads(rootDir); err != nil {
		return nil, err
	}
	if err := cleanupVerifiedPayloads(rootDir); err != nil {
		return nil, err
	}
	size, err := directorySize(rootDir)
	if err != nil {
		return nil, err
	}
	return &Spool{
		rootDir:            rootDir,
		maxObjectSizeBytes: maxObjectSizeBytes,
		maxSpoolBytes:      maxSpoolBytes,
		payloadBytes:       size,
	}, nil
}

func (s *Spool) RootDir() string {
	return s.rootDir
}

func (s *Spool) Download(
	ctx context.Context,
	deliveryID int,
	grant api.DownloadGrant,
	open func(context.Context, api.DownloadGrant) (io.ReadCloser, error),
) (Payload, error) {
	if err := grant.SourceIdentity.Validate(); err != nil {
		return Payload{}, err
	}
	if grant.SizeBytes > s.maxObjectSizeBytes {
		return Payload{}, PayloadValidationError{Message: "export payload exceeds configured object size limit"}
	}
	if err := s.reserve(grant.SizeBytes); err != nil {
		return Payload{}, err
	}
	reserved := true
	defer func() {
		if reserved {
			s.release(grant.SizeBytes)
		}
	}()
	reader, err := open(ctx, grant)
	if err != nil {
		return Payload{}, err
	}
	defer reader.Close()

	tmp, err := os.CreateTemp(s.rootDir, fmt.Sprintf(".delivery-%s-%d.*.tmp", grant.InstallationID, deliveryID))
	if err != nil {
		return Payload{}, err
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	digest := sha256.New()
	size := int64(0)
	buffer := make([]byte, 1024*1024)
	for {
		if err := ctx.Err(); err != nil {
			_ = tmp.Close()
			return Payload{}, err
		}
		read, readErr := reader.Read(buffer)
		if read > 0 {
			size += int64(read)
			if size > s.maxObjectSizeBytes {
				_ = tmp.Close()
				return Payload{}, PayloadValidationError{Message: "export payload exceeds configured object size limit"}
			}
			if size > grant.SizeBytes {
				_ = tmp.Close()
				return Payload{}, PayloadValidationError{Message: "downloaded export payload size exceeds grant"}
			}
			if _, err := digest.Write(buffer[:read]); err != nil {
				_ = tmp.Close()
				return Payload{}, err
			}
			if _, err := tmp.Write(buffer[:read]); err != nil {
				_ = tmp.Close()
				return Payload{}, err
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			_ = tmp.Close()
			return Payload{}, readErr
		}
	}
	if err := tmp.Close(); err != nil {
		return Payload{}, err
	}

	sum := hex.EncodeToString(digest.Sum(nil))
	if size != grant.SizeBytes {
		return Payload{}, PayloadValidationError{Message: "downloaded export payload size mismatch"}
	}
	if sum != grant.SHA256 {
		return Payload{}, PayloadValidationError{Message: "downloaded export payload checksum mismatch"}
	}
	finalPath := filepath.Join(s.rootDir, fmt.Sprintf("delivery-%s-%d-%s.payload", grant.InstallationID, deliveryID, sum[:16]))
	previousSize := int64(0)
	if stat, err := os.Stat(finalPath); err == nil {
		previousSize = stat.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		return Payload{}, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return Payload{}, err
	}
	s.mu.Lock()
	s.payloadBytes += size - previousSize
	s.reservedBytes -= grant.SizeBytes
	reserved = false
	s.mu.Unlock()
	return Payload{Path: finalPath, SizeBytes: size, SHA256: sum}, nil
}

func (s *Spool) Cleanup(payload *Payload) error {
	if payload == nil || payload.Path == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	info, err := os.Stat(payload.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := os.Remove(payload.Path); err != nil {
		return err
	}
	s.payloadBytes -= info.Size()
	if s.payloadBytes < 0 {
		return fmt.Errorf("export spool accounting became negative")
	}
	return nil
}

func (s *Spool) reserve(expectedSize int64) error {
	if expectedSize < 0 {
		return PayloadValidationError{Message: "export payload size cannot be negative"}
	}
	if expectedSize > s.maxSpoolBytes {
		return CapacityError{Message: "export payload exceeds configured spool size limit"}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if expectedSize > s.maxSpoolBytes-s.payloadBytes-s.reservedBytes {
		return CapacityError{Message: "export consumer spool capacity exceeded"}
	}
	s.reservedBytes += expectedSize
	return nil
}

func (s *Spool) release(size int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reservedBytes -= size
}

func cleanupTemporaryPayloads(rootDir string) error {
	entries, err := filepath.Glob(filepath.Join(rootDir, ".delivery-*.tmp"))
	if err != nil {
		return err
	}
	for _, path := range entries {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func cleanupVerifiedPayloads(rootDir string) error {
	entries, err := filepath.Glob(filepath.Join(rootDir, verifiedPayloadGlob))
	if err != nil {
		return err
	}
	for _, path := range entries {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func directorySize(rootDir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(rootDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		name := filepath.Base(path)
		if strings.HasPrefix(name, pendingAckDBFilename) {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	return total, err
}

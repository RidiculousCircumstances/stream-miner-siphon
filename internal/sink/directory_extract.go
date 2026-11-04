package sink

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

const (
	tarBlockSize              int64 = 512
	tarFooterSize             int64 = 1024
	directoryMaxEntries             = 10000
	directoryMaxPathBytes           = 4096
	directoryMaxDepth               = 64
	directoryMaxManifestBytes       = 16 * 1024 * 1024
)

type extractedEntry struct {
	directory bool
	size      int64
	sha256    string
}

type directoryContents map[string]extractedEntry

type archiveReader struct {
	ctx      context.Context
	reader   io.Reader
	digest   hash.Hash
	bytes    int64
	footer   [tarFooterSize]byte
	position int64
}

func (r *archiveReader) Read(data []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.reader.Read(data)
	if n > 0 {
		_, _ = r.digest.Write(data[:n])
		r.bytes += int64(n)
		tail := data[:n]
		if int64(len(tail)) >= tarFooterSize {
			copy(r.footer[:], tail[len(tail)-int(tarFooterSize):])
			r.position = 0
		} else {
			copied := copy(r.footer[r.position:], tail)
			copy(r.footer[:], tail[copied:])
			r.position = (r.position + int64(n)) % tarFooterSize
		}
	}
	return n, err
}

func extractDirectory(ctx context.Context, source io.Reader, destination string, grant api.DownloadGrant) (directoryContents, error) {
	stream := &archiveReader{ctx: ctx, reader: io.LimitReader(source, grant.SizeBytes+1), digest: sha256.New()}
	reader := tar.NewReader(stream)
	entries := make(directoryContents)
	manifestBytes := 0
	var extractedBytes int64
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if errors.Is(err, tar.ErrHeader) {
				return nil, invalidDirectory("directory archive is malformed")
			}
			return nil, err
		}
		name, err := directoryMemberPath(header)
		if err != nil {
			return nil, err
		}
		if len(entries) >= directoryMaxEntries {
			return nil, invalidDirectory("directory archive has too many entries")
		}
		if _, exists := entries[name]; exists {
			return nil, invalidDirectory("directory archive contains a duplicate path")
		}
		manifestBytes += len(name) + 128
		if manifestBytes > directoryMaxManifestBytes {
			return nil, invalidDirectory("directory manifest exceeds memory limit")
		}
		parent := path.Dir(name)
		if parent != "." {
			if entry, ok := entries[parent]; !ok || !entry.directory {
				return nil, invalidDirectory("directory archive parent is missing or is not a directory")
			}
		}
		target := filepath.Join(destination, filepath.FromSlash(name))
		if header.Typeflag == tar.TypeDir {
			if err := os.Mkdir(target, 0o700); err != nil {
				return nil, err
			}
			entries[name] = extractedEntry{directory: true}
		} else {
			if header.Size < 0 || header.Size > grant.SizeBytes-extractedBytes {
				return nil, invalidDirectory("directory file sizes exceed archive bounds")
			}
			file, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
			if err != nil {
				return nil, err
			}
			digest := sha256.New()
			size, copyErr := io.Copy(io.MultiWriter(file, digest), reader)
			if copyErr == nil && size != header.Size {
				copyErr = invalidDirectory("directory file is truncated")
			}
			if copyErr == nil {
				copyErr = file.Sync()
			}
			closeErr := file.Close()
			if err := errors.Join(copyErr, closeErr); err != nil {
				return nil, err
			}
			extractedBytes += size
			entries[name] = extractedEntry{size: size, sha256: hex.EncodeToString(digest.Sum(nil))}
		}
	}
	// Consume the entire signed body, including padding; reject concatenated TARs.
	remaining := make([]byte, 32*1024)
	for {
		n, err := stream.Read(remaining)
		for _, value := range remaining[:n] {
			if value != 0 {
				return nil, invalidDirectory("directory archive contains trailing data")
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	if stream.bytes != grant.SizeBytes || hex.EncodeToString(stream.digest.Sum(nil)) != grant.SHA256 {
		return nil, invalidDirectory("directory archive size or checksum differs from download grant")
	}
	for _, value := range stream.footer {
		if value != 0 {
			return nil, invalidDirectory("directory archive has no complete zero footer")
		}
	}
	if err := syncExtractedDirectories(destination, entries); err != nil {
		return nil, err
	}
	return entries, nil
}

func directoryMemberPath(header *tar.Header) (string, error) {
	if header.Typeflag != tar.TypeDir && header.Typeflag != tar.TypeReg {
		return "", invalidDirectory("directory archive contains links or unsupported entries")
	}
	if header.Linkname != "" {
		return "", invalidDirectory("directory archive contains a link target")
	}
	for key := range header.PAXRecords {
		if key != "path" {
			return "", invalidDirectory("directory archive contains unsupported PAX metadata")
		}
	}
	name := strings.TrimSuffix(header.Name, "/")
	if name == "" || !utf8.ValidString(name) || len(name) > directoryMaxPathBytes ||
		strings.ContainsAny(name, "\\\x00") || path.IsAbs(name) || path.Clean(name) != name || name == "." ||
		name == ".." || strings.HasPrefix(name, "../") || strings.Count(name, "/") >= directoryMaxDepth {
		return "", invalidDirectory("directory archive contains an unsafe path")
	}
	if header.Typeflag == tar.TypeDir && header.Size != 0 {
		return "", invalidDirectory("directory header contains file bytes")
	}
	return name, nil
}

func invalidDirectory(message string) error { return Error{Message: message, Retryable: false} }

func syncExtractedDirectories(root string, entries directoryContents) error {
	// Child entries must be durable before their parent is published.
	for _, name := range sortedDirectoryNames(entries) {
		entry := entries[name]
		if !entry.directory {
			continue
		}
		handle, err := os.Open(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil {
			return err
		}
		if err := errors.Join(handle.Sync(), handle.Close()); err != nil {
			return err
		}
	}
	handle, err := os.Open(root)
	if err != nil {
		return err
	}
	return errors.Join(handle.Sync(), handle.Close())
}

// Keep a stable order for recursive durability checks and failure evidence.
func sortedDirectoryNames(entries directoryContents) []string {
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(names)))
	return names
}

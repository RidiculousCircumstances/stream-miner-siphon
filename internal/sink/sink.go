package sink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/durablefs"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/idempotency"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

type Error struct {
	Message   string
	Retryable bool
}

func (e Error) Error() string { return e.Message }

type Sink interface {
	Write(ctx context.Context, envelope api.DeliveryEnvelope, grant api.DownloadGrant, payload spool.Payload) (string, error)
	Close() error
}

type File struct {
	rootDir string
}

func NewFile(rootDir string) (*File, error) {
	if strings.TrimSpace(rootDir) == "" {
		return nil, fmt.Errorf("file sink directory is required")
	}
	rootDir = filepath.Clean(rootDir)
	if err := os.MkdirAll(rootDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(rootDir, 0o700); err != nil {
		return nil, err
	}
	return &File{rootDir: rootDir}, nil
}

func (s *File) Write(ctx context.Context, envelope api.DeliveryEnvelope, grant api.DownloadGrant, payload spool.Payload) (string, error) {
	if err := envelope.SourceIdentity.Validate(); err != nil {
		return "", err
	}
	if err := grant.SourceIdentity.Require(envelope.InstallationID); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !safeFilename(grant.SuggestedFilename) {
		return "", Error{Message: "export sink suggested filename is not safe", Retryable: false}
	}
	target := filepath.Join(s.rootDir, string(envelope.InstallationID), envelope.FeedAlias, fmt.Sprintf("%d-%s", envelope.Delivery.ID, grant.SuggestedFilename))
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return "", err
	}
	if err := os.Chmod(filepath.Dir(target), 0o700); err != nil {
		return "", err
	}
	if _, err := os.Stat(target); err == nil {
		sum, err := fileSHA256(target)
		if err != nil {
			return "", err
		}
		if sum != grant.SHA256 {
			return "", Error{Message: "file sink target exists with different checksum", Retryable: false}
		}
		if err := os.Chmod(target, 0o600); err != nil {
			return "", err
		}
		return syncFilePublication(target)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	tmp := filepath.Join(filepath.Dir(target), "."+filepath.Base(target)+".tmp")
	if err := copyFile(tmp, payload.Path); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := os.Chmod(target, 0o600); err != nil {
		return "", err
	}
	return syncFilePublication(target)
}

func (s *File) Close() error { return nil }

type HTTP struct {
	url    string
	client *http.Client
}

func NewHTTP(url string, timeout time.Duration) (*HTTP, error) {
	if strings.TrimSpace(url) == "" {
		return nil, fmt.Errorf("HTTP sink URL is required")
	}
	return &HTTP{url: strings.TrimSpace(url), client: &http.Client{Timeout: timeout}}, nil
}

func (s *HTTP) Write(ctx context.Context, envelope api.DeliveryEnvelope, grant api.DownloadGrant, payload spool.Payload) (string, error) {
	if err := envelope.SourceIdentity.Validate(); err != nil {
		return "", err
	}
	if err := grant.SourceIdentity.Require(envelope.InstallationID); err != nil {
		return "", err
	}
	handle, err := os.Open(payload.Path)
	if err != nil {
		return "", err
	}
	defer handle.Close()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, handle)
	if err != nil {
		return "", err
	}
	request.Header.Set(api.InstallationHeader, string(envelope.InstallationID))
	request.Header.Set("x-stream-miner-delivery-id", strconv.Itoa(envelope.Delivery.ID))
	request.Header.Set("x-stream-miner-dataset-name", envelope.DatasetName)
	request.Header.Set("x-stream-miner-destination", envelope.DestinationAlias)
	request.Header.Set("x-stream-miner-feed", envelope.FeedAlias)
	request.Header.Set("x-stream-miner-idempotency-key", idempotency.Key(envelope))
	request.Header.Set("x-stream-miner-sha256", grant.SHA256)
	request.Header.Set("x-stream-miner-size-bytes", strconv.FormatInt(grant.SizeBytes, 10))
	request.Header.Set("x-stream-miner-suggested-filename", grant.SuggestedFilename)
	if envelope.Delivery.DatasetID != nil {
		request.Header.Set("x-stream-miner-dataset-id", strconv.Itoa(*envelope.Delivery.DatasetID))
	}
	if grant.ContentType != nil {
		request.Header.Set("Content-Type", *grant.ContentType)
	}
	response, err := s.client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode >= 400 {
		return "", Error{
			Message:   fmt.Sprintf("export sink returned HTTP %d", response.StatusCode),
			Retryable: response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500,
		}
	}
	location := strings.TrimSpace(response.Header.Get("Location"))
	if location != "" {
		return location, nil
	}
	return s.url, nil
}

func (s *HTTP) Close() error { return nil }

func safeFilename(name string) bool {
	if name == "" || len(name) > 255 || name == "." || name == ".." {
		return false
	}
	if strings.ContainsAny(name, `/\`) {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func copyFile(target string, source string) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(output, input)
	if copyErr == nil {
		copyErr = output.Sync()
	}
	closeErr := output.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func fileSHA256(path string) (string, error) {
	handle, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer handle.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, handle); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func syncFilePublication(target string) (string, error) {
	if err := durablefs.File(target); err != nil {
		return "", err
	}
	if err := durablefs.Directories(filepath.Dir(target)); err != nil {
		return "", err
	}
	return target, nil
}

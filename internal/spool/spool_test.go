package spool

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

func TestConcurrentDownloadsReserveCapacityUntilFailureOrCleanup(t *testing.T) {
	body := []byte("payload")
	grant := grantFor(body)
	s, err := New(t.TempDir(), 1024, int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	failed := make(chan error, 1)
	go func() {
		_, err := s.Download(ctx, 1, grant, func(ctx context.Context, _ api.DownloadGrant) (io.ReadCloser, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		})
		failed <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("download not started")
	}
	if _, err := s.Download(context.Background(), 2, grant, readerFor(body)); err == nil {
		t.Fatal("in-progress reservation was ignored")
	}
	cancel()
	if err := <-failed; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	payload, err := s.Download(context.Background(), 2, grant, readerFor(body))
	if err != nil {
		t.Fatalf("failed download leaked reservation: %v", err)
	}
	if err := s.Cleanup(&payload); err != nil {
		t.Fatal(err)
	}
	if s.payloadBytes != 0 || s.reservedBytes != 0 {
		t.Fatal("spool accounting leaked")
	}
}

func TestDownloadValidatesAndCleansPayload(t *testing.T) {
	payload := []byte("payload")
	grant := grantFor(payload)
	spooler, err := New(t.TempDir(), 1024, 2048)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := spooler.Download(context.Background(), 12, grant, readerFor(payload))
	if err != nil {
		t.Fatal(err)
	}
	if verified.SizeBytes != int64(len(payload)) || verified.SHA256 != grant.SHA256 {
		t.Fatalf("unexpected verified payload: %+v", verified)
	}
	if _, err := os.Stat(verified.Path); err != nil {
		t.Fatal(err)
	}
	spooler.Cleanup(&verified)
	if _, err := os.Stat(verified.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected payload cleanup, got %v", err)
	}
}

func TestDownloadUsesPrivateSpoolPermissions(t *testing.T) {
	root := filepath.Join(t.TempDir(), "spool")
	if err := os.MkdirAll(root, 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0o777); err != nil {
		t.Fatal(err)
	}
	payload := []byte("payload")
	spooler, err := New(root, 1024, 2048)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := spooler.Download(context.Background(), 12, grantFor(payload), readerFor(payload))
	if err != nil {
		t.Fatal(err)
	}
	defer spooler.Cleanup(&verified)
	assertMode(t, root, 0o700)
	assertMode(t, verified.Path, 0o600)
}

func TestNewCleansAbandonedTemporaryPayloads(t *testing.T) {
	root := t.TempDir()
	leftover := filepath.Join(root, ".delivery-1.123.tmp")
	if err := os.WriteFile(leftover, []byte("leftover"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(root, 1024, 2048); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(leftover); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected abandoned temporary payload cleanup, got %v", err)
	}
}

func assertMode(t *testing.T, path string, expected os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != expected {
		t.Fatalf("%s mode: expected %o, got %o", path, expected, info.Mode().Perm())
	}
}

func TestNewCleansAbandonedVerifiedPayloads(t *testing.T) {
	root := t.TempDir()
	leftover := filepath.Join(root, "delivery-12-abcdef0123456789.payload")
	journal := filepath.Join(root, pendingAckDBFilename)
	if err := os.WriteFile(leftover, []byte("verified-payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(journal, []byte("journal"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(root, 1024, 2048); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(leftover); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected abandoned verified payload cleanup, got %v", err)
	}
	if _, err := os.Stat(journal); err != nil {
		t.Fatalf("pending ack journal must not be removed: %v", err)
	}
}

func TestDownloadRejectsChecksumMismatch(t *testing.T) {
	payload := []byte("payload")
	grant := grantFor(payload)
	grant.SHA256 = "bad"
	spooler, err := New(t.TempDir(), 1024, 2048)
	if err != nil {
		t.Fatal(err)
	}
	_, err = spooler.Download(context.Background(), 12, grant, readerFor(payload))
	var validation PayloadValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("expected validation error, got %T %v", err, err)
	}
}

func TestDownloadRejectsGrantAboveMaxObjectSizeBeforeOpening(t *testing.T) {
	payload := []byte("payload")
	grant := grantFor(payload)
	spooler, err := New(t.TempDir(), int64(len(payload)-1), 2048)
	if err != nil {
		t.Fatal(err)
	}
	opened := false
	_, err = spooler.Download(context.Background(), 12, grant, func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
		opened = true
		return io.NopCloser(bytes.NewReader(payload)), nil
	})
	var validation PayloadValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("expected validation error, got %T %v", err, err)
	}
	if opened {
		t.Fatal("download grant above max object size must fail before opening the grant")
	}
}

func TestDownloadRejectsWhenSpoolCapacityWouldBeExceeded(t *testing.T) {
	firstPayload := []byte("payload")
	secondPayload := []byte("data")
	spooler, err := New(t.TempDir(), 1024, 10)
	if err != nil {
		t.Fatal(err)
	}
	first, err := spooler.Download(context.Background(), 1, grantFor(firstPayload), readerFor(firstPayload))
	if err != nil {
		t.Fatal(err)
	}
	defer spooler.Cleanup(&first)

	_, err = spooler.Download(context.Background(), 2, grantFor(secondPayload), readerFor(secondPayload))
	var capacity CapacityError
	if !errors.As(err, &capacity) {
		t.Fatalf("expected capacity error, got %T %v", err, err)
	}
}

func grantFor(payload []byte) api.DownloadGrant {
	digest := sha256.Sum256(payload)
	return api.DownloadGrant{Format: api.FormatRaw, SourceIdentity: testSource,
		URL:               "http://example.test/object",
		Headers:           map[string]string{},
		SizeBytes:         int64(len(payload)),
		SHA256:            hex.EncodeToString(digest[:]),
		SuggestedFilename: "dataset.json",
	}
}

func readerFor(payload []byte) func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
	return func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(payload)), nil
	}
}

func TestCleanupFailureRetainsCapacity(t *testing.T) {
	root := t.TempDir()
	spooler, err := New(root, 1024, 2048)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "occupied")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "child"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	spooler.payloadBytes = info.Size()
	if err := spooler.Cleanup(&Payload{Path: path}); err == nil {
		t.Fatal("expected unlink failure")
	}
	if spooler.payloadBytes != info.Size() {
		t.Fatal("failed cleanup released capacity")
	}
}

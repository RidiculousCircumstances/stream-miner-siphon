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

	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/api"
)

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

func grantFor(payload []byte) api.DownloadGrant {
	digest := sha256.Sum256(payload)
	return api.DownloadGrant{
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

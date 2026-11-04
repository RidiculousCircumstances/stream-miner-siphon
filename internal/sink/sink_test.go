package sink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

func TestFileSinkIsIdempotentByTargetChecksum(t *testing.T) {
	root := t.TempDir()
	fileSink, err := NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("payload")
	payloadPath := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(payloadPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	grant := grantFor(payload)
	envelope := envelope()
	first, err := fileSink.Write(context.Background(), envelope, grant, spool.Payload{Path: payloadPath})
	if err != nil {
		t.Fatal(err)
	}
	second, err := fileSink.Write(context.Background(), envelope, grant, spool.Payload{Path: payloadPath})
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("expected stable target path, got %q and %q", first, second)
	}
}

func TestFileSinkUsesPrivateOutputPermissions(t *testing.T) {
	root := filepath.Join(t.TempDir(), "output")
	if err := os.MkdirAll(root, 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0o777); err != nil {
		t.Fatal(err)
	}
	fileSink, err := NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("payload")
	payloadPath := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(payloadPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	target, err := fileSink.Write(context.Background(), envelope(), grantFor(payload), spool.Payload{Path: payloadPath})
	if err != nil {
		t.Fatal(err)
	}

	assertMode(t, root, 0o700)
	assertMode(t, filepath.Dir(target), 0o700)
	assertMode(t, target, 0o600)
}

func TestFileSinkRejectsChecksumDrift(t *testing.T) {
	root := t.TempDir()
	fileSink, err := NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	payloadPath := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(payloadPath, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	grant := grantFor([]byte("payload"))
	if _, err := fileSink.Write(context.Background(), envelope(), grant, spool.Payload{Path: payloadPath}); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, string(testInstallation), "orders", "42-dataset.json")
	if err := os.WriteFile(target, []byte("different"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = fileSink.Write(context.Background(), envelope(), grant, spool.Payload{Path: payloadPath})
	var sinkErr Error
	if !errors.As(err, &sinkErr) || sinkErr.Retryable {
		t.Fatalf("expected non-retryable sink error, got %T %v", err, err)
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

func TestFileSinkRejectsUnsafeSuggestedFilename(t *testing.T) {
	root := t.TempDir()
	fileSink, err := NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	payloadPath := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(payloadPath, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	grant := grantFor([]byte("payload"))
	grant.SuggestedFilename = "../dataset.json"
	_, err = fileSink.Write(context.Background(), envelope(), grant, spool.Payload{Path: payloadPath})
	var sinkErr Error
	if !errors.As(err, &sinkErr) || sinkErr.Retryable {
		t.Fatalf("expected non-retryable unsafe filename error, got %T %v", err, err)
	}
}

func TestHTTPSinkSendsStableIdempotencyHeaders(t *testing.T) {
	payload := []byte("payload")
	payloadPath := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(payloadPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	grant := grantFor(payload)
	var headers http.Header
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		headers = request.Header.Clone()
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Fatal(err)
		}
		if string(body) != "payload" {
			t.Fatalf("unexpected HTTP sink body %q", body)
		}
		writer.Header().Set("Location", "sink://orders/42")
		writer.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(server.Close)
	httpSink, err := NewHTTP(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	externalRef, err := httpSink.Write(context.Background(), envelope(), grant, spool.Payload{Path: payloadPath})
	if err != nil {
		t.Fatal(err)
	}
	if externalRef != "sink://orders/42" {
		t.Fatalf("unexpected external ref %q", externalRef)
	}
	if headers.Get("x-stream-miner-delivery-id") != "42" ||
		headers.Get("x-stream-miner-destination") != "warehouse-main" ||
		headers.Get("x-stream-miner-idempotency-key") != "stream-miner:export:"+string(testInstallation)+":orders:warehouse-main:42" ||
		headers.Get("x-stream-miner-sha256") != grant.SHA256 {
		t.Fatalf("missing stable sink headers: %+v", headers)
	}
}

func grantFor(payload []byte) api.DownloadGrant {
	digest := sha256.Sum256(payload)
	return api.DownloadGrant{Format: api.FormatRaw, SourceIdentity: testSource,
		SizeBytes:         int64(len(payload)),
		SHA256:            hex.EncodeToString(digest[:]),
		SuggestedFilename: "dataset.json",
	}
}

func envelope() api.DeliveryEnvelope {
	return api.DeliveryEnvelope{SourceIdentity: testSource,
		Delivery:         api.Delivery{ID: 42, Status: "claimed", AttemptCount: 1},
		FeedAlias:        "orders",
		DestinationAlias: "warehouse-main",
		DatasetName:      "orders.json",
		SizeBytes:        7,
	}
}

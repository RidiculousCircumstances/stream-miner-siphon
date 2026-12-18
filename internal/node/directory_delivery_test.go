//go:build linux || darwin

package node

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

func TestDirectoryDeliverySkipsArchiveSpoolAndReplaysPendingAck(t *testing.T) {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	body := bytes.Repeat([]byte("data"), 4096)
	if err := writer.WriteHeader(&tar.Header{Name: "result", Typeflag: tar.TypeReg, Size: int64(len(body))}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	content := archive.Bytes()
	grant := testGrant(content)
	grant.Format = api.FormatDirectoryTarV1
	grant.SuggestedFilename = "bundle"
	envelope := testEnvelope(1)
	cp := &fakeCP{claimBatch: api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim"}}}, ackBatchErr: errors.New("ack response lost")}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: grant}}}, payload: content}
	output := filepath.Join(t.TempDir(), "watched")
	directory, err := sink.NewDirectory(output, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	// An archive spool would exceed this single-byte payload allowance.
	consumer := newTestNodeWithSpool(t, cp, dp, directory, 1<<20, 1)
	consumer.cfg.Sink = config.SinkDirectory
	result, err := consumer.RunOnce(context.Background())
	if err != nil || result.Progressed != 1 || len(cp.ackRequests) != 0 {
		t.Fatalf("directory processing: %+v %v journal=%s", result, err, consumer.journal.Snapshot().LastWriteError)
	}
	target := filepath.Join(output, string(testInstallation), "orders", "no-source", "1-bundle", "result")
	actual, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(actual, body) {
		t.Fatalf("wrong directory result: %v", err)
	}
	spooled, _ := filepath.Glob(filepath.Join(consumer.spool.RootDir(), "*.payload"))
	if len(spooled) != 0 {
		t.Fatalf("archive was spooled: %v", spooled)
	}
	if count, err := consumer.journal.Count(); err != nil || count != 1 {
		t.Fatalf("pending ACK missing: %d %v", count, err)
	}
	// Make any second download impossible: recovery must only repeat the ACK.
	dp.payload = nil
	cp.ackBatchErr = nil
	cp.ackBatch = api.AckBatchResponse{Deliveries: []api.Delivery{{ID: envelope.Delivery.ID, Status: "acked"}}}
	result, err = consumer.RunOnce(context.Background())
	if err != nil || result.Progressed != 1 || len(cp.ackRequests) != 1 {
		t.Fatalf("pending directory ACK recovery: %+v %v", result, err)
	}
}

func TestDirectoryDeliveryRejectsUnsafeArchiveWithoutAck(t *testing.T) {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	if err := writer.WriteHeader(&tar.Header{Name: "../escape", Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	grant := testGrant(archive.Bytes())
	grant.Format = api.FormatDirectoryTarV1
	envelope := testEnvelope(1)
	cp := &fakeCP{claimBatch: api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim"}}}}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: grant}}}, payload: archive.Bytes()}
	directory, err := sink.NewDirectory(filepath.Join(t.TempDir(), "watched"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	consumer := newTestNodeWithSpool(t, cp, dp, directory, 1<<20, 1)
	result, err := consumer.RunOnce(context.Background())
	if err != nil || result.Progressed != 1 || len(cp.rejects) != 1 || len(cp.ackRequests) != 0 {
		t.Fatalf("unsafe archive not rejected: %+v %v rejects=%v", result, err, cp.rejects)
	}
}

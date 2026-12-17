package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

func TestRestoredSourceRetiresOldAckAndKeepsBothDeliveryOneFiles(t *testing.T) {
	root := t.TempDir()
	legacyPath := filepath.Join(root, "orders", "1-orders.json")
	if err := os.MkdirAll(filepath.Dir(legacyPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacyPath, []byte("legacy"), 0600); err != nil {
		t.Fatal(err)
	}
	writer, err := sink.NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	envelope := testEnvelope(1)
	payload := []byte("source-a")
	cp := &fakeCP{claimBatch: api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "a"}}}, ackBatchErr: errors.New("lost ACK reply")}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant(payload)}}}, payload: payload}
	consumer := newTestNode(t, cp, dp, writer)
	if _, err := consumer.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count, _ := consumer.journal.Count(); count != 1 {
		t.Fatalf("pending ACK count %d", count)
	}
	// A failed discovery must leave the old ACK intact and make no new delivery requests.
	cp.discoveryErr = errors.New("source offline")
	previousClaims := cp.claimBatchCalls
	previousAcks := len(cp.requestSources)
	if _, err := consumer.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count, _ := consumer.journal.Count(); count != 1 || cp.claimBatchCalls != previousClaims || len(cp.requestSources) != previousAcks {
		t.Fatal("offline discovery changed pending work")
	}
	// Restored source reuses delivery1 with a new installation UUID and new bytes.
	sourceB := api.SourceIdentity{InstallationID: "22222222-2222-4222-8222-222222222222", ProtocolVersion: api.ConsumerProtocolVersion}
	cp.discoveryErr, cp.ackBatchErr, cp.source = nil, nil, sourceB
	envelope.SourceIdentity = sourceB
	payload = []byte("source-b")
	grant := testGrant(payload)
	grant.SourceIdentity = sourceB
	dp.payload = payload
	dp.grantBatch.Grants[0].Grant = grant
	cp.ackBatch = api.AckBatchResponse{Deliveries: []api.Delivery{{ID: envelope.Delivery.ID, Status: "acked"}}}
	if _, err := consumer.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count, _ := consumer.journal.Count(); count != 0 {
		t.Fatalf("pending ACK count %d", count)
	}
	if len(cp.ackRequests) != 1 || len(cp.requestSources) != previousAcks+1 || cp.requestSources[len(cp.requestSources)-1] != sourceB.InstallationID {
		t.Fatal("old ACK was replayed to restored source")
	}
	if data, err := os.ReadFile(legacyPath); err != nil || string(data) != "legacy" {
		t.Fatalf("legacy file changed: %q %v", data, err)
	}
	for _, file := range []struct {
		source api.InstallationID
		data   string
	}{{testInstallation, "source-a"}, {sourceB.InstallationID, "source-b"}} {
		content, err := os.ReadFile(filepath.Join(root, string(file.source), "orders", "1-orders.json"))
		if err != nil || string(content) != file.data {
			t.Fatalf("retained result %s: %q %v", file.source, content, err)
		}
	}
}

func TestInvalidSourceDiscoveryCannotRetireJournal(t *testing.T) {
	cp := &fakeCP{source: api.SourceIdentity{InstallationID: testInstallation, ProtocolVersion: 1}}
	consumer := newTestNode(t, cp, &fakeDP{}, &recordingSink{})
	record := pendingack.NewRecord(testInstallation, 1, "key", "orders", "warehouse-main", nil, "data", "sha", 1, nil, "claim")
	if err := consumer.journal.Upsert(record); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.RunOnce(context.Background()); err == nil {
		t.Fatal("unsupported source accepted")
	}
	if count, _ := consumer.journal.Count(); count != 1 || cp.claimBatchCalls != 0 || len(cp.requestSources) != 0 {
		t.Fatal("invalid source changed journal")
	}
}

// Pending journals carry installation and exact sink/Claim identity, not the
// transient wire version; upgrading the same installation must retain ACK replay.
func TestProtocolThreeReplaysExistingInstallationJournalWithoutRedelivery(t *testing.T) {
	cp := &fakeCP{ackBatch: api.AckBatchResponse{Deliveries: []api.Delivery{{ID: 1, Status: "acked"}}}}
	consumer := newTestNode(t, cp, &fakeDP{}, &recordingSink{})
	record := pendingack.NewRecord(testInstallation, 1, "key", "orders", "warehouse-main", nil, "data", "sha", 1, nil, "claim")
	if err := consumer.journal.Upsert(record); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count, _ := consumer.journal.Count(); count != 0 || len(cp.ackRequests) != 1 {
		t.Fatalf("existing journal not replayed: count=%d acks=%d", count, len(cp.ackRequests))
	}
}

func TestPriorProtocolCannotConsumeOrRetirePendingJournal(t *testing.T) {
	cp := &fakeCP{source: api.SourceIdentity{InstallationID: testInstallation, ProtocolVersion: 2}}
	consumer := newTestNode(t, cp, &fakeDP{}, &recordingSink{})
	record := pendingack.NewRecord(testInstallation, 1, "key", "orders", "warehouse-main", nil, "data", "sha", 1, nil, "claim")
	if err := consumer.journal.Upsert(record); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.RunOnce(context.Background()); err == nil {
		t.Fatal("prior audit-completion protocol was accepted")
	}
	if count, _ := consumer.journal.Count(); count != 1 || cp.claimBatchCalls != 0 || len(cp.requestSources) != 0 {
		t.Fatal("mixed versions consumed pending journal")
	}
}

package node

import (
	"context"
	"fmt"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"math"
	"testing"
	"time"
)

type journalCheckingCP struct {
	fakeCP
	check func()
}

func (c *journalCheckingCP) AckBatch(_ context.Context, _ api.InstallationID, _ string, requests []api.AckBatchItemRequest) (api.AckBatchResponse, error) {
	c.check()
	result := api.AckBatchResponse{}
	for _, r := range requests {
		result.Deliveries = append(result.Deliveries, api.Delivery{ID: r.DeliveryID, Status: "acked"})
	}
	return result, nil
}
func TestSinkAndAckObserveOnlyCommittedPredecessor(t *testing.T) {
	body := []byte("payload")
	envelope := testEnvelope(1)
	cp := &journalCheckingCP{fakeCP: fakeCP{claimBatch: api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim"}}}}}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant(body)}}}, payload: body}
	var n *Node
	writer := &recordingCallbackSink{onWrite: func() {
		s, err := pendingack.InspectInSpoolDir(context.Background(), n.cfg.SpoolDir)
		if err != nil || s.SinkAttempts != 1 || s.Pending != 0 {
			t.Errorf("sink before durable intent: %d/%d %v", s.SinkAttempts, s.Pending, err)
		}
	}}
	cp.check = func() {
		s, err := pendingack.InspectInSpoolDir(context.Background(), n.cfg.SpoolDir)
		if err != nil || s.SinkAttempts != 0 || s.Pending != 1 {
			t.Errorf("ACK before durable acceptance: %d/%d %v", s.SinkAttempts, s.Pending, err)
		}
	}
	n = newTestNode(t, cp, dp, writer)
	result, err := n.RunOnce(context.Background())
	if err != nil || result.Progressed != 1 || writer.writeCount != 1 {
		t.Fatalf("delivery result %+v %v writes%d", result, err, writer.writeCount)
	}
	if count, _ := n.journal.Count(); count != 0 {
		t.Fatal("accepted pending row left behind")
	}
}
func TestJournalRowPressureStopsNewClaimButAllowsAckRecovery(t *testing.T) {
	cp := &fakeCP{}
	n := newTestNode(t, cp, &fakeDP{}, &recordingSink{})
	for id := 1; id <= 1024; id++ {
		r := pendingack.NewRecord(testInstallation, id, fmt.Sprintf("key%d", id), "orders", "warehouse-main", nil, "body", "sha", 1, nil, "claim")
		if err := n.journal.Upsert(r); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for !n.journal.Snapshot().AdmissionStopped {
		if time.Now().After(deadline) {
			t.Fatal("row limit never blocked")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := n.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cp.claimBatchCalls != 0 {
		t.Fatal("new claims continued under journal pressure")
	}
	for id := 1; id <= n.cfg.BatchSize; id++ {
		cp.ackBatch.Deliveries = append(cp.ackBatch.Deliveries, api.Delivery{ID: id, Status: "acked"})
	}
	result, err := n.RunOnce(context.Background())
	if err != nil || result.Progressed != n.cfg.BatchSize || cp.claimBatchCalls != 0 {
		t.Fatalf("existing ACK recovery blocked: %+v %v claims%d", result, err, cp.claimBatchCalls)
	}
}

func TestAdmissionReserveCoversBatchLegacyAndDirectoryBodies(t *testing.T) {
	c := config.Config{DownloadBatchSize: 4, PrefetchBytes: 32 << 20, SpoolMaxBytes: 64 << 20, MaxObjectSizeBytes: 1 << 30, DownloadConcurrency: 4, Sink: config.SinkHTTP}
	if got := admissionBodyBudget(c); got != 32<<20 {
		t.Fatalf("batch budget %d", got)
	}
	c.DownloadBatchSize = 0
	if got := admissionBodyBudget(c); got != 64<<20 {
		t.Fatalf("legacy spool bound %d", got)
	}
	c.Sink = config.SinkDirectory
	c.SpoolMaxBytes = 1
	if got := admissionBodyBudget(c); got != 4<<30 {
		t.Fatalf("directory expansion budget %d", got)
	}
	c.MaxObjectSizeBytes = math.MaxInt64
	if got := admissionBodyBudget(c); got != math.MaxInt64 {
		t.Fatalf("overflowed reserve %d", got)
	}
}

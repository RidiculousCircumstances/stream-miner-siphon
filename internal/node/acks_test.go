package node

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"testing"
	"time"
)

type batchProbe struct {
	fakeCP
	sizes chan int
}

func (p *batchProbe) AckBatch(_ context.Context, _ api.InstallationID, _ string, items []api.AckBatchItemRequest) (api.AckBatchResponse, error) {
	p.sizes <- len(items)
	result := api.AckBatchResponse{}
	for _, item := range items {
		result.Deliveries = append(result.Deliveries, api.Delivery{ID: item.DeliveryID, Status: "acked"})
	}
	return result, nil
}

func TestAckQueueFlushesFullAndIdleBatch(t *testing.T) {
	cp := &batchProbe{sizes: make(chan int, ackBatchLimit+1)}
	consumer := newTestNode(t, cp, &fakeDP{}, &recordingSink{})
	completed := make(chan claimResult, ackBatchLimit+1)
	q := consumer.startAcks(context.Background(), testInstallation, completed)
	defer q.close()
	for i := 1; i <= ackBatchLimit+1; i++ {
		q.input <- claimResult{ack: &api.AckBatchItemRequest{DeliveryID: i}}
	}
	for _, want := range []int{ackBatchLimit, 1} {
		select {
		case got := <-cp.sizes:
			if got != want {
				t.Fatalf("batch size %d, expected %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("no ACK flush")
		}
	}
}

func TestAckResponseRequiresUnambiguousOutcomes(t *testing.T) {
	req := []api.AckBatchItemRequest{{DeliveryID: 1}, {DeliveryID: 2}}
	batch := api.AckBatchResponse{Deliveries: []api.Delivery{{ID: 2, Status: "acked"}}, Errors: []api.BatchItemError{{DeliveryID: 1, StatusCode: 429}}}
	if !validAckResponse(req, batch) {
		t.Fatal("mixed response rejected")
	}
	for _, id := range []int{2, 3} {
		batch.Errors[0].DeliveryID = id
		if validAckResponse(req, batch) {
			t.Fatal("ambiguous response accepted")
		}
	}
	batch.Errors = nil
	if validAckResponse(req, batch) {
		t.Fatal("incomplete response accepted")
	}
}

func TestPartialAckKeepsOnlyUnacceptedJournalAndSignalsIDs(t *testing.T) {
	cp := &fakeCP{ackBatch: api.AckBatchResponse{Deliveries: []api.Delivery{{ID: 2, Status: "acked"}}, Errors: []api.BatchItemError{{DeliveryID: 1, StatusCode: 503, Retryable: true}}}}
	n := newTestNode(t, cp, &fakeDP{}, &recordingSink{})
	for _, id := range []int{1, 2} {
		record := pendingack.NewRecord(testInstallation, id, "stable-key", "orders", "warehouse-main", nil, "body", "sha", 1, nil, "claim")
		if err := n.journal.Upsert(record); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan claimResult, 2)
	q := n.startAcks(context.Background(), testInstallation, done)
	for _, id := range []int{1, 2} {
		q.input <- claimResult{deliveryID: id, progressed: true, ack: &api.AckBatchItemRequest{DeliveryID: id, ClaimToken: "claim"}}
	}
	q.close()
	accepted := map[int]bool{}
	for i := 0; i < 2; i++ {
		item := <-done
		accepted[item.deliveryID] = item.acked
	}
	if accepted[1] || !accepted[2] {
		t.Fatalf("mixed acceptance %v", accepted)
	}
	rows, err := n.journal.List(testInstallation, "orders", "warehouse-main", 4)
	if err != nil || len(rows) != 1 || rows[0].DeliveryID != 1 {
		t.Fatalf("unaccepted journal lost: %v %v", rows, err)
	}
}

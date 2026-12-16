package node

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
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

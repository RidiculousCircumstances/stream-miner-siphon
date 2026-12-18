package node

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"testing"
	"time"
)

type blockedPrefetchAck struct {
	*poolControlPlane
	gate <-chan struct{}
}

func (c *blockedPrefetchAck) AckBatch(ctx context.Context, src api.InstallationID, dest string, items []api.AckBatchItemRequest) (api.AckBatchResponse, error) {
	select {
	case <-c.gate:
		return c.poolControlPlane.AckBatch(ctx, src, dest, items)
	case <-ctx.Done():
		return api.AckBatchResponse{}, ctx.Err()
	}
}
func TestSixtyFourOwnedIDsKeepThirtyTwoNetworkAndDrain(t *testing.T) {
	gate := make(chan struct{})
	cp := &blockedPrefetchAck{poolControlPlane: &poolControlPlane{total: 128, acked: make(chan int, 256)}, gate: gate}
	body := []byte("bounded64")
	dp := &objectBudgetPlane{batchFixturePlane: &batchFixturePlane{poolDataPlane: poolDataPlane{grant: testGrant(body)}, body: body, attempts: map[string]int{}, rejected: "none"}, budget: 32}
	dp.grant.ExpiresAt = time.Now().Add(time.Minute)
	file, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	n := newTestNode(t, cp, dp, file)
	n.cfg.DownloadConcurrency = 32
	n.cfg.BatchSize = 8
	n.cfg.DownloadBatchSize = 4
	n.cfg.PrefetchCount = 64
	n.cfg.PrefetchBytes = 4096
	n.cfg.PollInterval = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- n.RunForever(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("workers not joined")
		}
	}()
	for {
		cp.mu.Lock()
		count := cp.next
		cp.mu.Unlock()
		if count == 64 {
			break
		}
		if count > 64 {
			t.Fatal("ownership exceeded64")
		}
		select {
		case <-ctx.Done():
			t.Fatal("did not fill64")
		case <-time.After(2 * time.Millisecond):
		}
	}
	time.Sleep(30 * time.Millisecond)
	cp.mu.Lock()
	count := cp.next
	cp.mu.Unlock()
	if count != 64 {
		t.Fatal("claimed beyond held64")
	}
	close(gate)
	seen := map[int]bool{}
	for len(seen) < 128 {
		select {
		case id := <-cp.acked:
			if seen[id] {
				t.Fatal("duplicate ACK")
			}
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("did not drain")
		}
	}
	dp.gate.Lock()
	defer dp.gate.Unlock()
	if dp.peak > 32 || dp.limited != 0 {
		t.Fatalf("network cap peak=%d limited=%d", dp.peak, dp.limited)
	}
}

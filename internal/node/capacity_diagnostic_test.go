package node

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

// This opt-in component probe uses real TLS, hashing, durable File sink and
// ACK journal. Control Plane is synthetic: its rate is not platform capacity.
type capacityCP struct {
	poolControlPlane
	histMu                    sync.Mutex
	requested, returned, acks map[int]int
}

func (p *capacityCP) ClaimBatch(ctx context.Context, source api.InstallationID, feed, dest string, limit int) (api.ClaimBatchResponse, error) {
	result, err := p.poolControlPlane.ClaimBatch(ctx, source, feed, dest, limit)
	p.histMu.Lock()
	defer p.histMu.Unlock()
	p.requested[limit]++
	p.returned[len(result.Claims)]++
	return result, err
}
func (p *capacityCP) AckBatch(ctx context.Context, source api.InstallationID, dest string, items []api.AckBatchItemRequest) (api.AckBatchResponse, error) {
	p.histMu.Lock()
	p.acks[len(items)]++
	p.histMu.Unlock()
	return p.poolControlPlane.AckBatch(ctx, source, dest, items)
}

func TestCapacityBatchOccupancyDiagnostic(t *testing.T) {
	if os.Getenv("SIPHON_CAPACITY_DIAGNOSTIC") != "1" {
		t.Skip("opt-in durable IO component measurement")
	}
	const objects = 128
	body := bytes.Repeat([]byte("x"), 1_000_000)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(body) }))
	defer server.Close()
	cp := &capacityCP{poolControlPlane: poolControlPlane{total: objects, acked: make(chan int, objects)}, requested: map[int]int{}, returned: map[int]int{}, acks: map[int]int{}}
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	consumer := newTestNodeWithSpool(t, cp, poolDataPlane{url: server.URL, grant: testGrant(body), client: server.Client()}, writer, 2_000_000, 64_000_000)
	consumer.cfg.BatchSize = 32
	consumer.cfg.DownloadConcurrency = 4
	consumer.cfg.PollInterval = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	done := make(chan error, 1)
	joined := false
	start := time.Now()
	go func() { done <- consumer.RunForever(ctx) }()
	defer func() {
		cancel()
		if joined {
			return
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("workers did not join")
		}
	}()
	seen := map[int]bool{}
	for len(seen) < objects {
		select {
		case id := <-cp.acked:
			if seen[id] {
				t.Fatalf("duplicate ACK %d", id)
			}
			seen[id] = true
		case <-ctx.Done():
			t.Fatalf("only %d ACKs: %v", len(seen), ctx.Err())
		}
	}
	elapsed := time.Since(start)
	cancel()
	<-done
	joined = true
	count, err := consumer.journal.Count()
	if err != nil || count != 0 {
		t.Fatalf("journal count=%d err=%v", count, err)
	}
	cp.histMu.Lock()
	defer cp.histMu.Unlock()
	result := struct {
		Objects                                 int
		ElapsedSeconds                          float64
		ClaimRequested, ClaimReturned, AckSizes map[int]int
	}{objects, elapsed.Seconds(), cp.requested, cp.returned, cp.acks}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(string(encoded))
}

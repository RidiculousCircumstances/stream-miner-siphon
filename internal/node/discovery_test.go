package node

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

type countedDiscovery struct {
	*poolControlPlane
	discovery, claims atomic.Int64
	busyDiscovery     atomic.Int64
	failAfterFirst    bool
}

func (p *countedDiscovery) Readiness(ctx context.Context, feed, dest string) (api.ConsumerReadiness, error) {
	p.discovery.Add(1)
	p.mu.Lock()
	busy := p.next < p.total
	p.mu.Unlock()
	if busy {
		p.busyDiscovery.Add(1)
	}
	return p.poolControlPlane.Readiness(ctx, feed, dest)
}
func (p *countedDiscovery) ClaimBatch(ctx context.Context, source api.InstallationID, feed, dest string, limit int) (api.ClaimBatchResponse, error) {
	calls := p.claims.Add(1)
	if p.failAfterFirst && calls > 1 {
		return api.ClaimBatchResponse{}, api.ProtocolError{Message: "installation fence changed"}
	}
	return p.poolControlPlane.ClaimBatch(ctx, source, feed, dest, limit)
}
func TestBusyPoolDoesNotRepeatReadinessAndStillFencesInstallation(t *testing.T) {
	for _, fail := range []bool{false, true} {
		cp := &countedDiscovery{poolControlPlane: &poolControlPlane{total: 32, acked: make(chan int, 64)}, failAfterFirst: fail}
		body := []byte("discovery body")
		grant := testGrant(body)
		grant.ExpiresAt = time.Now().Add(time.Minute)
		dp := &batchFixturePlane{poolDataPlane: poolDataPlane{grant: grant}, body: body, attempts: map[string]int{}, rejected: "no injected429"}
		writer, err := sink.NewFile(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		n := newTestNode(t, cp, dp, writer)
		n.cfg.BatchSize = 4
		n.cfg.DownloadBatchSize = 4
		n.cfg.DownloadConcurrency = 4
		n.cfg.PrefetchCount = 32
		n.cfg.PrefetchBytes = 2048
		n.cfg.PollInterval = time.Millisecond
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done := make(chan error, 1)
		go func() { done <- n.RunForever(ctx) }()
		if fail {
			select {
			case err := <-done:
				var protocol api.ProtocolError
				if !errors.As(err, &protocol) {
					t.Fatalf("source change not fatal: %v", err)
				}
			case <-ctx.Done():
				cancel()
				t.Fatal("changed installation did not stop")
			}
		} else {
			for i := 0; i < 32; i++ {
				select {
				case <-cp.acked:
				case <-ctx.Done():
					cancel()
					t.Fatal("busy pool stalled")
				}
			}
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("busy pool not joined")
			}
			if cp.busyDiscovery.Load() != 1 {
				t.Fatalf("discovery=%d claim=%d", cp.discovery.Load(), cp.claims.Load())
			}
		}
		cancel()
	}
}

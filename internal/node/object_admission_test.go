package node

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

type objectBudgetPlane struct {
	*batchFixturePlane
	gate                  sync.Mutex
	active, peak, limited int
	budget                int
	readDelay             time.Duration
}

func (p *objectBudgetPlane) BatchCapacity(context.Context, api.InstallationID) (api.BatchCapacity, error) {
	return api.BatchCapacity{Version: 2, Objects: p.budget}, nil
}
func (p *objectBudgetPlane) OpenBatch(ctx context.Context, items []api.BatchDownloadItem) (io.ReadCloser, error) {
	p.gate.Lock()
	if p.active+len(items) > p.budget {
		p.limited++
		p.gate.Unlock()
		after := 1
		return nil, client.APIError{StatusCode: 429, Retryable: true, RetryAfterSec: &after}
	}
	p.active += len(items)
	p.peak = max(p.peak, p.active)
	p.gate.Unlock()
	var once sync.Once
	release := func() { once.Do(func() { p.gate.Lock(); p.active -= len(items); p.gate.Unlock() }) }
	body, err := p.batchFixturePlane.OpenBatch(ctx, items)
	if err != nil {
		release()
		return nil, err
	}
	return &budgetBody{ReadCloser: body, release: release, delay: p.readDelay}, nil
}

type budgetBody struct {
	io.ReadCloser
	release func()
	delay   time.Duration
}

func (r *budgetBody) Read(p []byte) (int, error) {
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	n, err := r.ReadCloser.Read(p)
	if err != nil {
		r.release()
	}
	return n, err
}
func (r *budgetBody) Close() error { err := r.ReadCloser.Close(); r.release(); return err }

func TestNegotiatedObjectsBoundEveryConcurrencyAndSinkBackpressure(t *testing.T) {
	for _, concurrency := range []int{2, 4, 16} {
		t.Run(fmt.Sprint(concurrency), func(t *testing.T) {
			body := []byte("bounded pipeline payload")
			cp := &poolControlPlane{total: 32, acked: make(chan int, 64)}
			dp := &objectBudgetPlane{batchFixturePlane: &batchFixturePlane{poolDataPlane: poolDataPlane{grant: testGrant(body)}, body: body, attempts: map[string]int{}, rejected: "no injected429"}, budget: 8}
			dp.grant.ExpiresAt = time.Now().Add(time.Minute)
			writer, err := sink.NewFile(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			n := newTestNode(t, cp, dp, writer)
			n.cfg.DownloadConcurrency = concurrency
			n.cfg.BatchSize = 4
			n.cfg.DownloadBatchSize = 4
			n.cfg.PrefetchCount = 32
			n.cfg.PrefetchBytes = 2048
			n.cfg.PollInterval = time.Millisecond
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- n.RunForever(ctx) }()
			ids := map[int]bool{}
			for len(ids) < 32 {
				select {
				case id := <-cp.acked:
					if ids[id] {
						t.Fatal("duplicate ACK")
					}
					ids[id] = true
				case <-ctx.Done():
					t.Fatal("pipeline failed to drain")
				}
			}
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("workers not joined")
			}
			dp.gate.Lock()
			defer dp.gate.Unlock()
			if dp.limited != 0 || dp.active != 0 || dp.peak > 8 {
				t.Fatalf("admission limited=%d active=%d peak=%d", dp.limited, dp.active, dp.peak)
			}
		})
	}
}

type blockedFileSink struct {
	*sink.File
	permit <-chan struct{}
}

func (s blockedFileSink) Write(ctx context.Context, e api.DeliveryEnvelope, g api.DownloadGrant, p spool.Payload) (string, error) {
	select {
	case <-s.permit:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	return s.File.Write(ctx, e, g, p)
}
func TestDecodedNetworkReturnsCreditsWhileSlowSinkBoundsClaims(t *testing.T) {
	body := []byte("slow durable sink")
	cp := &poolControlPlane{total: 32, acked: make(chan int, 64)}
	dp := &objectBudgetPlane{batchFixturePlane: &batchFixturePlane{poolDataPlane: poolDataPlane{grant: testGrant(body)}, body: body, attempts: map[string]int{}, rejected: "no injected429"}, budget: 8}
	dp.grant.ExpiresAt = time.Now().Add(time.Minute)
	file, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	permit := make(chan struct{})
	n := newTestNode(t, cp, dp, blockedFileSink{File: file, permit: permit})
	n.cfg.DownloadConcurrency = 4
	n.cfg.BatchSize = 4
	n.cfg.DownloadBatchSize = 4
	n.cfg.PrefetchCount = 32
	n.cfg.PrefetchBytes = 2048
	n.cfg.PollInterval = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- n.RunForever(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("slow sink workers not joined")
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		cp.mu.Lock()
		claimed := cp.next
		cp.mu.Unlock()
		dp.gate.Lock()
		network := dp.active
		dp.gate.Unlock()
		if claimed == 12 && network == 0 {
			break
		}
		if claimed > 12 || time.Now().After(deadline) {
			close(permit)
			t.Fatalf("claimed=%d network=%d", claimed, network)
		}
		time.Sleep(time.Millisecond)
	}
	if len(cp.acked) != 0 {
		close(permit)
		t.Fatal("ACK before durable sink")
	}
	close(permit)
	for i := 0; i < 32; i++ {
		select {
		case <-cp.acked:
		case <-ctx.Done():
			t.Fatal("slow sink did not resume")
		}
	}
}

func TestTwoClientsRecoverSharedSource429WithoutDuplicateEffects(t *testing.T) {
	body := []byte("shared admission payload")
	dp := &objectBudgetPlane{batchFixturePlane: &batchFixturePlane{poolDataPlane: poolDataPlane{grant: testGrant(body)}, body: body, attempts: map[string]int{}, rejected: "no injected429"}, budget: 8, readDelay: time.Millisecond}
	dp.grant.ExpiresAt = time.Now().Add(time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 2)
	acks := make(chan int, 64)
	for index := 0; index < 2; index++ {
		cp := &poolControlPlane{next: index * 16, total: (index + 1) * 16, acked: acks}
		file, err := sink.NewFile(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		n := newTestNode(t, cp, dp, file)
		n.cfg.DownloadConcurrency = 16
		n.cfg.BatchSize = 4
		n.cfg.DownloadBatchSize = 4
		n.cfg.PrefetchCount = 32
		n.cfg.PrefetchBytes = 2048
		n.cfg.PollInterval = time.Millisecond
		n.cfg.RetryAttempts = 3
		go func() { done <- n.RunForever(ctx) }()
	}
	ids := map[int]bool{}
	for len(ids) < 32 {
		select {
		case id := <-acks:
			if ids[id] {
				t.Fatal("shared clients duplicated ACK")
			}
			ids[id] = true
		case <-ctx.Done():
			t.Fatal("shared source did not recover")
		}
	}
	cancel()
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("shared clients leaked workers")
		}
	}
	dp.gate.Lock()
	defer dp.gate.Unlock()
	if dp.limited == 0 || dp.active != 0 || dp.peak > 8 {
		t.Fatalf("limited=%d active=%d peak=%d", dp.limited, dp.active, dp.peak)
	}
}

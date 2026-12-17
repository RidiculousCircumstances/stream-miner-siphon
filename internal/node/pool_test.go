package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

type poolControlPlane struct {
	fakeCP
	mu    sync.Mutex
	next  int
	total int
	acked chan int
}

func TestPoolCancellationDrainsThenCancelsAndJoinsIO(t *testing.T) {
	for _, finishDuringDrain := range []bool{false, true} {
		t.Run(fmt.Sprint("finish=", finishDuringDrain), func(t *testing.T) {
			body := []byte("drained payload")
			started := make(chan struct{})
			release := make(chan struct{})
			serverDone := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(serverDone)
				close(started)
				select {
				case <-release:
					_, _ = w.Write(body)
				case <-r.Context().Done():
				}
			}))
			defer server.Close()
			cp := &poolControlPlane{total: 1, acked: make(chan int, 8)}
			dp := poolDataPlane{url: server.URL, grant: testGrant(body), client: server.Client()}
			writer, err := sink.NewFile(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			consumer := newTestNode(t, cp, dp, writer)
			consumer.cfg.DownloadConcurrency = 1
			consumer.cfg.DrainTimeout = 100 * time.Millisecond
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- consumer.RunForever(ctx) }()
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				cancel()
				t.Fatal("transfer did not start")
			}
			cancel()
			if finishDuringDrain {
				close(release)
			}
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("pool did not join IO")
			}
			select {
			case <-serverDone:
			case <-time.After(time.Second):
				t.Fatal("HTTP reader leaked after join")
			}
			if finishDuringDrain {
				select {
				case <-cp.acked:
				default:
					t.Fatal("parent cancellation interrupted graceful drain")
				}
			} else {
				select {
				case <-cp.acked:
					t.Fatal("canceled delivery was ACKed")
				default:
				}
			}
		})
	}
}

func (p *poolControlPlane) ClaimBatch(_ context.Context, _ api.InstallationID, _, _ string, limit int) (api.ClaimBatchResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	result := api.ClaimBatchResponse{}
	for len(result.Claims) < limit && p.next < p.total {
		p.next++
		envelope := testEnvelope(p.next)
		result.Claims = append(result.Claims, api.ClaimedDelivery{Envelope: &envelope, ClaimToken: fmt.Sprint(p.next)})
	}
	return result, nil
}

func (p *poolControlPlane) AckBatch(_ context.Context, _ api.InstallationID, _ string, items []api.AckBatchItemRequest) (api.AckBatchResponse, error) {
	result := api.AckBatchResponse{}
	for _, item := range items {
		p.acked <- item.DeliveryID
		result.Deliveries = append(result.Deliveries, api.Delivery{ID: item.DeliveryID, Status: "acked"})
	}
	return result, nil
}

type poolDataPlane struct {
	url    string
	grant  api.DownloadGrant
	client *http.Client
}

func (p poolDataPlane) DownloadGrantsBatch(_ context.Context, _ api.InstallationID, _ string, items []api.DownloadGrantBatchItemRequest) (api.DownloadGrantBatchResponse, error) {
	result := api.DownloadGrantBatchResponse{}
	for _, item := range items {
		grant := p.grant
		grant.URL = p.url + "/" + strconv.Itoa(item.DeliveryID)
		result.Grants = append(result.Grants, api.DownloadGrantBatchItem{DeliveryID: item.DeliveryID, Grant: grant})
	}
	return result, nil
}

func (p poolDataPlane) OpenGrant(ctx context.Context, grant api.DownloadGrant) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, grant.URL, nil)
	if err != nil {
		return nil, err
	}
	response, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusOK {
		response.Body.Close()
		return nil, client.APIError{StatusCode: response.StatusCode}
	}
	return response.Body, nil
}

func TestPoolRefillsAndAcknowledgesWhileSlowDownloadContinues(t *testing.T) {
	body := []byte("parallel result")
	var active, peak atomic.Int32
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := active.Add(1)
		defer active.Add(-1)
		for previous := peak.Load(); current > previous && !peak.CompareAndSwap(previous, current); previous = peak.Load() {
		}
		if r.URL.Path == "/1" {
			close(slowStarted)
			select {
			case <-releaseSlow:
			case <-r.Context().Done():
				return
			}
		} else {
			time.Sleep(10 * time.Millisecond)
		}
		_, _ = w.Write(body)
	}))
	defer server.Close()
	cp := &poolControlPlane{total: 20, acked: make(chan int, 64)}
	dp := poolDataPlane{url: server.URL, grant: testGrant(body), client: server.Client()}
	consumer := newTestNode(t, cp, dp, &recordingSink{})
	consumer.cfg.DownloadConcurrency = 4
	// Real File sink avoids a shared recording counter in concurrent workers.
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	consumer.sink = writer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.RunForever(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("workers did not join")
		}
	}()
	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("slow transfer never started")
	}
	acked := map[int]bool{}
	for len(acked) < 19 {
		select {
		case id := <-cp.acked:
			if id == 1 {
				t.Fatal("slow transfer acknowledged before completion")
			}
			acked[id] = true
		case <-time.After(5 * time.Second):
			t.Fatal("pool waited for slow transfer before refilling")
		}
	}
	close(releaseSlow)
	select {
	case id := <-cp.acked:
		if id != 1 {
			t.Fatalf("last ACK=%d", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("slow ACK missing")
	}
	if peak.Load() < 2 || peak.Load() > 4 {
		t.Fatalf("actual HTTP concurrency=%d", peak.Load())
	}
}

type wakingControlPlane struct {
	poolControlPlane
	waiting chan struct{}
	wake    chan struct{}
	waiters atomic.Int32
}

func (p *wakingControlPlane) WaitForDeliveries(ctx context.Context, _ api.InstallationID, _, _ string, _ time.Duration) error {
	p.waiters.Add(1)
	defer p.waiters.Add(-1)
	select {
	case p.waiting <- struct{}{}:
	default:
	}
	select {
	case <-p.wake:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestPoolReceivesNewWorkDuringIdleWaitAndJoinsWaitOnShutdown(t *testing.T) {
	body := []byte("new delivery")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(body)
	}))
	defer server.Close()
	cp := &wakingControlPlane{poolControlPlane: poolControlPlane{acked: make(chan int, 8)},
		waiting: make(chan struct{}, 1), wake: make(chan struct{}, 1)}
	dp := poolDataPlane{url: server.URL, grant: testGrant(body), client: server.Client()}
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	consumer := newTestNode(t, cp, dp, writer)
	consumer.cfg.PollInterval = 20 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.RunForever(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("node did not join idle wait")
		}
		if cp.waiters.Load() != 0 {
			t.Error("idle wait leaked")
		}
	}()
	select {
	case <-cp.waiting:
	case <-time.After(time.Second):
		t.Fatal("node did not wait for work")
	}
	cp.mu.Lock()
	cp.total = 1
	cp.mu.Unlock()
	cp.wake <- struct{}{}
	select {
	case id := <-cp.acked:
		if id != 1 {
			t.Fatalf("unexpected delivery %d", id)
		}
	case <-time.After(time.Second):
		t.Fatal("node waited for polling timer despite wakeup")
	}
}

type blockingAdmissionControlPlane struct {
	poolControlPlane
	admissionCalls atomic.Int32
	waiting        chan struct{}
}

func (p *blockingAdmissionControlPlane) ClaimBatch(ctx context.Context, source api.InstallationID, feed, destination string, limit int) (api.ClaimBatchResponse, error) {
	if p.admissionCalls.Add(1) > 1 {
		close(p.waiting)
		<-ctx.Done()
		return api.ClaimBatchResponse{}, ctx.Err()
	}
	return p.poolControlPlane.ClaimBatch(ctx, source, feed, destination, limit)
}

func TestPoolCancellationJoinsOutstandingAdmission(t *testing.T) {
	body := []byte("payload")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(body) }))
	defer server.Close()
	cp := &blockingAdmissionControlPlane{poolControlPlane: poolControlPlane{total: 1, acked: make(chan int, 4)}, waiting: make(chan struct{})}
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	consumer := newTestNode(t, cp, poolDataPlane{url: server.URL, grant: testGrant(body), client: server.Client()}, writer)
	consumer.cfg.DownloadConcurrency = 1
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- consumer.RunForever(ctx) }()
	select {
	case <-cp.waiting:
	case <-time.After(2 * time.Second):
		t.Fatal("second admission did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("stop result %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("admission goroutine was not joined")
	}
}

type blockedGrantDataPlane struct {
	poolDataPlane
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (p *blockedGrantDataPlane) DownloadGrantsBatch(ctx context.Context, source api.InstallationID, destination string, items []api.DownloadGrantBatchItemRequest) (api.DownloadGrantBatchResponse, error) {
	if p.calls.Add(1) == 1 {
		close(p.started)
		select {
		case <-p.release:
		case <-ctx.Done():
			return api.DownloadGrantBatchResponse{}, ctx.Err()
		}
	}
	return p.poolDataPlane.DownloadGrantsBatch(ctx, source, destination, items)
}

func TestPoolClaimsNextBoundedGroupWhileGrantIsWaiting(t *testing.T) {
	body := []byte("payload")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(body) }))
	defer server.Close()
	cp := &poolControlPlane{total: 20, acked: make(chan int, 64)}
	dp := &blockedGrantDataPlane{poolDataPlane: poolDataPlane{url: server.URL, grant: testGrant(body), client: server.Client()}, started: make(chan struct{}), release: make(chan struct{})}
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	consumer := newTestNode(t, cp, dp, writer)
	consumer.cfg.DownloadConcurrency = 4
	consumer.cfg.BatchSize = 2
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.RunForever(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("pipeline did not join")
		}
	}()
	select {
	case <-dp.started:
	case <-time.After(2 * time.Second):
		t.Fatal("grant did not start")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		cp.mu.Lock()
		claimed := cp.next
		cp.mu.Unlock()
		if claimed == 4 {
			break
		}
		if claimed > 4 {
			t.Fatalf("claimed %d before slots became free", claimed)
		}
		if time.Now().After(deadline) {
			t.Fatalf("next claim waited for grant, got %d", claimed)
		}
		time.Sleep(time.Millisecond)
	}
	close(dp.release)
	accepted := make(map[int]bool)
	for len(accepted) < 20 {
		select {
		case id := <-cp.acked:
			if accepted[id] {
				t.Fatalf("duplicate ACK %d", id)
			}
			accepted[id] = true
		case <-time.After(2 * time.Second):
			t.Fatal("pipeline failed to deliver")
		}
	}
}

type countedClaimControlPlane struct {
	poolControlPlane
	claims atomic.Int32
	empty  chan struct{}
}

func (p *countedClaimControlPlane) ClaimBatch(ctx context.Context, source api.InstallationID, feed, destination string, limit int) (api.ClaimBatchResponse, error) {
	p.claims.Add(1)
	batch, err := p.poolControlPlane.ClaimBatch(ctx, source, feed, destination, limit)
	if p.claims.Load() == 2 {
		close(p.empty)
	}
	return batch, err
}

func TestEmptyQueueKeepsLongPollWhenLastTransferCompletes(t *testing.T) {
	body := []byte("payload")
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
			_, _ = w.Write(body)
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	cp := &countedClaimControlPlane{poolControlPlane: poolControlPlane{total: 1, acked: make(chan int, 4)}, empty: make(chan struct{})}
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	consumer := newTestNode(t, cp, poolDataPlane{url: server.URL, grant: testGrant(body), client: server.Client()}, writer)
	consumer.cfg.BatchSize = 1
	consumer.cfg.DownloadConcurrency = 2
	consumer.cfg.PollInterval = 5 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.RunForever(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("pipeline did not stop")
		}
	}()
	select {
	case <-cp.empty:
	case <-time.After(2 * time.Second):
		t.Fatal("queue did not become empty")
	}
	close(release)
	select {
	case <-cp.acked:
	case <-time.After(2 * time.Second):
		t.Fatal("delivery did not ACK")
	}
	time.Sleep(80 * time.Millisecond)
	if got := cp.claims.Load(); got != 2 {
		t.Fatalf("empty queue polled after completion %d times", got)
	}
}

func TestGrantQueueRespectsRetryAfterBeforeStartingNextRequest(t *testing.T) {
	consumer := newTestNode(t, &fakeCP{}, &fakeDP{}, &recordingSink{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := newTransferPool(consumer, ctx)
	defer pool.close(ctx)
	envelope := testEnvelope(1)
	pool.awaitingGrants = [][]api.ClaimedDelivery{{{Envelope: &envelope, ClaimToken: "claim"}}}
	pool.source = testInstallation
	pool.active, pool.pending = 1, 1
	pool.activeIDs[1] = true
	pool.backoffUntil = time.Now().Add(5 * time.Second)
	pool.nextPoll = pool.backoffUntil
	pool.schedule()
	if pool.granting != nil || pool.claiming != nil {
		t.Fatal("request started during Retry-After")
	}
	if delay := pool.delay(); delay <= 0 || delay > 5*time.Second {
		t.Fatalf("invalid retry delay %v", delay)
	}
}

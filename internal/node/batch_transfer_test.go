package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/batchstream"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

type batchFixturePlane struct {
	poolDataPlane
	body     []byte
	mu       sync.Mutex
	attempts map[string]int
	rejected string
	truncate bool
	cutSent  bool
	groups   [][]int
}

func (p *batchFixturePlane) BatchVersion(context.Context, api.InstallationID) (int, error) {
	return 1, nil
}
func (p *batchFixturePlane) OpenBatch(_ context.Context, items []api.BatchDownloadItem) (io.ReadCloser, error) {
	ids := make([]int, len(items))
	for i, item := range items {
		ids[i] = item.DeliveryID
	}
	key := fmt.Sprint(ids)
	p.mu.Lock()
	p.attempts[key]++
	p.groups = append(p.groups, append([]int(nil), ids...))
	attempt := p.attempts[key]
	if p.rejected == "" {
		p.rejected = key
	}
	reject := !p.truncate && key == p.rejected && attempt == 1
	cut := p.truncate && !p.cutSent
	if cut {
		p.cutSent = true
	}
	p.mu.Unlock()
	if reject {
		after := 1
		return nil, client.APIError{StatusCode: 429, Retryable: true, RetryAfterSec: &after}
	}
	raw := []byte(batchstream.Magic)
	for _, item := range items {
		raw = append(raw, batchMeta(batchstream.Begin, map[string]any{"delivery_id": item.DeliveryID, "size_bytes": len(p.body), "sha256": item.Grant.SHA256})...)
		if cut && item.DeliveryID == 19 {
			broken := batchFrame(batchstream.Data, p.body)
			raw = append(raw, broken[:len(broken)-3]...)
			return io.NopCloser(bytes.NewReader(raw)), nil
		}
		raw = append(raw, batchFrame(batchstream.Data, p.body)...)
		raw = append(raw, batchMeta(batchstream.BodyEnd, map[string]any{"delivery_id": item.DeliveryID})...)
		raw = append(raw, batchMeta(batchstream.End, map[string]any{"delivery_id": item.DeliveryID})...)
	}
	raw = append(raw, batchMeta(batchstream.Finished, map[string]any{"count": len(items)})...)
	return io.NopCloser(bytes.NewReader(raw)), nil
}
func batchFrame(kind byte, body []byte) []byte {
	header := make([]byte, 5)
	header[0] = kind
	binary.BigEndian.PutUint32(header[1:], uint32(len(body)))
	return append(header, body...)
}
func batchMeta(kind byte, payload map[string]any) []byte {
	raw, _ := json.Marshal(payload)
	return batchFrame(kind, raw)
}
func TestBatchPoolRetainsExactGroupAcross429AndDrainsDurableSink(t *testing.T) {
	body := []byte("opaque batch body")
	cp := &poolControlPlane{total: 32, acked: make(chan int, 64)}
	dp := &batchFixturePlane{poolDataPlane: poolDataPlane{grant: testGrant(body)}, body: body, attempts: map[string]int{}}
	dp.grant.ExpiresAt = time.Now().Add(time.Minute)
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	n := newTestNode(t, cp, dp, writer)
	n.cfg.DownloadConcurrency = 2
	n.cfg.DownloadBatchSize = 8
	n.cfg.PrefetchCount = 16
	n.cfg.PrefetchBytes = 2048
	n.cfg.PollInterval = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- n.RunForever(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("batch workers did not join")
		}
	}()
	seen := map[int]bool{}
	for len(seen) < 32 {
		select {
		case id := <-cp.acked:
			if seen[id] {
				t.Fatalf("duplicate ACK %d", id)
			}
			seen[id] = true
		case <-ctx.Done():
			t.Fatalf("only %d ACKs", len(seen))
		}
	}
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if dp.attempts[dp.rejected] != 2 {
		t.Fatalf("group identity changed after 429: %v", dp.attempts)
	}
}

func TestBatchCutNineteenRetriesOnlyUnfinishedObjectsAndAcknowledgesAll(t *testing.T) {
	body := []byte("opaque resumed body")
	cp := &poolControlPlane{total: 32, acked: make(chan int, 64)}
	grant := testGrant(body)
	grant.ExpiresAt = time.Now().Add(time.Minute)
	dp := &batchFixturePlane{poolDataPlane: poolDataPlane{grant: grant}, body: body, attempts: map[string]int{}, truncate: true}
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	n := newTestNode(t, cp, dp, writer)
	n.cfg.RetryAttempts = 2
	n.cfg.BatchSize = 32
	n.cfg.DownloadConcurrency = 1
	n.cfg.DownloadBatchSize = 32
	n.cfg.PrefetchCount = 32
	n.cfg.PrefetchBytes = 2048
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := n.RunOnce(ctx)
	if err != nil || result.Progressed != 32 {
		t.Fatalf("only %d confirmed: %v", result.Progressed, err)
	}
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if len(dp.groups) != 2 || len(dp.groups[0]) != 32 || len(dp.groups[1]) != 14 {
		t.Fatalf("unexpected recovery groups: %v", dp.groups)
	}
	for _, id := range dp.groups[1] {
		if id < 19 {
			t.Fatalf("completed sink effect replayed for %d", id)
		}
	}
	count, err := n.journal.Count()
	if err != nil || count != 0 {
		t.Fatalf("pending journal count=%d err=%v", count, err)
	}
}

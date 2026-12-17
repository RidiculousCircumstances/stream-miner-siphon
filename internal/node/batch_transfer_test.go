package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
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
	cutKind  batchCutKind
	cutSent  bool
	groups   [][]int
	budget   int
}

type batchCutKind int

const (
	cutInsideFrame batchCutKind = iota
	cutAfterPartialData
	cutAfterUnverifiedBody
)

func (p *batchFixturePlane) BatchCapacity(context.Context, api.InstallationID) (api.BatchCapacity, error) {
	limit := p.budget
	if limit == 0 {
		limit = 8
	}
	return api.BatchCapacity{Version: 2, Objects: limit}, nil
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
			switch p.cutKind {
			case cutInsideFrame:
				broken := batchFrame(batchstream.Data, p.body)
				raw = append(raw, broken[:len(broken)-3]...)
			case cutAfterPartialData:
				raw = append(raw, batchFrame(batchstream.Data, p.body[:len(p.body)/2])...)
			case cutAfterUnverifiedBody:
				raw = append(raw, batchFrame(batchstream.Data, p.body)...)
				raw = append(raw, batchMeta(batchstream.BodyEnd, map[string]any{"delivery_id": item.DeliveryID})...)
			default:
				return nil, fmt.Errorf("invalid fixture cut kind %d", p.cutKind)
			}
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
	var batchLog bytes.Buffer
	n.logger = slog.New(slog.NewJSONHandler(&batchLog, nil))
	n.cfg.RetryAttempts = 2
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
			return
		}
		events := batchEvents(t, &batchLog)
		verified, retried := 0, false
		for _, row := range events {
			verified += int(row["verified_objects"].(float64))
			retried = retried || row["open_attempts"].(float64) == 2
		}
		if verified != 32 || !retried {
			t.Errorf("batch stream observation verified=%d retried=%v", verified, retried)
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
	testBatchCutRecovery(t, cutInsideFrame)
}

func TestBatchFrameBoundaryEOFRetriesPartialAndUnverifiedObjects(t *testing.T) {
	t.Run("partial_body", func(t *testing.T) { testBatchCutRecovery(t, cutAfterPartialData) })
	t.Run("full_body_without_verified_end", func(t *testing.T) { testBatchCutRecovery(t, cutAfterUnverifiedBody) })
}

func testBatchCutRecovery(t *testing.T, cutKind batchCutKind) {
	t.Helper()
	body := []byte("opaque resumed body")
	cp := &poolControlPlane{total: 32, acked: make(chan int, 64)}
	grant := testGrant(body)
	grant.ExpiresAt = time.Now().Add(time.Minute)
	dp := &batchFixturePlane{poolDataPlane: poolDataPlane{grant: grant}, body: body, attempts: map[string]int{}, truncate: true, cutKind: cutKind, budget: 32}
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	n := newTestNode(t, cp, dp, writer)
	var batchLog bytes.Buffer
	n.logger = slog.New(slog.NewJSONHandler(&batchLog, nil))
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
	if len(cp.acked) != 32 {
		t.Fatalf("partial or unverified body was rejected instead of retried: only %d ACKs", len(cp.acked))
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
	events := batchEvents(t, &batchLog)
	if len(events) != 2 || events[0]["decoded"] != false || events[0]["verified_objects"] != float64(18) || events[1]["decoded"] != true || events[1]["verified_objects"] != float64(14) {
		t.Fatalf("partial stream observations lost original outcomes: %v", events)
	}
	if events[0]["requested_objects"] != float64(32) || events[0]["requested_bytes"] != float64(32*len(body)) {
		t.Fatalf("wrong occupancy: %v", events[0])
	}
	if _, exists := events[1]["reason"]; exists {
		t.Fatalf("successful decode has an error reason: %v", events[1])
	}
	count, err := n.journal.Count()
	if err != nil || count != 0 {
		t.Fatalf("pending journal count=%d err=%v", count, err)
	}
}

func batchEvents(t *testing.T, output *bytes.Buffer) []map[string]any {
	t.Helper()
	events := []map[string]any{}
	for _, line := range bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n")) {
		var row map[string]any
		if err := json.Unmarshal(line, &row); err != nil {
			t.Fatal(err)
		}
		if row["msg"] != batchObservationEvent {
			continue
		}
		if row["framing"] != batchstream.Magic || row["open_attempts"].(float64) < 1 || row["elapsed_ms"].(float64) < 0 {
			t.Fatalf("invalid batch observation: %v", row)
		}
		for _, secret := range []string{"ticket", "grant", "headers", "body", "consumer_token"} {
			if _, exists := row[secret]; exists {
				t.Fatalf("batch observation exposes %s", secret)
			}
		}
		events = append(events, row)
	}
	return events
}

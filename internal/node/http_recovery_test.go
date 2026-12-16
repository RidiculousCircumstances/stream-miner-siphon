package node

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

func TestHTTPLostResponseReusesKeyAndRestoredSourceGetsDistinctKey(t *testing.T) {
	var mu sync.Mutex
	stored := map[string]string{}
	requests, effects := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read", http.StatusBadRequest)
			return
		}
		key := r.Header.Get("x-stream-miner-idempotency-key")
		mu.Lock()
		defer mu.Unlock()
		requests++
		if old, ok := stored[key]; ok {
			if old != string(body) {
				http.Error(w, "conflict", http.StatusConflict)
				return
			}
		} else {
			stored[key] = string(body)
			effects++
		}
		if requests == 1 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			_ = conn.Close()
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	writer, err := sink.NewHTTP(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	envelope := testEnvelope(1)
	cp := &fakeCP{claimBatch: api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "first"}}}, ackBatch: api.AckBatchResponse{Deliveries: []api.Delivery{{ID: envelope.Delivery.ID, Status: "acked"}}}}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant([]byte("payload"))}}}, payload: []byte("payload")}
	consumer := newTestNode(t, cp, dp, writer)
	result, err := consumer.RunOnce(context.Background())
	if err != nil || result.Progressed != 0 || len(cp.ackRequests) != 0 || len(cp.rejects) != 0 {
		t.Fatalf("lost-response result=%+v err=%v", result, err)
	}
	if count, err := consumer.journal.SinkAttemptCount(); err != nil || count != 1 {
		t.Fatalf("missing recovery record count=%d err=%v", count, err)
	}
	cp.claimBatch.Claims[0].ClaimToken = "fresh"
	result, err = consumer.RunOnce(context.Background())
	if err != nil || result.Progressed != 1 || len(cp.ackRequests) != 1 || cp.ackRequests[0].ClaimToken != "fresh" {
		t.Fatalf("retry result=%+v err=%v ack=%v", result, err, cp.ackRequests)
	}
	mu.Lock()
	if requests != 2 || effects != 1 || len(stored) != 1 {
		mu.Unlock()
		t.Fatalf("requests=%d effects=%d records=%d", requests, effects, len(stored))
	}
	mu.Unlock()
	restored := api.SourceIdentity{InstallationID: "22222222-2222-4222-8222-222222222222", ProtocolVersion: api.ConsumerProtocolVersion}
	cp.source = restored
	envelope.SourceIdentity = restored
	dp.payload = []byte("restored-payload")
	grant := testGrant(dp.payload)
	grant.SourceIdentity = restored
	dp.grantBatch.Grants[0].Grant = grant
	result, err = consumer.RunOnce(context.Background())
	if err != nil || result.Progressed != 1 {
		t.Fatalf("restored source: %+v %v", result, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests != 3 || effects != 2 || len(stored) != 2 {
		t.Fatalf("restored source reused prior sink key: requests=%d effects=%d records=%d", requests, effects, len(stored))
	}
}

package node

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

type interruptAfterWrite struct {
	sink.Spooled
	journal *pendingack.Journal
	calls   int
}

func (s *interruptAfterWrite) Write(ctx context.Context, envelope api.DeliveryEnvelope, grant api.DownloadGrant, payload spool.Payload) (string, error) {
	ref, err := s.Spooled.Write(ctx, envelope, grant, payload)
	s.calls++
	if err == nil && s.calls == 1 {
		if closeErr := s.journal.Close(); closeErr != nil {
			return "", closeErr
		}
	}
	return ref, err
}

func TestRecoveryAfterAcceptedWriteWithRealIdempotentSinks(t *testing.T) {
	for _, kind := range []string{"file", "http"} {
		t.Run(kind, func(t *testing.T) {
			payload := []byte("payload")
			envelope := testEnvelope(1)
			cp := &fakeCP{claimBatch: api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "first"}}}, ackBatch: api.AckBatchResponse{Deliveries: []api.Delivery{{ID: envelope.Delivery.ID, Status: "acked"}}}}
			dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant(payload)}}}, payload: payload}
			var writer sink.Spooled
			var err error
			var verify func()
			if kind == "file" {
				root := t.TempDir()
				writer, err = sink.NewFile(root)
				if err != nil {
					t.Fatal(err)
				}
				verify = func() {
					files, err := filepath.Glob(filepath.Join(root, string(testInstallation), "orders", "*"))
					if err != nil || len(files) != 1 {
						t.Fatalf("expected one file, files=%v err=%v", files, err)
					}
					actual, err := os.ReadFile(files[0])
					if err != nil || string(actual) != string(payload) {
						t.Fatalf("wrong file bytes %q: %v", actual, err)
					}
				}
			} else {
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
					if key == "" {
						http.Error(w, "missing key", http.StatusBadRequest)
						return
					}
					if old, exists := stored[key]; exists {
						if old != string(body) {
							http.Error(w, "conflict", http.StatusConflict)
							return
						}
					} else {
						stored[key] = string(body)
						effects++
					}
					w.Header().Set("Location", "sink://delivery/1")
					w.WriteHeader(http.StatusCreated)
				}))
				t.Cleanup(server.Close)
				writer, err = sink.NewHTTP(server.URL, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				verify = func() {
					mu.Lock()
					defer mu.Unlock()
					if requests != 2 || effects != 1 {
						t.Fatalf("requests=%d effects=%d; expected exact replay without duplicate", requests, effects)
					}
				}
			}
			interrupted := &interruptAfterWrite{Spooled: writer}
			consumer := newTestNode(t, cp, dp, interrupted)
			interrupted.journal = consumer.journal
			result, err := consumer.RunOnce(context.Background())
			if err != nil || result.Progressed != 0 || len(cp.ackRequests) != 0 {
				t.Fatalf("first attempt: %+v err=%v ack=%v", result, err, cp.ackRequests)
			}
			journal, err := pendingack.OpenInSpoolDir(consumer.spool.RootDir())
			if err != nil {
				t.Fatal(err)
			}
			cp.claimBatch.Claims[0].ClaimToken = "fresh"
			recovered, err := New(consumer.cfg, cp, dp, interrupted, consumer.spool, journal, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = recovered.Close() })
			result, err = recovered.RunOnce(context.Background())
			if err != nil || result.Progressed != 1 {
				t.Fatalf("recovery: %+v err=%v", result, err)
			}
			if len(cp.ackRequests) != 1 || cp.ackRequests[0].ClaimToken != "fresh" || len(cp.rejects) != 0 {
				t.Fatalf("bad terminal result ack=%v reject=%v", cp.ackRequests, cp.rejects)
			}
			verify()
			if count, err := journal.SinkAttemptCount(); err != nil || count != 0 {
				t.Fatalf("attempt journal count=%d err=%v", count, err)
			}
			if count, err := journal.Count(); err != nil || count != 0 {
				t.Fatalf("ack journal count=%d err=%v", count, err)
			}
		})
	}
}

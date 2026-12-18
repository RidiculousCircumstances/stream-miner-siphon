package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/idempotency"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

func TestRunOnceProcessesClaimThroughAck(t *testing.T) {
	payload := []byte("payload")
	envelope := testEnvelope(1)
	grant := testGrant(payload)
	cp := &fakeCP{
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim-1"}},
		},
		ackBatch: api.AckBatchResponse{Deliveries: []api.Delivery{{ID: envelope.Delivery.ID, Status: "acked"}}},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{
		Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: grant}},
	}, payload: payload}
	writer := &recordingSink{}
	consumer := newTestNode(t, cp, dp, writer)
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Seen != 1 || result.Progressed != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if writer.writeCount != 1 {
		t.Fatalf("expected one sink write, got %d", writer.writeCount)
	}
	if len(dp.grantRequests) != 1 || dp.grantRequests[0].DeliveryID != 1 {
		t.Fatalf("expected grant request to use envelope delivery id, got %+v", dp.grantRequests)
	}
	count, err := consumer.journal.Count()
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("expected ack to clear pending journal, got %d rows", count)
	}
}

func TestRunOnceRejectsNonRetryableSinkFailure(t *testing.T) {
	payload := []byte("payload")
	envelope := testEnvelope(1)
	cp := &fakeCP{
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim-1"}},
		},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{
		Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant(payload)}},
	}, payload: payload}
	consumer := newTestNode(t, cp, dp, failingSink{err: sink.Error{Message: "sink refused payload", Retryable: false}})
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 1 {
		t.Fatalf("expected terminal reject progress, got %+v", result)
	}
	if len(cp.rejects) != 1 || cp.rejects[0].DeliveryID != 1 || cp.rejects[0].ClaimToken != "claim-1" {
		t.Fatalf("expected reject with active claim token, got %+v", cp.rejects)
	}
	if len(cp.ackRequests) != 0 {
		t.Fatalf("expected no ack after sink failure, got %+v", cp.ackRequests)
	}
}

func TestRunOnceLeavesRetryableSinkFailureRecoverable(t *testing.T) {
	payload := []byte("payload")
	envelope := testEnvelope(1)
	cp := &fakeCP{
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim-1"}},
		},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{
		Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant(payload)}},
	}, payload: payload}
	consumer := newTestNode(t, cp, dp, failingSink{err: sink.Error{Message: "sink unavailable", Retryable: true}})
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 0 {
		t.Fatalf("retryable sink failure must not make terminal progress, got %+v", result)
	}
	if len(cp.rejects) != 0 || len(cp.ackRequests) != 0 {
		t.Fatalf("expected no ack/reject for retryable sink error, acks=%+v rejects=%+v", cp.ackRequests, cp.rejects)
	}
}

func TestRunOnceLeavesSpoolCapacityFailureRecoverable(t *testing.T) {
	payload := []byte("payload")
	envelope := testEnvelope(2)
	cp := &fakeCP{
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim-2"}},
		},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{
		Grants: []api.DownloadGrantBatchItem{{DeliveryID: 2, Grant: testGrant(payload)}},
	}, payload: payload}
	writer := &recordingSink{}
	consumer := newTestNodeWithSpool(t, cp, dp, writer, 1024, int64(len(payload)+1))
	preloaded, err := consumer.spool.Download(
		context.Background(),
		1,
		testGrant(payload),
		func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(payload)), nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.spool.Cleanup(&preloaded)

	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 0 {
		t.Fatalf("spool capacity failure must be recoverable, got %+v", result)
	}
	if writer.writeCount != 0 {
		t.Fatalf("spool capacity failure must not reach sink, got %d writes", writer.writeCount)
	}
	if len(cp.rejects) != 0 || len(cp.ackRequests) != 0 {
		t.Fatalf("expected no ack/reject for spool capacity error, acks=%+v rejects=%+v", cp.ackRequests, cp.rejects)
	}
}

func TestRunOnceRejectsChecksumMismatchBeforeSink(t *testing.T) {
	envelope := testEnvelope(1)
	cp := &fakeCP{
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim-1"}},
		},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{
		Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant([]byte("payload"))}},
	}, payload: []byte("different")}
	writer := &recordingSink{}
	consumer := newTestNode(t, cp, dp, writer)
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 1 {
		t.Fatalf("expected checksum reject progress, got %+v", result)
	}
	if writer.writeCount != 0 {
		t.Fatalf("checksum mismatch must not reach sink, got %d writes", writer.writeCount)
	}
	if len(cp.rejects) != 1 || cp.rejects[0].DeliveryID != 1 {
		t.Fatalf("expected checksum reject, got %+v", cp.rejects)
	}
}

func TestRunOnceKeepsJournalRowWhenAckBatchFailsAfterSink(t *testing.T) {
	payload := []byte("payload")
	envelope := testEnvelope(1)
	cp := &fakeCP{
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim-1"}},
		},
		ackBatchErr: client.APIError{StatusCode: 503, Retryable: true, Message: "ack unavailable"},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{
		Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant(payload)}},
	}, payload: payload}
	writer := &recordingSink{}
	consumer := newTestNode(t, cp, dp, writer)
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 1 {
		t.Fatalf("sink write is progress even when ack is recoverable, got %+v", result)
	}
	if writer.writeCount != 1 {
		t.Fatalf("expected one sink write, got %d", writer.writeCount)
	}
	count, err := consumer.journal.Count()
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected pending ack journal row after ack failure, got %d", count)
	}
	if len(cp.rejects) != 0 {
		t.Fatalf("ack failure after sink must not reject, got %+v", cp.rejects)
	}
}

func TestRunOnceReplaysSinkWriteWhenJournalCompletionFailsAfterSink(t *testing.T) {
	payload := []byte("payload")
	envelope := testEnvelope(1)
	cp := &fakeCP{
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim-1"}},
		},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{
		Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant(payload)}},
	}, payload: payload}
	var consumer *Node
	writer := &recordingCallbackSink{onWrite: func() {
		_ = consumer.journal.Close()
	}}
	consumer = newTestNode(t, cp, dp, writer)
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 0 {
		t.Fatalf("journal upsert failure after sink must remain recoverable, got %+v", result)
	}
	if len(cp.rejects) != 0 || len(cp.ackRequests) != 0 {
		t.Fatalf("expected no ack/reject after local journal failure, acks=%+v rejects=%+v", cp.ackRequests, cp.rejects)
	}

	reopened, err := pendingack.OpenInSpoolDir(consumer.spool.RootDir())
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := reopened.SinkAttemptCount()
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("expected unresolved sink attempt to remain, got %d", attempts)
	}
	recovered, err := New(consumer.cfg, cp, dp, writer, consumer.spool, reopened, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = recovered.Close() })
	writer.onWrite = nil
	cp.claimBatch.Claims[0].ClaimToken = "new-claim"
	cp.ackBatch = api.AckBatchResponse{Deliveries: []api.Delivery{{ID: envelope.Delivery.ID, Status: "acked"}}}

	result, err = recovered.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 1 {
		t.Fatalf("sink attempt must recover automatically, got %+v", result)
	}
	if writer.writeCount != 2 {
		t.Fatalf("expected one identical replay to the idempotent sink, got %d writes", writer.writeCount)
	}
	if len(cp.rejects) != 0 || len(cp.ackRequests) != 1 || cp.ackRequests[0].ClaimToken != "new-claim" {
		t.Fatalf("expected ack under new claim and no reject, acks=%+v rejects=%+v", cp.ackRequests, cp.rejects)
	}
	attempts, err = reopened.SinkAttemptCount()
	if err != nil || attempts != 0 {
		t.Fatalf("expected sink recovery record cleared, count=%d err=%v", attempts, err)
	}
	count, err := reopened.Count()
	if err != nil || count != 0 {
		t.Fatalf("expected acknowledged journal cleared, count=%d err=%v", count, err)
	}
}

func TestRunOnceRetainsSinkFingerprintAfterRetryableFailure(t *testing.T) {
	payload := []byte("payload")
	envelope := testEnvelope(1)
	cp := &fakeCP{claimBatch: api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim"}}}}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: testGrant(payload)}}}, payload: payload}
	consumer := newTestNode(t, cp, dp, failingSink{err: sink.Error{Message: "temporary", Retryable: true}})
	if _, err := consumer.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	count, err := consumer.journal.SinkAttemptCount()
	if err != nil || count != 1 {
		t.Fatalf("expected recovery fingerprint retained, count=%d err=%v", count, err)
	}
	dp.payload = []byte("changed")
	dp.grantBatch.Grants[0].Grant = testGrant(dp.payload)
	writer := &recordingSink{}
	consumer.sink = writer
	if _, err := consumer.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if writer.writeCount != 0 || len(cp.ackRequests) != 0 || len(cp.rejects) != 0 {
		t.Fatalf("conflicting replay performed side effects: writes=%d ack=%d reject=%d", writer.writeCount, len(cp.ackRequests), len(cp.rejects))
	}
}

func TestRunOnceFlushesPendingAckBeforeNewClaims(t *testing.T) {
	envelope := testEnvelope(7)
	cp := &fakeCP{ackBatch: api.AckBatchResponse{Deliveries: []api.Delivery{{ID: envelope.Delivery.ID, Status: "acked"}}}}
	dp := &fakeDP{}
	writer := &recordingSink{}
	consumer := newTestNode(t, cp, dp, writer)
	externalRef := "file:///already-written"
	err := consumer.journal.Upsert(pendingack.NewRecord(testInstallation,
		7,
		idempotency.Key(envelope),
		envelope.FeedAlias,
		envelope.DestinationAlias,
		envelope.Delivery.DatasetID,
		envelope.DatasetName,
		"sha",
		7,
		&externalRef,
		"claim-7",
	))
	if err != nil {
		t.Fatal(err)
	}
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 1 {
		t.Fatalf("expected pending ack progress, got %+v", result)
	}
	if writer.writeCount != 0 {
		t.Fatalf("pending ack flush must not rewrite sink, got %d writes", writer.writeCount)
	}
	if cp.claimBatchCalls != 0 {
		t.Fatalf("pending ack flush must run before new claims, got %d claim calls", cp.claimBatchCalls)
	}
}

func TestRunOnceStopsBeforeNewClaimsWhenPendingAckFlushFails(t *testing.T) {
	envelope := testEnvelope(7)
	nextEnvelope := testEnvelope(8)
	cp := &fakeCP{
		ackBatchErr: client.APIError{StatusCode: 503, Retryable: true, RetryAfterSec: intPtr(3), Message: "ack unavailable"},
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &nextEnvelope, ClaimToken: "claim-8"}},
		},
	}
	dp := &fakeDP{}
	writer := &recordingSink{}
	consumer := newTestNode(t, cp, dp, writer)
	externalRef := "file:///already-written"
	err := consumer.journal.Upsert(pendingack.NewRecord(testInstallation,
		7,
		idempotency.Key(envelope),
		envelope.FeedAlias,
		envelope.DestinationAlias,
		envelope.Delivery.DatasetID,
		envelope.DatasetName,
		"sha",
		7,
		&externalRef,
		"claim-7",
	))
	if err != nil {
		t.Fatal(err)
	}

	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 0 || result.RetryAfterSec == nil || *result.RetryAfterSec != 3 {
		t.Fatalf("expected retryable pending ack flush failure, got %+v", result)
	}
	if cp.claimBatchCalls != 0 {
		t.Fatalf("pending ack flush failure must stop before new claims, got %d claim calls", cp.claimBatchCalls)
	}
	if writer.writeCount != 0 {
		t.Fatalf("pending ack flush failure must not rewrite sink, got %d writes", writer.writeCount)
	}
	count, err := consumer.journal.Count()
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("pending ack row must remain after ack failure, got %d", count)
	}
}

func TestRunOnceReclaimsPendingAckWhenStoredClaimTokenIsStale(t *testing.T) {
	envelope := testEnvelope(7)
	cp := &fakeCP{
		ackBatch: api.AckBatchResponse{
			Errors: []api.BatchItemError{{DeliveryID: 7, StatusCode: 409, Retryable: false}},
		},
		claimResponse: api.ClaimedDelivery{Delivery: envelope.Delivery, ClaimToken: "fresh-claim"},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 7, Grant: api.DownloadGrant{SourceIdentity: testSource, SHA256: "sha", SizeBytes: 7, Format: api.FormatRaw}}}}}
	writer := &recordingSink{}
	consumer := newTestNode(t, cp, dp, writer)
	externalRef := "file:///already-written"
	err := consumer.journal.Upsert(pendingack.NewRecord(testInstallation,
		7,
		idempotency.Key(envelope),
		envelope.FeedAlias,
		envelope.DestinationAlias,
		envelope.Delivery.DatasetID,
		envelope.DatasetName,
		"sha",
		7,
		&externalRef,
		"stale-claim",
	))
	if err != nil {
		t.Fatal(err)
	}
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Progressed != 1 {
		t.Fatalf("expected reclaim ack progress, got %+v", result)
	}
	if cp.claimCalls != 1 {
		t.Fatalf("expected one reclaim claim call, got %d", cp.claimCalls)
	}
	if len(cp.ackCalls) != 1 || cp.ackCalls[0].ClaimToken != "fresh-claim" {
		t.Fatalf("expected direct ack with fresh claim token, got %+v", cp.ackCalls)
	}
	if writer.writeCount != 0 {
		t.Fatalf("pending ack reclaim must not rewrite sink, got %d writes", writer.writeCount)
	}
	count, err := consumer.journal.Count()
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("expected pending ack row to be cleared, got %d", count)
	}
}

func TestRunOnceUsesRateLimitFallbackWhenTopLevelRetryAfterIsMissing(t *testing.T) {
	cp := &fakeCP{claimBatchErr: client.APIError{StatusCode: 429, Retryable: true}}
	consumer := newTestNode(t, cp, &fakeDP{}, &recordingSink{})
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.RetryAfterSec == nil || *result.RetryAfterSec != defaultRetryAfterSec {
		t.Fatalf("expected fallback retry-after, got %+v", result.RetryAfterSec)
	}
}

func TestRunOnceUsesRateLimitFallbackForBatchItemErrors(t *testing.T) {
	cp := &fakeCP{claimBatch: api.ClaimBatchResponse{
		Errors: []api.BatchItemError{{StatusCode: 429, Retryable: true}},
	}}
	consumer := newTestNode(t, cp, &fakeDP{}, &recordingSink{})
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.RetryAfterSec == nil || *result.RetryAfterSec != defaultRetryAfterSec {
		t.Fatalf("expected fallback retry-after, got %+v", result.RetryAfterSec)
	}
}

func TestRunOnceTreatsRetryableGrantBatchErrorAsRecoverable(t *testing.T) {
	envelope := testEnvelope(1)
	cp := &fakeCP{
		claimBatch: api.ClaimBatchResponse{
			Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim-1"}},
		},
	}
	dp := &fakeDP{grantBatch: api.DownloadGrantBatchResponse{
		Errors: []api.BatchItemError{{
			DeliveryID:    1,
			StatusCode:    503,
			ReasonCode:    "export_data_plane_unavailable",
			Message:       "data plane unavailable",
			Retryable:     true,
			RetryAfterSec: intPtr(2),
		}},
	}}
	consumer := newTestNode(t, cp, dp, &recordingSink{})
	result, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Seen != 1 || result.Progressed != 0 || result.RetryAfterSec == nil || *result.RetryAfterSec != 2 {
		t.Fatalf("expected recoverable grant batch error with retry-after, got %+v", result)
	}
	if len(cp.rejects) != 0 || len(cp.ackRequests) != 0 {
		t.Fatalf("expected no terminal update for retryable grant error, acks=%+v rejects=%+v", cp.ackRequests, cp.rejects)
	}
}

func newTestNode(t *testing.T, cp ControlPlane, dp DataPlane, writer sink.Sink) *Node {
	t.Helper()
	return newTestNodeWithSpool(t, cp, dp, writer, 1024, 2048)
}

func newTestNodeWithSpool(
	t *testing.T,
	cp ControlPlane,
	dp DataPlane,
	writer sink.Sink,
	maxObjectSizeBytes int64,
	maxSpoolBytes int64,
) *Node {
	t.Helper()
	spooler, err := spool.New(t.TempDir(), maxObjectSizeBytes, maxSpoolBytes)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := pendingack.OpenInSpoolDir(spooler.RootDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		JournalBatchSize: config.DefaultJournalBatchSize, JournalMaxWaitMillis: config.DefaultJournalMaxWaitMillis,
		ControlPlaneURL:     "https://cp.example.com",
		DataPlaneURL:        "https://dp.example.com",
		ConsumerToken:       "token",
		FeedAlias:           "orders",
		DestinationAlias:    "warehouse-main",
		ConsumerAlias:       "consumer",
		Sink:                config.SinkFile,
		SpoolDir:            spooler.RootDir(),
		FileDir:             t.TempDir(),
		MaxObjectSizeBytes:  maxObjectSizeBytes,
		SpoolMaxBytes:       maxSpoolBytes,
		BatchSize:           10,
		DownloadConcurrency: 10,
		PollInterval:        time.Second,
		RetryAttempts:       1,
		RetryBackoff:        time.Millisecond,
		DrainTimeout:        time.Second,
		ControlPlaneTimeout: time.Second,
		DataPlaneTimeout:    time.Second,
		HTTPSinkTimeout:     time.Second,
	}
	consumer, err := New(cfg, cp, dp, writer, spooler, journal, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = consumer.Close() })
	return consumer
}

func testEnvelope(deliveryID int) api.DeliveryEnvelope {
	return api.DeliveryEnvelope{SourceIdentity: testSource,
		Delivery:         api.Delivery{ID: deliveryID, Status: "claimed", AttemptCount: 1},
		FeedAlias:        "orders",
		ConsumerAlias:    "consumer",
		DestinationAlias: "warehouse-main",
		DatasetName:      "orders.json",
		SizeBytes:        7,
		SHA256:           testSHA([]byte("payload")),
	}
}

func testGrant(payload []byte) api.DownloadGrant {
	return api.DownloadGrant{Format: api.FormatRaw, SourceIdentity: testSource,
		URL:               "https://dp.example.com/object",
		Headers:           map[string]string{},
		SizeBytes:         int64(len(payload)),
		SHA256:            testSHA(payload),
		SuggestedFilename: "orders.json",
	}
}

func testSHA(payload []byte) string {
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

type fakeCP struct {
	source          api.SourceIdentity
	discoveryErr    error
	requestSources  []api.InstallationID
	claimBatch      api.ClaimBatchResponse
	claimBatchErr   error
	ackBatch        api.AckBatchResponse
	ackBatchErr     error
	claimResponse   api.ClaimedDelivery
	claimBatchCalls int
	claimCalls      int
	ackRequests     []api.AckBatchItemRequest
	ackCalls        []ackCall
	rejects         []rejectCall
}

func (f *fakeCP) ClaimBatch(context.Context, api.InstallationID, string, string, int) (api.ClaimBatchResponse, error) {
	f.claimBatchCalls++
	if f.claimBatchErr != nil {
		return api.ClaimBatchResponse{}, f.claimBatchErr
	}
	return f.claimBatch, nil
}

func (f *fakeCP) Claim(_ context.Context, _ api.InstallationID, deliveryID int, _ string) (api.ClaimedDelivery, error) {
	f.claimCalls++
	if f.claimResponse.ClaimToken == "" {
		return api.ClaimedDelivery{Delivery: api.Delivery{ID: deliveryID}, ClaimToken: "claim"}, nil
	}
	return f.claimResponse, nil
}

func (f *fakeCP) Ack(_ context.Context, _ api.InstallationID, deliveryID int, _ string, claimToken string, externalRef *string) error {
	f.ackCalls = append(f.ackCalls, ackCall{
		DeliveryID:  deliveryID,
		ClaimToken:  claimToken,
		ExternalRef: externalRef,
	})
	return nil
}

func (f *fakeCP) AckBatch(_ context.Context, source api.InstallationID, _ string, items []api.AckBatchItemRequest) (api.AckBatchResponse, error) {
	f.requestSources = append(f.requestSources, source)
	if f.ackBatchErr != nil {
		return api.AckBatchResponse{}, f.ackBatchErr
	}
	f.ackRequests = append(f.ackRequests, items...)
	return f.ackBatch, nil
}

func (f *fakeCP) Reject(_ context.Context, _ api.InstallationID, deliveryID int, _ string, claimToken string, reason string) error {
	f.rejects = append(f.rejects, rejectCall{
		DeliveryID: deliveryID,
		ClaimToken: claimToken,
		Reason:     reason,
	})
	return nil
}

type fakeDP struct {
	grantBatch    api.DownloadGrantBatchResponse
	grantRequests []api.DownloadGrantBatchItemRequest
	payload       []byte
}

func (f *fakeDP) DownloadGrantsBatch(
	_ context.Context,
	_ api.InstallationID,
	_ string,
	items []api.DownloadGrantBatchItemRequest,
) (api.DownloadGrantBatchResponse, error) {
	f.grantRequests = items
	return f.grantBatch, nil
}

func (f *fakeDP) OpenGrant(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(f.payload)), nil
}

type recordingSink struct {
	writeCount int
}

func (s *recordingSink) Write(context.Context, api.DeliveryEnvelope, api.DownloadGrant, spool.Payload) (string, error) {
	s.writeCount++
	return "external-ref", nil
}

func (s *recordingSink) Close() error {
	return nil
}

type failingSink struct {
	err error
}

func (s failingSink) Write(context.Context, api.DeliveryEnvelope, api.DownloadGrant, spool.Payload) (string, error) {
	return "", s.err
}

func (s failingSink) Close() error { return nil }

type callbackSink struct {
	onWrite func()
}

func (s callbackSink) Write(context.Context, api.DeliveryEnvelope, api.DownloadGrant, spool.Payload) (string, error) {
	if s.onWrite != nil {
		s.onWrite()
	}
	return "external-ref", nil
}

func (s callbackSink) Close() error { return nil }

type recordingCallbackSink struct {
	writeCount int
	onWrite    func()
}

func (s *recordingCallbackSink) Write(context.Context, api.DeliveryEnvelope, api.DownloadGrant, spool.Payload) (string, error) {
	s.writeCount++
	if s.onWrite != nil {
		s.onWrite()
	}
	return "external-ref", nil
}

func (s *recordingCallbackSink) Close() error { return nil }

type ackCall struct {
	DeliveryID  int
	ClaimToken  string
	ExternalRef *string
}

type rejectCall struct {
	DeliveryID int
	ClaimToken string
	Reason     string
}

func intPtr(value int) *int { return &value }

func (f *fakeCP) Readiness(_ context.Context, feed, destination string) (api.ConsumerReadiness, error) {
	if f.discoveryErr != nil {
		return api.ConsumerReadiness{}, f.discoveryErr
	}
	source := f.source
	if source.InstallationID == "" {
		source = testSource
	}
	return api.ConsumerReadiness{SourceIdentity: source, Status: "ready", ConsumerAlias: "consumer", FeedAlias: feed, DestinationAlias: destination, SubscriptionActive: true}, nil
}

func TestSequentialDeliveriesReleaseSpoolCapacity(t *testing.T) {
	payload := []byte("payload")
	cp := &fakeCP{}
	dp := &fakeDP{payload: payload}
	writer := &recordingSink{}
	consumer := newTestNodeWithSpool(t, cp, dp, writer, 1024, int64(len(payload)))
	for id := 1; id <= 5; id++ {
		envelope := testEnvelope(id)
		cp.claimBatch = api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "claim"}}}
		cp.ackBatch = api.AckBatchResponse{Deliveries: []api.Delivery{{ID: envelope.Delivery.ID, Status: "acked"}}}
		dp.grantBatch = api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: id, Grant: testGrant(payload)}}}
		if _, err := consumer.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if writer.writeCount != 5 {
		t.Fatalf("spool blocked completed deliveries: %d", writer.writeCount)
	}
}

func (f *fakeCP) WaitForDeliveries(ctx context.Context, _ api.InstallationID, _, _ string, waitFor time.Duration) error {
	timer := time.NewTimer(waitFor)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

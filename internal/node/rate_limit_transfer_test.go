package node

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
)

type limitedTransferDataPlane struct {
	*fakeDP
	failures   int
	opened     int
	retryAfter int
	accepted   chan struct{}
}

func (d *limitedTransferDataPlane) OpenGrant(ctx context.Context, g api.DownloadGrant) (io.ReadCloser, error) {
	d.opened++
	if d.opened <= d.failures {
		return nil, client.APIError{StatusCode: http.StatusTooManyRequests, Retryable: true, RetryAfterSec: &d.retryAfter}
	}
	if d.opened == d.failures+1 {
		close(d.accepted)
	}
	return d.fakeDP.OpenGrant(ctx, g)
}
func limitedTransferNode(t *testing.T, expires time.Time, failures, after int) (*Node, *fakeCP, *limitedTransferDataPlane, *recordingSink) {
	t.Helper()
	payload := []byte("payload")
	envelope := testEnvelope(1)
	grant := testGrant(payload)
	grant.ExpiresAt = expires
	cp := &fakeCP{claimBatch: api.ClaimBatchResponse{Claims: []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "limited-claim"}}}, ackBatch: api.AckBatchResponse{Deliveries: []api.Delivery{{ID: 1, Status: "acked"}}}}
	dp := &limitedTransferDataPlane{fakeDP: &fakeDP{grantBatch: api.DownloadGrantBatchResponse{Grants: []api.DownloadGrantBatchItem{{DeliveryID: 1, Grant: grant}}}, payload: payload}, failures: failures, retryAfter: after, accepted: make(chan struct{})}
	writer := &recordingSink{}
	return newTestNode(t, cp, dp, writer), cp, dp, writer
}
func TestRateLimitedTransferRetainsClaimThroughRecovery(t *testing.T) {
	n, cp, dp, writer := limitedTransferNode(t, time.Now().Add(time.Minute), 2, 0)
	result, err := n.RunOnce(context.Background())
	if err != nil || result.Progressed != 1 {
		t.Fatalf("rate limited transfer not recovered: %+v %v", result, err)
	}
	if dp.opened != 3 || cp.claimBatchCalls != 1 || len(cp.ackRequests) != 1 || len(cp.rejects) != 0 || writer.writeCount != 1 {
		t.Fatalf("opens=%d claims=%d acks=%d rejects=%d sink=%d", dp.opened, cp.claimBatchCalls, len(cp.ackRequests), len(cp.rejects), writer.writeCount)
	}
	if count, err := n.journal.Count(); err != nil || count != 0 {
		t.Fatalf("journal=%d %v", count, err)
	}
}
func TestRateLimitedTransferDoesNotRetryPastGrantDeadline(t *testing.T) {
	n, cp, dp, writer := limitedTransferNode(t, time.Now().Add(100*time.Millisecond), 10, 1)
	_, err := n.RunOnce(context.Background())
	if err != nil || dp.opened != 1 || len(cp.ackRequests) != 0 || len(cp.rejects) != 0 || writer.writeCount != 0 {
		t.Fatalf("expired retry: opens=%d acks=%d rejects=%d sink=%d err=%v", dp.opened, len(cp.ackRequests), len(cp.rejects), writer.writeCount, err)
	}
}
func TestRateLimitedTransferDrainsAfterCancellation(t *testing.T) {
	n, cp, dp, writer := limitedTransferNode(t, time.Now().Add(time.Minute), 10, 10)
	n.cfg.DrainTimeout = 20 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := n.RunOnce(ctx)
	if time.Since(started) > time.Second || ctx.Err() == nil || err != nil || dp.opened != 1 || len(cp.ackRequests) != 0 || len(cp.rejects) != 0 || writer.writeCount != 0 {
		t.Fatalf("canceled transfer did not drain: opens=%d err=%v", dp.opened, err)
	}
}

type stopAfterLimitedAck struct {
	*fakeCP
	stop       context.CancelFunc
	accepted   <-chan struct{}
	earlyClaim bool
}

func (c *stopAfterLimitedAck) AckBatch(ctx context.Context, source api.InstallationID, destination string, items []api.AckBatchItemRequest) (api.AckBatchResponse, error) {
	response, err := c.fakeCP.AckBatch(ctx, source, destination, items)
	if err == nil {
		c.stop()
	}
	return response, err
}
func (c *stopAfterLimitedAck) ClaimBatch(ctx context.Context, source api.InstallationID, feed, destination string, limit int) (api.ClaimBatchResponse, error) {
	if c.fakeCP.claimBatchCalls > 0 {
		select {
		case <-c.accepted:
		default:
			c.earlyClaim = true
		}
		c.fakeCP.claimBatchCalls++
		return api.ClaimBatchResponse{}, nil
	}
	return c.fakeCP.ClaimBatch(ctx, source, feed, destination, limit)
}
func TestRateLimitedTransferKeepsItsPipelineCredit(t *testing.T) {
	n, cp, dp, writer := limitedTransferNode(t, time.Now().Add(time.Minute), 2, 0)
	n.cfg.DownloadConcurrency = 1
	n.cfg.BatchSize = 1
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	guard := &stopAfterLimitedAck{fakeCP: cp, stop: cancel, accepted: dp.accepted}
	n.cp = guard
	_ = n.RunForever(ctx)
	if guard.earlyClaim || dp.opened != 3 || len(cp.ackRequests) != 1 || writer.writeCount != 1 {
		t.Fatalf("credit lost during429: early=%v claims=%d opens=%d acks=%d sink=%d", guard.earlyClaim, cp.claimBatchCalls, dp.opened, len(cp.ackRequests), writer.writeCount)
	}
}

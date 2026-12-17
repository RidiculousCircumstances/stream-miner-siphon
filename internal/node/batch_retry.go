package node

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/batchstream"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
)

func retryableBatchFailure(err error) bool {
	if err == nil {
		return true
	}
	var remote client.APIError
	if errors.As(err, &remote) {
		return remote.Retryable
	}
	var network net.Error
	return errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}
func earliestBatchGrant(jobs []transfer) api.DownloadGrant {
	earliest := jobs[0].grant
	for _, job := range jobs {
		if job.grant.ExpiresAt.Before(earliest.ExpiresAt) {
			earliest = job.grant
		}
	}
	return earliest
}
func (n *Node) runBatch(ctx context.Context, jobs []transfer, completed chan<- claimResult, acks *ackQueue, credits chan struct{}) {
	var release sync.Once
	// Capture the original reservation, even if a failed attempt retries a subset.
	reserved := len(jobs)
	networkDone := func() { release.Do(func() { completed <- claimResult{streamDone: true, streamObjects: reserved} }) }
	defer networkDone()
	for attempt := 0; len(jobs) > 0; attempt++ {
		live := make([]transfer, 0, len(jobs))
		for _, job := range jobs {
			if !time.Now().Before(job.grant.ExpiresAt) {
				id := claimedDeliveryID(job.claim)
				n.logOperation("grant", "error", reasonExpired, id)
				after := defaultRetryAfterSec
				completed <- claimResult{deliveryID: id, retryAfterSec: &after}
			} else {
				live = append(live, job)
			}
		}
		jobs = live
		if len(jobs) == 0 {
			return
		}
		receiver, err := n.batchAttempt(ctx, jobs, completed, acks, credits, networkDone)
		retryJobs := []transfer{}
		failures := []claimResult{}
		for len(receiver.failed) > 0 {
			result := <-receiver.failed
			if err == nil || result.progressed || receiver.refused[result.deliveryID] || !retryableBatchFailure(err) {
				completed <- result
				continue
			}
			retryJobs = append(retryJobs, receiver.jobs[result.deliveryID])
			failures = append(failures, result)
		}
		if len(retryJobs) == 0 {
			return
		}
		if attempt+1 >= n.cfg.RetryAttempts || !n.waitDownloadRetry(ctx, earliestBatchGrant(retryJobs), nil) {
			for _, result := range failures {
				completed <- result
			}
			return
		}
		// Only unfinished objects retain their original claim/grant and credits.
		// Completed sink effects and their ACK journal are never replayed here.
		jobs = retryJobs
	}
}
func (n *Node) batchAttempt(ctx context.Context, jobs []transfer, completed chan<- claimResult, acks *ackQueue, credits chan struct{}, networkDone func()) (receiver *batchReceiver, attemptErr error) {
	receiver = &batchReceiver{node: n, rateLimits: map[string]int{}, ctx: ctx, jobs: map[int]transfer{}, writers: map[int]*io.PipeWriter{}, terminal: map[int]bool{}, refused: map[int]bool{}, failed: make(chan claimResult, len(jobs)), completed: completed, acks: acks, sinkCredits: credits}
	started := time.Now()
	openedAttempts := 0
	defer func() { n.logBatchAttempt(jobs, receiver, openedAttempts, started, attemptErr) }()

	expected := map[int]batchstream.Expected{}
	items := make([]api.BatchDownloadItem, 0, len(jobs))
	for _, job := range jobs {
		id := claimedDeliveryID(job.claim)
		receiver.jobs[id] = job
		expected[id] = batchstream.Expected{Size: job.grant.SizeBytes, SHA256: job.grant.SHA256}
		items = append(items, api.BatchDownloadItem{DeliveryID: id, Grant: job.grant})
	}
	earliest := earliestBatchGrant(jobs)
	var body io.ReadCloser
	var err error
	for attempt := 0; attempt < n.cfg.RetryAttempts; attempt++ {
		if !time.Now().Before(earliest.ExpiresAt) {
			err = api.ProtocolError{Message: "batch grant expired before download"}
			break
		}
		openedAttempts++
		body, err = n.dp.(batchPlane).OpenBatch(ctx, items)
		if err == nil {
			break
		}
		if !rateLimitedDownload(err) {
			break
		}
		var remote client.APIError
		errors.As(err, &remote)
		scope := remote.AdmissionScope
		if scope == "" {
			scope = "unspecified"
		}
		receiver.rateLimits[scope]++
		waiting := time.Now()
		if attempt+1 >= n.cfg.RetryAttempts || !n.waitDownloadRetry(ctx, earliest, apiRetryAfter(err)) {
			break
		}
		receiver.retryWait += time.Since(waiting)
	}
	if err != nil {
		receiver.Abort(err)
		return receiver, err
	}
	err = batchstream.Decode(body, expected, receiver)
	_ = body.Close()
	if err != nil {
		n.logOperation("download", "error", failureReason(err), 0)
	}
	if err == nil {
		networkDone()
	}
	receiver.readDuration = time.Since(started)
	sinkStarted := time.Now()
	receiver.wait.Wait()
	receiver.sinkTail = time.Since(sinkStarted)
	return receiver, err
}

package node

import (
	"context"
	"errors"
	"io"
	"net"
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
	defer func() { completed <- claimResult{streamDone: true} }()
	for attempt := 0; len(jobs) > 0; attempt++ {
		receiver, err := n.batchAttempt(ctx, jobs, completed, acks, credits)
		retryJobs := []transfer{}
		failures := []claimResult{}
		for len(receiver.failed) > 0 {
			result := <-receiver.failed
			if result.progressed || receiver.refused[result.deliveryID] || !retryableBatchFailure(err) {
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
func (n *Node) batchAttempt(ctx context.Context, jobs []transfer, completed chan<- claimResult, acks *ackQueue, credits chan struct{}) (receiver *batchReceiver, attemptErr error) {
	receiver = &batchReceiver{node: n, ctx: ctx, jobs: map[int]transfer{}, writers: map[int]*io.PipeWriter{}, terminal: map[int]bool{}, refused: map[int]bool{}, failed: make(chan claimResult, len(jobs)), completed: completed, acks: acks, sinkCredits: credits}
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
	openedAttempts++
	body, err := n.dp.(batchPlane).OpenBatch(ctx, items)
	for err != nil && rateLimitedDownload(err) && n.waitDownloadRetry(ctx, earliest, apiRetryAfter(err)) {
		openedAttempts++
		body, err = n.dp.(batchPlane).OpenBatch(ctx, items)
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
	receiver.wait.Wait()
	return receiver, err
}

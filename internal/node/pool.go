package node

import (
	"context"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

const maxDeliveryWait = 20 * time.Second

type transfer struct {
	source api.InstallationID
	claim  api.ClaimedDelivery
	grant  api.DownloadGrant
}

func (n *Node) RunOnce(ctx context.Context) (RunOnceResult, error) {
	source, pending, err := n.preparePoll(ctx, "", nil)
	if err != nil || source == "" || pending.Progressed > 0 || pending.RetryAfterSec != nil {
		return pending, err
	}
	capacity, err := n.batchDownloadCapacity(ctx, source)
	if err != nil {
		return pending, err
	}
	limit := min(n.cfg.BatchSize, n.cfg.DownloadConcurrency)
	if capacity > 0 {
		limit = min(n.cfg.BatchSize, n.cfg.PrefetchCount, capacity)
	}
	jobs, result := n.claimTransfers(ctx, source, limit)
	if result.fatal != nil {
		return result, result.fatal
	}
	if capacity > 0 {
		return n.runBatchOnce(ctx, source, jobs, result, capacity), nil
	}
	completed := make(chan claimResult, len(jobs))
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	acks := n.startAcks(work, source, completed)
	defer acks.close()
	for _, job := range jobs {
		go n.runTransfer(work, job, completed, acks)
	}
	return n.awaitTransfers(ctx, cancel, completed, len(jobs), result), nil
}

func (n *Node) runTransfer(ctx context.Context, job transfer, completed chan<- claimResult, acks *ackQueue) {
	result := n.processClaim(ctx, job.source, job.claim, job.grant)
	for result.retryDownload && n.waitDownloadRetry(ctx, job.grant, result.retryAfterSec) {
		result = n.processClaim(ctx, job.source, job.claim, job.grant)
	}
	result.deliveryID = claimedDeliveryID(job.claim)
	if result.ack != nil {
		completed <- claimResult{parked: true, deliveryID: result.deliveryID}
		acks.input <- result
		return
	}
	completed <- result
}

func (n *Node) awaitTransfers(ctx context.Context, cancel context.CancelFunc, completed <-chan claimResult, active int, result RunOnceResult) RunOnceResult {
	var deadline <-chan time.Time
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	done := ctx.Done()
	for active > 0 {
		select {
		case item := <-completed:
			if item.parked || item.streamDone {
				continue
			}
			active--
			if item.progressed {
				result.Progressed++
			}
			result.RetryAfterSec = maxRetryAfter(result.RetryAfterSec, item.retryAfterSec)
		case <-done:
			done = nil
			timer = time.NewTimer(n.cfg.DrainTimeout)
			deadline = timer.C
		case <-deadline:
			deadline = nil
			cancel()
			n.logOperation("download", "error", reasonDrainTimeout, 0)
		}
	}
	return result
}

func (n *Node) RunForever(ctx context.Context) error {
	pool := newTransferPool(n, ctx)
	defer pool.close(ctx)
	for ctx.Err() == nil {
		n.observeJournal()
		pool.schedule()
		timer := time.NewTimer(pool.delay())
		select {
		case <-ctx.Done():
			timer.Stop()
		case outcome := <-pool.claiming:
			timer.Stop()
			pool.claiming = nil
			if err := pool.admit(outcome); err != nil {
				pool.cancel()
				return err
			}
		case outcome := <-pool.granting:
			timer.Stop()
			pool.granting = nil
			pool.granted(outcome)
		case item := <-pool.completed:
			timer.Stop()
			pool.complete(item)
			for waiting := len(pool.completed); waiting > 0; waiting-- {
				pool.complete(<-pool.completed)
			}
		case err := <-pool.waitResult:
			timer.Stop()
			pool.waited(err)
		case <-timer.C:
		}
	}
	return ctx.Err()
}

func later(left, right time.Time) time.Time {
	if left.After(right) {
		return left
	}
	return right
}

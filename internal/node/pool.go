package node

import (
	"context"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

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
	jobs, result := n.claimTransfers(ctx, source, min(n.cfg.BatchSize, n.cfg.DownloadConcurrency))
	completed := make(chan claimResult, len(jobs))
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	for _, job := range jobs {
		go n.runTransfer(work, job, completed)
	}
	return n.awaitTransfers(ctx, cancel, completed, len(jobs), result), nil
}

func (n *Node) runTransfer(ctx context.Context, job transfer, completed chan<- claimResult) {
	result := n.processClaim(ctx, job.source, job.claim, job.grant)
	result.deliveryID = claimedDeliveryID(job.claim)
	if result.ack != nil {
		ack := n.ackCompletedBatch(ctx, job.source, []api.AckBatchItemRequest{*result.ack})
		result.retryAfterSec = maxRetryAfter(result.retryAfterSec, ack.RetryAfterSec)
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
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	completed := make(chan claimResult, n.cfg.DownloadConcurrency)
	active := 0
	activeIDs := make(map[int]bool)
	defer func() { n.awaitTransfers(ctx, cancel, completed, active, RunOnceResult{}) }()
	var source api.InstallationID
	nextPoll := time.Time{}
	backoffUntil := time.Time{}
	for ctx.Err() == nil {
		if active < n.cfg.DownloadConcurrency && !time.Now().Before(nextPoll) {
			identity, pending, err := n.preparePoll(ctx, source, activeIDs)
			if err != nil {
				cancel()
				return err
			}
			var result RunOnceResult
			if identity != "" {
				source = identity
				jobs, admitted := n.claimTransfers(ctx, source, min(n.cfg.BatchSize, n.cfg.DownloadConcurrency-active))
				result = admitted
				for _, job := range jobs {
					if activeIDs[claimedDeliveryID(job.claim)] {
						cancel()
						return api.ProtocolError{Message: "delivery was claimed again while its previous transfer remained active"}
					}
					active++
					activeIDs[claimedDeliveryID(job.claim)] = true
					go n.runTransfer(work, job, completed)
				}
			} else {
				result = pending
			}
			delay := retryAfterDuration(result.RetryAfterSec)
			if delay > 0 {
				delay = withJitter(delay)
				backoffUntil = later(backoffUntil, time.Now().Add(delay))
			} else if result.Seen == 0 {
				delay = n.cfg.PollInterval
			}
			nextPoll = later(time.Now().Add(delay), backoffUntil)
		}
		delay := time.Until(nextPoll)
		if active == n.cfg.DownloadConcurrency {
			delay = n.cfg.PollInterval
		}
		if delay < 0 {
			delay = 0
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
		case item := <-completed:
			timer.Stop()
			active--
			delete(activeIDs, item.deliveryID)
			// Transfer errors back off admission; successful ACKs immediately
			// release a slot even when another download is still running.
			if item.retryAfterSec != nil {
				backoffUntil = later(backoffUntil, time.Now().Add(withJitter(retryAfterDuration(item.retryAfterSec))))
				nextPoll = backoffUntil
			} else {
				nextPoll = backoffUntil
			}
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

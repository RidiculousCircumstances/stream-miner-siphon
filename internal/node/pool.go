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
	jobs, result := n.claimTransfers(ctx, source, min(n.cfg.BatchSize, n.cfg.DownloadConcurrency))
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
	result.deliveryID = claimedDeliveryID(job.claim)
	if result.ack != nil {
		completed <- claimResult{parked: true}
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
			if item.parked {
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
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	completed := make(chan claimResult, n.cfg.DownloadConcurrency)
	active, downloads := 0, 0
	var acks *ackQueue
	defer func() {
		if acks != nil {
			acks.close()
		}
	}()
	free := func() int {
		return min(n.cfg.DownloadConcurrency-downloads, n.cfg.DownloadConcurrency+ackBatchLimit-active)
	}
	activeIDs := make(map[int]bool)
	defer func() { n.awaitTransfers(ctx, cancel, completed, active, RunOnceResult{}) }()
	var source api.InstallationID
	nextPoll := time.Time{}
	backoffUntil := time.Time{}
	var waitResult <-chan error
	var waitCancel context.CancelFunc
	stopWait := func() {
		if waitResult != nil {
			waitCancel()
			<-waitResult
			waitResult = nil
		}
	}
	defer stopWait()
	account := func(item claimResult) {
		if item.parked {
			downloads--
			return
		}
		if item.ack == nil {
			downloads--
		}
		stopWait()
		active--
		delete(activeIDs, item.deliveryID)
		// Transfer errors back off admission; successful ACKs immediately
		// release a slot even when another download is still running.
		if item.retryAfterSec != nil {
			backoffUntil = later(backoffUntil, time.Now().Add(withJitter(retryAfterDuration(item.retryAfterSec))))
		}
		nextPoll = backoffUntil
	}
	for ctx.Err() == nil {
		if free() > 0 && !time.Now().Before(nextPoll) {
			stopWait()
			identity, pending, err := n.preparePoll(ctx, source, activeIDs)
			if err != nil {
				cancel()
				return err
			}
			var result RunOnceResult
			if identity != "" {
				source = identity
				if acks == nil {
					acks = n.startAcks(work, source, completed)
				}
				if pending.RetryAfterSec != nil {
					backoffUntil = later(backoffUntil, time.Now().Add(withJitter(retryAfterDuration(pending.RetryAfterSec))))
					nextPoll = backoffUntil
					continue
				}
				jobs, admitted := n.claimTransfers(ctx, source, min(n.cfg.BatchSize, free()))
				result = admitted
				for _, job := range jobs {
					if activeIDs[claimedDeliveryID(job.claim)] {
						cancel()
						return api.ProtocolError{Message: "delivery was claimed again while its previous transfer remained active"}
					}
					active++
					downloads++
					activeIDs[claimedDeliveryID(job.claim)] = true
					go n.runTransfer(work, job, completed, acks)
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
				if source != "" && !time.Now().Before(backoffUntil) {
					waitCtx, cancelWait := context.WithCancel(ctx)
					waitCancel = cancelWait
					resultCh := make(chan error, 1)
					waitResult = resultCh
					go func(source api.InstallationID) {
						resultCh <- n.cp.WaitForDeliveries(waitCtx, source, n.cfg.FeedAlias,
							n.cfg.DestinationAlias, min(n.cfg.PollInterval, maxDeliveryWait))
					}(source)
				}
			}
			nextPoll = later(time.Now().Add(delay), backoffUntil)
		}
		delay := time.Until(nextPoll)
		if free() == 0 {
			delay = n.cfg.PollInterval
		}
		if delay < 0 {
			delay = 0
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
		case err := <-waitResult:
			timer.Stop()
			waitCancel()
			waitResult = nil
			if err == nil {
				nextPoll = backoffUntil
			} else {
				n.logOperation("wait", "error", failureReason(err), 0)
				if delay := retryAfterDuration(apiRetryAfter(err)); delay > 0 {
					backoffUntil = later(backoffUntil, time.Now().Add(withJitter(delay)))
					nextPoll = later(nextPoll, backoffUntil)
				}
			}
		case item := <-completed:
			timer.Stop()
			account(item)
			// Refill all slots released while claim/grant HTTP was in flight.
			for waiting := len(completed); waiting > 0; waiting-- {
				account(<-completed)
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

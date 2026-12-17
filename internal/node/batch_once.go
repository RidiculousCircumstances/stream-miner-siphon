package node

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

func (n *Node) runBatchOnce(ctx context.Context, source api.InstallationID, jobs []transfer, result RunOnceResult, capacity int) RunOnceResult {
	pool := newTransferPool(n, ctx)
	defer pool.close(ctx)
	pool.batch = true
	pool.objectLimit = capacity
	pool.negotiated = true
	pool.source = source
	pool.acks = n.startAcks(pool.work, source, pool.completed)
	pool.ready = jobs
	pool.pending = len(jobs)
	pool.active = len(jobs)
	for _, job := range jobs {
		pool.activeIDs[claimedDeliveryID(job.claim)] = true
	}
	for pool.active > 0 {
		pool.dispatchReady()
		select {
		case item := <-pool.completed:
			pool.complete(item)
			if !item.parked && !item.streamDone && item.progressed {
				result.Progressed++
			}
		case <-ctx.Done():
			return result
		}
	}
	return result
}

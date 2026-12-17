package node

import (
	"context"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

const (
	ackBatchLimit = 32
	ackDelay      = 15 * time.Millisecond
)

// One queue belongs to one poll loop and its pinned installation. A transfer
// retains its active ID until the batch response has been reconciled.
type ackQueue struct {
	input chan claimResult
	done  chan struct{}
}

func (n *Node) startAcks(ctx context.Context, source api.InstallationID, completed chan<- claimResult) *ackQueue {
	q := &ackQueue{make(chan claimResult, ackBatchLimit), make(chan struct{})}
	go func() {
		defer close(q.done)
		for first := range q.input {
			items := []claimResult{first}
			timer := time.NewTimer(ackDelay)
		collect:
			for len(items) < ackBatchLimit {
				select {
				case next, ok := <-q.input:
					if !ok {
						break collect
					}
					items = append(items, next)
				case <-timer.C:
					break collect
				case <-ctx.Done():
					break collect
				}
			}
			timer.Stop()
			requests := make([]api.AckBatchItemRequest, len(items))
			for i, item := range items {
				requests[i] = *item.ack
			}
			result := n.ackCompletedBatch(ctx, source, requests)
			for _, item := range items {
				item.acked = result.accepted[item.deliveryID]
				item.retryAfterSec = maxRetryAfter(item.retryAfterSec, result.RetryAfterSec)
				completed <- item
			}
		}
	}()
	return q
}

func (q *ackQueue) close() {
	close(q.input)
	<-q.done
}

func validAckResponse(requests []api.AckBatchItemRequest, batch api.AckBatchResponse) bool {
	pending := make(map[int]bool, len(requests))
	for _, item := range requests {
		pending[item.DeliveryID] = true
	}
	if len(pending) != len(requests) {
		return false
	}
	for _, d := range batch.Deliveries {
		if !pending[d.ID] || d.Status != "acked" {
			return false
		}
		delete(pending, d.ID)
	}
	for _, e := range batch.Errors {
		if !pending[e.DeliveryID] {
			return false
		}
		delete(pending, e.DeliveryID)
	}
	return len(pending) == 0
}

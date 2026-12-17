package node

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"sync"
	"time"
)

type transferPool struct {
	batch, negotiated           bool
	refreshDiscovery            bool
	partialAvailability         bool
	streams                     int
	objectLimit, networkObjects int
	ready                       []transfer
	objectBytes                 map[int]int64
	downloadBytes               int64
	sinkCredits                 chan struct{}
	batchWait                   sync.WaitGroup
	node                        *Node
	work                        context.Context
	cancel                      context.CancelFunc
	admission                   context.Context
	cancelAdmission             context.CancelFunc
	completed                   chan claimResult
	claiming                    chan admissionResult
	granting                    chan grantAdmission
	awaitingGrants              [][]api.ClaimedDelivery
	activeIDs                   map[int]bool
	active, downloads, pending  int
	source                      api.InstallationID
	acks                        *ackQueue
	nextPoll, backoffUntil      time.Time
	queueEmpty                  bool
	waitResult                  chan error
	waitCancel                  context.CancelFunc
}

func newTransferPool(n *Node, ctx context.Context) *transferPool {
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	admission, cancelAdmission := context.WithCancel(ctx)
	return &transferPool{node: n, work: work, cancel: cancel, admission: admission, cancelAdmission: cancelAdmission, completed: make(chan claimResult, n.cfg.DownloadConcurrency), activeIDs: make(map[int]bool), objectBytes: make(map[int]int64), sinkCredits: make(chan struct{}, n.cfg.DownloadConcurrency)}
}

func (p *transferPool) free() int {
	if !p.negotiated && p.node.cfg.DownloadBatchSize > 0 {
		return min(p.node.cfg.DownloadConcurrency-p.downloads-p.pending, p.node.cfg.PrefetchCount-p.active)
	}
	if p.batch {
		return p.workLimit() - p.active
	}
	return min(p.node.cfg.DownloadConcurrency-p.downloads-p.pending, p.node.cfg.DownloadConcurrency+ackBatchLimit-p.active)
}

func (p *transferPool) schedule() {
	p.dispatchReady()
	if p.granting == nil && len(p.awaitingGrants) > 0 && p.canGrant() && !time.Now().Before(p.backoffUntil) {
		var claims []api.ClaimedDelivery
		if p.batch {
			claims = p.takeReadyClaims()
		} else {
			claims = p.awaitingGrants[0]
			p.awaitingGrants = p.awaitingGrants[1:]
		}
		p.granting = p.node.startGrants(p.admission, p.source, claims)
	}
	if p.claiming == nil && p.canClaim() && !time.Now().Before(p.nextPoll) {
		p.stopWait()
		p.claiming = p.node.startAdmission(p.admission, p.source, p.activeIDs, min(p.node.cfg.BatchSize, p.free()), p.source == "" || p.queueEmpty || p.refreshDiscovery)
	}
}

func (p *transferPool) admit(outcome admissionResult) error {
	if outcome.err != nil {
		return outcome.err
	}
	if outcome.source != "" {
		if !p.negotiated {
			p.objectLimit = outcome.capacity
			p.batch = outcome.capacity > 0
			p.negotiated = true
		}
		p.source = outcome.source
		if p.acks == nil {
			p.acks = p.node.startAcks(p.work, p.source, p.completed)
		}
		for _, claim := range outcome.claims {
			id := claimedDeliveryID(claim)
			if p.activeIDs[id] {
				return api.ProtocolError{Message: "delivery was claimed again while its previous transfer remained active"}
			}
			p.activeIDs[id] = true
			p.active++
			p.pending++
		}
		if len(outcome.claims) > 0 {
			p.awaitingGrants = append(p.awaitingGrants, outcome.claims)
		}
	}
	p.refreshDiscovery = false
	p.partialAvailability = outcome.result.Seen > 0 && outcome.requested > 0 && outcome.result.Seen < outcome.requested
	p.queueEmpty = outcome.result.Seen == 0 || p.partialAvailability
	p.backoff(outcome.result.RetryAfterSec)
	if p.queueEmpty {
		p.nextPoll = later(p.backoffUntil, time.Now().Add(p.node.cfg.PollInterval))
		if p.source != "" && !time.Now().Before(p.backoffUntil) {
			p.startWait()
		}
	}
	return nil
}

func (p *transferPool) granted(outcome grantAdmission) {
	accepted := make(map[int]bool, len(outcome.jobs))
	for _, job := range outcome.jobs {
		accepted[claimedDeliveryID(job.claim)] = true
		if p.batch {
			p.ready = append(p.ready, job)
		} else {
			p.pending--
			p.downloads++
			go p.node.runTransfer(p.work, job, p.completed, p.acks)
		}
	}
	for _, claim := range outcome.claims {
		id := claimedDeliveryID(claim)
		if !accepted[id] {
			delete(p.activeIDs, id)
			p.active--
			p.pending--
		}
	}
	p.backoff(outcome.result.RetryAfterSec)
}

func (p *transferPool) complete(item claimResult) {
	if item.streamDone {
		p.streams--
		p.networkObjects -= item.streamObjects
		return
	}
	if item.parked {
		if p.batch {
			p.releaseBody(item.deliveryID)
		}
		p.downloads--
		return
	}
	if item.ack == nil {
		if p.batch {
			p.releaseBody(item.deliveryID)
		}
		p.downloads--
	}
	p.active--
	delete(p.activeIDs, item.deliveryID)
	if item.acked && p.partialAvailability {
		p.queueEmpty = false
		p.partialAvailability = false
	}
	p.backoff(item.retryAfterSec)
}

func (p *transferPool) backoff(after *int) {
	if after != nil {
		p.refreshDiscovery = true
		p.backoffUntil = later(p.backoffUntil, time.Now().Add(withJitter(retryAfterDuration(after))))
	}
	if !p.queueEmpty {
		p.nextPoll = p.backoffUntil
	} else {
		p.nextPoll = later(p.nextPoll, p.backoffUntil)
	}
}

func (p *transferPool) delay() time.Duration {
	delay := p.node.cfg.PollInterval
	if p.claiming == nil && p.canClaim() {
		delay = min(delay, max(0, time.Until(p.nextPoll)))
	}
	if p.granting == nil && len(p.awaitingGrants) > 0 && p.canGrant() {
		delay = min(delay, max(0, time.Until(p.backoffUntil)))
	}
	return delay
}

func (p *transferPool) startWait() {
	p.stopWait()
	ctx, cancel := context.WithCancel(p.admission)
	p.waitCancel = cancel
	result := make(chan error, 1)
	p.waitResult = result
	source := p.source
	go func() {
		result <- p.node.cp.WaitForDeliveries(ctx, source, p.node.cfg.FeedAlias, p.node.cfg.DestinationAlias, min(p.node.cfg.PollInterval, maxDeliveryWait))
	}()
}

func (p *transferPool) stopWait() {
	if p.waitResult != nil {
		p.waitCancel()
		<-p.waitResult
		p.waitResult = nil
	}
}

func (p *transferPool) waited(err error) {
	p.waitCancel()
	p.waitResult = nil
	if err == nil {
		p.refreshDiscovery = true
		p.queueEmpty = false
		p.nextPoll = p.backoffUntil
		return
	}
	p.node.logOperation("wait", "error", failureReason(err), 0)
	p.backoff(apiRetryAfter(err))
}

func (p *transferPool) close(ctx context.Context) {
	p.cancelAdmission()
	p.stopWait()
	if p.claiming != nil {
		<-p.claiming
	}
	if p.granting != nil {
		<-p.granting
	}
	p.node.awaitTransfers(ctx, p.cancel, p.completed, p.active-p.pending, RunOnceResult{})
	p.cancel()
	p.batchWait.Wait()
	if p.acks != nil {
		p.acks.close()
	}
	p.cancel()
}

func (p *transferPool) canGrant() bool {
	return !p.batch || (len(p.ready) == 0 && len(p.awaitingGrants) > 0 && p.grantLimit(p.awaitingGrants[0]) > 0)
}

func (p *transferPool) workLimit() int {
	// Room for a bounded completed group prevents fragmenting every refill into
	// singleton claims when one sink/ACK finishes ahead of its peers.
	return min(p.node.cfg.PrefetchCount, p.objectLimit+min(p.objectLimit, max(p.node.cfg.DownloadConcurrency, p.node.cfg.DownloadBatchSize)))
}
func (p *transferPool) canClaim() bool {
	if !p.batch {
		return p.free() > 0
	}
	return p.free() >= min(p.node.cfg.BatchSize, p.workLimit()) && p.downloadBytes < min(p.node.cfg.PrefetchBytes, p.node.cfg.SpoolMaxBytes)
}

// At most one compatible ready group may have a grant ahead of network work.
// It owns bounded client capacity, never server credits, and removes a Grant
// round trip from the refill path without building an expiring prefetch queue.
func (p *transferPool) grantLimit(claims []api.ClaimedDelivery) int {
	limit := min(len(claims), p.objectLimit, p.node.cfg.BatchSize)
	available := min(p.node.cfg.PrefetchBytes, p.node.cfg.SpoolMaxBytes) - p.downloadBytes
	var bytes int64
	count := 0
	for count < limit {
		envelope := claims[count].Envelope
		if envelope == nil {
			return count + 1
		} // Normal validation reports the malformed item.
		if envelope.SizeBytes < 0 {
			return count + 1
		}
		if envelope.SizeBytes > available-bytes {
			if count == 0 && p.downloads == 0 {
				return 1
			} // Existing bounded oversized path.
			break
		}
		bytes += envelope.SizeBytes
		count++
	}
	return count
}

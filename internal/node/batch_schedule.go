package node

import (
	"context"
	"fmt"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/batchstream"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

func (n *Node) batchDownloadCapacity(ctx context.Context, source api.InstallationID) (int, error) {
	if n.cfg.DownloadBatchSize <= 0 {
		return 0, nil
	}
	plane, ok := n.dp.(batchPlane)
	if !ok {
		return 0, fmt.Errorf("configured batch download requires a capable data plane client")
	}
	capacity, err := plane.BatchCapacity(ctx, source)
	if err != nil {
		return 0, err
	}
	_, spooled := n.sink.(sink.Spooled)
	if capacity.Version != batchstream.Version {
		return 0, api.ProtocolError{Message: "unsupported batch completion contract"}
	}
	if !spooled {
		return 0, nil
	}
	if capacity.Objects <= 0 || capacity.Objects > batchstream.MaxItems {
		return 0, api.ProtocolError{Message: "invalid data plane object budget"}
	}
	return capacity.Objects, nil
}
func (p *transferPool) dispatchReady() {
	if !p.batch || time.Now().Before(p.backoffUntil) {
		return
	}
	for len(p.ready) > 0 && p.streams < p.node.cfg.DownloadConcurrency && p.networkObjects < p.objectLimit {
		count := 0
		var bytes int64
		budget := min(p.node.cfg.PrefetchBytes, p.node.cfg.SpoolMaxBytes) - p.downloadBytes
		first := p.ready[0].grant
		legacy := first.Format != api.FormatRaw || first.SizeBytes > batchstream.MaxBytes
		if legacy {
			// Existing large/directory reads retain their own object/spool bounds and
			// run alone; their body is never charged as a small batch reservation.
			if p.downloads > 0 || p.streams > 0 {
				return
			}
			count = 1
			bytes = first.SizeBytes
		} else {
			for count < len(p.ready) && count < p.node.cfg.DownloadBatchSize && count < p.objectLimit-p.networkObjects {
				if !sameClaimRoute(p.ready[0].claim, p.ready[count].claim) {
					break
				}
				grant := p.ready[count].grant
				if grant.Format != api.FormatRaw || grant.SizeBytes < 0 || grant.SizeBytes > batchstream.MaxBytes || bytes+grant.SizeBytes > batchstream.MaxBytes || bytes+grant.SizeBytes > budget {
					break
				}
				bytes += grant.SizeBytes
				count++
			}
			if count == 0 {
				// One oversized object uses the established bounded single-object path.
				if p.downloads > 0 || p.streams > 0 {
					return
				}
				count = 1
				bytes = first.SizeBytes
				legacy = true
			}
		}
		jobs := append([]transfer(nil), p.ready[:count]...)
		p.ready = p.ready[count:]
		p.pending -= count
		p.downloads += count
		p.streams++
		p.networkObjects += count
		p.downloadBytes += bytes
		for _, job := range jobs {
			p.objectBytes[claimedDeliveryID(job.claim)] = job.grant.SizeBytes
		}
		p.node.logger.Info("siphon_admission", "active_objects", p.active, "network_objects", p.networkObjects,
			"body_bytes", p.downloadBytes, "object_limit", p.objectLimit, "group_objects", count)
		p.batchWait.Add(1)
		go func() {
			defer p.batchWait.Done()
			if legacy {
				p.node.runTransfer(p.work, jobs[0], p.completed, p.acks)
				p.completed <- claimResult{streamDone: true, streamObjects: 1}
			} else {
				p.node.runBatch(p.work, jobs, p.completed, p.acks, p.sinkCredits)
			}
		}()
		if legacy {
			return
		}
	}
}
func (p *transferPool) releaseBody(id int) {
	p.downloadBytes -= p.objectBytes[id]
	delete(p.objectBytes, id)
}

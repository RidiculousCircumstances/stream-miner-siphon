package node

import (
	"context"
	"fmt"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/batchstream"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

func (n *Node) batchDownloadEnabled(ctx context.Context, source api.InstallationID) (bool, error) {
	if n.cfg.DownloadBatchSize <= 0 {
		return false, nil
	}
	plane, ok := n.dp.(batchPlane)
	if !ok {
		return false, fmt.Errorf("configured batch download requires a capable data plane client")
	}
	version, err := plane.BatchVersion(ctx, source)
	if err != nil {
		return false, err
	}
	_, spooled := n.sink.(sink.Spooled)
	return version == 1 && spooled, nil
}
func (p *transferPool) negotiateBatch(source api.InstallationID) error {
	if p.negotiated {
		return nil
	}
	enabled, err := p.node.batchDownloadEnabled(p.admission, source)
	if err != nil {
		return err
	}
	p.negotiated = true
	p.batch = enabled
	return nil
}
func (p *transferPool) dispatchReady() {
	if !p.batch || time.Now().Before(p.backoffUntil) {
		return
	}
	for len(p.ready) > 0 && p.streams < p.node.cfg.DownloadConcurrency {
		count := 0
		var bytes int64
		budget := p.node.cfg.PrefetchBytes - p.downloadBytes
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
			for count < len(p.ready) && count < p.node.cfg.DownloadBatchSize {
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
		p.downloadBytes += bytes
		for _, job := range jobs {
			p.objectBytes[claimedDeliveryID(job.claim)] = job.grant.SizeBytes
		}
		p.batchWait.Add(1)
		go func() {
			defer p.batchWait.Done()
			if legacy {
				p.node.runTransfer(p.work, jobs[0], p.completed, p.acks)
				p.completed <- claimResult{streamDone: true}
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

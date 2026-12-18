package node

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"math"
	"time"
)

func (n *Node) observeJournal() {
	if !n.lastJournalSample.IsZero() && time.Since(n.lastJournalSample) < time.Second {
		return
	}
	n.lastJournalSample = time.Now()
	n.logger.Info("siphon_journal", "journal", n.journal.Snapshot())
}
func (n *Node) deleteAccepted(ctx context.Context, source api.InstallationID, requests []api.AckBatchItemRequest, deliveries []api.Delivery) map[int]bool {
	requested := make(map[int]api.AckBatchItemRequest, len(requests))
	for _, r := range requests {
		requested[r.DeliveryID] = r
	}
	confirmed := make([]pendingack.Acknowledged, 0, len(deliveries))
	for _, d := range deliveries {
		r := requested[d.ID]
		confirmed = append(confirmed, pendingack.Acknowledged{InstallationID: source, DeliveryID: d.ID, ClaimToken: r.ClaimToken, DestinationAlias: n.cfg.DestinationAlias})
	}
	errors := n.journal.DeleteAcknowledged(ctx, confirmed)
	accepted := make(map[int]bool, len(confirmed))
	for i, r := range confirmed {
		if errors[i] != nil {
			n.logOperation("ack", "error", failureReason(errors[i]), r.DeliveryID)
			continue
		}
		n.logOperation("ack", "success", "", r.DeliveryID)
		accepted[r.DeliveryID] = true
	}
	return accepted
}

// Reserve bounded in-flight body writes even when a legacy transfer has no
// batch prefetch gate. Directory expansion does not consume the payload spool.
func admissionBodyBudget(c config.Config) int64 {
	if c.DownloadBatchSize > 0 && c.Sink != config.SinkDirectory {
		return min(c.PrefetchBytes, c.SpoolMaxBytes)
	}
	slots := int64(max(c.DownloadConcurrency, 1))
	body := int64(math.MaxInt64)
	if c.MaxObjectSizeBytes <= math.MaxInt64/slots {
		body = c.MaxObjectSizeBytes * slots
	}
	if c.Sink != config.SinkDirectory {
		body = min(body, c.SpoolMaxBytes)
	}
	return body
}

package node

import (
	"context"
	"errors"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
)

// A lost grant reply may be retried only for the same claims and within their
// earliest deadline. The CP remains authoritative for every retry.
func (n *Node) grantBatchWithRetry(ctx context.Context, source api.InstallationID, claims []api.ClaimedDelivery, items []api.DownloadGrantBatchItemRequest) (api.DownloadGrantBatchResponse, error) {
	deadline := time.Now().Add(n.cfg.DataPlaneTimeout)
	for _, claim := range claims {
		delivery := claim.Delivery
		if claim.Envelope != nil {
			delivery = claim.Envelope.Delivery
		}
		if delivery.ClaimedUntil != nil && delivery.ClaimedUntil.Before(deadline) {
			deadline = *delivery.ClaimedUntil
		}
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	var result api.DownloadGrantBatchResponse
	var err error
	for attempt := 0; attempt < n.cfg.RetryAttempts; attempt++ {
		result, err = n.dp.DownloadGrantsBatch(ctx, source, n.cfg.DestinationAlias, items)
		if err == nil {
			return result, nil
		}
		var remote client.APIError
		if errors.As(err, &remote) {
			n.logger.Warn("siphon_grant_retry", "http_status", remote.StatusCode, "reason_code", remote.ReasonCode, "attempt", attempt+1)
		}
		if !retryable(err) || attempt+1 >= n.cfg.RetryAttempts || !n.waitDownloadRetry(ctx, api.DownloadGrant{ExpiresAt: deadline}, apiRetryAfter(err)) {
			break
		}
	}
	return result, err
}

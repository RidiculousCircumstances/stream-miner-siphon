package node

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
)

func rateLimitedDownload(err error) bool {
	var apiError client.APIError
	return errors.As(err, &apiError) && apiError.StatusCode == http.StatusTooManyRequests && apiError.Retryable
}

func (n *Node) waitDownloadRetry(ctx context.Context, grant api.DownloadGrant, after *int) bool {
	delay := withJitter(max(n.cfg.RetryBackoff, retryAfterDuration(after)))
	if !time.Now().Add(delay).Before(grant.ExpiresAt) {
		return false
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return time.Now().Before(grant.ExpiresAt) && ctx.Err() == nil
	}
}

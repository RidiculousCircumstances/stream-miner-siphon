package node

import (
	"context"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
)

type grantFailurePlane struct {
	poolDataPlane
	status   int
	requests [][]api.DownloadGrantBatchItemRequest
}

func (p *grantFailurePlane) DownloadGrantsBatch(ctx context.Context, source api.InstallationID, dest string, items []api.DownloadGrantBatchItemRequest) (api.DownloadGrantBatchResponse, error) {
	if err := ctx.Err(); err != nil {
		return api.DownloadGrantBatchResponse{}, err
	}
	p.requests = append(p.requests, append([]api.DownloadGrantBatchItemRequest(nil), items...))
	if len(p.requests) == 1 {
		return api.DownloadGrantBatchResponse{}, client.APIError{StatusCode: p.status, Retryable: p.status == 429 || p.status >= 500}
	}
	return p.poolDataPlane.DownloadGrantsBatch(ctx, source, dest, items)
}
func TestGrantRetryPreservesExactClaimsAndStopsOnDenial(t *testing.T) {
	for _, status := range []int{429, 503, 410} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			dp := &grantFailurePlane{poolDataPlane: poolDataPlane{grant: testGrant([]byte("body"))}, status: status}
			n := newTestNode(t, &fakeCP{}, dp, &recordingSink{})
			n.cfg.RetryAttempts = 3
			n.cfg.DataPlaneTimeout = 3 * time.Second
			claim := api.ClaimedDelivery{Delivery: api.Delivery{ID: 1}, ClaimToken: "same-claim"}
			items := []api.DownloadGrantBatchItemRequest{{DeliveryID: 1, ClaimToken: claim.ClaimToken}}
			response, err := n.grantBatchWithRetry(context.Background(), testInstallation, []api.ClaimedDelivery{claim}, items)
			if status == 410 {
				if err == nil || len(dp.requests) != 1 {
					t.Fatal("denied grant retried")
				}
				return
			}
			if err != nil || len(response.Grants) != 1 || len(dp.requests) != 2 || !reflect.DeepEqual(dp.requests[0], dp.requests[1]) {
				t.Fatalf("grant reconciliation failed: %v", err)
			}
		})
	}
}
func TestGrantRetryCannotOutliveEnvelopeClaim(t *testing.T) {
	dp := &grantFailurePlane{status: 503}
	n := newTestNode(t, &fakeCP{}, dp, &recordingSink{})
	n.cfg.RetryAttempts = 3
	expired := time.Now().Add(-time.Second)
	envelope := testEnvelope(1)
	envelope.Delivery.ClaimedUntil = &expired
	_, err := n.grantBatchWithRetry(context.Background(), testInstallation, []api.ClaimedDelivery{{Envelope: &envelope, ClaimToken: "expired"}}, []api.DownloadGrantBatchItemRequest{{DeliveryID: 1, ClaimToken: "expired"}})
	if err == nil || len(dp.requests) != 0 {
		t.Fatal("expired envelope reached grant IO")
	}
}

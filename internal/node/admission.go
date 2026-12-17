package node

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

type admissionResult struct {
	source   api.InstallationID
	capacity int
	claims   []api.ClaimedDelivery
	result   RunOnceResult
	err      error
}

// Only one bounded admission runs for a pool. Recovery sees a snapshot of all
// owned transfers, while the pool keeps processing transfer and ACK outcomes.
func (n *Node) startAdmission(ctx context.Context, expected api.InstallationID, active map[int]bool, limit int) chan admissionResult {
	snapshot := make(map[int]bool, len(active))
	for id, owned := range active {
		snapshot[id] = owned
	}
	admitted := make(chan admissionResult, 1)
	go func() {
		identity, pending, err := n.preparePoll(ctx, expected, snapshot)
		output := admissionResult{source: identity, result: pending, err: err}
		if err == nil && identity != "" && pending.RetryAfterSec == nil {
			if expected == "" {
				output.capacity, output.err = n.batchDownloadCapacity(ctx, identity)
				if output.err != nil {
					admitted <- output
					return
				}
				if output.capacity > 0 {
					limit = min(limit, output.capacity)
				}
			}
			output.claims, output.result = n.claimDeliveries(ctx, identity, limit)
		}
		admitted <- output
	}()
	return admitted
}

type grantAdmission struct {
	claims []api.ClaimedDelivery
	jobs   []transfer
	result RunOnceResult
}

func (n *Node) startGrants(ctx context.Context, source api.InstallationID, claims []api.ClaimedDelivery) chan grantAdmission {
	result := make(chan grantAdmission, 1)
	go func() {
		jobs, outcome := n.grantTransfers(ctx, source, claims)
		result <- grantAdmission{claims: claims, jobs: jobs, result: outcome}
	}()
	return result
}

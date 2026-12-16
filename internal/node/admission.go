package node

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

type admissionResult struct {
	source api.InstallationID
	jobs   []transfer
	result RunOnceResult
	err    error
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
			output.jobs, output.result = n.claimTransfers(ctx, identity, limit)
		}
		admitted <- output
	}()
	return admitted
}

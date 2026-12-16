package node

import "github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"

func validGrantBatch(requests []api.DownloadGrantBatchItemRequest, batch api.DownloadGrantBatchResponse) bool {
	pending := make(map[int]bool, len(requests))
	for _, request := range requests {
		if request.DeliveryID <= 0 || pending[request.DeliveryID] {
			return false
		}
		pending[request.DeliveryID] = true
	}
	for _, grant := range batch.Grants {
		if !pending[grant.DeliveryID] {
			return false
		}
		delete(pending, grant.DeliveryID)
	}
	for _, failure := range batch.Errors {
		if !pending[failure.DeliveryID] {
			return false
		}
		delete(pending, failure.DeliveryID)
	}
	return len(pending) == 0
}

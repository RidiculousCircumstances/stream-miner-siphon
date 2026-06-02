package idempotency

import (
	"fmt"

	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/api"
)

const Prefix = "stream-miner:export"

func Key(envelope api.DeliveryEnvelope) string {
	return fmt.Sprintf("%s:%s:%s:%d", Prefix, envelope.FeedAlias, envelope.DestinationAlias, envelope.Delivery.ID)
}

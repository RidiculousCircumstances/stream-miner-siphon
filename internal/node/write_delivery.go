package node

import (
	"context"
	"fmt"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

func (n *Node) writeDelivery(ctx context.Context, envelope api.DeliveryEnvelope, grant api.DownloadGrant, begin func() error) (string, error) {
	switch writer := n.sink.(type) {
	case sink.Streaming:
		if err := begin(); err != nil {
			return "", err
		}
		return n.retryString(ctx, "sink_write", func() (string, error) { return writer.WriteStream(ctx, envelope, grant, n.dp.OpenGrant) })
	case sink.Spooled:
		downloaded, err := retry(ctx, n.cfg.RetryAttempts, n.cfg.RetryBackoff, func() (spool.Payload, error) {
			return n.spool.Download(ctx, envelope.Delivery.ID, grant, n.dp.OpenGrant)
		}, func(err error) { n.logOperation("download", "error", failureReason(err), envelope.Delivery.ID) })
		if err != nil {
			return "", err
		}
		defer func() {
			if err := n.spool.Cleanup(&downloaded); err != nil {
				n.logger.Error("export payload cleanup failed")
			}
		}()
		n.logOperation("download", "success", "", envelope.Delivery.ID)
		if err := begin(); err != nil {
			return "", err
		}
		return n.retryString(ctx, "sink_write", func() (string, error) { return writer.Write(ctx, envelope, grant, downloaded) })
	default:
		return "", fmt.Errorf("unsupported export sink implementation")
	}
}

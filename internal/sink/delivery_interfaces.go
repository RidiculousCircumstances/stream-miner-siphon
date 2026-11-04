package sink

import (
	"context"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
	"io"
)

type OpenGrant func(context.Context, api.DownloadGrant) (io.ReadCloser, error)

type Streaming interface {
	Sink
	WriteStream(context.Context, api.DeliveryEnvelope, api.DownloadGrant, OpenGrant) (string, error)
}

type Spooled interface {
	Sink
	Write(context.Context, api.DeliveryEnvelope, api.DownloadGrant, spool.Payload) (string, error)
}

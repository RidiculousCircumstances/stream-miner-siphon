package node

import (
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/batchstream"
)

const batchObservationEvent = "siphon_download_batch"

func (n *Node) logBatchAttempt(jobs []transfer, receiver *batchReceiver, openedAttempts int, started time.Time, err error) {
	var requestedBytes int64
	for _, job := range jobs {
		requestedBytes += job.grant.SizeBytes
	}
	attrs := []any{
		"framing", batchstream.Magic,
		"requested_objects", len(jobs), "requested_bytes", requestedBytes,
		"open_attempts", openedAttempts, "rate_limits", receiver.rateLimits,
		"retry_wait_ms", float64(receiver.retryWait.Microseconds()) / 1000,
		"read_ms", float64(receiver.readDuration.Microseconds()) / 1000,
		"sink_tail_ms", float64(receiver.sinkTail.Microseconds()) / 1000, "decoded", err == nil,
		"verified_objects", receiver.verified, "refused_objects", len(receiver.refused),
		"elapsed_ms", float64(time.Since(started).Microseconds()) / 1000,
	}
	if err != nil {
		attrs = append(attrs, "reason", failureReason(err))
	}
	n.logger.Info(batchObservationEvent, attrs...)
}

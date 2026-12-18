package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"path/filepath"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/idempotency"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

const (
	reasonChecksum          = "checksum"
	reasonConflict          = "conflict"
	reasonDownload          = "download"
	reasonDrainTimeout      = "drain_timeout"
	reasonExpired           = "expired"
	reasonHTTP              = "http"
	reasonPendingAckJournal = "pending_ack_journal"
	reasonProcessing        = "processing"
	reasonRateLimited       = "rate_limited"
	reasonRejectFailed      = "reject_failed"
	reasonSink              = "sink"
	reasonSpool             = "spool"

	defaultRetryAfterSec = 1
)

type ControlPlane interface {
	WaitForDeliveries(ctx context.Context, installationID api.InstallationID, feedAlias, destinationAlias string, waitFor time.Duration) error
	Readiness(ctx context.Context, feedAlias string, destinationAlias string) (api.ConsumerReadiness, error)
	ClaimBatch(ctx context.Context, installationID api.InstallationID, feedAlias string, destinationAlias string, limit int) (api.ClaimBatchResponse, error)
	Claim(ctx context.Context, installationID api.InstallationID, deliveryID int, destinationAlias string) (api.ClaimedDelivery, error)
	Ack(ctx context.Context, installationID api.InstallationID, deliveryID int, destinationAlias string, claimToken string, externalRef *string) error
	AckBatch(ctx context.Context, installationID api.InstallationID, destinationAlias string, items []api.AckBatchItemRequest) (api.AckBatchResponse, error)
	Reject(ctx context.Context, installationID api.InstallationID, deliveryID int, destinationAlias string, claimToken string, reason string) error
}

type DataPlane interface {
	DownloadGrantsBatch(
		ctx context.Context,
		installationID api.InstallationID,
		destinationAlias string,
		items []api.DownloadGrantBatchItemRequest,
	) (api.DownloadGrantBatchResponse, error)
	OpenGrant(ctx context.Context, grant api.DownloadGrant) (io.ReadCloser, error)
}

type Node struct {
	cfg               config.Config
	cp                ControlPlane
	dp                DataPlane
	sink              sink.Sink
	spool             *spool.Spool
	journal           *pendingack.Journal
	logger            *slog.Logger
	lastJournalSample time.Time
}

type RunOnceResult struct {
	fatal         error
	accepted      map[int]bool
	Seen          int
	Progressed    int
	RetryAfterSec *int
}

type claimResult struct {
	streamDone    bool
	streamObjects int
	acked         bool
	parked        bool
	retryDownload bool
	deliveryID    int
	progressed    bool
	ack           *api.AckBatchItemRequest
	retryAfterSec *int
}

func New(
	cfg config.Config,
	cp ControlPlane,
	dp DataPlane,
	sink sink.Sink,
	spool *spool.Spool,
	journal *pendingack.Journal,
	logger *slog.Logger,
) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cp == nil || dp == nil || sink == nil || spool == nil || journal == nil {
		return nil, fmt.Errorf("node dependencies are required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	journal.SetAdmissionBudget(cfg.PrefetchCount, admissionBodyBudget(cfg))
	return &Node{cfg: cfg, cp: cp, dp: dp, sink: sink, spool: spool, journal: journal, logger: logger}, nil
}

func (n *Node) Close() error {
	err := errors.Join(n.sink.Close(), n.journal.Close())
	n.logger.Info("siphon_journal", "journal", n.journal.Snapshot())
	return err
}

func (n *Node) preparePoll(ctx context.Context, expected api.InstallationID, active map[int]bool) (api.InstallationID, RunOnceResult, error) {
	ready, err := n.cp.Readiness(ctx, n.cfg.FeedAlias, n.cfg.DestinationAlias)
	if err != nil {
		var protocolErr api.ProtocolError
		if errors.As(err, &protocolErr) {
			return "", RunOnceResult{}, err
		}
		n.logOperation("source_discovery", "error", failureReason(err), 0)
		return "", RunOnceResult{RetryAfterSec: apiRetryAfter(err)}, nil
	}
	if err := ready.SourceIdentity.Validate(); err != nil {
		return "", RunOnceResult{}, err
	}
	if ready.Status != "ready" || !ready.SubscriptionActive || ready.FeedAlias != n.cfg.FeedAlias || ready.DestinationAlias != n.cfg.DestinationAlias || ready.ConsumerAlias != n.cfg.ConsumerAlias {
		return "", RunOnceResult{}, api.ProtocolError{Message: "source discovery does not match configured consumer route"}
	}
	source := ready.InstallationID
	if expected != "" && source != expected {
		return "", RunOnceResult{}, api.ProtocolError{Message: "installation changed while transfers were active; restart the node"}
	}
	retired, err := n.journal.RetireOtherInstallations(source)
	if err != nil {
		return "", RunOnceResult{}, err
	}
	if writer, ok := n.sink.(interface {
		RetireOtherInstallations(api.InstallationID) error
	}); ok {
		if err := writer.RetireOtherInstallations(source); err != nil {
			return "", RunOnceResult{}, err
		}
	}
	if retired > 0 {
		n.logger.Warn("retired pending metadata from previous installation", "retired_records", retired, "installation_id", source)
	}
	pending, err := n.flushPendingAcks(ctx, source, active)
	if err != nil {
		return "", RunOnceResult{}, err
	}
	return source, pending, nil
}

func (n *Node) claimTransfers(ctx context.Context, source api.InstallationID, limit int) ([]transfer, RunOnceResult) {
	claims, result := n.claimDeliveries(ctx, source, limit)
	if len(claims) == 0 {
		return nil, result
	}
	jobs, granted := n.grantTransfers(ctx, source, claims)
	granted.RetryAfterSec = maxRetryAfter(result.RetryAfterSec, granted.RetryAfterSec)
	return jobs, granted
}

func (n *Node) claimDeliveries(ctx context.Context, source api.InstallationID, limit int) ([]api.ClaimedDelivery, RunOnceResult) {
	if err := n.journal.AllowClaim(); err != nil {
		n.logger.Warn("siphon_event", "operation", "claim", "outcome", "error", "reason", reasonPendingAckJournal)
		after := defaultRetryAfterSec
		return nil, RunOnceResult{RetryAfterSec: &after}
	}
	claimBatch, err := n.cp.ClaimBatch(ctx, source, n.cfg.FeedAlias, n.cfg.DestinationAlias, limit)
	if err != nil {
		n.logOperation("claim", "error", failureReason(err), 0)
		var protocol api.ProtocolError
		if errors.As(err, &protocol) {
			return nil, RunOnceResult{fatal: err}
		}
		return nil, RunOnceResult{RetryAfterSec: apiRetryAfter(err)}
	}
	if len(claimBatch.Claims) > limit {
		n.logOperation("claim", "error", reasonProcessing, 0)
		after := defaultRetryAfterSec
		return nil, RunOnceResult{RetryAfterSec: &after}
	}
	for _, item := range claimBatch.Errors {
		n.logOperation("claim", "error", batchFailureReason(item), item.DeliveryID)
	}
	for _, claim := range claimBatch.Claims {
		n.logOperation("claim", "success", "", claimedDeliveryID(claim))
	}
	if len(claimBatch.Claims) == 0 {
		return nil, RunOnceResult{RetryAfterSec: maxBatchRetryAfter(claimBatch.Errors)}
	}

	return claimBatch.Claims, RunOnceResult{Seen: len(claimBatch.Claims), RetryAfterSec: maxBatchRetryAfter(claimBatch.Errors)}
}

func (n *Node) grantTransfers(ctx context.Context, source api.InstallationID, claims []api.ClaimedDelivery) ([]transfer, RunOnceResult) {
	grantItems := make([]api.DownloadGrantBatchItemRequest, 0, len(claims))
	for _, claim := range claims {
		deliveryID := claimedDeliveryID(claim)
		if deliveryID <= 0 {
			n.logOperation("claim", "error", reasonProcessing, 0)
			continue
		}
		grantItems = append(grantItems, api.DownloadGrantBatchItemRequest{
			DeliveryID: deliveryID,
			ClaimToken: claim.ClaimToken,
		})
	}
	started := time.Now()
	grantBatch, err := n.grantBatchWithRetry(ctx, source, claims, grantItems)
	if err != nil {
		n.logOperation("grant", "error", failureReason(err), 0)
		return nil, RunOnceResult{Seen: len(claims), RetryAfterSec: apiRetryAfter(err)}
	}

	n.logger.Info("siphon_grant_rpc", "objects", len(grantItems), "elapsed_ms", float64(time.Since(started).Microseconds())/1000)
	if !validGrantBatch(grantItems, grantBatch) {
		n.logOperation("grant", "error", reasonProcessing, 0)
		after := defaultRetryAfterSec
		return nil, RunOnceResult{Seen: len(claims), RetryAfterSec: &after}
	}

	grantsByDelivery := map[int]api.DownloadGrant{}
	for _, item := range grantBatch.Grants {
		grantsByDelivery[item.DeliveryID] = item.Grant
	}
	errorsByDelivery := map[int]api.BatchItemError{}
	for _, item := range grantBatch.Errors {
		errorsByDelivery[item.DeliveryID] = item
	}

	jobs := make([]transfer, 0, len(claims))
	for _, claim := range claims {
		deliveryID := claimedDeliveryID(claim)
		if itemError, ok := errorsByDelivery[deliveryID]; ok {
			n.logOperation("grant", "error", batchFailureReason(itemError), deliveryID)
			continue
		}
		grant, ok := grantsByDelivery[deliveryID]
		if !ok {
			continue
		}
		jobs = append(jobs, transfer{source: source, claim: claim, grant: grant})
	}
	return jobs, RunOnceResult{Seen: len(claims), RetryAfterSec: maxBatchRetryAfter(grantBatch.Errors)}
}

func (n *Node) processClaim(ctx context.Context, source api.InstallationID, claim api.ClaimedDelivery, grant api.DownloadGrant) claimResult {
	envelope := claim.Envelope
	if envelope == nil {
		return n.recoverableClaimFailure(
			claimedDeliveryID(claim),
			"grant",
			fmt.Errorf("export claim batch item is missing delivery envelope"),
		)
	}
	deliveryID := envelope.Delivery.ID
	if err := envelope.SourceIdentity.Require(source); err != nil {
		return n.recoverableClaimFailure(deliveryID, "processing", err)
	}
	if err := grant.SourceIdentity.Require(source); err != nil {
		return n.recoverableClaimFailure(deliveryID, "processing", err)
	}
	if envelope.DestinationAlias != n.cfg.DestinationAlias {
		return n.recoverableClaimFailure(deliveryID, "processing", fmt.Errorf("export delivery route does not match consumer destination"))
	}

	if err := grant.Format.Validate(); err != nil {
		return n.recoverableClaimFailure(deliveryID, "grant", err)
	}
	n.logOperation("grant", "success", "", deliveryID)
	if err := n.journal.EnsureWritable(); err != nil {
		return n.recoverableClaimFailure(deliveryID, "ack", err)
	}
	pendingRecord := pendingack.NewRecord(
		source,
		deliveryID,
		idempotency.Key(*envelope),
		envelope.FeedAlias,
		envelope.DestinationAlias,
		envelope.Delivery.DatasetID,
		envelope.DatasetName,
		grant.SHA256,
		grant.SizeBytes,
		nil,
		claim.ClaimToken,
	)
	n.logger.Info("siphon_delivery", "operation", "transfer", "installation", string(source),
		"delivery_id", deliveryID, "dataset", envelope.DatasetName, "size_bytes", grant.SizeBytes)
	externalRef, err := n.writeDelivery(ctx, *envelope, grant, func() error { return n.journal.BeginSinkAttemptContext(ctx, pendingRecord) })
	if err != nil {
		var sinkErr sink.Error
		if (errors.As(err, &sinkErr) && !sinkErr.Retryable) || isPayloadValidation(err) {
			if cleanupErr := n.forgetPublication(source, deliveryID); cleanupErr != nil {
				return n.recoverableClaimFailure(deliveryID, "sink_write", cleanupErr)
			}
			if deleteErr := n.journal.DeleteSinkAttempt(ctx, pendingRecord); deleteErr != nil {
				return n.recoverableClaimFailure(deliveryID, "ack", deleteErr)
			}
			n.logger.Error("export delivery sink rejected payload", "delivery_id", deliveryID, "reason", failureReason(err))
			n.rejectOwned(ctx, source, deliveryID, claim.ClaimToken, err)
			return claimResult{progressed: true}
		}
		result := n.recoverableClaimFailure(deliveryID, "sink_write", err)
		result.retryDownload = rateLimitedDownload(err)
		return result
	}
	pendingRecord.ExternalRef = stringPtr(externalRef)
	if err := n.journal.CompleteSinkAttemptContext(ctx, pendingRecord); err != nil {
		return n.recoverableClaimFailure(deliveryID, "ack", err)
	}
	n.logger.Info("siphon_delivery", "operation", "persisted", "installation", string(source),
		"delivery_id", deliveryID, "path", safeResultPath(externalRef))
	if err := n.forgetPublication(source, deliveryID); err != nil {
		return n.recoverableClaimFailure(deliveryID, "ack", err)
	}
	return claimResult{
		progressed: true,
		ack: &api.AckBatchItemRequest{
			DeliveryID:  deliveryID,
			ClaimToken:  claim.ClaimToken,
			ExternalRef: stringPtr(externalRef),
		},
	}
}

func (n *Node) recoverableClaimFailure(deliveryID int, operation string, err error) claimResult {
	n.logger.Error("export delivery processing is recoverable", "delivery_id", deliveryID, "operation", operation, "reason", failureReason(err))
	n.logOperation(operation, "error", failureReason(err), deliveryID)
	retryAfter := apiRetryAfter(err)
	if retryAfter == nil {
		seconds := int(math.Max(1, n.cfg.PollInterval.Seconds()))
		retryAfter = &seconds
	}
	return claimResult{retryAfterSec: retryAfter}
}

func (n *Node) flushPendingAcks(ctx context.Context, source api.InstallationID, active map[int]bool) (RunOnceResult, error) {
	records, err := n.journal.List(source, n.cfg.FeedAlias, n.cfg.DestinationAlias, n.cfg.BatchSize+len(active))
	if err != nil {
		return RunOnceResult{}, err
	}
	pending := records[:0]
	for _, record := range records {
		if !active[record.DeliveryID] && len(pending) < n.cfg.BatchSize {
			pending = append(pending, record)
		}
	}
	records = pending
	if len(records) == 0 {
		return RunOnceResult{}, nil
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	for _, record := range records {
		if err := n.forgetPublication(source, record.DeliveryID); err != nil {
			return RunOnceResult{}, err
		}
		if err := n.journal.MarkAttempt(ctx, record, now); err != nil {
			return RunOnceResult{}, err
		}
	}
	return n.ackPendingRecordsBatch(ctx, source, records), nil
}

func (n *Node) forgetPublication(source api.InstallationID, deliveryID int) error {
	if writer, ok := n.sink.(interface {
		ForgetPublication(api.InstallationID, int) error
	}); ok {
		return writer.ForgetPublication(source, deliveryID)
	}
	return nil
}

func (n *Node) ackPendingRecordsBatch(ctx context.Context, source api.InstallationID, records []pendingack.Record) RunOnceResult {
	requests := make([]api.AckBatchItemRequest, 0, len(records))
	for _, record := range records {
		requests = append(requests, api.AckBatchItemRequest{
			DeliveryID:  record.DeliveryID,
			ClaimToken:  record.ClaimToken,
			ExternalRef: record.ExternalRef,
		})
	}
	batch, err := n.cp.AckBatch(ctx, source, n.cfg.DestinationAlias, requests)
	if err != nil {
		n.logOperation("ack", "error", failureReason(err), 0)
		return RunOnceResult{RetryAfterSec: apiRetryAfter(err)}
	}
	if !validAckResponse(requests, batch) {
		n.logOperation("ack", "error", reasonProcessing, 0)
		return RunOnceResult{}
	}
	accepted := n.deleteAccepted(ctx, source, requests, batch.Deliveries)
	progressed := len(accepted)
	retryAfter := maxBatchRetryAfter(batch.Errors)

	recordsByID := map[int]pendingack.Record{}
	for _, record := range records {
		recordsByID[record.DeliveryID] = record
	}
	for _, itemError := range batch.Errors {
		n.logOperation("ack", "error", batchFailureReason(itemError), itemError.DeliveryID)
		if itemError.StatusCode == 409 || itemError.StatusCode == 410 {
			if record, ok := recordsByID[itemError.DeliveryID]; ok {
				result := n.reclaimPendingAck(ctx, record)
				if result.progressed {
					progressed++
				}
				retryAfter = maxRetryAfter(retryAfter, result.retryAfterSec)
			}
		}
	}
	return RunOnceResult{Progressed: progressed, RetryAfterSec: retryAfter}
}

func (n *Node) ackCompletedBatch(ctx context.Context, source api.InstallationID, requests []api.AckBatchItemRequest) RunOnceResult {
	if len(requests) == 0 {
		return RunOnceResult{}
	}
	started := time.Now()
	batch, err := n.cp.AckBatch(ctx, source, n.cfg.DestinationAlias, requests)
	if err != nil {
		n.logOperation("ack", "error", failureReason(err), 0)
		return RunOnceResult{RetryAfterSec: apiRetryAfter(err)}
	}
	if !validAckResponse(requests, batch) {
		n.logOperation("ack", "error", reasonProcessing, 0)
		return RunOnceResult{}
	}
	accepted := make(map[int]bool, len(batch.Deliveries))
	ids := make([]int, 0, len(batch.Deliveries))
	for _, delivery := range batch.Deliveries {
		ids = append(ids, delivery.ID)
	}
	n.logger.Info("siphon_ack_accepted", "delivery_ids", ids, "batch_objects", len(requests), "elapsed_ms", float64(time.Since(started).Microseconds())/1000)
	accepted = n.deleteAccepted(ctx, source, requests, batch.Deliveries)
	progressed := len(accepted)
	retryAfter := maxBatchRetryAfter(batch.Errors)

	for _, itemError := range batch.Errors {
		n.logOperation("ack", "error", batchFailureReason(itemError), itemError.DeliveryID)
	}
	return RunOnceResult{Progressed: progressed, RetryAfterSec: retryAfter, accepted: accepted}
}

func (n *Node) rejectOwned(ctx context.Context, source api.InstallationID, deliveryID int, claimToken string, err error) {
	reason := failureReason(err)
	retryErr := n.retryVoid(ctx, "reject", func() error {
		return n.cp.Reject(ctx, source, deliveryID, n.cfg.DestinationAlias, claimToken, reason)
	})
	if retryErr != nil {
		n.logger.Error("export delivery reject failed", "delivery_id", deliveryID, "reason", failureReason(retryErr))
		n.logOperation("reject", "error", reasonRejectFailed, deliveryID)
		return
	}
	n.logOperation("reject", "success", reason, deliveryID)
}

func (n *Node) retryVoid(ctx context.Context, operation string, fn func() error) error {
	_, err := retry(ctx, n.cfg.RetryAttempts, n.cfg.RetryBackoff, func() (struct{}, error) {
		return struct{}{}, fn()
	}, func(err error) { n.logOperation(operation, "error", failureReason(err), 0) })
	return err
}

func (n *Node) retryString(ctx context.Context, operation string, fn func() (string, error)) (string, error) {
	return retry(ctx, n.cfg.RetryAttempts, n.cfg.RetryBackoff, fn, func(err error) {
		n.logOperation(operation, "error", failureReason(err), 0)
	})
}

func retry[T any](
	ctx context.Context,
	attempts int,
	backoff time.Duration,
	fn func() (T, error),
	onFinalError func(error),
) (T, error) {
	var zero T
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		value, err := fn()
		if err == nil {
			return value, nil
		}
		lastErr = err
		if !retryable(err) {
			onFinalError(err)
			return zero, err
		}
		if attempt+1 >= attempts {
			break
		}
		delay := retryAfterDuration(apiRetryAfter(err))
		if delay == 0 {
			delay = backoff * time.Duration(1<<attempt)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-timer.C:
		}
	}
	if lastErr != nil {
		onFinalError(lastErr)
		return zero, lastErr
	}
	return zero, fmt.Errorf("retry operation did not execute")
}

func (n *Node) logOperation(operation string, outcome string, reason string, deliveryID int) {
	attrs := []any{
		"operation", operation,
		"outcome", outcome,
		"reason", reason,
		"feed", n.cfg.FeedAlias,
		"consumer", n.cfg.ConsumerAlias,
		"destination", n.cfg.DestinationAlias,
	}
	if deliveryID > 0 {
		attrs = append(attrs, "delivery_id", deliveryID)
	}
	if outcome == "error" {
		n.logger.Warn("siphon_event", attrs...)
	} else {
		n.logger.Info("siphon_event", attrs...)
	}
}

func retryable(err error) bool {
	var apiErr client.APIError
	if errors.As(err, &apiErr) {
		return apiErr.Retryable
	}
	var sinkErr sink.Error
	if errors.As(err, &sinkErr) {
		return sinkErr.Retryable
	}
	return !isPayloadValidation(err)
}

func isPayloadValidation(err error) bool {
	var validation spool.PayloadValidationError
	return errors.As(err, &validation)
}

func failureReason(err error) string {
	var apiErr client.APIError
	if errors.As(err, &apiErr) {
		switch {
		case apiErr.StatusCode == 409:
			return reasonConflict
		case apiErr.StatusCode == 410:
			return reasonExpired
		case apiErr.StatusCode == 429:
			return reasonRateLimited
		case apiErr.StatusCode >= 500:
			return reasonHTTP
		default:
			return reasonProcessing
		}
	}
	if isPayloadValidation(err) {
		return reasonChecksum
	}
	if errors.Is(err, pendingack.ErrSinkAttemptConflict) || errors.Is(err, pendingack.ErrStaleRecord) {
		return reasonConflict
	}
	var capacity spool.CapacityError
	if errors.As(err, &capacity) {
		return reasonSpool
	}
	var sinkErr sink.Error
	if errors.As(err, &sinkErr) {
		if sinkErr.Code != "" {
			return sinkErr.Code
		}
		return reasonSink
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return reasonDownload
	}
	return reasonProcessing
}

func batchFailureReason(error api.BatchItemError) string {
	switch {
	case error.StatusCode == 409:
		return reasonConflict
	case error.StatusCode == 410:
		return reasonExpired
	case error.StatusCode == 429:
		return reasonRateLimited
	case error.StatusCode >= 500:
		return reasonHTTP
	default:
		return reasonProcessing
	}
}

func apiRetryAfter(err error) *int {
	var apiErr client.APIError
	if errors.As(err, &apiErr) {
		return retryAfterForStatus(apiErr.StatusCode, apiErr.RetryAfterSec)
	}
	return nil
}

func maxBatchRetryAfter(errors []api.BatchItemError) *int {
	var result *int
	for _, item := range errors {
		result = maxRetryAfter(result, retryAfterForStatus(item.StatusCode, item.RetryAfterSec))
	}
	return result
}

func retryAfterForStatus(statusCode int, retryAfter *int) *int {
	if retryAfter != nil {
		return retryAfter
	}
	if statusCode == 429 {
		value := defaultRetryAfterSec
		return &value
	}
	return nil
}

func maxRetryAfter(left *int, right *int) *int {
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}
	if *right > *left {
		return right
	}
	return left
}

func retryAfterDuration(value *int) time.Duration {
	if value == nil || *value <= 0 {
		return 0
	}
	return time.Duration(*value) * time.Second
}

func withJitter(delay time.Duration) time.Duration {
	maxJitter := delay / 5
	if maxJitter <= 0 {
		return delay
	}
	return delay + time.Duration(rand.Int64N(int64(maxJitter)))
}

func stringPtr(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func claimedDeliveryID(claim api.ClaimedDelivery) int {
	if claim.Envelope != nil {
		return claim.Envelope.Delivery.ID
	}
	return claim.Delivery.ID
}

func safeResultPath(reference string) string {
	if filepath.IsAbs(reference) {
		return reference
	}
	return ""
}

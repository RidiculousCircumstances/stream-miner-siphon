package node

import (
	"context"
	"errors"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/client"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/pendingack"
)

func (n *Node) reclaimPendingAck(ctx context.Context, record pendingack.Record) claimResult {
	claim, err := n.cp.Claim(ctx, record.InstallationID, record.DeliveryID, record.DestinationAlias)
	if err != nil {
		var conflict client.APIError
		if !errors.As(err, &conflict) || conflict.StatusCode != 409 {
			return n.recoverableClaimFailure(record.DeliveryID, "claim", err)
		}
		// A previous recovery may have reclaimed the delivery but lost its
		// grant response. The recorded token must still prove ownership.
	} else {
		n.logOperation("claim", "success", "", record.DeliveryID)
		if err := n.journal.ReplaceClaimToken(ctx, record, claim.ClaimToken); err != nil {
			return n.recoverableClaimFailure(record.DeliveryID, "ack", err)
		}
		record.ClaimToken = claim.ClaimToken
	}
	if err := n.refreshPendingGrant(ctx, record); err != nil {
		return n.recoverableClaimFailure(record.DeliveryID, "grant", err)
	}
	if err := n.cp.Ack(ctx, record.InstallationID, record.DeliveryID, record.DestinationAlias, record.ClaimToken, record.ExternalRef); err != nil {
		return n.recoverableClaimFailure(record.DeliveryID, "ack", err)
	}
	if err := n.journal.DeleteAcknowledged(ctx, []pendingack.Acknowledged{{InstallationID: record.InstallationID, DeliveryID: record.DeliveryID, ClaimToken: record.ClaimToken, DestinationAlias: record.DestinationAlias}})[0]; err != nil {
		return n.recoverableClaimFailure(record.DeliveryID, "ack", err)
	}
	n.logOperation("ack", "success", "", record.DeliveryID)
	return claimResult{progressed: true}
}

func (n *Node) refreshPendingGrant(ctx context.Context, record pendingack.Record) error {
	batch, err := n.dp.DownloadGrantsBatch(ctx, record.InstallationID, record.DestinationAlias,
		[]api.DownloadGrantBatchItemRequest{{DeliveryID: record.DeliveryID, ClaimToken: record.ClaimToken}})
	if err != nil {
		return err
	}
	if len(batch.Errors) > 0 {
		failure := batch.Errors[0]
		return client.APIError{Message: failure.Message, StatusCode: failure.StatusCode, Retryable: failure.Retryable, RetryAfterSec: failure.RetryAfterSec}
	}
	if len(batch.Grants) != 1 || batch.Grants[0].DeliveryID != record.DeliveryID {
		return api.ProtocolError{Message: "pending ACK grant response differs from the requested delivery"}
	}
	grant := batch.Grants[0].Grant
	if err := grant.SourceIdentity.Require(record.InstallationID); err != nil {
		return err
	}
	if err := grant.Format.Validate(); err != nil {
		return err
	}
	if grant.SHA256 != record.SHA256 || grant.SizeBytes != record.SizeBytes {
		return pendingack.ErrSinkAttemptConflict
	}
	return nil
}

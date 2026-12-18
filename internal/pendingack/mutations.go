package pendingack

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

var ErrStaleRecord = errors.New("journal attempt changed while its operation was in flight")

const beginSinkSQL = `INSERT INTO sink_attempt (
  installation_id,
  delivery_id,
  idempotency_key,
  feed_alias,
  destination_alias,
  dataset_id,
  dataset_name,
  sha256,
  size_bytes,
  claim_token,
  created_at,
  last_attempt_at,
  attempt_count
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(installation_id, delivery_id) DO UPDATE SET
  claim_token = excluded.claim_token,
  last_attempt_at = excluded.created_at,
  attempt_count = sink_attempt.attempt_count + 1
WHERE sink_attempt.idempotency_key = excluded.idempotency_key
  AND sink_attempt.feed_alias = excluded.feed_alias
  AND sink_attempt.destination_alias = excluded.destination_alias
  AND sink_attempt.dataset_id IS excluded.dataset_id
  AND sink_attempt.dataset_name = excluded.dataset_name
  AND sink_attempt.sha256 = excluded.sha256
  AND sink_attempt.size_bytes = excluded.size_bytes`

func values(r Record) []any {
	return []any{r.InstallationID, r.DeliveryID, r.IdempotencyKey, r.FeedAlias, r.DestinationAlias, nullableInt(r.DatasetID), r.DatasetName, r.SHA256, r.SizeBytes, nullableString(r.ExternalRef), r.ClaimToken, r.CreatedAt, nullableString(r.LastAttemptAt), r.AttemptCount}
}
func applied(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrStaleRecord
	}
	return nil
}

type beginSink struct{ Record }

func (beginSink) stage() Stage { return StageBegin }
func (op beginSink) apply(tx *sql.Tx) error {
	r := op.Record
	if err := r.InstallationID.Validate(); err != nil {
		return err
	}
	args := values(r)
	args = append(args[:9], args[10:]...)
	result, err := tx.Exec(beginSinkSQL, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrSinkAttemptConflict
	}
	return nil
}

type putPending struct{ Record }

func (putPending) stage() Stage { return StageMaintenance }
func (op putPending) apply(tx *sql.Tx) error {
	if err := op.InstallationID.Validate(); err != nil {
		return err
	}
	return applied(tx.Exec(pendingAckUpsertSQL, values(op.Record)...))
}

type completeSink struct{ Record }

func (completeSink) stage() Stage { return StageComplete }
func (op completeSink) apply(tx *sql.Tx) error {
	r := op.Record
	if err := r.InstallationID.Validate(); err != nil {
		return err
	}
	result, err := tx.Exec(`DELETE FROM sink_attempt WHERE installation_id=? AND delivery_id=? AND claim_token=? AND idempotency_key=? AND sha256=? AND size_bytes=? AND feed_alias=? AND destination_alias=? AND dataset_id IS ? AND dataset_name=?`, r.InstallationID, r.DeliveryID, r.ClaimToken, r.IdempotencyKey, r.SHA256, r.SizeBytes, r.FeedAlias, r.DestinationAlias, nullableInt(r.DatasetID), r.DatasetName)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var identical bool
		err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM pending_ack WHERE installation_id=? AND delivery_id=? AND claim_token=? AND idempotency_key=? AND sha256=? AND size_bytes=? AND external_ref IS ? AND feed_alias=? AND destination_alias=? AND dataset_id IS ? AND dataset_name=?)`, r.InstallationID, r.DeliveryID, r.ClaimToken, r.IdempotencyKey, r.SHA256, r.SizeBytes, nullableString(r.ExternalRef), r.FeedAlias, r.DestinationAlias, nullableInt(r.DatasetID), r.DatasetName).Scan(&identical)
		if err != nil {
			return err
		}
		if identical {
			return nil
		}
		return ErrStaleRecord
	}
	return applied(tx.Exec(pendingAckUpsertSQL, values(r)...))
}

// A confirmed CP response is scoped to the exact claim that was sent.
type Acknowledged struct {
	InstallationID   api.InstallationID
	DeliveryID       int
	ClaimToken       string
	DestinationAlias string
}
type deleteAcknowledged struct {
	items    []Acknowledged
	outcomes []error
}

func (deleteAcknowledged) stage() Stage { return StageDelete }
func (op deleteAcknowledged) apply(tx *sql.Tx) error {
	for i, r := range op.items {
		if err := r.InstallationID.Validate(); err != nil {
			op.outcomes[i] = err
			continue
		}
		result, err := tx.Exec(`DELETE FROM pending_ack WHERE installation_id=? AND delivery_id=? AND claim_token=? AND destination_alias=?`, r.InstallationID, r.DeliveryID, r.ClaimToken, r.DestinationAlias)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			var exists bool
			err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM pending_ack WHERE installation_id=? AND delivery_id=?)`, r.InstallationID, r.DeliveryID).Scan(&exists)
			if err != nil {
				return err
			}
			if exists {
				op.outcomes[i] = ErrStaleRecord
			}
		}
	}
	return nil
}
func (j *Journal) DeleteAcknowledged(ctx context.Context, items []Acknowledged) []error {
	result := make([]error, len(items))
	if len(items) == 0 {
		return result
	}
	if len(items) > MaximumBatchSize {
		for i := range result {
			result[i] = fmt.Errorf("journal delete batch exceeds %d", MaximumBatchSize)
		}
		return result
	}
	copied := append([]Acknowledged(nil), items...)
	if err := j.write(ctx, deleteAcknowledged{copied, result}); err != nil {
		for i := range result {
			result[i] = err
		}
	}
	return result
}

type deleteSink struct{ Record }

func (deleteSink) stage() Stage { return StageMaintenance }
func (r deleteSink) apply(tx *sql.Tx) error {
	if err := r.InstallationID.Validate(); err != nil {
		return err
	}
	result, err := tx.Exec(`DELETE FROM sink_attempt WHERE installation_id=? AND delivery_id=? AND claim_token=?`, r.InstallationID, r.DeliveryID, r.ClaimToken)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	var exists bool
	err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM sink_attempt WHERE installation_id=? AND delivery_id=?)`, r.InstallationID, r.DeliveryID).Scan(&exists)
	if err != nil {
		return err
	}
	if exists {
		return ErrStaleRecord
	}
	return nil
}

type markAttempt struct {
	Record
	at string
}

func (markAttempt) stage() Stage { return StageMaintenance }
func (r markAttempt) apply(tx *sql.Tx) error {
	if err := r.InstallationID.Validate(); err != nil {
		return err
	}
	return applied(tx.Exec(`UPDATE pending_ack SET last_attempt_at=?,attempt_count=attempt_count+1 WHERE installation_id=? AND delivery_id=? AND claim_token=?`, r.at, r.InstallationID, r.DeliveryID, r.ClaimToken))
}

type updateToken struct {
	Record
	token string
}

func (updateToken) stage() Stage { return StageMaintenance }
func (r updateToken) apply(tx *sql.Tx) error {
	if err := r.InstallationID.Validate(); err != nil {
		return err
	}
	return applied(tx.Exec(`UPDATE pending_ack SET claim_token=? WHERE installation_id=? AND delivery_id=? AND claim_token=? AND idempotency_key=? AND sha256=? AND size_bytes=?`, r.token, r.InstallationID, r.DeliveryID, r.ClaimToken, r.IdempotencyKey, r.SHA256, r.SizeBytes))
}

type retireOld struct {
	source api.InstallationID
	count  *int64
}

func (retireOld) stage() Stage { return StageMaintenance }
func (r retireOld) apply(tx *sql.Tx) error {
	if err := r.source.Validate(); err != nil {
		return err
	}
	for _, table := range []string{"pending_ack", "sink_attempt"} {
		result, err := tx.Exec("DELETE FROM "+table+" WHERE installation_id<>?", r.source)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		*r.count += count
	}
	return nil
}

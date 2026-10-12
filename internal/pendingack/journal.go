package pendingack

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

const Filename = "pending-ack.sqlite3"

var ErrSinkAttemptConflict = errors.New("sink delivery replay differs from its recorded identity or content")

type Record struct {
	DeliveryID       int
	IdempotencyKey   string
	FeedAlias        string
	DestinationAlias string
	DatasetID        *int
	DatasetName      string
	SHA256           string
	SizeBytes        int64
	ExternalRef      *string
	ClaimToken       string
	CreatedAt        string
	LastAttemptAt    *string
	AttemptCount     int
}

type Journal struct {
	db   *sql.DB
	path string
}

func OpenInSpoolDir(spoolDir string) (*Journal, error) {
	return Open(filepath.Join(spoolDir, Filename))
}

func Open(path string) (*Journal, error) {
	if path == "" {
		return nil, fmt.Errorf("pending ack journal path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if err := chmodJournalDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	journal := &Journal{db: db, path: path}
	if err := journal.ensureSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := journal.protectFiles(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return journal, nil
}

func (j *Journal) Close() error {
	if j == nil || j.db == nil {
		return nil
	}
	return j.db.Close()
}

func (j *Journal) EnsureWritable() error {
	tx, err := j.db.Begin()
	if err != nil {
		return fmt.Errorf("pending ack journal is not writable: %w", err)
	}
	if err := tx.Rollback(); err != nil {
		return fmt.Errorf("pending ack journal rollback failed: %w", err)
	}
	return j.protectFiles()
}

func (j *Journal) List(feedAlias string, destinationAlias string, limit int) ([]Record, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("pending ack limit must be positive")
	}
	rows, err := j.db.Query(`
SELECT
  delivery_id,
  idempotency_key,
  feed_alias,
  destination_alias,
  dataset_id,
  dataset_name,
  sha256,
  size_bytes,
  external_ref,
  claim_token,
  created_at,
  last_attempt_at,
  attempt_count
FROM pending_ack
WHERE feed_alias = ? AND destination_alias = ?
ORDER BY created_at ASC, delivery_id ASC
LIMIT ?`, feedAlias, destinationAlias, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Record
	for rows.Next() {
		record, err := scanRecord(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, record)
	}
	return result, rows.Err()
}

func (j *Journal) Upsert(record Record) error {
	_, err := j.db.Exec(pendingAckUpsertSQL,
		record.DeliveryID,
		record.IdempotencyKey,
		record.FeedAlias,
		record.DestinationAlias,
		nullableInt(record.DatasetID),
		record.DatasetName,
		record.SHA256,
		record.SizeBytes,
		nullableString(record.ExternalRef),
		record.ClaimToken,
		record.CreatedAt,
		nullableString(record.LastAttemptAt),
		record.AttemptCount,
	)
	if err != nil {
		return err
	}
	return j.protectFiles()
}

func (j *Journal) BeginSinkAttempt(record Record) error {
	result, err := j.db.Exec(`
INSERT INTO sink_attempt (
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
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(delivery_id) DO UPDATE SET
  claim_token = excluded.claim_token,
  last_attempt_at = excluded.created_at,
  attempt_count = sink_attempt.attempt_count + 1
WHERE sink_attempt.idempotency_key = excluded.idempotency_key
  AND sink_attempt.feed_alias = excluded.feed_alias
  AND sink_attempt.destination_alias = excluded.destination_alias
  AND sink_attempt.dataset_id IS excluded.dataset_id
  AND sink_attempt.dataset_name = excluded.dataset_name
  AND sink_attempt.sha256 = excluded.sha256
  AND sink_attempt.size_bytes = excluded.size_bytes`,
		record.DeliveryID,
		record.IdempotencyKey,
		record.FeedAlias,
		record.DestinationAlias,
		nullableInt(record.DatasetID),
		record.DatasetName,
		record.SHA256,
		record.SizeBytes,
		record.ClaimToken,
		record.CreatedAt,
		nullableString(record.LastAttemptAt),
		record.AttemptCount,
	)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed == 0 {
		return ErrSinkAttemptConflict
	}
	return j.protectFiles()
}

func (j *Journal) CompleteSinkAttempt(record Record) error {
	tx, err := j.db.Begin()
	if err != nil {
		return err
	}
	if _, err := tx.Exec(pendingAckUpsertSQL,
		record.DeliveryID,
		record.IdempotencyKey,
		record.FeedAlias,
		record.DestinationAlias,
		nullableInt(record.DatasetID),
		record.DatasetName,
		record.SHA256,
		record.SizeBytes,
		nullableString(record.ExternalRef),
		record.ClaimToken,
		record.CreatedAt,
		nullableString(record.LastAttemptAt),
		record.AttemptCount,
	); err != nil {
		_ = tx.Rollback()
		return err
	}
	if _, err := tx.Exec(`DELETE FROM sink_attempt WHERE delivery_id = ?`, record.DeliveryID); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return j.protectFiles()
}

func (j *Journal) DeleteSinkAttempt(deliveryID int) error {
	_, err := j.db.Exec(`DELETE FROM sink_attempt WHERE delivery_id = ?`, deliveryID)
	if err != nil {
		return err
	}
	return j.protectFiles()
}

const pendingAckUpsertSQL = `
INSERT INTO pending_ack (
  delivery_id,
  idempotency_key,
  feed_alias,
  destination_alias,
  dataset_id,
  dataset_name,
  sha256,
  size_bytes,
  external_ref,
  claim_token,
  created_at,
  last_attempt_at,
  attempt_count
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(delivery_id) DO UPDATE SET
  idempotency_key = excluded.idempotency_key,
  feed_alias = excluded.feed_alias,
  destination_alias = excluded.destination_alias,
  dataset_id = excluded.dataset_id,
  dataset_name = excluded.dataset_name,
  sha256 = excluded.sha256,
  size_bytes = excluded.size_bytes,
  external_ref = excluded.external_ref,
  claim_token = excluded.claim_token`

func (j *Journal) MarkAttempt(deliveryID int, attemptedAt string) error {
	_, err := j.db.Exec(
		`UPDATE pending_ack SET last_attempt_at = ?, attempt_count = attempt_count + 1 WHERE delivery_id = ?`,
		attemptedAt,
		deliveryID,
	)
	if err != nil {
		return err
	}
	return j.protectFiles()
}

func (j *Journal) UpdateClaimToken(deliveryID int, claimToken string) error {
	_, err := j.db.Exec(`UPDATE pending_ack SET claim_token = ? WHERE delivery_id = ?`, claimToken, deliveryID)
	if err != nil {
		return err
	}
	return j.protectFiles()
}

func (j *Journal) Delete(deliveryID int) error {
	_, err := j.db.Exec(`DELETE FROM pending_ack WHERE delivery_id = ?`, deliveryID)
	if err != nil {
		return err
	}
	return j.protectFiles()
}

func (j *Journal) Count() (int, error) {
	row := j.db.QueryRow(`SELECT COUNT(*) FROM pending_ack`)
	var count int
	if err := row.Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (j *Journal) SinkAttemptCount() (int, error) {
	row := j.db.QueryRow(`SELECT COUNT(*) FROM sink_attempt`)
	var count int
	if err := row.Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func NewRecord(
	deliveryID int,
	idempotencyKey string,
	feedAlias string,
	destinationAlias string,
	datasetID *int,
	datasetName string,
	sha256 string,
	sizeBytes int64,
	externalRef *string,
	claimToken string,
) Record {
	return Record{
		DeliveryID:       deliveryID,
		IdempotencyKey:   idempotencyKey,
		FeedAlias:        feedAlias,
		DestinationAlias: destinationAlias,
		DatasetID:        datasetID,
		DatasetName:      datasetName,
		SHA256:           sha256,
		SizeBytes:        sizeBytes,
		ExternalRef:      externalRef,
		ClaimToken:       claimToken,
		CreatedAt:        time.Now().UTC().Format(time.RFC3339Nano),
	}
}

func (j *Journal) ensureSchema() error {
	if _, err := j.db.Exec(`PRAGMA journal_mode=WAL`); err != nil {
		return err
	}
	_, err := j.db.Exec(`
CREATE TABLE IF NOT EXISTS pending_ack (
  delivery_id INTEGER PRIMARY KEY,
  idempotency_key TEXT NOT NULL,
  feed_alias TEXT NOT NULL,
  destination_alias TEXT NOT NULL,
  dataset_id INTEGER,
  dataset_name TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
  external_ref TEXT,
  claim_token TEXT NOT NULL,
  created_at TEXT NOT NULL,
  last_attempt_at TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0)
)`)
	if err != nil {
		return err
	}
	_, err = j.db.Exec(`
CREATE TABLE IF NOT EXISTS sink_attempt (
  delivery_id INTEGER PRIMARY KEY,
  idempotency_key TEXT NOT NULL,
  feed_alias TEXT NOT NULL,
  destination_alias TEXT NOT NULL,
  dataset_id INTEGER,
  dataset_name TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
  claim_token TEXT NOT NULL,
  created_at TEXT NOT NULL,
  last_attempt_at TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0)
)`)
	return err
}

func (j *Journal) protectFiles() error {
	for _, path := range []string{j.path, j.path + "-wal", j.path + "-shm"} {
		if err := chmodIfExists(path, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func chmodIfExists(path string, mode os.FileMode) error {
	if err := os.Chmod(path, mode); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func chmodJournalDir(dir string) error {
	if dir == "." || dir == string(filepath.Separator) {
		return nil
	}
	return os.Chmod(dir, 0o700)
}

type scanner interface {
	Scan(dest ...any) error
}

func scanRecord(row scanner) (Record, error) {
	var datasetID sql.NullInt64
	var externalRef sql.NullString
	var lastAttemptAt sql.NullString
	var record Record
	err := row.Scan(
		&record.DeliveryID,
		&record.IdempotencyKey,
		&record.FeedAlias,
		&record.DestinationAlias,
		&datasetID,
		&record.DatasetName,
		&record.SHA256,
		&record.SizeBytes,
		&externalRef,
		&record.ClaimToken,
		&record.CreatedAt,
		&lastAttemptAt,
		&record.AttemptCount,
	)
	if err != nil {
		return Record{}, err
	}
	if datasetID.Valid {
		value := int(datasetID.Int64)
		record.DatasetID = &value
	}
	if externalRef.Valid {
		value := externalRef.String
		record.ExternalRef = &value
	}
	if lastAttemptAt.Valid {
		value := lastAttemptAt.String
		record.LastAttemptAt = &value
	}
	return record, nil
}

func nullableInt(value *int) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableString(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

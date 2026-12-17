package api

import (
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/health"
)

type NodeConfig struct {
	DataPlaneURL           string  `json:"data_plane_url"`
	Sink                   string  `json:"sink"`
	HTTPSinkURL            *string `json:"http_sink_url"`
	MaxObjectSizeBytes     int64   `json:"max_object_size_bytes"`
	SpoolMaxBytes          int64   `json:"spool_max_bytes"`
	BatchSize              int     `json:"batch_size"`
	DownloadConcurrency    int     `json:"download_concurrency"`
	PollIntervalSec        float64 `json:"poll_interval_sec"`
	RetryAttempts          int     `json:"retry_attempts"`
	RetryBackoffSec        float64 `json:"retry_backoff_sec"`
	DrainTimeoutSec        float64 `json:"drain_timeout_sec"`
	ControlPlaneTimeoutSec float64 `json:"control_plane_timeout_sec"`
	DataPlaneTimeoutSec    float64 `json:"data_plane_timeout_sec"`
	HTTPSinkTimeoutSec     float64 `json:"http_sink_timeout_sec"`
	RefreshAfterSec        int     `json:"refresh_after_sec"`
}

type ConsumerNode struct {
	ID               int              `json:"id"`
	ConsumerAlias    string           `json:"consumer_alias"`
	DestinationAlias string           `json:"destination_alias"`
	FeedAlias        string           `json:"feed_alias"`
	Alias            string           `json:"alias"`
	Status           string           `json:"status"`
	RuntimeState     string           `json:"runtime_state,omitempty"`
	ConfigVersion    int              `json:"config_version"`
	Config           NodeConfig       `json:"config"`
	NodeHealth       *health.Snapshot `json:"node_health,omitempty"`
}

type NodeEnrollRequest struct {
	EnrollmentToken string            `json:"enrollment_token"`
	RuntimeToken    string            `json:"runtime_token"`
	Metadata        map[string]string `json:"metadata"`
}

type NodeEnrollResponse struct {
	SourceIdentity
	Node   ConsumerNode `json:"node"`
	Config NodeConfig   `json:"config"`
}

type NodeRuntimeConfigResponse struct {
	SourceIdentity
	Node             ConsumerNode `json:"node"`
	ConsumerAlias    string       `json:"consumer_alias"`
	DestinationAlias string       `json:"destination_alias"`
	FeedAlias        string       `json:"feed_alias"`
	ConfigVersion    int          `json:"config_version"`
	RefreshAfterSec  int          `json:"refresh_after_sec"`
	Config           NodeConfig   `json:"config"`
}

type NodeHeartbeatRequest struct {
	Metadata   map[string]string `json:"metadata"`
	NodeHealth health.Snapshot   `json:"node_health"`
}

type Delivery struct {
	ID           int        `json:"id"`
	DatasetID    *int       `json:"dataset_id"`
	Status       string     `json:"status"`
	AttemptCount int        `json:"attempt_count"`
	ClaimedUntil *time.Time `json:"claimed_until"`
}

type DeliveryEnvelope struct {
	SourceIdentity
	Delivery         Delivery   `json:"delivery"`
	FeedAlias        string     `json:"feed_alias"`
	SourceGroupAlias string     `json:"source_group_alias"`
	ConsumerAlias    string     `json:"consumer_alias"`
	DestinationAlias string     `json:"destination_alias"`
	DatasetName      string     `json:"dataset_name"`
	ContentType      *string    `json:"content_type"`
	SizeBytes        int64      `json:"size_bytes"`
	SHA256           string     `json:"sha256"`
	CreatedAt        *time.Time `json:"created_at"`
	SourceKey        *string    `json:"source_key"`
}

type ClaimedDelivery struct {
	SourceIdentity
	Delivery   Delivery          `json:"delivery"`
	Envelope   *DeliveryEnvelope `json:"envelope,omitempty"`
	ClaimToken string            `json:"claim_token"`
}

type BatchItemError struct {
	DeliveryID    int    `json:"delivery_id"`
	StatusCode    int    `json:"status_code"`
	ReasonCode    string `json:"reason_code"`
	Message       string `json:"message"`
	Retryable     bool   `json:"retryable"`
	RetryAfterSec *int   `json:"retry_after_sec"`
}

type ClaimBatchRequest struct {
	FeedAlias        string `json:"feed_alias"`
	DestinationAlias string `json:"destination_alias"`
	Limit            int    `json:"limit"`
}

type ClaimBatchResponse struct {
	Claims []ClaimedDelivery `json:"claims"`
	Errors []BatchItemError  `json:"errors"`
}

type AckBatchItemRequest struct {
	DeliveryID  int     `json:"delivery_id"`
	ClaimToken  string  `json:"claim_token"`
	ExternalRef *string `json:"external_ref"`
}

type AckBatchRequest struct {
	Items []AckBatchItemRequest `json:"items"`
}

type AckBatchResponse struct {
	Deliveries []Delivery       `json:"deliveries"`
	Errors     []BatchItemError `json:"errors"`
}

type AckRequest struct {
	ClaimToken  string  `json:"claim_token"`
	ExternalRef *string `json:"external_ref"`
}

type RejectRequest struct {
	ClaimToken string `json:"claim_token"`
	Reason     string `json:"reason"`
}

type ConsumerReadiness struct {
	SourceIdentity
	Status             string `json:"status"`
	ConsumerAlias      string `json:"consumer_alias"`
	DestinationAlias   string `json:"destination_alias"`
	FeedAlias          string `json:"feed_alias"`
	SubscriptionActive bool   `json:"subscription_active"`
}

type DatasetFormat string

const (
	FormatRaw            DatasetFormat = "raw"
	FormatDirectoryTarV1 DatasetFormat = "directory_tar_v1"
)

type DownloadGrant struct {
	SourceIdentity
	URL               string            `json:"url"`
	Headers           map[string]string `json:"headers"`
	ExpiresAt         time.Time         `json:"expires_at"`
	ContentType       *string           `json:"content_type"`
	SizeBytes         int64             `json:"size_bytes"`
	SHA256            string            `json:"sha256"`
	Format            DatasetFormat     `json:"format"`
	SuggestedFilename string            `json:"suggested_filename"`
}

type DownloadGrantBatchItemRequest struct {
	DeliveryID int    `json:"delivery_id"`
	ClaimToken string `json:"claim_token"`
}

type DownloadGrantBatchRequest struct {
	Items []DownloadGrantBatchItemRequest `json:"items"`
}

type DownloadGrantBatchItem struct {
	DeliveryID int           `json:"delivery_id"`
	Grant      DownloadGrant `json:"grant"`
}

type DownloadGrantBatchResponse struct {
	Grants []DownloadGrantBatchItem `json:"grants"`
	Errors []BatchItemError         `json:"errors"`
}

func (format DatasetFormat) Validate() error {
	if format != FormatRaw && format != FormatDirectoryTarV1 {
		return ProtocolError{Message: "download grant has an unsupported Dataset format"}
	}
	return nil
}

// BatchDownloadItem binds one existing grant to its opaque delivery identity.
type BatchDownloadItem struct {
	DeliveryID int
	Grant      DownloadGrant
}

const InstallationMismatchReason = "export_installation_mismatch"

// BatchCapacity is negotiated from the serving Data Plane, never inferred from worker count.
type BatchCapacity struct {
	Version int
	Objects int
}

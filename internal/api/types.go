package api

import "time"

type Delivery struct {
	ID           int    `json:"id"`
	DatasetID    *int   `json:"dataset_id"`
	Status       string `json:"status"`
	AttemptCount int    `json:"attempt_count"`
}

type DeliveryEnvelope struct {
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
	Status             string `json:"status"`
	ConsumerAlias      string `json:"consumer_alias"`
	DestinationAlias   string `json:"destination_alias"`
	FeedAlias          string `json:"feed_alias"`
	SubscriptionActive bool   `json:"subscription_active"`
}

type DownloadGrant struct {
	URL               string            `json:"url"`
	Headers           map[string]string `json:"headers"`
	ExpiresAt         time.Time         `json:"expires_at"`
	ContentType       *string           `json:"content_type"`
	SizeBytes         int64             `json:"size_bytes"`
	SHA256            string            `json:"sha256"`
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

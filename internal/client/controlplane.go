package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/health"
)

type ControlPlane struct {
	baseURL       string
	consumerToken string
	client        *http.Client
}

func NewControlPlane(baseURL string, consumerToken string, timeout time.Duration) (*ControlPlane, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("control plane URL is required")
	}
	if strings.TrimSpace(consumerToken) == "" {
		return nil, fmt.Errorf("consumer token is required")
	}
	return &ControlPlane{
		baseURL:       baseURL,
		consumerToken: strings.TrimSpace(consumerToken),
		client:        &http.Client{Timeout: timeout},
	}, nil
}

func NewBootstrapControlPlane(baseURL string, timeout time.Duration) (*ControlPlane, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("control plane URL is required")
	}
	return &ControlPlane{
		baseURL: baseURL,
		client:  &http.Client{Timeout: timeout},
	}, nil
}

func (c *ControlPlane) EnrollNode(
	ctx context.Context,
	enrollmentToken string,
	runtimeToken string,
	metadata map[string]string,
) (api.NodeEnrollResponse, error) {
	var output api.NodeEnrollResponse
	input := api.NodeEnrollRequest{
		EnrollmentToken: strings.TrimSpace(enrollmentToken),
		RuntimeToken:    strings.TrimSpace(runtimeToken),
		Metadata:        metadata,
	}
	err := c.request(ctx, http.MethodPost, "", "/exports/consumer/nodes/enroll", nil, input, &output)
	if err == nil {
		err = output.SourceIdentity.Validate()
	}
	return output, err
}

func (c *ControlPlane) NodeConfig(ctx context.Context) (api.NodeRuntimeConfigResponse, error) {
	var output api.NodeRuntimeConfigResponse
	err := c.request(ctx, http.MethodGet, "", "/exports/consumer/nodes/config", nil, nil, &output)
	if err == nil {
		err = output.SourceIdentity.Validate()
	}
	return output, err
}

func (c *ControlPlane) Heartbeat(ctx context.Context, installationID api.InstallationID, metadata map[string]string, nodeHealth health.Snapshot) (api.ConsumerNode, error) {
	var output api.ConsumerNode
	input := api.NodeHeartbeatRequest{Metadata: metadata, NodeHealth: nodeHealth}
	err := c.request(ctx, http.MethodPost, installationID, "/exports/consumer/nodes/heartbeat", nil, input, &output)
	return output, err
}

func (c *ControlPlane) Readiness(ctx context.Context, feedAlias string, destinationAlias string) (api.ConsumerReadiness, error) {
	var output api.ConsumerReadiness
	values := url.Values{}
	values.Set("feed_alias", feedAlias)
	values.Set("destination_alias", destinationAlias)
	err := c.request(ctx, http.MethodGet, "", "/exports/consumer/readiness", values, nil, &output)
	if err == nil {
		err = output.SourceIdentity.Validate()
	}
	return output, err
}

func (c *ControlPlane) WaitForDeliveries(ctx context.Context, installationID api.InstallationID,
	feedAlias, destinationAlias string, waitFor time.Duration) error {
	if c.client.Timeout > 0 {
		waitFor = min(waitFor, c.client.Timeout*4/5)
	}
	values := url.Values{}
	values.Set("feed_alias", feedAlias)
	values.Set("destination_alias", destinationAlias)
	values.Set("wait_seconds", strconv.FormatFloat(waitFor.Seconds(), 'f', 3, 64))
	var output []api.DeliveryEnvelope
	if err := c.request(ctx, http.MethodGet, installationID, "/exports/consumer/deliveries/wait", values, nil, &output); err != nil {
		return err
	}
	if len(output) > 1 {
		return api.ProtocolError{Message: "delivery wait response exceeds its bound"}
	}
	for _, envelope := range output {
		if err := envelope.SourceIdentity.Require(installationID); err != nil {
			return err
		}
	}
	return nil
}

func (c *ControlPlane) ClaimBatch(ctx context.Context, installationID api.InstallationID, feedAlias string, destinationAlias string, limit int) (api.ClaimBatchResponse, error) {
	var output api.ClaimBatchResponse
	input := api.ClaimBatchRequest{
		FeedAlias:        feedAlias,
		DestinationAlias: destinationAlias,
		Limit:            limit,
	}
	err := c.request(ctx, http.MethodPost, installationID, "/exports/consumer/deliveries/claim-batch", nil, input, &output)
	if err == nil {
		if len(output.Claims) > limit {
			return output, api.ProtocolError{Message: "claim response exceeds requested free slots"}
		}
		seen := make(map[int]bool, len(output.Claims))
		for _, claim := range output.Claims {
			if claim.Envelope == nil {
				return output, api.ProtocolError{Message: "claim response has no delivery envelope"}
			}
			if err := claim.Envelope.SourceIdentity.Require(installationID); err != nil {
				return output, err
			}
			id := claim.Envelope.Delivery.ID
			if id <= 0 || seen[id] {
				return output, api.ProtocolError{Message: "claim response contains an invalid or duplicate delivery ID"}
			}
			seen[id] = true
		}
	}
	return output, err
}

func (c *ControlPlane) Claim(ctx context.Context, installationID api.InstallationID, deliveryID int, destinationAlias string) (api.ClaimedDelivery, error) {
	var output api.ClaimedDelivery
	values := url.Values{}
	values.Set("destination_alias", destinationAlias)
	err := c.request(
		ctx,
		http.MethodPost,
		installationID,
		"/exports/consumer/deliveries/"+strconv.Itoa(deliveryID)+"/claim",
		values,
		nil,
		&output,
	)
	if err == nil {
		err = output.SourceIdentity.Require(installationID)
	}
	return output, err
}

func (c *ControlPlane) Ack(ctx context.Context, installationID api.InstallationID, deliveryID int, destinationAlias string, claimToken string, externalRef *string) error {
	values := url.Values{}
	values.Set("destination_alias", destinationAlias)
	input := api.AckRequest{ClaimToken: claimToken, ExternalRef: externalRef}
	return c.request(
		ctx,
		http.MethodPost,
		installationID,
		"/exports/consumer/deliveries/"+strconv.Itoa(deliveryID)+"/ack",
		values,
		input,
		nil,
	)
}

func (c *ControlPlane) AckBatch(ctx context.Context, installationID api.InstallationID, destinationAlias string, items []api.AckBatchItemRequest) (api.AckBatchResponse, error) {
	var output api.AckBatchResponse
	values := url.Values{}
	values.Set("destination_alias", destinationAlias)
	input := api.AckBatchRequest{Items: items}
	err := c.request(ctx, http.MethodPost, installationID, "/exports/consumer/deliveries/ack-batch", values, input, &output)
	return output, err
}

func (c *ControlPlane) Reject(ctx context.Context, installationID api.InstallationID, deliveryID int, destinationAlias string, claimToken string, reason string) error {
	values := url.Values{}
	values.Set("destination_alias", destinationAlias)
	input := api.RejectRequest{ClaimToken: claimToken, Reason: reason}
	return c.request(
		ctx,
		http.MethodPost,
		installationID,
		"/exports/consumer/deliveries/"+strconv.Itoa(deliveryID)+"/reject",
		values,
		input,
		nil,
	)
}

func (c *ControlPlane) request(
	ctx context.Context,
	method string,
	installationID api.InstallationID,
	path string,
	query url.Values,
	input any,
	output any,
) error {
	var body *bytes.Reader
	if input == nil {
		body = bytes.NewReader(nil)
	} else {
		raw, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	endpoint := c.baseURL + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	if installationID != "" {
		if err := installationID.Validate(); err != nil {
			return err
		}
		request.Header.Set(api.InstallationHeader, string(installationID))
	}
	if c.consumerToken != "" {
		request.Header.Set("Authorization", "Bearer "+c.consumerToken)
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.client.Do(request)
	if err != nil {
		return err
	}
	if err := errorFromResponse(response); err != nil {
		return err
	}
	defer response.Body.Close()
	if output == nil {
		return nil
	}
	return json.NewDecoder(response.Body).Decode(output)
}

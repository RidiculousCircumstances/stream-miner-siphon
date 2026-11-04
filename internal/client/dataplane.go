package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

type DataPlane struct {
	baseURL       string
	consumerToken string
	client        *http.Client
}

func NewDataPlane(baseURL string, consumerToken string, timeout time.Duration) (*DataPlane, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("data plane URL is required")
	}
	if strings.TrimSpace(consumerToken) == "" {
		return nil, fmt.Errorf("consumer token is required")
	}
	return &DataPlane{
		baseURL:       baseURL,
		consumerToken: strings.TrimSpace(consumerToken),
		client:        &http.Client{Timeout: timeout},
	}, nil
}

func (c *DataPlane) Readiness(ctx context.Context) (api.SourceIdentity, error) {
	var output api.SourceIdentity
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/ready", nil)
	if err != nil {
		return output, err
	}
	response, err := c.client.Do(request)
	if err != nil {
		return output, err
	}
	if err := errorFromResponse(response); err != nil {
		return output, err
	}
	defer response.Body.Close()
	if err := json.NewDecoder(response.Body).Decode(&output); err != nil {
		return output, err
	}
	return output, output.Validate()
}

func (c *DataPlane) DownloadGrantsBatch(
	ctx context.Context,
	installationID api.InstallationID,
	destinationAlias string,
	items []api.DownloadGrantBatchItemRequest,
) (api.DownloadGrantBatchResponse, error) {
	var output api.DownloadGrantBatchResponse
	values := url.Values{}
	values.Set("destination_alias", destinationAlias)
	input := api.DownloadGrantBatchRequest{Items: items}
	raw, err := json.Marshal(input)
	if err != nil {
		return output, err
	}
	endpoint := c.baseURL + "/exports/download-grants/batch?" + values.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return output, err
	}
	if err := installationID.Validate(); err != nil {
		return output, err
	}
	request.Header.Set(api.InstallationHeader, string(installationID))
	request.Header.Set("Authorization", "Bearer "+c.consumerToken)
	request.Header.Set("Content-Type", "application/json")
	response, err := c.client.Do(request)
	if err != nil {
		return output, err
	}
	if err := errorFromResponse(response); err != nil {
		return output, err
	}
	defer response.Body.Close()
	if err := json.NewDecoder(response.Body).Decode(&output); err != nil {
		return output, err
	}
	for _, item := range output.Grants {
		if err := item.Grant.Format.Validate(); err != nil {
			return output, err
		}
		if err := item.Grant.SourceIdentity.Require(installationID); err != nil {
			return output, err
		}
	}
	return output, nil
}

func (c *DataPlane) OpenGrant(ctx context.Context, grant api.DownloadGrant) (io.ReadCloser, error) {
	if err := grant.Format.Validate(); err != nil {
		return nil, err
	}
	if err := grant.SourceIdentity.Validate(); err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, grant.URL, nil)
	if err != nil {
		return nil, err
	}
	for key, value := range grant.Headers {
		request.Header.Set(key, value)
	}
	response, err := c.client.Do(request)
	if err != nil {
		return nil, err
	}
	if err := errorFromResponse(response); err != nil {
		return nil, err
	}
	return response.Body, nil
}

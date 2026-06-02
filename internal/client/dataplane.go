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

	"github.com/RidiculousCircumstances/stream-miner-export-consumer-node/internal/api"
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

func (c *DataPlane) Readiness(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/ready", nil)
	if err != nil {
		return err
	}
	response, err := c.client.Do(request)
	if err != nil {
		return err
	}
	if err := errorFromResponse(response); err != nil {
		return err
	}
	_ = response.Body.Close()
	return nil
}

func (c *DataPlane) DownloadGrantsBatch(
	ctx context.Context,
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
	return output, json.NewDecoder(response.Body).Decode(&output)
}

func (c *DataPlane) OpenGrant(ctx context.Context, grant api.DownloadGrant) (io.ReadCloser, error) {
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

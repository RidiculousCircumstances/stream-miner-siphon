package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/batchstream"
)

// BatchCapacity negotiates before any body is sent. A service/network error is
// an error; unsupported completion contracts fail before Claim.
func (c *DataPlane) BatchCapacity(ctx context.Context, source api.InstallationID) (api.BatchCapacity, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/ready", nil)
	if err != nil {
		return api.BatchCapacity{}, err
	}
	response, err := c.client.Do(request)
	if err != nil {
		return api.BatchCapacity{}, err
	}
	if err = errorFromResponse(response); err != nil {
		return api.BatchCapacity{}, err
	}
	defer response.Body.Close()
	var ready struct {
		api.SourceIdentity
		Versions  []int `json:"batch_stream_versions"`
		Admission struct {
			Global int `json:"global_objects"`
			Source int `json:"source_objects"`
		} `json:"object_admission"`
	}
	if err = json.NewDecoder(io.LimitReader(response.Body, 64*1024)).Decode(&ready); err != nil {
		return api.BatchCapacity{}, err
	}
	if err = ready.SourceIdentity.Require(source); err != nil {
		return api.BatchCapacity{}, err
	}
	for _, version := range ready.Versions {
		if version == batchstream.Version {
			if ready.Admission.Global <= 0 || ready.Admission.Source <= 0 {
				return api.BatchCapacity{}, fmt.Errorf("batch data plane has no positive object admission budget")
			}
			return api.BatchCapacity{Version: batchstream.Version, Objects: min(ready.Admission.Global, ready.Admission.Source, batchstream.MaxItems)}, nil
		}
	}
	return api.BatchCapacity{}, api.ProtocolError{Message: "data plane lacks the verified batch completion contract"}
}

func (c *DataPlane) OpenBatch(ctx context.Context, items []api.BatchDownloadItem) (io.ReadCloser, error) {
	if len(items) == 0 || len(items) > batchstream.MaxItems {
		return nil, fmt.Errorf("invalid export batch size")
	}
	type ticket struct {
		DeliveryID int    `json:"delivery_id"`
		Ticket     string `json:"ticket"`
	}
	input := struct {
		Version int      `json:"version"`
		Items   []ticket `json:"items"`
	}{Version: batchstream.Version}
	ids := map[int]bool{}
	var total int64
	source := items[0].Grant.InstallationID
	for _, item := range items {
		if item.DeliveryID <= 0 || ids[item.DeliveryID] || item.Grant.Format != api.FormatRaw || item.Grant.SizeBytes < 0 || item.Grant.SizeBytes > batchstream.MaxBytes {
			return nil, fmt.Errorf("invalid export batch item")
		}
		if err := item.Grant.SourceIdentity.Require(source); err != nil {
			return nil, err
		}
		ids[item.DeliveryID] = true
		total += item.Grant.SizeBytes
		if total > batchstream.MaxBytes {
			return nil, fmt.Errorf("export batch byte budget exceeded")
		}
		bearer := ""
		for key, value := range item.Grant.Headers {
			if strings.EqualFold(key, "authorization") {
				bearer = value
			}
		}
		token, ok := strings.CutPrefix(bearer, "Bearer ")
		if !ok || token == "" || len(token) > 8192 {
			return nil, fmt.Errorf("export batch grant has no bounded ticket")
		}
		input.Items = append(input.Items, ticket{item.DeliveryID, token})
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/objects/download-batch", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := c.client.Do(request)
	if err != nil {
		return nil, err
	}
	if err = errorFromResponse(response); err != nil {
		return nil, err
	}
	media, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || media != batchstream.MediaType {
		response.Body.Close()
		return nil, fmt.Errorf("unsupported export batch media type")
	}
	return response.Body, nil
}

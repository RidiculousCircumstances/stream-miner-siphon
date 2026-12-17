package client

import (
	"encoding/json"
	"fmt"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const admissionScopeHeader = "X-Export-Admission-Scope"

type APIError struct {
	Message        string
	StatusCode     int
	ReasonCode     string
	AdmissionScope string
	Retryable      bool
	RetryAfterSec  *int
}

func (e APIError) Error() string {
	if e.ReasonCode != "" {
		return fmt.Sprintf("HTTP %d %s: %s", e.StatusCode, e.ReasonCode, e.Message)
	}
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
}

func retryAfterSeconds(response *http.Response) *int {
	raw := strings.TrimSpace(response.Header.Get("Retry-After"))
	if raw == "" {
		return nil
	}
	if seconds, err := strconv.Atoi(raw); err == nil && seconds > 0 {
		return &seconds
	}
	if when, err := http.ParseTime(raw); err == nil {
		seconds := int(time.Until(when).Seconds())
		if seconds > 0 {
			return &seconds
		}
	}
	return nil
}

func errorFromResponse(response *http.Response) error {
	if response.StatusCode < 400 {
		return nil
	}
	defer response.Body.Close()
	message := strings.TrimSpace(http.StatusText(response.StatusCode))
	reason := ""
	if raw, err := io.ReadAll(io.LimitReader(response.Body, 16*1024)); err == nil && len(raw) > 0 {
		bodyMessage, bodyReason := parseErrorBody(raw)
		if bodyMessage != "" {
			message = bodyMessage
		}
		reason = bodyReason
	}
	if reason == api.InstallationMismatchReason {
		return api.ProtocolError{Message: "installation changed during active delivery; restart the node"}
	}
	scope := response.Header.Get(admissionScopeHeader)
	switch scope {
	case "global", "source", "ticket":
	default:
		scope = ""
	}
	return APIError{
		AdmissionScope: scope,
		Message:        message,
		StatusCode:     response.StatusCode,
		ReasonCode:     reason,
		Retryable:      response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500,
		RetryAfterSec:  retryAfterSeconds(response),
	}
}

func parseErrorBody(raw []byte) (string, string) {
	var payload struct {
		Detail any `json:"detail"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return strings.TrimSpace(string(raw)), ""
	}
	switch detail := payload.Detail.(type) {
	case string:
		return strings.TrimSpace(detail), ""
	case map[string]any:
		message := text(detail["message"])
		reason := text(detail["reason_code"])
		return message, reason
	default:
		return strings.TrimSpace(string(raw)), ""
	}
}

func text(value any) string {
	if value == nil {
		return ""
	}
	if s, ok := value.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

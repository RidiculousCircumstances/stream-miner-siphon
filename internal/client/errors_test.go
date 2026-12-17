package client

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

func TestActiveInstallationMismatchIsFatalProtocolError(t *testing.T) {
	response := &http.Response{StatusCode: http.StatusConflict, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"detail":{"reason_code":"export_installation_mismatch","message":"different installation"}}`))}
	err := errorFromResponse(response)
	var protocol api.ProtocolError
	if !errors.As(err, &protocol) {
		t.Fatalf("installation mismatch may be retried: %v", err)
	}
}

func TestAdmissionScopeAndRevokedAuthorityRemainDistinct(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusUnauthorized} {
		response := &http.Response{StatusCode: status, Header: http.Header{admissionScopeHeader: []string{"source"}, "Retry-After": []string{"2"}}, Body: io.NopCloser(strings.NewReader(`{"detail":{"reason_code":"capacity_or_authority","message":"refused"}}`))}
		err := errorFromResponse(response)
		var failure APIError
		if !errors.As(err, &failure) || failure.StatusCode != status || failure.Retryable != (status == http.StatusTooManyRequests) || failure.AdmissionScope != "source" || failure.RetryAfterSec == nil || *failure.RetryAfterSec != 2 {
			t.Fatalf("lost response boundary: %+v", err)
		}
	}
}

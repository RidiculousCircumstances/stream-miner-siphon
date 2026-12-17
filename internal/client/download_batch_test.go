package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestBatchNegotiationPreservesLegacyCapabilityAndSourceFence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		version   int
		wantError bool
	}{
		{"missing-budget", 200, `{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":2,"batch_stream_versions":[1]}`, 0, true},
		{"legacy", 200, `{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":2}`, 0, false},
		{"batch", 200, `{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":2,"batch_stream_versions":[1],"object_admission":{"global_objects":32,"source_objects":8}}`, 1, false},
		{"unknown-version", 200, `{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":2,"batch_stream_versions":[99]}`, 0, false},
		{"wrong-source", 200, `{"installation_id":"22222222-2222-4222-8222-222222222222","protocol_version":2,"batch_stream_versions":[1],"object_admission":{"global_objects":32,"source_objects":8}}`, 0, true},
		{"wrong-protocol", 200, `{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":1}`, 0, true},
		{"unavailable", 503, `{}`, 0, true},
		{"unauthorized", 401, `{}`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/ready" || r.Method != http.MethodGet {
					t.Errorf("unexpected negotiation path: %s", r.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			plane, err := NewDataPlane(server.URL, "unused-consumer-token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			plane.client = server.Client()
			version, err := plane.BatchCapacity(context.Background(), testInstallation)
			if (err != nil) != tc.wantError || version.Version != tc.version {
				t.Fatalf("version=%+v error=%v", version, err)
			}
		})
	}
}

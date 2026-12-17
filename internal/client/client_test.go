package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/health"
)

func TestControlPlaneSendsTokenAndClaimTokenOnTerminalUpdates(t *testing.T) {
	var bodies []map[string]any
	var authorizations []string
	var installations []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		authorizations = append(authorizations, request.Header.Get("Authorization"))
		installations = append(installations, request.Header.Get(api.InstallationHeader))
		bodies = append(bodies, requestBody(t, request))
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/exports/consumer/deliveries/10/claim":
			_, _ = writer.Write([]byte(`{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":3,"delivery":{"id":10,"status":"claimed","attempt_count":1},"claim_token":"claim-token"}`))
		case "/exports/consumer/deliveries/10/ack", "/exports/consumer/deliveries/10/reject":
			_, _ = writer.Write([]byte(`{}`))
		default:
			http.NotFound(writer, request)
		}
	}))
	t.Cleanup(server.Close)
	cp, err := NewControlPlane(server.URL, "consumer-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := cp.Claim(context.Background(), testInstallation, 10, "warehouse-main")
	if err != nil {
		t.Fatal(err)
	}
	externalRef := "sink://orders/1"
	if err := cp.Ack(context.Background(), testInstallation, 10, "warehouse-main", claim.ClaimToken, &externalRef); err != nil {
		t.Fatal(err)
	}
	if err := cp.Reject(context.Background(), testInstallation, 10, "warehouse-main", claim.ClaimToken, "sink failed"); err != nil {
		t.Fatal(err)
	}
	if claim.ClaimToken != "claim-token" {
		t.Fatalf("unexpected claim token: %q", claim.ClaimToken)
	}
	for _, header := range authorizations {
		if header != "Bearer consumer-token" {
			t.Fatalf("unexpected Authorization header %q", header)
		}
	}
	for _, source := range installations {
		if source != string(testInstallation) {
			t.Fatalf("missing source qualification: %q", source)
		}
	}
	if bodies[1]["claim_token"] != "claim-token" || bodies[2]["claim_token"] != "claim-token" {
		t.Fatalf("terminal update bodies must include claim token, got %+v", bodies)
	}
}

func TestControlPlaneReadinessDoesNotListOrClaimDeliveries(t *testing.T) {
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		paths = append(paths, request.URL.String())
		if request.URL.Path != "/exports/consumer/readiness" {
			http.NotFound(writer, request)
			return
		}
		if request.Header.Get(api.InstallationHeader) != "" {
			t.Fatal("discovery requires no prior source")
		}
		if request.Header.Get("Authorization") != "Bearer consumer-token" {
			t.Fatalf("missing consumer token")
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":3,"status":"ready","consumer_alias":"warehouse","destination_alias":"warehouse-main","feed_alias":"orders","subscription_active":true}`))
	}))
	t.Cleanup(server.Close)
	cp, err := NewControlPlane(server.URL, "consumer-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	readiness, err := cp.Readiness(context.Background(), "orders", "warehouse-main")
	if err != nil {
		t.Fatal(err)
	}
	if !readiness.SubscriptionActive || readiness.ConsumerAlias != "warehouse" {
		t.Fatalf("unexpected readiness: %+v", readiness)
	}
	if len(paths) != 1 || paths[0] != "/exports/consumer/readiness?destination_alias=warehouse-main&feed_alias=orders" {
		t.Fatalf("readiness must use only readiness endpoint, got %+v", paths)
	}
}

func TestControlPlaneHeartbeatSendsTypedNodeHealth(t *testing.T) {
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/exports/consumer/nodes/heartbeat" {
			http.NotFound(writer, request)
			return
		}
		body = requestBody(t, request)
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"id":7,"consumer_alias":"warehouse","destination_alias":"main","feed_alias":"orders","alias":"node-a","status":"active","runtime_state":"active","config_version":1,"config":{"data_plane_url":"https://dp.example.com","sink":"file","max_object_size_bytes":100,"spool_max_bytes":1000,"batch_size":5,"poll_interval_sec":1,"retry_attempts":2,"retry_backoff_sec":1,"drain_timeout_sec":30,"control_plane_timeout_sec":5,"data_plane_timeout_sec":10,"http_sink_timeout_sec":10,"refresh_after_sec":60}}`))
	}))
	t.Cleanup(server.Close)
	cp, err := NewControlPlane(server.URL, "runtime-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := health.NewSnapshot(
		health.SourceHeartbeat,
		health.StatusDegraded,
		health.ReasonPendingAckBlocked,
		map[string]health.CheckState{"pending_ack_journal": health.CheckWarning, "control_plane": health.CheckOK},
	).WithPendingAckCount(2)
	if _, err := cp.Heartbeat(context.Background(), testInstallation, map[string]string{"runtime": "go"}, snapshot); err != nil {
		t.Fatal(err)
	}
	nodeHealth, ok := body["node_health"].(map[string]any)
	if !ok {
		t.Fatalf("missing node_health body: %+v", body)
	}
	if nodeHealth["reason_code"] != string(health.ReasonPendingAckBlocked) {
		t.Fatalf("unexpected node health: %+v", nodeHealth)
	}
	if body["metadata"].(map[string]any)["runtime"] != "go" {
		t.Fatalf("missing metadata: %+v", body)
	}
}

func TestControlPlaneEnrollmentDoesNotRequireBearerAndRuntimeConfigUsesToken(t *testing.T) {
	var enrollAuthorization string
	var configAuthorization string
	var enrollmentRuntimeToken string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/exports/consumer/nodes/enroll":
			enrollAuthorization = request.Header.Get("Authorization")
			enrollmentRuntimeToken = requestBody(t, request)["runtime_token"].(string)
			_, _ = writer.Write([]byte(`{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":3,"node":{"id":7,"consumer_alias":"warehouse","destination_alias":"main","feed_alias":"orders","alias":"node-a","status":"active","config_version":1,"config":{"data_plane_url":"https://dp.example.com","sink":"file","max_object_size_bytes":100,"spool_max_bytes":1000,"batch_size":5,"poll_interval_sec":1,"retry_attempts":2,"retry_backoff_sec":1,"drain_timeout_sec":30,"control_plane_timeout_sec":5,"data_plane_timeout_sec":10,"http_sink_timeout_sec":10,"refresh_after_sec":60}},"config":{"data_plane_url":"https://dp.example.com","sink":"file","max_object_size_bytes":100,"spool_max_bytes":1000,"batch_size":5,"poll_interval_sec":1,"retry_attempts":2,"retry_backoff_sec":1,"drain_timeout_sec":30,"control_plane_timeout_sec":5,"data_plane_timeout_sec":10,"http_sink_timeout_sec":10,"refresh_after_sec":60}}`))
		case "/exports/consumer/nodes/config":
			configAuthorization = request.Header.Get("Authorization")
			_, _ = writer.Write([]byte(`{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":3,"node":{"id":7,"consumer_alias":"warehouse","destination_alias":"main","feed_alias":"orders","alias":"node-a","status":"active","config_version":2,"config":{"data_plane_url":"https://dp.example.com","sink":"file","max_object_size_bytes":100,"spool_max_bytes":1000,"batch_size":5,"poll_interval_sec":1,"retry_attempts":2,"retry_backoff_sec":1,"drain_timeout_sec":30,"control_plane_timeout_sec":5,"data_plane_timeout_sec":10,"http_sink_timeout_sec":10,"refresh_after_sec":60}},"consumer_alias":"warehouse","destination_alias":"main","feed_alias":"orders","config_version":2,"refresh_after_sec":60,"config":{"data_plane_url":"https://dp.example.com","sink":"file","max_object_size_bytes":100,"spool_max_bytes":1000,"batch_size":5,"poll_interval_sec":1,"retry_attempts":2,"retry_backoff_sec":1,"drain_timeout_sec":30,"control_plane_timeout_sec":5,"data_plane_timeout_sec":10,"http_sink_timeout_sec":10,"refresh_after_sec":60}}`))
		default:
			http.NotFound(writer, request)
		}
	}))
	t.Cleanup(server.Close)
	bootstrap, err := NewBootstrapControlPlane(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	runtimeToken := "runtime-token-from-node-012345678901234567890123"
	_, err = bootstrap.EnrollNode(context.Background(), "enroll-token", runtimeToken, map[string]string{"runtime": "go"})
	if err != nil {
		t.Fatal(err)
	}
	cp, err := NewControlPlane(server.URL, runtimeToken, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := cp.NodeConfig(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if enrollAuthorization != "" {
		t.Fatalf("enrollment must not send bearer token, got %q", enrollAuthorization)
	}
	if configAuthorization != "Bearer "+runtimeToken {
		t.Fatalf("runtime config must use locally generated runtime token, got %q", configAuthorization)
	}
	if enrollmentRuntimeToken != runtimeToken {
		t.Fatalf("enrollment did not send the locally generated runtime token")
	}
	if runtime.ConfigVersion != 2 || runtime.Node.ID != 7 {
		t.Fatalf("unexpected runtime config: %+v", runtime)
	}
}

func TestClientMapsRetryAfterAndReasonCode(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Retry-After", "17")
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusTooManyRequests)
		_, _ = writer.Write([]byte(`{"detail":{"reason_code":"export_consumer_rate_limited","message":"rate limited"}}`))
	}))
	t.Cleanup(server.Close)
	cp, err := NewControlPlane(server.URL, "consumer-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = cp.Claim(context.Background(), testInstallation, 10, "warehouse-main")
	apiErr, ok := err.(APIError)
	if !ok {
		t.Fatalf("expected APIError, got %T %v", err, err)
	}
	if apiErr.StatusCode != 429 || !apiErr.Retryable || apiErr.RetryAfterSec == nil || *apiErr.RetryAfterSec != 17 {
		t.Fatalf("unexpected API error: %+v", apiErr)
	}
	if apiErr.ReasonCode != "export_consumer_rate_limited" {
		t.Fatalf("unexpected reason code: %q", apiErr.ReasonCode)
	}
}

func TestDataPlaneSendsClaimTokenOnGrantBatchAndGrantHeadersOnStream(t *testing.T) {
	var grantBody map[string]any
	var streamAuthorization string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/exports/download-grants/batch":
			if request.Header.Get("Authorization") != "Bearer consumer-token" {
				t.Fatalf("missing consumer token")
			}
			grantBody = requestBody(t, request)
			writer.Header().Set("Content-Type", "application/json")
			_, _ = writer.Write([]byte(`{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":3,"grants":[{"delivery_id":10,"grant":{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":3,"url":"` + serverURL(request) + `/object","headers":{"authorization":"Bearer ticket"},"expires_at":"2026-06-02T00:00:00Z","size_bytes":2,"sha256":"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","format": "raw", "suggested_filename":"orders.json"}}],"errors":[]}`))
		case "/object":
			streamAuthorization = request.Header.Get("Authorization")
			_, _ = writer.Write([]byte("{}"))
		default:
			http.NotFound(writer, request)
		}
	}))
	t.Cleanup(server.Close)
	dp, err := NewDataPlane(server.URL, "consumer-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	grants, err := dp.DownloadGrantsBatch(
		context.Background(),
		testInstallation,
		"warehouse-main",
		[]api.DownloadGrantBatchItemRequest{{DeliveryID: 10, ClaimToken: "claim-token"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(grants.Grants) != 1 {
		t.Fatalf("expected one grant, got %+v", grants)
	}
	items, ok := grantBody["items"].([]any)
	if !ok || len(items) != 1 || items[0].(map[string]any)["claim_token"] != "claim-token" {
		t.Fatalf("grant request must include claim token, got %+v", grantBody)
	}
	body, err := dp.OpenGrant(context.Background(), grants.Grants[0].Grant)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	raw, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != "{}" || streamAuthorization != "Bearer ticket" {
		t.Fatalf("unexpected stream response/header: body=%q auth=%q", raw, streamAuthorization)
	}
}

func TestDataPlaneReadinessUsesReadyEndpoint(t *testing.T) {
	var path string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		path = request.URL.Path
		_, _ = writer.Write([]byte(`{"installation_id":"11111111-1111-4111-8111-111111111111","protocol_version":3,"status":"ready"}`))
	}))
	t.Cleanup(server.Close)
	dp, err := NewDataPlane(server.URL, "consumer-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dp.Readiness(context.Background()); err != nil {
		t.Fatal(err)
	}
	if path != "/ready" {
		t.Fatalf("expected /ready, got %q", path)
	}
}

func requestBody(t *testing.T, request *http.Request) map[string]any {
	t.Helper()
	raw, err := io.ReadAll(request.Body)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		return map[string]any{}
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	return decoded
}

func serverURL(request *http.Request) string {
	return "http://" + request.Host
}

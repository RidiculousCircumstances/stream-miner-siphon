package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestDeliveryWaitUsesScopedCredentialAndClampsToHTTPTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/exports/consumer/deliveries/wait" || r.Method != http.MethodGet ||
			r.Header.Get("Authorization") != "Bearer consumer" ||
			r.Header.Get("X-Stream-Miner-Installation-ID") != string(testInstallation) ||
			r.URL.Query().Get("feed_alias") != "feed" || r.URL.Query().Get("destination_alias") != "destination" {
			t.Errorf("wait lost its scope: %s headers=%v", r.URL, r.Header)
		}
		seconds, err := strconv.ParseFloat(r.URL.Query().Get("wait_seconds"), 64)
		if err != nil || seconds != .8 {
			t.Errorf("wait exceeds request budget: %v %v", seconds, err)
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	defer server.Close()
	cp, err := NewControlPlane(server.URL, "consumer", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.WaitForDeliveries(context.Background(), testInstallation, "feed", "destination", 20*time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestDeliveryWaitCancellationClosesHTTPRequest(t *testing.T) {
	entered, exited := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(exited)
	}))
	defer server.Close()
	cp, err := NewControlPlane(server.URL, "consumer", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- cp.WaitForDeliveries(ctx, testInstallation, "feed", "destination", time.Second) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("wait did not reach server")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected wait error: %v", err)
	}
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("request remained open after cancellation")
	}
}

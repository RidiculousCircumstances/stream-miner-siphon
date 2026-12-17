package node

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

func TestReadyGrantGroupsCoalesceAvailableCompatibleClaims(t *testing.T) {
	n := newTestNode(t, &fakeCP{}, &fakeDP{}, &recordingSink{})
	n.cfg.DownloadBatchSize = 8
	n.cfg.PrefetchCount = 32
	n.cfg.PrefetchBytes = 2048
	p := newTransferPool(n, context.Background())
	defer p.cancel()
	defer p.cancelAdmission()
	p.batch = true
	p.negotiated = true
	p.objectLimit = 8
	p.pending = 6
	a, b := "source-a", "source-b"
	claims := make([]api.ClaimedDelivery, 6)
	for i := range claims {
		e := testEnvelope(i + 1)
		if i%2 == 0 {
			e.SourceKey = &a
		} else {
			e.SourceKey = &b
		}
		claims[i] = api.ClaimedDelivery{Envelope: &e}
	}
	p.awaitingGrants = [][]api.ClaimedDelivery{claims[:2], claims[2:5], claims[5:]}
	first := p.takeReadyClaims()
	second := p.takeReadyClaims()
	for i, want := range []int{1, 3, 5} {
		if len(first) != 3 || claimedDeliveryID(first[i]) != want {
			t.Fatalf("first group %v", first)
		}
	}
	for i, want := range []int{2, 4, 6} {
		if len(second) != 3 || claimedDeliveryID(second[i]) != want {
			t.Fatalf("second group %v", second)
		}
	}
	if len(p.awaitingGrants) != 0 {
		t.Fatal("ready claim group lost or retained")
	}
}

func TestBatchCompatibilityRequiresEveryAuthorityRouteField(t *testing.T) {
	original := testEnvelope(1)
	for _, change := range []func(*api.DeliveryEnvelope){
		func(e *api.DeliveryEnvelope) { e.InstallationID = "22222222-2222-4222-8222-222222222222" },
		func(e *api.DeliveryEnvelope) { e.ProtocolVersion++ },
		func(e *api.DeliveryEnvelope) { e.FeedAlias = "other-feed" },
		func(e *api.DeliveryEnvelope) { e.SourceGroupAlias = "other-group" },
		func(e *api.DeliveryEnvelope) { e.ConsumerAlias = "other-consumer" },
		func(e *api.DeliveryEnvelope) { e.DestinationAlias = "other-destination" },
		func(e *api.DeliveryEnvelope) { s := "opaque-source"; e.SourceKey = &s },
	} {
		changed := original
		change(&changed)
		if sameClaimRoute(api.ClaimedDelivery{Envelope: &original}, api.ClaimedDelivery{Envelope: &changed}) {
			t.Fatal("incompatible route grouped")
		}
	}
}

func TestExpiredBatchMemberDoesNotDiscardLiveObject(t *testing.T) {
	body := []byte("one live body")
	cp := &poolControlPlane{acked: make(chan int, 4)}
	grant := testGrant(body)
	grant.ExpiresAt = time.Now().Add(time.Minute)
	dp := &batchFixturePlane{poolDataPlane: poolDataPlane{grant: grant}, body: body, attempts: map[string]int{}, rejected: "no injected429"}
	root := t.TempDir()
	writer, err := sink.NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	n := newTestNode(t, cp, dp, writer)
	n.cfg.DownloadBatchSize = 4
	n.cfg.PrefetchCount = 32
	n.cfg.PrefetchBytes = 2048
	jobs := make([]transfer, 2)
	for i := range jobs {
		e := testEnvelope(i + 1)
		jobs[i] = transfer{source: testInstallation, claim: api.ClaimedDelivery{Envelope: &e, ClaimToken: "claim"}, grant: grant}
	}
	jobs[0].grant.ExpiresAt = time.Now().Add(-time.Second)
	result := n.runBatchOnce(context.Background(), testInstallation, jobs, RunOnceResult{Seen: 2}, 8)
	if result.Progressed != 1 || len(cp.acked) != 1 || <-cp.acked != 2 {
		t.Fatalf("wrong per-object progress %+v", result)
	}
	if len(dp.groups) != 1 || len(dp.groups[0]) != 1 || dp.groups[0][0] != 2 {
		t.Fatalf("expired member reached transfer: %v", dp.groups)
	}
	if _, err := os.Stat(filepath.Join(root, string(testInstallation), "orders", "1-orders.json")); !os.IsNotExist(err) {
		t.Fatal("expired body published")
	}
}

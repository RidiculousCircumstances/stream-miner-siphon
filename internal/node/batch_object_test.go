package node

import (
	"io"
	"sync"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

func TestBatchObjectNodeSharesDeliveryResourcesWithoutCopyingLoopState(t *testing.T) {
	writer, err := sink.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	n := newTestNode(t, &poolControlPlane{}, &batchFixturePlane{}, writer)
	n.lastJournalSample = time.Now()
	reader, body := io.Pipe()
	defer reader.Close()
	defer body.Close()
	credits := make(chan struct{}, 2)
	start := make(chan struct{})
	var wait sync.WaitGroup
	wait.Add(1)
	go func() {
		defer wait.Done()
		<-start
		for range 10000 {
			n.lastJournalSample = time.Now()
		}
	}()
	defer wait.Wait()
	close(start)
	for range 10000 {
		child := n.batchObjectNode(reader, writer, credits)
		if !child.lastJournalSample.IsZero() {
			t.Fatal("object worker copied mutable polling-loop state")
		}
		if child.cp != n.cp || child.spool != n.spool || child.journal != n.journal || child.logger != n.logger || child.cfg.DownloadConcurrency != n.cfg.DownloadConcurrency {
			t.Fatal("object worker lost shared delivery resources or configuration")
		}
		plane, ok := child.dp.(*objectPlane)
		if !ok || plane.DataPlane != n.dp || plane.reader != reader || plane.opened {
			t.Fatal("object worker lost its isolated stream")
		}
		bounded, ok := child.sink.(boundedSpoolSink)
		if !ok || bounded.Spooled != writer || bounded.credits != credits {
			t.Fatal("object worker lost the shared sink admission limit")
		}
	}
}

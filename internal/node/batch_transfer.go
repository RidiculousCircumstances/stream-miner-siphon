package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

type batchPlane interface {
	BatchCapacity(context.Context, api.InstallationID) (api.BatchCapacity, error)
	OpenBatch(context.Context, []api.BatchDownloadItem) (io.ReadCloser, error)
}
type objectPlane struct {
	DataPlane
	reader *io.PipeReader
	opened bool
}

func (p *objectPlane) OpenGrant(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
	if p.opened {
		return nil, fmt.Errorf("batch object cannot reopen a consumed stream")
	}
	p.opened = true
	return p.reader, nil
}

type boundedSpoolSink struct {
	sink.Spooled
	credits chan struct{}
}

func (s boundedSpoolSink) Write(ctx context.Context, e api.DeliveryEnvelope, g api.DownloadGrant, p spool.Payload) (string, error) {
	select {
	case s.credits <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	defer func() { <-s.credits }()
	return s.Spooled.Write(ctx, e, g, p)
}
func (s boundedSpoolSink) ForgetPublication(source api.InstallationID, id int) error {
	if f, ok := s.Spooled.(interface {
		ForgetPublication(api.InstallationID, int) error
	}); ok {
		return f.ForgetPublication(source, id)
	}
	return nil
}

type batchReceiver struct {
	node         *Node
	ctx          context.Context
	jobs         map[int]transfer
	writers      map[int]*io.PipeWriter
	verified     int
	rateLimits   map[string]int
	retryWait    time.Duration
	readDuration time.Duration
	sinkTail     time.Duration
	terminal     map[int]bool
	refused      map[int]bool
	failed       chan claimResult
	completed    chan<- claimResult
	acks         *ackQueue
	wait         sync.WaitGroup
	sinkCredits  chan struct{}
}

func (r *batchReceiver) Open(id int) (io.Writer, error) {
	job, ok := r.jobs[id]
	if !ok {
		return nil, fmt.Errorf("unexpected batch delivery")
	}
	spooled, ok := r.node.sink.(sink.Spooled)
	if !ok {
		return nil, fmt.Errorf("batch requires a spooled sink")
	}
	reader, writer := io.Pipe()
	r.writers[id] = writer
	child := r.node.batchObjectNode(reader, spooled, r.sinkCredits)
	r.wait.Add(1)
	go func() {
		defer r.wait.Done()
		defer reader.Close()
		result := child.processClaim(r.ctx, job.source, job.claim, job.grant)
		result.deliveryID = id
		if result.ack != nil {
			r.completed <- claimResult{parked: true, deliveryID: id}
			r.acks.input <- result
		} else {
			r.failed <- result
		}
	}()
	return writer, nil
}

func (n *Node) batchObjectNode(reader *io.PipeReader, spooled sink.Spooled, credits chan struct{}) Node {
	return Node{
		cfg: n.cfg, cp: n.cp,
		dp:    &objectPlane{DataPlane: n.dp, reader: reader},
		sink:  boundedSpoolSink{Spooled: spooled, credits: credits},
		spool: n.spool, journal: n.journal, logger: n.logger,
	}
}

func (r *batchReceiver) Complete(id int) error {
	r.terminal[id] = true
	r.verified++
	return r.writers[id].Close()
}
func (r *batchReceiver) Refuse(id int, reason string) error {
	r.terminal[id] = true
	r.refused[id] = true
	failure := api.ProtocolError{Message: "batch delivery refused"}
	if writer := r.writers[id]; writer != nil {
		return writer.CloseWithError(failure)
	}
	outcome := r.node.recoverableClaimFailure(id, "download", failure)
	outcome.deliveryID = id
	r.failed <- outcome
	return nil
}
func (r *batchReceiver) Abort(err error) {
	if errors.Is(err, io.EOF) {
		// Only Complete may close an object with EOF after its verified End.
		// A batch boundary EOF must remain an error in the object's spool reader.
		err = fmt.Errorf("batch ended before verified completion: %w", io.ErrUnexpectedEOF)
	}
	for id := range r.jobs {
		if r.terminal[id] {
			continue
		}
		r.terminal[id] = true
		if writer := r.writers[id]; writer != nil {
			_ = writer.CloseWithError(err)
		} else {
			outcome := r.node.recoverableClaimFailure(id, "download", err)
			outcome.deliveryID = id
			r.failed <- outcome
		}
	}
}

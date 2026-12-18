package pendingack

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"
)

const QueueLimit = 64
const MaximumBatchSize = 32

type Options struct {
	BatchSize int
	MaxWait   time.Duration
}

func DefaultOptions() Options { return Options{BatchSize: 8, MaxWait: 2 * time.Millisecond} }
func (o Options) validate() error {
	if o.BatchSize < 1 || o.BatchSize > MaximumBatchSize || o.MaxWait < 0 || o.MaxWait > 10*time.Millisecond {
		return fmt.Errorf("journal batch must be 1..32 with wait 0..10ms")
	}
	return nil
}

type Stage string

const (
	StageBegin       Stage = "begin_sink"
	StageComplete    Stage = "pending_ack"
	StageDelete      Stage = "delete_ack"
	StageMaintenance Stage = "maintenance"
)

type mutation interface {
	stage() Stage
	apply(*sql.Tx) error
}
type writeRequest struct {
	ctx     context.Context
	op      mutation
	arrived time.Time
	result  chan error
}
type groupWriter struct {
	queue     chan writeRequest
	done      chan struct{}
	submit    sync.RWMutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
	options   Options
}

func (j *Journal) startWriter(o Options) {
	j.writer = &groupWriter{queue: make(chan writeRequest, QueueLimit), done: make(chan struct{}), options: o}
	go j.writeLoop()
}
func (j *Journal) write(ctx context.Context, op mutation) error {
	w := j.writer
	w.submit.RLock()
	defer w.submit.RUnlock()
	if w.closed {
		return sql.ErrConnDone
	}
	request := writeRequest{ctx: ctx, op: op, arrived: time.Now(), result: make(chan error, 1)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case w.queue <- request:
	}
	// Once accepted, join its definite local outcome. Cancellation cannot turn an
	// unobserved late COMMIT into permission to invoke the sink or ACK.
	return <-request.result
}
func (j *Journal) closeWriter() error {
	w := j.writer
	w.closeOnce.Do(func() {
		w.submit.Lock()
		w.closed = true
		close(w.queue)
		w.submit.Unlock()
		<-w.done
		w.closeErr = j.db.Close()
		if j.release != nil {
			w.closeErr = errors.Join(w.closeErr, j.release())
		}
	})
	return w.closeErr
}
func (j *Journal) writeLoop() {
	w := j.writer
	defer close(w.done)
	defer j.refreshDiagnostics()
	ticker := time.NewTicker(diagnosticInterval)
	defer ticker.Stop()
	var next *writeRequest
	for {
		var first writeRequest
		if next != nil {
			first = *next
			next = nil
		} else {
			select {
			case <-ticker.C:
				j.refreshDiagnostics()
				continue
			case r, ok := <-w.queue:
				if !ok {
					return
				}
				first = r
			}
		}
		batch := []writeRequest{first}
		remaining := time.Until(first.arrived.Add(w.options.MaxWait))
		if first.op.stage() == StageMaintenance {
			remaining = 0
		}
		if remaining < 0 {
			remaining = 0
		}
		timer := time.NewTimer(remaining)
	collect:
		for first.op.stage() != StageDelete && len(batch) < w.options.BatchSize {
			select {
			case r, ok := <-w.queue:
				if !ok {
					break collect
				}
				if r.op.stage() != first.op.stage() {
					next = &r
					break collect
				}
				batch = append(batch, r)
			default:
				if remaining <= 0 {
					break collect
				}
				select {
				case r, ok := <-w.queue:
					if !ok {
						break collect
					}
					if r.op.stage() != first.op.stage() {
						next = &r
						break collect
					}
					batch = append(batch, r)
				case <-timer.C:
					break collect
				}
			}
		}
		timer.Stop()
		j.commitGroup(batch)
		select {
		case <-ticker.C:
			j.refreshDiagnostics()
		default:
		}
	}
}
func (j *Journal) commitGroup(batch []writeRequest) {
	errorsByItem := make([]error, len(batch))
	started := time.Now()
	tx, err := j.db.Begin()
	if err == nil {
		for i, r := range batch {
			if errorsByItem[i] = r.ctx.Err(); errorsByItem[i] != nil {
				continue
			}
			if _, err = tx.Exec("SAVEPOINT journal_item"); err != nil {
				break
			}
			itemErr := r.op.apply(tx)
			if itemErr != nil {
				if _, err = tx.Exec("ROLLBACK TO journal_item"); err != nil {
					err = errors.Join(itemErr, err)
					break
				}
			}
			if _, err = tx.Exec("RELEASE journal_item"); err != nil {
				break
			}
			errorsByItem[i] = itemErr
		}
		if err != nil {
			_ = tx.Rollback()
		} else {
			err = tx.Commit()
		}
	}
	// No item succeeds on a failed or uncertain COMMIT, even if SQLite actually
	// persisted it. The existing identity/claim-fenced replay is the recovery path.
	if err == nil {
		err = j.protectFiles()
	}
	duration := time.Since(started)
	applied := 0
	for i, r := range batch {
		if err == nil && errorsByItem[i] == nil {
			if op, ok := r.op.(deleteAcknowledged); ok {
				for _, e := range op.outcomes {
					if e == nil {
						applied++
					}
				}
			} else {
				applied++
			}
		}
	}
	j.recordGroup(batch[0].op.stage(), applied, duration, err)
	for i, r := range batch {
		if err == nil && errorsByItem[i] == nil {
			if op, ok := r.op.(beginSink); ok {
				j.reserveCommittedBody(op.Record)
			}
		}
	}
	for i, r := range batch {
		result := errorsByItem[i]
		if err != nil {
			result = err
		}
		if op, ok := r.op.(deleteAcknowledged); ok {
			for _, e := range op.outcomes {
				if result != nil {
					e = result
				}
				j.recordOutcome(r.op.stage(), len(batch), time.Since(r.arrived), duration, e)
			}
		} else {
			j.recordOutcome(r.op.stage(), len(batch), time.Since(r.arrived), duration, result)
		}
		r.result <- result
	}
}

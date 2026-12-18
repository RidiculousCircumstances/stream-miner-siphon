package pendingack

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"modernc.org/sqlite"
	"sync/atomic"
	"testing"
	"time"
)

var faultSequence atomic.Int64
var injectedCommitError = errors.New("injected COMMIT outcome")

type faultDriver struct {
	base sqlite.Driver
	mode atomic.Int32
}

func (d *faultDriver) Open(name string) (driver.Conn, error) {
	c, e := d.base.Open(name)
	if e != nil {
		return nil, e
	}
	return &faultConn{Conn: c, owner: d}, nil
}

type faultConn struct {
	driver.Conn
	owner *faultDriver
}

func (c *faultConn) Begin() (driver.Tx, error) {
	tx, e := c.Conn.Begin()
	if e != nil {
		return nil, e
	}
	return faultTx{tx, c.owner}, nil
}

type faultTx struct {
	driver.Tx
	owner *faultDriver
}

func (t faultTx) Commit() error {
	switch t.owner.mode.Swap(0) {
	case 1:
		_ = t.Tx.Rollback()
		return injectedCommitError
	case 2:
		if err := t.Tx.Commit(); err != nil {
			return err
		}
		return injectedCommitError
	default:
		return t.Tx.Commit()
	}
}
func faultJournal(t *testing.T) (*Journal, *faultDriver) {
	t.Helper()
	j := batchJournal(t, Options{8, 0})
	path := j.path
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	d := &faultDriver{}
	name := fmt.Sprintf("journal-fault-%d", faultSequence.Add(1))
	sql.Register(name, d)
	db, err := sql.Open(name, path+"?_pragma=synchronous(FULL)")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	next := &Journal{db: db, path: path, freeSpace: diskFree, policy: defaultAdmissionPolicy()}
	next.refreshDiagnostics()
	next.startWriter(Options{8, 10 * time.Millisecond})
	t.Cleanup(func() { _ = next.Close() })
	return next, d
}
func TestCommitFailureAndUnknownOutcomeRecoverEveryStage(t *testing.T) {
	for _, mode := range []int32{1, 2} {
		for _, stage := range []Stage{StageBegin, StageComplete, StageDelete} {
			t.Run(fmt.Sprintf("mode%d-%s", mode, stage), func(t *testing.T) {
				j, d := faultJournal(t)
				r := batchRecord(1)
				if stage != StageBegin {
					if err := j.BeginSinkAttempt(r); err != nil {
						t.Fatal(err)
					}
				}
				if stage == StageDelete {
					if err := j.CompleteSinkAttempt(r); err != nil {
						t.Fatal(err)
					}
				}
				d.mode.Store(mode)
				apply := func() error {
					switch stage {
					case StageBegin:
						return j.BeginSinkAttempt(r)
					case StageComplete:
						return j.CompleteSinkAttempt(r)
					default:
						return j.DeleteAcknowledged(context.Background(), []Acknowledged{acknowledged(r)})[0]
					}
				}
				if err := apply(); !errors.Is(err, injectedCommitError) {
					t.Fatalf("caller received false success: %v", err)
				}
				pending, _ := j.Count()
				attempts, _ := j.SinkAttemptCount()
				switch stage {
				case StageBegin:
					if pending != 0 || attempts != int(mode-1) {
						t.Fatalf("state %d %d", pending, attempts)
					}
				case StageComplete:
					if pending != int(mode-1) || attempts != 2-int(mode) {
						t.Fatalf("state %d %d", pending, attempts)
					}
				case StageDelete:
					if pending != 2-int(mode) || attempts != 0 {
						t.Fatalf("state %d %d", pending, attempts)
					}
				}
				if err := apply(); err != nil {
					t.Fatalf("exact replay failed: %v", err)
				}
			})
		}
	}
}

func TestUnknownGroupCommitFailsEveryCallerAndKeepsEveryIdentity(t *testing.T) {
	j, d := faultJournal(t)
	d.mode.Store(2)
	one := writeRequest{ctx: context.Background(), op: beginSink{batchRecord(1)}, arrived: time.Now(), result: make(chan error, 1)}
	two := writeRequest{ctx: context.Background(), op: beginSink{batchRecord(2)}, arrived: one.arrived, result: make(chan error, 1)}
	j.writer.queue <- one
	j.writer.queue <- two
	for _, r := range []writeRequest{one, two} {
		if err := <-r.result; !errors.Is(err, injectedCommitError) {
			t.Fatalf("group member received false success %v", err)
		}
	}
	if count, _ := j.SinkAttemptCount(); count != 2 {
		t.Fatalf("committed-but-unknown group lost a neighbour: %d", count)
	}
	stats := j.Snapshot().Stages[stageIndex(StageBegin)]
	if stats.Groups != 1 || stats.Errors != 2 {
		t.Fatalf("not one failed group: groups%d errors%d", stats.Groups, stats.Errors)
	}
	for _, id := range []int{1, 2} {
		if err := j.BeginSinkAttempt(batchRecord(id)); err != nil {
			t.Fatal(err)
		}
	}
}

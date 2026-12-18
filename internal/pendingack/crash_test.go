package pendingack

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

type crashBeforeCommit struct{ mutation }

func (op crashBeforeCommit) apply(tx *sql.Tx) error {
	if err := op.mutation.apply(tx); err != nil {
		return err
	}
	os.Exit(91)
	return nil
}
func TestJournalCrashHelper(t *testing.T) {
	path := os.Getenv("SIPHON_TEST_CRASH_DB")
	if path == "" {
		return
	}
	stage := Stage(os.Getenv("SIPHON_TEST_CRASH_STAGE"))
	before := os.Getenv("SIPHON_TEST_CRASH_BOUNDARY") == "before"
	j, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	r := batchRecord(1)
	var op mutation
	switch stage {
	case StageBegin:
		op = beginSink{r}
	case StageComplete:
		op = completeSink{r}
	case StageDelete:
		op = deleteAcknowledged{[]Acknowledged{acknowledged(r)}, make([]error, 1)}
	default:
		t.Fatal("bad stage")
	}
	if before {
		op = crashBeforeCommit{op}
	}
	if err := j.write(context.Background(), op); err != nil {
		t.Fatal(err)
	}
	os.Exit(92) // durable COMMIT returned; no Close/checkpoint or deferred cleanup.
}
func TestRestartBeforeAndAfterEveryCommitBoundary(t *testing.T) {
	for _, stage := range []Stage{StageBegin, StageComplete, StageDelete} {
		for _, boundary := range []string{"before", "after"} {
			t.Run(string(stage)+"-"+boundary, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), Filename)
				j, err := Open(path)
				if err != nil {
					t.Fatal(err)
				}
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
				if err := j.Close(); err != nil {
					t.Fatal(err)
				}
				cmd := exec.Command(os.Args[0], "-test.run=^TestJournalCrashHelper$")
				cmd.Env = append(os.Environ(), "SIPHON_TEST_CRASH_DB="+path, "SIPHON_TEST_CRASH_STAGE="+string(stage), "SIPHON_TEST_CRASH_BOUNDARY="+boundary)
				output, err := cmd.CombinedOutput()
				exit, ok := err.(*exec.ExitError)
				want := 92
				if boundary == "before" {
					want = 91
				}
				if !ok || exit.ExitCode() != want {
					t.Fatalf("child %v %s", err, output)
				}
				j, err = Open(path)
				if err != nil {
					t.Fatal(err)
				}
				defer j.Close()
				var check string
				if err := j.db.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil || check != "ok" {
					t.Fatalf("integrity %s %v", check, err)
				}
				pending, _ := j.Count()
				attempts, _ := j.SinkAttemptCount()
				after := 0
				if boundary == "after" {
					after = 1
				}
				switch stage {
				case StageBegin:
					if pending != 0 || attempts != after {
						t.Fatalf("state%d,%d", pending, attempts)
					}
				case StageComplete:
					if pending != after || attempts != 1-after {
						t.Fatalf("state%d,%d", pending, attempts)
					}
				case StageDelete:
					if pending != 1-after || attempts != 0 {
						t.Fatalf("state%d,%d", pending, attempts)
					}
				}
				fmt.Fprintf(os.Stdout, "crash-proof stage=%s boundary=%s integrity=%s pending=%d attempts=%d\n", stage, boundary, check, pending, attempts)
			})
		}
	}
}

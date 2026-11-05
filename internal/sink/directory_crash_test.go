//go:build linux || darwin

package sink

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"golang.org/x/sys/unix"
)

func TestDirectoryCrashRecovery(t *testing.T) {
	const rootVariable = "SIPHON_TEST_CRASH_ROOT"
	const phaseVariable = "SIPHON_TEST_CRASH_PHASE"
	const abruptExit = 91
	content := directoryTar(t, tarEntry{header: tar.Header{Name: "file", Typeflag: tar.TypeReg}, data: "original"})
	grant := directoryGrant(content)
	leaf := fmt.Sprintf("%d-%s", envelope().Delivery.ID, grant.SuggestedFilename)
	if root := os.Getenv(rootVariable); root != "" {
		writer, err := NewDirectory(root, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if os.Getenv(phaseVariable) == "prepared" {
			attempt := writer.attemptPath(testInstallation, envelope().Delivery.ID)
			payload := filepath.Join(attempt, publicationPayload)
			if err := os.MkdirAll(payload, 0o700); err != nil {
				t.Fatal(err)
			}
			if _, err := extractDirectory(context.Background(), bytes.NewReader(content), payload, grant); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(root, string(testInstallation), "orders", noSourceDirectory, leaf)
			if err := writePublication(attempt, publicationIntent{Target: target, SHA256: grant.SHA256, SizeBytes: grant.SizeBytes, Destination: envelope().DestinationAlias}); err != nil {
				t.Fatal(err)
			}
			if err := unix.Fsync(writer.stageFD); err != nil {
				t.Fatal(err)
			}
		} else {
			if _, err := writer.WriteStream(context.Background(), envelope(), grant, openDirectoryBytes(content)); err != nil {
				t.Fatal(err)
			}
		}
		os.Exit(abruptExit)
	}
	for _, phase := range []string{"prepared", "published"} {
		t.Run(phase, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "watched")
			child := exec.Command(os.Args[0], "-test.run=^TestDirectoryCrashRecovery$")
			child.Env = append(os.Environ(), rootVariable+"="+root, phaseVariable+"="+phase)
			output, err := child.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != abruptExit {
				t.Fatalf("crash fixture: %v %s", err, output)
			}
			target := filepath.Join(root, string(testInstallation), "orders", noSourceDirectory, leaf)
			if phase == "published" {
				if err := os.RemoveAll(target); err != nil {
					t.Fatal(err)
				}
			}
			writer, err := NewDirectory(root, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			_, err = writer.WriteStream(context.Background(), envelope(), grant, func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
				t.Error("verified archive downloaded again after crash")
				return nil, errors.New("unexpected download")
			})
			if err != nil {
				t.Fatal(err)
			}
			if phase == "prepared" {
				body, err := os.ReadFile(filepath.Join(target, "file"))
				if err != nil || string(body) != "original" {
					t.Fatal("prepared tree not published")
				}
			} else if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("consumed tree recreated")
			}
		})
	}
}

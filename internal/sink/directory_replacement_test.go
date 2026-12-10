//go:build linux || darwin

package sink

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
	"golang.org/x/sys/unix"
)

func configuredDirectory(t *testing.T, root string) *Directory {
	t.Helper()
	writer, err := NewDirectoryWithLayout(root, 1<<20,
		layout.Settings{Template: "{source_key}/{dataset_name}", Conflict: layout.Replace})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	return writer
}

func namedDelivery(id int) api.DeliveryEnvelope {
	env := envelope()
	source := "source-1"
	env.SourceKey, env.DatasetName, env.Delivery.ID = &source, "dataset-2", id
	return env
}

func bundle(t *testing.T, name string) []byte {
	t.Helper()
	return directoryTar(t, tarEntry{header: tar.Header{Name: name, Typeflag: tar.TypeReg}, data: name})
}

func TestConfiguredPublicationRejectsLateOlderDelivery(t *testing.T) {
	root := filepath.Join(t.TempDir(), "output")
	writer := configuredDirectory(t, root)
	ctx := context.Background()
	old, new := bundle(t, "old"), bundle(t, "new")
	started, release, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := writer.WriteStream(ctx, namedDelivery(41), directoryGrant(old), func(ctx context.Context, grant api.DownloadGrant) (io.ReadCloser, error) {
			close(started)
			<-release
			return openDirectoryBytes(old)(ctx, grant)
		})
		result <- err
	}()
	<-started
	path, err := writer.WriteStream(ctx, namedDelivery(42), directoryGrant(new), openDirectoryBytes(new))
	close(release)
	lateErr := <-result
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(root, "source-1", "dataset-2") {
		t.Fatal(path)
	}
	if lateErr == nil || !strings.Contains(lateErr.Error(), "superseded") {
		t.Fatalf("older result was not fenced: %v", lateErr)
	}
	if _, err := os.Stat(filepath.Join(path, "new")); err != nil {
		t.Fatal(err)
	}
	if err := writer.ForgetPublication(testInstallation, 42); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.WriteStream(ctx, namedDelivery(42), directoryGrant(new), func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
		t.Fatal("accepted replay downloaded the result again")
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("accepted folder recreated: %v", err)
	}
	foreign := namedDelivery(100)
	foreign.InstallationID = "43ac03d7-1959-4737-86ae-c3e4bddcf431"
	grant := directoryGrant(new)
	grant.InstallationID = foreign.InstallationID
	if _, err := writer.WriteStream(ctx, foreign, grant, openDirectoryBytes(new)); err == nil {
		t.Fatal("foreign installation replaced target")
	}
}

func TestConfiguredPublicationRecoversInterruptedSwap(t *testing.T) {
	for _, phase := range []string{"before_swap", "after_swap_and_consume"} {
		t.Run(phase, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "output")
			writer := configuredDirectory(t, root)
			old, new := bundle(t, "old"), bundle(t, "new")
			ctx := context.Background()
			target, err := writer.WriteStream(ctx, namedDelivery(41), directoryGrant(old), openDirectoryBytes(old))
			if err != nil {
				t.Fatal(err)
			}
			attempt := writer.attemptPath(testInstallation, 42)
			payload := filepath.Join(attempt, publicationPayload)
			if err := os.MkdirAll(payload, 0o700); err != nil {
				t.Fatal(err)
			}
			grant := directoryGrant(new)
			if _, err := extractDirectory(ctx, strings.NewReader(string(new)), payload, grant); err != nil {
				t.Fatal(err)
			}
			var info unix.Stat_t
			if err := unix.Stat(payload, &info); err != nil {
				t.Fatal(err)
			}
			intent := publicationIntent{Replace: true, InstallationID: testInstallation, DeliveryID: 42,
				Target: target, SHA256: grant.SHA256, SizeBytes: grant.SizeBytes,
				Destination: namedDelivery(42).DestinationAlias, Device: uint64(info.Dev), Inode: info.Ino}
			if err := writePublication(attempt, intent); err != nil {
				t.Fatal(err)
			}
			record := writer.targetRecord(target)
			journal, err := writer.readTargetState(record)
			if err != nil {
				t.Fatal(err)
			}
			journal.Pending = &intent
			if err := writeTargetState(record, journal); err != nil {
				t.Fatal(err)
			}
			if phase == "after_swap_and_consume" {
				fd, err := openPrivateDirectory(attempt)
				if err != nil {
					t.Fatal(err)
				}
				parent, err := openPrivateDirectory(filepath.Dir(target))
				if err != nil {
					t.Fatal(err)
				}
				err = exchangeDirectories(fd, publicationPayload, parent, filepath.Base(target))
				_ = unix.Close(fd)
				_ = unix.Close(parent)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.RemoveAll(target); err != nil {
					t.Fatal(err)
				}
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			writer = configuredDirectory(t, root)
			if _, err := writer.WriteStream(ctx, namedDelivery(42), grant, func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
				t.Fatal("verified stage should be recovered without re-download")
				return nil, nil
			}); err != nil {
				t.Fatal(err)
			}
			if phase == "before_swap" {
				if _, err := os.Stat(filepath.Join(target, "new")); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(filepath.Join(target, "old")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("old files mixed with new: %v", err)
				}
			} else if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("consumed output was recreated: %v", err)
			}
			if err := writer.ForgetPublication(testInstallation, 42); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(attempt); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("displaced directory retained: %v", err)
			}
		})
	}
}

func TestConfiguredPublicationDownloadsDifferentPathsConcurrently(t *testing.T) {
	root := filepath.Join(t.TempDir(), "output")
	writer := configuredDirectory(t, root)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	content := bundle(t, "complete")
	started := make(chan int, 2)
	finished := make(chan error, 2)
	publish := make(chan struct{})
	for id, dataset := range []string{"one", "two"} {
		delivery := namedDelivery(id + 100)
		delivery.DatasetName = dataset
		go func() {
			_, err := writer.WriteStream(ctx, delivery, directoryGrant(content), func(ctx context.Context, grant api.DownloadGrant) (io.ReadCloser, error) {
				started <- delivery.Delivery.ID
				select {
				case <-publish:
					return openDirectoryBytes(content)(ctx, grant)
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
			finished <- err
		}()
	}
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("download for one destination blocked a different destination")
		}
	}
	close(publish)
	for range 2 {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
	for _, dataset := range []string{"one", "two"} {
		if _, err := os.Stat(filepath.Join(root, "source-1", dataset, "complete")); err != nil {
			t.Fatal(err)
		}
	}
}

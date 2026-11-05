//go:build linux || darwin

package sink

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

func TestDirectoryRestartRecoversPublicationAfterConsumerChanges(t *testing.T) {
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprint("remove=", remove), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "watched")
			content := directoryTar(t, tarEntry{header: tar.Header{Name: "file", Typeflag: tar.TypeReg}, data: "original"})
			grant := directoryGrant(content)
			writer, err := NewDirectory(root, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			target, err := writer.WriteStream(context.Background(), envelope(), grant, openDirectoryBytes(content))
			if err != nil {
				t.Fatal(err)
			}
			if remove {
				err = os.RemoveAll(target)
			} else {
				err = os.WriteFile(filepath.Join(target, "file"), []byte("consumer result"), 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			writer, err = NewDirectory(root, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			mustNotDownload := func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
				t.Error("completed output was downloaded again")
				return nil, errors.New("unexpected download")
			}
			again, err := writer.WriteStream(context.Background(), envelope(), grant, mustNotDownload)
			if err != nil || again != target {
				t.Fatalf("recovery failed: %s %v", again, err)
			}
			if remove {
				if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("consumed directory recreated")
				}
			} else {
				body, err := os.ReadFile(filepath.Join(target, "file"))
				if err != nil || string(body) != "consumer result" {
					t.Fatal("consumer data overwritten")
				}
			}
			grant.SHA256 = "different"
			if _, err := writer.WriteStream(context.Background(), envelope(), grant, mustNotDownload); err == nil {
				t.Fatal("different fingerprint accepted")
			}
			if err := writer.ForgetPublication(testInstallation, envelope().Delivery.ID); err != nil {
				t.Fatal(err)
			}
			entries, _ := os.ReadDir(writer.stage)
			if len(entries) != 0 {
				t.Fatal("publication metadata leaked")
			}
		})
	}
}

func TestDirectoryWritersOverlapAndCloseWaits(t *testing.T) {
	writer, err := NewDirectory(filepath.Join(t.TempDir(), "watched"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	content := directoryTar(t, tarEntry{header: tar.Header{Name: "file", Typeflag: tar.TypeReg}, data: "body"})
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	finished := make(chan error, 2)
	for id := 1; id <= 2; id++ {
		e := envelope()
		e.Delivery.ID = id
		go func() {
			_, err := writer.WriteStream(context.Background(), e, directoryGrant(content), func(ctx context.Context, g api.DownloadGrant) (io.ReadCloser, error) {
				entered <- struct{}{}
				<-release
				return openDirectoryBytes(content)(ctx, g)
			})
			finished <- err
		}()
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("directory downloads are serialized")
		}
	}
	closed := make(chan error, 1)
	go func() { closed <- writer.Close() }()
	select {
	case <-closed:
		t.Fatal("close did not wait for active writers")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	for range 2 {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

func TestDirectoryRetriesIfConsumerRemovesEmptySourceParentDuringDownload(t *testing.T) {
	root := filepath.Join(t.TempDir(), "watched")
	writer, err := NewDirectory(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	content := directoryTar(t, tarEntry{header: tar.Header{Name: "file", Typeflag: tar.TypeReg}, data: "original"})
	grant := directoryGrant(content)
	_, err = writer.WriteStream(context.Background(), envelope(), grant, func(ctx context.Context, grant api.DownloadGrant) (io.ReadCloser, error) {
		if err := os.RemoveAll(filepath.Join(root, string(testInstallation), "orders", noSourceDirectory)); err != nil {
			t.Fatal(err)
		}
		return openDirectoryBytes(content)(ctx, grant)
	})
	if err == nil {
		t.Fatal("disappeared destination was mistaken for completed publication")
	}
	target, err := writer.WriteStream(context.Background(), envelope(), grant, func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
		t.Error("verified private payload was downloaded again")
		return nil, errors.New("unexpected download")
	})
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(target, "file"))
	if err != nil || string(body) != "original" {
		t.Fatal("prepared payload was lost after destination removal")
	}
}

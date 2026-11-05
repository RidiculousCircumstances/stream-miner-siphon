//go:build linux || darwin

package sink

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
)

type tarEntry struct {
	header tar.Header
	data   string
}

func directoryTar(t *testing.T, entries ...tarEntry) []byte {
	t.Helper()
	var output bytes.Buffer
	writer := tar.NewWriter(&output)
	for _, entry := range entries {
		header := entry.header
		header.ModTime = time.Unix(0, 0).UTC()
		header.Format = tar.FormatPAX
		if header.Typeflag == tar.TypeReg {
			header.Size = int64(len(entry.data))
		}
		if err := writer.WriteHeader(&header); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write([]byte(entry.data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return output.Bytes()
}

func directoryGrant(content []byte) api.DownloadGrant {
	grant := grantFor(content)
	grant.Format = api.FormatDirectoryTarV1
	grant.SuggestedFilename = "bundle"
	return grant
}

func openDirectoryBytes(content []byte) OpenGrant {
	return func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(content)), nil
	}
}

func TestDirectoryStreamsOutsideWatchedRootAndReplaysAfterRestart(t *testing.T) {
	root := filepath.Join(t.TempDir(), "watched")
	content := directoryTar(t,
		tarEntry{header: tar.Header{Name: "empty/", Typeflag: tar.TypeDir}},
		tarEntry{header: tar.Header{Name: "nested/", Typeflag: tar.TypeDir}},
		tarEntry{header: tar.Header{Name: "nested/текст", Typeflag: tar.TypeReg}, data: "hello"},
		tarEntry{header: tar.Header{Name: strings.Repeat("long", 50), Typeflag: tar.TypeReg}, data: "long-name"},
	)
	grant := directoryGrant(content)
	writer, err := NewDirectory(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewDirectory(root, 1<<20); err == nil {
		t.Fatal("second owner acquired staging lock")
	}
	observed := false
	open := func(ctx context.Context, grant api.DownloadGrant) (io.ReadCloser, error) {
		observed = true
		found, err := filepath.Glob(filepath.Join(root, string(testInstallation), "orders", "no-source", "*"))
		if err != nil || len(found) != 0 {
			t.Fatalf("partial output visible: %v %v", found, err)
		}
		if filepath.Dir(writer.stage) != filepath.Dir(root) || strings.HasPrefix(writer.stage, root+string(os.PathSeparator)) {
			t.Fatal("staging is inside watched root")
		}
		return openDirectoryBytes(content)(ctx, grant)
	}
	target, err := writer.WriteStream(context.Background(), envelope(), grant, open)
	if err != nil || !observed {
		t.Fatalf("stream failed: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(target, "nested", "текст"))
	if err != nil || string(body) != "hello" {
		t.Fatalf("wrong extracted bytes: %q %v", body, err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	writer, err = NewDirectory(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	again, err := writer.WriteStream(context.Background(), envelope(), grant, openDirectoryBytes(content))
	if err != nil || again != target {
		t.Fatalf("replay failed: %s %v", again, err)
	}
	if err := os.WriteFile(filepath.Join(target, "nested", "текст"), []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.WriteStream(context.Background(), envelope(), grant, openDirectoryBytes(content)); err != nil {
		t.Fatalf("consumer mutation prevented recovery: %v", err)
	}
	body, _ = os.ReadFile(filepath.Join(target, "nested", "текст"))
	if string(body) != "changed" {
		t.Fatal("existing target was overwritten")
	}
	if err := writer.ForgetPublication(testInstallation, envelope().Delivery.ID); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(writer.stage)
	if err != nil || len(entries) != 0 {
		t.Fatalf("staging leaked: %v %v", entries, err)
	}
}

func TestDirectoryRejectsUnsafeArchiveMembers(t *testing.T) {
	for _, entry := range []tarEntry{
		{header: tar.Header{Name: "../escape", Typeflag: tar.TypeReg}, data: "bad"},
		{header: tar.Header{Name: "/absolute", Typeflag: tar.TypeReg}},
		{header: tar.Header{Name: "a\\b", Typeflag: tar.TypeReg}},
		{header: tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"}},
		{header: tar.Header{Name: "link", Typeflag: tar.TypeLink, Linkname: "other"}},
		{header: tar.Header{Name: "fifo", Typeflag: tar.TypeFifo}},
		{header: tar.Header{Name: "parent/file", Typeflag: tar.TypeReg}},
		{header: tar.Header{Name: "file", Typeflag: tar.TypeReg, PAXRecords: map[string]string{"user.untrusted": "1"}}},
	} {
		t.Run(entry.header.Name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "watched")
			writer, err := NewDirectory(root, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			content := directoryTar(t, entry)
			_, err = writer.WriteStream(context.Background(), envelope(), directoryGrant(content), openDirectoryBytes(content))
			var failure Error
			if !errors.As(err, &failure) || failure.Retryable {
				t.Fatalf("unsafe archive accepted: %v", err)
			}
			targets, _ := filepath.Glob(filepath.Join(root, string(testInstallation), "orders", "no-source", "*"))
			if len(targets) != 0 {
				t.Fatalf("rejected archive published: %v", targets)
			}
		})
	}
}

func TestDirectoryRejectsDuplicateTruncatedConcatenatedAndWrongChecksum(t *testing.T) {
	entry := tarEntry{header: tar.Header{Name: "file", Typeflag: tar.TypeReg}, data: "hello"}
	complete := directoryTar(t, entry)
	for _, kind := range []string{"duplicate", "truncated", "concatenated", "checksum", "raw", "oversize"} {
		t.Run(kind, func(t *testing.T) {
			content := append([]byte(nil), complete...)
			grant := directoryGrant(content)
			switch kind {
			case "duplicate":
				content = directoryTar(t, entry, entry)
				grant = directoryGrant(content)
			case "truncated":
				content = content[:600]
			case "concatenated":
				content = append(content, complete...)
				grant = directoryGrant(content)
			case "checksum":
				grant.SHA256 = strings.Repeat("a", 64)
			case "raw":
				grant.Format = api.FormatRaw
			case "oversize":
				grant.SizeBytes = 2 << 20
			}
			writer, err := NewDirectory(filepath.Join(t.TempDir(), "watched"), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			if _, err := writer.WriteStream(context.Background(), envelope(), grant, openDirectoryBytes(content)); err == nil {
				t.Fatal("invalid archive accepted")
			}
			leftovers, _ := os.ReadDir(writer.stage)
			if len(leftovers) != 0 {
				t.Fatal("failed extraction leaked files")
			}
		})
	}
}

func TestDirectoryRestartsInterruptedStreamsAndCleansOwnedStaging(t *testing.T) {
	root := filepath.Join(t.TempDir(), "watched")
	writer, err := NewDirectory(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	content := directoryTar(t, tarEntry{header: tar.Header{Name: "file", Typeflag: tar.TypeReg}, data: strings.Repeat("data", 10000)})
	grant := directoryGrant(content)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := writer.WriteStream(cancelled, envelope(), grant, openDirectoryBytes(content)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost: %v", err)
	}
	old := filepath.Join(writer.stage, "delivery-interrupted")
	if err := os.Mkdir(old, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(old, "partial"), []byte("partial"), 0o600); err != nil {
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
	if _, err := os.Stat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("interrupted extraction retained")
	}
	target, err := writer.WriteStream(context.Background(), envelope(), grant, openDirectoryBytes(content))
	if err != nil {
		t.Fatal(err)
	}
	bytes, err := os.ReadFile(filepath.Join(target, "file"))
	if err != nil || sha256.Sum256(bytes) != sha256.Sum256([]byte(strings.Repeat("data", 10000))) {
		t.Fatal("restart lost content")
	}
}

func TestDirectoryDoesNotFollowExistingTargetLinks(t *testing.T) {
	root := filepath.Join(t.TempDir(), "watched")
	writer, err := NewDirectory(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	content := directoryTar(t, tarEntry{header: tar.Header{Name: "file", Typeflag: tar.TypeReg}, data: "hello"})
	grant := directoryGrant(content)
	target, err := writer.WriteStream(context.Background(), envelope(), grant, openDirectoryBytes(content))
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(target, "file")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(target, "file")); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.WriteStream(context.Background(), envelope(), grant, openDirectoryBytes(content)); err != nil {
		t.Fatalf("consumer symlink prevented metadata-only recovery: %v", err)
	}
	hash, _ := fileSHA256(outside)
	expected := sha256.Sum256([]byte("hello"))
	if hash != hex.EncodeToString(expected[:]) {
		t.Fatal("outside file changed")
	}
}

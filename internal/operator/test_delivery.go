package operator

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
)

type TestResult struct {
	TestPath   string `json:"test_path"`
	SamplePath string `json:"sample_path"`
	Replaced   bool   `json:"atomic_replacement_tested"`
	Removed    bool   `json:"test_workspace_removed"`
}

func TestDelivery(ctx context.Context, c config.Config, workspace string) (result TestResult, resultErr error) {
	if c.Sink != config.SinkDirectory {
		return result, fmt.Errorf("the isolated placement test requires the directory sink")
	}
	if _, err := os.Stat(c.FileDir); err == nil {
		if err := sink.CheckDirectoryLayout(c.FileDir, c.Layout); err != nil {
			return result, fmt.Errorf("configured output is unavailable: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return result, err
	}
	if workspace == "" {
		dir, err := os.MkdirTemp(filepath.Dir(c.FileDir), ".siphon-diagnostic-")
		if err != nil {
			return result, err
		}
		workspace = dir
		defer func() {
			if err := os.RemoveAll(workspace); err != nil && resultErr == nil {
				resultErr = err
			} else if err == nil {
				result.Removed = true
			}
		}()
	}
	root := filepath.Join(workspace, "isolated-output")
	settings := c.Layout
	// The test workspace is private. Group ownership on the real root is checked separately.
	settings.Access = layout.Private
	writer, err := sink.NewDirectoryWithLayout(root, c.MaxObjectSizeBytes, settings)
	if err != nil {
		return result, err
	}
	defer writer.Close()
	streaming := any(writer).(sink.Streaming)
	sourceKey := "test-source"
	envelope := api.DeliveryEnvelope{
		SourceIdentity: api.SourceIdentity{InstallationID: "82a86a75-76d5-4571-bc53-e621b0b147bc", ProtocolVersion: api.ConsumerProtocolVersion},
		Delivery:       api.Delivery{ID: 1}, DatasetName: "test-dataset", SourceKey: &sourceKey, FeedAlias: "test-feed", DestinationAlias: "test-destination",
	}
	path, err := writeTestArchive(ctx, streaming, envelope, "first.txt")
	if err != nil {
		return result, err
	}
	if settings.Configured() && settings.Conflict == layout.Replace {
		envelope.Delivery.ID++
		path, err = writeTestArchive(ctx, streaming, envelope, "second.txt")
		if err != nil {
			return result, err
		}
		if _, err := os.Stat(filepath.Join(path, "first.txt")); !os.IsNotExist(err) {
			return result, fmt.Errorf("test replacement retained old contents")
		}
		if _, err := os.Stat(filepath.Join(path, "second.txt")); err != nil {
			return result, err
		}
		result.Replaced = true
	}
	relative, err := filepath.Rel(root, path)
	if err != nil {
		return result, err
	}
	result.TestPath = path
	result.SamplePath = filepath.Join(c.FileDir, relative)
	return result, nil
}

func writeTestArchive(ctx context.Context, writer sink.Streaming, envelope api.DeliveryEnvelope, filename string) (string, error) {
	var data bytes.Buffer
	tarWriter := tar.NewWriter(&data)
	body := []byte("Siphon isolated placement test\n")
	if err := tarWriter.WriteHeader(&tar.Header{Name: filename, Mode: 0o600, Size: int64(len(body)), Format: tar.FormatUSTAR}); err != nil {
		return "", err
	}
	if _, err := tarWriter.Write(body); err != nil {
		return "", err
	}
	if err := tarWriter.Close(); err != nil {
		return "", err
	}
	grant := api.DownloadGrant{SourceIdentity: envelope.SourceIdentity, Format: api.FormatDirectoryTarV1,
		SizeBytes: int64(data.Len()), SHA256: fmt.Sprintf("%x", sha256.Sum256(data.Bytes())),
		SuggestedFilename: envelope.DatasetName}
	return writer.WriteStream(ctx, envelope, grant, func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data.Bytes())), nil
	})
}

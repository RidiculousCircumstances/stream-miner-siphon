//go:build linux

package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/sink"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
)

type receipt struct {
	Operation string `json:"operation"`
	Path      string `json:"path"`
	Kind      string `json:"kind"`
	Size      int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

func main() {
	root := flag.String("root", "", "private disposable guest filesystem root")
	flag.Parse()
	if *root == "" {
		fail(fmt.Errorf("root is required"))
	}
	if err := write(*root); err != nil {
		fail(err)
	}
}

func fail(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }

func write(root string) error {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}
	data := bytes.Repeat([]byte("durable-result-payload\n"), 50000)
	input := filepath.Join(root, "source")
	if err := os.WriteFile(input, data, 0o600); err != nil {
		return err
	}
	source := api.SourceIdentity{InstallationID: "11111111-1111-4111-8111-111111111111", ProtocolVersion: api.ConsumerProtocolVersion}
	datasetID := 1
	envelope := api.DeliveryEnvelope{SourceIdentity: source, Delivery: api.Delivery{ID: 1, DatasetID: &datasetID}, FeedAlias: "native", DatasetName: "result", DestinationAlias: "native"}
	sum := sha256.Sum256(data)
	grant := api.DownloadGrant{SourceIdentity: source, Format: api.FormatRaw, SizeBytes: int64(len(data)), SHA256: hex.EncodeToString(sum[:]), SuggestedFilename: "result"}
	files, err := sink.NewFile(filepath.Join(root, "files"))
	if err != nil {
		return err
	}
	defer files.Close()
	for _, operation := range []string{"siphon_file_new", "siphon_file_replay"} {
		target, err := files.Write(context.Background(), envelope, grant, spool.Payload{Path: input})
		if err != nil {
			return err
		}
		if err := json.NewEncoder(os.Stdout).Encode(receipt{Operation: operation, Path: target, Kind: "file", Size: int64(len(data)), SHA256: grant.SHA256}); err != nil {
			return err
		}
	}
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	if err := writer.WriteHeader(&tar.Header{Name: "empty/", Typeflag: tar.TypeDir, Mode: 0o700}); err != nil {
		return err
	}
	if err := writer.WriteHeader(&tar.Header{Name: "result", Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(data))}); err != nil {
		return err
	}
	if _, err := writer.Write(data); err != nil {
		return err
	}
	if err := writer.Close(); err != nil {
		return err
	}
	tarSum := sha256.Sum256(archive.Bytes())
	grant.Format = api.FormatDirectoryTarV1
	grant.SizeBytes = int64(archive.Len())
	grant.SHA256 = hex.EncodeToString(tarSum[:])
	directories, err := sink.NewDirectory(filepath.Join(root, "directories"), 2<<20)
	if err != nil {
		return err
	}
	defer directories.Close()
	for _, operation := range []string{"siphon_directory_new", "siphon_directory_replay"} {
		target, err := directories.WriteStream(context.Background(), envelope, grant, func(context.Context, api.DownloadGrant) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(archive.Bytes())), nil
		})
		if err != nil {
			return err
		}
		if err := json.NewEncoder(os.Stdout).Encode(receipt{Operation: operation, Path: target, Kind: "directory", Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:])}); err != nil {
			return err
		}
	}
	return nil
}

package main

import (
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"strings"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/batchstream"
)

var (
	versionPattern = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?$`)
	commitPattern  = regexp.MustCompile(`^[0-9a-f]{40}$`)
	digestPattern  = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	imagePattern   = regexp.MustCompile(`^ghcr\.io/[a-z0-9]+([._-][a-z0-9]+)*/[a-z0-9]+([._-][a-z0-9]+)*:v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[1-9][0-9]*)?$`)
)

var platforms = []string{"linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64"}

type asset struct {
	Name     string `json:"name"`
	Platform string `json:"platform"`
	Bytes    int64  `json:"bytes"`
	SHA256   string `json:"sha256"`
}

type manifest struct {
	SchemaVersion           int     `json:"schema_version"`
	Version                 string  `json:"version"`
	Commit                  string  `json:"commit"`
	GoVersion               string  `json:"go_version"`
	ConsumerProtocolVersion int     `json:"consumer_protocol_version"`
	DownloadBatchVersion    int     `json:"download_batch_version"`
	Image                   string  `json:"image"`
	ImageDigest             string  `json:"image_digest"`
	ImageReference          string  `json:"image_reference"`
	Assets                  []asset `json:"assets"`
}

func validateIdentity(version, commit, image string) error {
	if !versionPattern.MatchString(version) || !commitPattern.MatchString(commit) {
		return fmt.Errorf("release requires a v<semver> tag and exact lowercase 40-character commit")
	}
	if !imagePattern.MatchString(image) || !strings.HasSuffix(image, ":"+version) {
		return fmt.Errorf("image must be a lowercase GHCR reference with the exact release tag")
	}
	return nil
}

func verifyBuild(info *debug.BuildInfo, platform, version, commit string) error {
	settings := make(map[string]string, len(info.Settings))
	for _, setting := range info.Settings {
		settings[setting.Key] = setting.Value
	}
	osArch := strings.Split(platform, "-")
	if len(osArch) != 2 || settings["GOOS"] != osArch[0] || settings["GOARCH"] != osArch[1] || settings["CGO_ENABLED"] != "0" {
		return fmt.Errorf("binary platform or static-build settings differ from %s", platform)
	}
	if settings["vcs.revision"] != commit || settings["vcs.modified"] != "false" || info.GoVersion != runtime.Version() {
		return fmt.Errorf("binary must come from the clean exact commit and current release toolchain")
	}
	assignment := "main.version=" + strings.TrimPrefix(version, "v") + "+" + commit
	fields := strings.Fields(settings["-ldflags"])
	var assignments []string
	for i, field := range fields {
		if field == "-X" && i+1 < len(fields) && strings.HasPrefix(fields[i+1], "main.version=") {
			assignments = append(assignments, fields[i+1])
		}
	}
	if len(assignments) != 1 || assignments[0] != assignment {
		return fmt.Errorf("binary lacks one exact version/commit linker assignment")
	}
	return nil
}

func inspectAsset(directory, platform, version, commit string) (asset, error) {
	name := "stream-miner-siphon-" + platform
	path := filepath.Join(directory, name)
	stat, err := os.Lstat(path)
	if err != nil || !stat.Mode().IsRegular() {
		return asset{}, fmt.Errorf("release asset must be a regular file: %s", name)
	}
	info, err := buildinfo.ReadFile(path)
	if err != nil {
		return asset{}, fmt.Errorf("read build provenance for %s: %w", name, err)
	}
	if err := verifyBuild(info, platform, version, commit); err != nil {
		return asset{}, fmt.Errorf("%s: %w", name, err)
	}
	file, err := os.Open(path)
	if err != nil {
		return asset{}, err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, file)
	if err != nil || size != stat.Size() {
		return asset{}, fmt.Errorf("hash %s: size changed or read failed: %v", name, err)
	}
	return asset{name, platform, size, hex.EncodeToString(hash.Sum(nil))}, nil
}

func collectAssets(directory, version, commit string) ([]asset, string, error) {
	var assets []asset
	var sums strings.Builder
	for _, platform := range platforms {
		item, err := inspectAsset(directory, platform, version, commit)
		if err != nil {
			return nil, "", err
		}
		assets = append(assets, item)
		fmt.Fprintf(&sums, "%s  %s\n", item.SHA256, item.Name)
	}
	return assets, sums.String(), nil
}

func generate(directory, version, commit, image, digest string, checksumsOnly bool) error {
	if err := validateIdentity(version, commit, image); err != nil {
		return err
	}
	if !checksumsOnly && !digestPattern.MatchString(digest) {
		return fmt.Errorf("a verified sha256 OCI image/index digest is required")
	}
	assets, sums, err := collectAssets(directory, version, commit)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(directory, "SHA256SUMS"), []byte(sums), 0o644); err != nil {
		return err
	}
	if checksumsOnly {
		return nil
	}
	repo := strings.TrimSuffix(image, ":"+version)
	result := manifest{SchemaVersion: 1, Version: version, Commit: commit, GoVersion: runtime.Version(),
		ConsumerProtocolVersion: api.ConsumerProtocolVersion, DownloadBatchVersion: batchstream.Version,
		Image: image, ImageDigest: digest, ImageReference: repo + "@" + digest, Assets: assets}
	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(directory, "release-manifest.json"), append(encoded, '\n'), 0o644)
}

func run(args []string) error {
	flags := flag.NewFlagSet("release-manifest", flag.ContinueOnError)
	version := flags.String("version", "", "exact release tag")
	commit := flags.String("commit", "", "full source commit")
	image := flags.String("image", "", "tagged GHCR image")
	digest := flags.String("digest", "", "verified OCI index/image digest")
	directory := flags.String("dist", "dist", "release binaries directory")
	validateOnly := flags.Bool("validate-only", false, "check identity before any publication")
	checksumsOnly := flags.Bool("checksums-only", false, "verify binaries and emit checksums before image publication")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	if *validateOnly && *checksumsOnly {
		return fmt.Errorf("validation modes are mutually exclusive")
	}
	if *validateOnly {
		return validateIdentity(*version, *commit, *image)
	}
	return generate(*directory, *version, *commit, *image, *digest, *checksumsOnly)
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

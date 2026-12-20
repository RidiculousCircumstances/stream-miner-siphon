package main

import (
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

const testCommit = "0123456789abcdef0123456789abcdef01234567"
const testVersion = "v0.3.0"
const testImage = "ghcr.io/example/stream-miner-siphon:v0.3.0"

func TestIdentityRejectsMalformedOrMismatchedPublication(t *testing.T) {
	for _, tc := range []struct{ version, commit, image string }{
		{"v0.3.0", "short", testImage},
		{"0.3.0", testCommit, testImage},
		{"v00.3.0", testCommit, "ghcr.io/example/siphon:v00.3.0"},
		{"v0.3.0-rc.0", testCommit, "ghcr.io/example/siphon:v0.3.0-rc.0"},
		{testVersion, testCommit, "ghcr.io/Example/siphon:v0.3.0"},
		{testVersion, testCommit, "ghcr.io/example/siphon:v0.2.0"},
		{testVersion, testCommit, testImage + " extra:v0.3.0"},
		{testVersion, testCommit, "docker.io/example/siphon:v0.3.0"},
	} {
		if err := validateIdentity(tc.version, tc.commit, tc.image); err == nil {
			t.Fatalf("accepted invalid identity: %+v", tc)
		}
	}
	if err := validateIdentity(testVersion, testCommit, testImage); err != nil {
		t.Fatal(err)
	}
}

func cleanBuild() *debug.BuildInfo {
	return &debug.BuildInfo{GoVersion: runtime.Version(), Settings: []debug.BuildSetting{
		{Key: "GOOS", Value: "linux"}, {Key: "GOARCH", Value: "amd64"},
		{Key: "CGO_ENABLED", Value: "0"}, {Key: "vcs.revision", Value: testCommit},
		{Key: "vcs.modified", Value: "false"},
		{Key: "-ldflags", Value: "-s -w -X main.version=0.3.0+" + testCommit},
	}}
}

func TestBinaryProvenanceRejectsDirtyWrongSourceArchitectureAndVersion(t *testing.T) {
	if err := verifyBuild(cleanBuild(), "linux-amd64", testVersion, testCommit); err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{
		"GOARCH": "arm64", "GOOS": "darwin", "CGO_ENABLED": "1", "vcs.modified": "true",
		"vcs.revision": strings.Repeat("a", 40), "-ldflags": "-X main.version=0.2.0",
	} {
		t.Run(key, func(t *testing.T) {
			info := cleanBuild()
			for i := range info.Settings {
				if info.Settings[i].Key == key {
					info.Settings[i].Value = value
				}
			}
			if err := verifyBuild(info, "linux-amd64", testVersion, testCommit); err == nil {
				t.Fatal("accepted mismatched binary provenance")
			}
		})
	}
	info := cleanBuild()
	info.GoVersion = "go1.26.11"
	if err := verifyBuild(info, "linux-amd64", testVersion, testCommit); err == nil {
		t.Fatal("accepted binary from another toolchain")
	}
	info = cleanBuild()
	info.Settings[len(info.Settings)-1].Value += " -X main.version=stale"
	if err := verifyBuild(info, "linux-amd64", testVersion, testCommit); err == nil {
		t.Fatal("accepted a second overriding version assignment")
	}
}

func TestReleaseRejectsMissingDigestAndNonBinaryOrSymlinkBeforeWriting(t *testing.T) {
	dir := t.TempDir()
	if err := generate(dir, testVersion, testCommit, testImage, "", false); err == nil {
		t.Fatal("release without container digest was accepted")
	}
	path := filepath.Join(dir, "stream-miner-siphon-linux-amd64")
	if err := os.WriteFile(path, []byte("stale non-executable payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := inspectAsset(dir, "linux-amd64", testVersion, testCommit); err == nil {
		t.Fatal("non-Go asset was accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("missing", path); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := inspectAsset(dir, "linux-amd64", testVersion, testCommit); err == nil {
		t.Fatal("symlink asset was accepted")
	}
	if _, err := os.Stat(filepath.Join(dir, "release-manifest.json")); !os.IsNotExist(err) {
		t.Fatal("invalid inputs produced a manifest")
	}
}

package install

import (
	"context"
	"crypto/sha256"
	"debug/elf"
	"debug/macho"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/durablefs"
)

const maxProgramBytes = 128 * 1024 * 1024

type UpdatePlan struct {
	Path   string
	SHA256 string
}

func StageUpdate(ctx context.Context, location, digest string) (UpdatePlan, error) {
	if err := validateDigest(digest); err != nil {
		return UpdatePlan{}, err
	}
	path := location
	parsed, err := url.Parse(location)
	if err == nil && parsed.Scheme != "" {
		if parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
			return UpdatePlan{}, fmt.Errorf("update URL must be HTTPS without embedded credentials")
		}
		client := http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(request *http.Request, via []*http.Request) error {
			if len(via) >= 5 || request.URL.Scheme != "https" || request.URL.User != nil {
				return fmt.Errorf("invalid update redirect")
			}
			return nil
		}}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
		if err != nil {
			return UpdatePlan{}, fmt.Errorf("invalid update URL")
		}
		response, err := client.Do(request)
		if err != nil {
			return UpdatePlan{}, fmt.Errorf("update download failed")
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return UpdatePlan{}, fmt.Errorf("update server returned HTTP %d", response.StatusCode)
		}
		temp, err := os.CreateTemp("", "stream-miner-siphon-update-")
		if err != nil {
			return UpdatePlan{}, err
		}
		path = temp.Name()
		size, copyErr := io.Copy(temp, io.LimitReader(response.Body, maxProgramBytes+1))
		if err := errors.Join(copyErr, temp.Close()); err != nil || size > maxProgramBytes {
			os.Remove(path)
			return UpdatePlan{}, fmt.Errorf("update download incomplete or too large")
		}
	}
	if err := verifyProgram(path, digest); err != nil {
		if path != location {
			os.Remove(path)
		}
		return UpdatePlan{}, err
	}
	return UpdatePlan{Path: path, SHA256: strings.ToLower(digest)}, nil
}

func validateDigest(digest string) error {
	decoded, err := hex.DecodeString(digest)
	if err != nil || len(decoded) != sha256.Size {
		return fmt.Errorf("a trusted SHA-256 checksum is required")
	}
	return nil
}

func checkHash(reader io.Reader, digest string, destination io.Writer) error {
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(hash, destination), io.LimitReader(reader, maxProgramBytes+1))
	if err != nil {
		return err
	}
	if size == 0 || size > maxProgramBytes {
		return fmt.Errorf("invalid update artifact size")
	}
	if digest != "" && !strings.EqualFold(hex.EncodeToString(hash.Sum(nil)), digest) {
		return fmt.Errorf("update artifact checksum does not match")
	}
	return nil
}

func verifyProgram(path, digest string) error {
	fd, err := os.Open(path)
	if err != nil {
		return err
	}
	defer fd.Close()
	info, err := fd.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("update artifact must be a regular file")
	}
	if err := checkHash(fd, digest, io.Discard); err != nil {
		return err
	}
	if runtime.GOOS == "linux" {
		file, err := elf.NewFile(fd)
		if err != nil {
			return fmt.Errorf("update artifact is not a Linux executable")
		}
		machines := map[string]elf.Machine{"amd64": elf.EM_X86_64, "arm64": elf.EM_AARCH64}
		if file.Machine != machines[runtime.GOARCH] || (file.Type != elf.ET_EXEC && file.Type != elf.ET_DYN) {
			return fmt.Errorf("update artifact targets a different Linux architecture")
		}
	} else if runtime.GOOS == "darwin" {
		file, err := macho.NewFile(fd)
		if err != nil || file.Type != macho.TypeExec {
			return fmt.Errorf("update artifact is not a macOS executable")
		}
		machines := map[string]macho.Cpu{"amd64": macho.CpuAmd64, "arm64": macho.CpuArm64}
		if file.Cpu != machines[runtime.GOARCH] {
			return fmt.Errorf("update artifact targets a different macOS architecture")
		}
	} else {
		return fmt.Errorf("program updates are supported on Linux and macOS")
	}
	return nil
}

func copyProgram(source, target, digest string) error {
	fd, err := os.Open(source)
	if err != nil {
		return err
	}
	defer fd.Close()
	info, err := fd.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("program source must be a regular file")
	}
	temp, err := os.CreateTemp(filepath.Dir(target), ".siphon-program-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	stageErr := checkHash(fd, digest, temp)
	if stageErr == nil {
		stageErr = temp.Chmod(0o755)
	}
	if stageErr == nil {
		stageErr = temp.Sync()
	}
	if err := errors.Join(stageErr, temp.Close()); err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), target); err != nil {
		return err
	}
	return durablefs.File(filepath.Dir(target))
}

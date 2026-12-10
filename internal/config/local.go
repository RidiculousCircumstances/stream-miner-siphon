package config

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/durablefs"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
	"gopkg.in/yaml.v3"
)

const ServiceEnv = "/etc/stream-miner/siphon.env"

type LocalPaths struct {
	ControlPlaneURL string          `json:"platform"`
	StatePath       string          `json:"state_path"`
	SpoolDir        string          `json:"spool_dir"`
	FileDir         string          `json:"file_dir"`
	Layout          layout.Settings `json:"directory_layout"`
}

func (c Config) LocalPaths() LocalPaths {
	return LocalPaths{c.ControlPlaneURL, c.StatePath, c.SpoolDir, c.FileDir, c.Layout}
}

func (p LocalPaths) Validate() error {
	for _, path := range []string{p.StatePath, p.SpoolDir, p.FileDir} {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == string(filepath.Separator) || strings.ContainsAny(path, "\x00\r\n") {
			return fmt.Errorf("choose absolute, clean paths for state, spool and output")
		}
	}
	if containsPath(p.FileDir, p.StatePath) || containsPath(p.FileDir, p.SpoolDir) || containsPath(p.SpoolDir, p.FileDir) {
		return fmt.Errorf("output and private Siphon state must be separate")
	}
	return p.Layout.Validate()
}

func containsPath(root, candidate string) bool {
	return candidate == root || strings.HasPrefix(candidate, root+string(filepath.Separator))
}

func NewWorkspace() (string, LocalPaths, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", LocalPaths{}, err
	}
	dir := filepath.Join(base, "stream-miner-siphon")
	work := filepath.Join(dir, "data")
	return filepath.Join(dir, "node.yaml"), LocalPaths{StatePath: filepath.Join(work, "node-state.json"),
		SpoolDir: filepath.Join(work, "spool"), FileDir: filepath.Join(work, "output")}, nil
}

func SaveWorkspace(path string, values LocalPaths) error {
	if err := values.Validate(); err != nil {
		return err
	}
	for _, key := range []string{"SIPHON_CONTROL_PLANE_URL", "SIPHON_STATE_PATH", "SIPHON_SPOOL_DIR", "SIPHON_FILE_DIR", "SIPHON_PATH_TEMPLATE", "SIPHON_EXISTING_RESULT", "SIPHON_OUTPUT_ACCESS"} {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			return fmt.Errorf("%s is supplied by the environment", key)
		}
	}
	payload := map[string]any{}
	old, err := os.ReadFile(path)
	if err == nil {
		if err := yaml.Unmarshal(old, &payload); err != nil {
			return fmt.Errorf("invalid workspace YAML")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if payload == nil {
		payload = make(map[string]any)
	}
	payload["control_plane_url"], payload["file_dir"] = values.ControlPlaneURL, values.FileDir
	payload["state_path"], payload["spool_dir"], payload["directory_layout"] = values.StatePath, values.SpoolDir, values.Layout
	delete(payload, "enrollment_token")
	raw, err := yaml.Marshal(payload)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return durablefs.Write(path, raw, 0o600)
}

// ReadServiceEnv reads the Systemd EnvironmentFile produced by Siphon's Linux
// installer, including unquoted and quoted single-line scalar values.
func ReadServiceEnv(path string) (Config, error) {
	data, err := ReadEnvironment(path)
	if err != nil {
		return Config{}, err
	}
	cfg := defaults()
	if err := mergeEnv(&cfg, func(key string) string { return data[key] }); err != nil {
		return Config{}, err
	}
	return cfg, cfg.Layout.Validate()
}

func ReadEnvironment(path string) (map[string]string, error) {
	fd, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer fd.Close()
	values := map[string]string{}
	scanner := bufio.NewScanner(io.LimitReader(fd, 1<<20))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		key = strings.TrimSpace(key)
		if !ok || key == "" || strings.ContainsAny(key, " \t\x00") {
			return nil, fmt.Errorf("invalid service configuration assignment")
		}
		value = strings.TrimSpace(value)
		if strings.HasPrefix(value, "'") {
			if len(value) < 2 || !strings.HasSuffix(value, "'") || strings.Contains(value[1:len(value)-1], "'") {
				return nil, fmt.Errorf("unsupported quoted service configuration value")
			}
			value = value[1 : len(value)-1]
		} else if strings.HasPrefix(value, `"`) {
			decoded, err := decodeEnvironmentQuotes(value)
			if err != nil {
				return nil, err
			}
			value = decoded
		} else if strings.Contains(value, `\`) {
			return nil, fmt.Errorf("unsupported escaped service configuration value")
		}
		values[key] = value
	}
	return values, scanner.Err()
}

func decodeEnvironmentQuotes(value string) (string, error) {
	if len(value) < 2 || !strings.HasSuffix(value, `"`) {
		return "", fmt.Errorf("unterminated quoted service configuration value")
	}
	payload := value[1 : len(value)-1]
	var out strings.Builder
	for i := 0; i < len(payload); i++ {
		if payload[i] == '"' {
			return "", fmt.Errorf("unexpected quote in service configuration value")
		}
		if payload[i] == '\\' && i+1 < len(payload) && strings.ContainsRune("\"\\$`", rune(payload[i+1])) {
			i++
		}
		out.WriteByte(payload[i])
	}
	return out.String(), nil
}

func StoreEnvironment(path string, values map[string]string, permission os.FileMode) error {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var out bytes.Buffer
	for _, key := range keys {
		value := values[key]
		if strings.ContainsAny(key, "= \t\x00\r\n") || strings.ContainsAny(value, "\r\n\x00") {
			return fmt.Errorf("service configuration must contain single-line values")
		}
		// EnvironmentFile accepts the same literal escapes as a quoted POSIX shell assignment.
		quoted := `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "$", "\\$", "`", "\\`").Replace(value) + `"`
		fmt.Fprintf(&out, "%s=%s\n", key, quoted)
	}
	return durablefs.Write(path, out.Bytes(), permission)
}

func SetOutput(values map[string]string, p LocalPaths) {
	values["SIPHON_FILE_DIR"] = p.FileDir
	values["SIPHON_PATH_TEMPLATE"] = p.Layout.Template
	values["SIPHON_EXISTING_RESULT"] = p.Layout.Conflict
	values["SIPHON_OUTPUT_ACCESS"] = p.Layout.Access
}

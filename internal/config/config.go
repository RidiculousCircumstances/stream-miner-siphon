package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
	"gopkg.in/yaml.v3"
)

const (
	SinkFile      = "file"
	SinkHTTP      = "http"
	SinkDirectory = "directory"

	DefaultMaxObjectSizeBytes         = int64(1024 * 1024 * 1024)
	DefaultSpoolMaxBytes              = int64(10 * 1024 * 1024 * 1024)
	DefaultJournalBatchSize           = 8
	DefaultJournalMaxWaitMillis       = 2
	DefaultDownloadConcurrency        = 4
	MaxDownloadConcurrency            = 32
	MaxDownloadBatchSize              = 32
	MaxPrefetchCount                  = 64
	DefaultPrefetchCount              = 32
	DefaultPrefetchBytes        int64 = 32 * 1024 * 1024
	MaxPrefetchBytes            int64 = 64 * 1024 * 1024
)

type Config struct {
	JournalBatchSize     int             `yaml:"journal_batch_size"`
	JournalMaxWaitMillis int             `yaml:"journal_max_wait_ms"`
	Layout               layout.Settings `yaml:"directory_layout"`

	ControlPlaneURL     string        `yaml:"control_plane_url"`
	DataPlaneURL        string        `yaml:"data_plane_url"`
	ConsumerToken       string        `yaml:"consumer_token"`
	EnrollmentToken     string        `yaml:"enrollment_token"`
	StatePath           string        `yaml:"state_path"`
	FeedAlias           string        `yaml:"feed_alias"`
	DestinationAlias    string        `yaml:"destination_alias"`
	ConsumerAlias       string        `yaml:"consumer_alias"`
	Sink                string        `yaml:"sink"`
	SpoolDir            string        `yaml:"spool_dir"`
	FileDir             string        `yaml:"file_dir"`
	HTTPSinkURL         string        `yaml:"http_sink_url"`
	MaxObjectSizeBytes  int64         `yaml:"max_object_size_bytes"`
	SpoolMaxBytes       int64         `yaml:"spool_max_bytes"`
	BatchSize           int           `yaml:"batch_size"`
	DownloadConcurrency int           `yaml:"download_concurrency"`
	DownloadBatchSize   int           `yaml:"download_batch_size"`
	PrefetchCount       int           `yaml:"prefetch_count"`
	PrefetchBytes       int64         `yaml:"prefetch_bytes"`
	PollInterval        time.Duration `yaml:"poll_interval_sec"`
	RetryAttempts       int           `yaml:"retry_attempts"`
	RetryBackoff        time.Duration `yaml:"retry_backoff_sec"`
	DrainTimeout        time.Duration `yaml:"drain_timeout_sec"`
	ControlPlaneTimeout time.Duration `yaml:"control_plane_timeout_sec"`
	DataPlaneTimeout    time.Duration `yaml:"data_plane_timeout_sec"`
	HTTPSinkTimeout     time.Duration `yaml:"http_sink_timeout_sec"`
	RefreshAfter        time.Duration `yaml:"refresh_after_sec"`
}

type fileConfig struct {
	JournalBatchSize     *int            `yaml:"journal_batch_size"`
	JournalMaxWaitMillis *int            `yaml:"journal_max_wait_ms"`
	Layout               layout.Settings `yaml:"directory_layout"`

	ControlPlaneURL        string `yaml:"control_plane_url"`
	DataPlaneURL           string `yaml:"data_plane_url"`
	ConsumerToken          string `yaml:"consumer_token"`
	EnrollmentToken        string `yaml:"enrollment_token"`
	StatePath              string `yaml:"state_path"`
	FeedAlias              string `yaml:"feed_alias"`
	DestinationAlias       string `yaml:"destination_alias"`
	ConsumerAlias          string `yaml:"consumer_alias"`
	Sink                   string `yaml:"sink"`
	SpoolDir               string `yaml:"spool_dir"`
	FileDir                string `yaml:"file_dir"`
	HTTPSinkURL            string `yaml:"http_sink_url"`
	MaxObjectSizeBytes     *int64 `yaml:"max_object_size_bytes"`
	SpoolMaxBytes          *int64 `yaml:"spool_max_bytes"`
	BatchSize              *int   `yaml:"batch_size"`
	DownloadConcurrency    *int   `yaml:"download_concurrency"`
	DownloadBatchSize      *int   `yaml:"download_batch_size"`
	PrefetchCount          *int   `yaml:"prefetch_count"`
	PrefetchBytes          *int64 `yaml:"prefetch_bytes"`
	PollIntervalSec        *int64 `yaml:"poll_interval_sec"`
	RetryAttempts          *int   `yaml:"retry_attempts"`
	RetryBackoffSec        *int64 `yaml:"retry_backoff_sec"`
	DrainTimeoutSec        *int64 `yaml:"drain_timeout_sec"`
	ControlPlaneTimeoutSec *int64 `yaml:"control_plane_timeout_sec"`
	DataPlaneTimeoutSec    *int64 `yaml:"data_plane_timeout_sec"`
	HTTPSinkTimeoutSec     *int64 `yaml:"http_sink_timeout_sec"`
	RefreshAfterSec        *int64 `yaml:"refresh_after_sec"`
}

func Load(path string) (Config, error) {
	cfg, err := LoadLocal(path)
	if err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	positiveRefresh := []error{}
	positiveDuration(&positiveRefresh, "refresh_after", cfg.RefreshAfter)
	if err := errors.Join(positiveRefresh...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func LoadLocal(path string) (Config, error) {
	cfg := defaults()
	if strings.TrimSpace(path) != "" {
		if err := mergeFile(&cfg, path); err != nil {
			return Config{}, err
		}
	}
	if err := mergeEnv(&cfg, os.Getenv); err != nil {
		return Config{}, err
	}
	return cfg, cfg.Layout.Validate()
}

func defaults() Config {
	return Config{
		JournalBatchSize: DefaultJournalBatchSize, JournalMaxWaitMillis: DefaultJournalMaxWaitMillis,
		ConsumerAlias:       "unknown",
		StatePath:           "/var/lib/stream-miner/siphon/node-state.json",
		Sink:                SinkFile,
		SpoolDir:            "/var/lib/stream-miner/siphon/spool",
		FileDir:             "/var/lib/stream-miner/siphon/output",
		MaxObjectSizeBytes:  DefaultMaxObjectSizeBytes,
		SpoolMaxBytes:       DefaultSpoolMaxBytes,
		BatchSize:           20,
		DownloadConcurrency: DefaultDownloadConcurrency,
		PrefetchCount:       DefaultPrefetchCount, PrefetchBytes: DefaultPrefetchBytes,
		PollInterval:        5 * time.Second,
		RetryAttempts:       3,
		RetryBackoff:        time.Second,
		DrainTimeout:        300 * time.Second,
		ControlPlaneTimeout: 30 * time.Second,
		DataPlaneTimeout:    300 * time.Second,
		HTTPSinkTimeout:     300 * time.Second,
		RefreshAfter:        60 * time.Second,
	}
}

func mergeFile(cfg *Config, path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config file: %w", err)
	}
	var parsed fileConfig
	if err := yaml.Unmarshal(raw, &parsed); err != nil {
		return fmt.Errorf("parse config file: %w", err)
	}
	cfg.Layout = parsed.Layout
	if strings.TrimSpace(parsed.ControlPlaneURL) != "" {
		cfg.ControlPlaneURL = strings.TrimSpace(parsed.ControlPlaneURL)
	}
	if strings.TrimSpace(parsed.DataPlaneURL) != "" {
		cfg.DataPlaneURL = strings.TrimSpace(parsed.DataPlaneURL)
	}
	if strings.TrimSpace(parsed.ConsumerToken) != "" {
		cfg.ConsumerToken = strings.TrimSpace(parsed.ConsumerToken)
	}
	if strings.TrimSpace(parsed.EnrollmentToken) != "" {
		cfg.EnrollmentToken = strings.TrimSpace(parsed.EnrollmentToken)
	}
	if strings.TrimSpace(parsed.StatePath) != "" {
		cfg.StatePath = strings.TrimSpace(parsed.StatePath)
	}
	if strings.TrimSpace(parsed.FeedAlias) != "" {
		cfg.FeedAlias = strings.TrimSpace(parsed.FeedAlias)
	}
	if strings.TrimSpace(parsed.DestinationAlias) != "" {
		cfg.DestinationAlias = strings.TrimSpace(parsed.DestinationAlias)
	}
	if strings.TrimSpace(parsed.ConsumerAlias) != "" {
		cfg.ConsumerAlias = strings.TrimSpace(parsed.ConsumerAlias)
	}
	if strings.TrimSpace(parsed.Sink) != "" {
		cfg.Sink = strings.TrimSpace(parsed.Sink)
	}
	if strings.TrimSpace(parsed.SpoolDir) != "" {
		cfg.SpoolDir = strings.TrimSpace(parsed.SpoolDir)
	}
	if strings.TrimSpace(parsed.FileDir) != "" {
		cfg.FileDir = strings.TrimSpace(parsed.FileDir)
	}
	if strings.TrimSpace(parsed.HTTPSinkURL) != "" {
		cfg.HTTPSinkURL = strings.TrimSpace(parsed.HTTPSinkURL)
	}
	if parsed.MaxObjectSizeBytes != nil {
		cfg.MaxObjectSizeBytes = *parsed.MaxObjectSizeBytes
	}
	if parsed.SpoolMaxBytes != nil {
		cfg.SpoolMaxBytes = *parsed.SpoolMaxBytes
	}
	if parsed.JournalBatchSize != nil {
		cfg.JournalBatchSize = *parsed.JournalBatchSize
	}
	if parsed.JournalMaxWaitMillis != nil {
		cfg.JournalMaxWaitMillis = *parsed.JournalMaxWaitMillis
	}
	if parsed.BatchSize != nil {
		cfg.BatchSize = *parsed.BatchSize
	}
	if parsed.DownloadBatchSize != nil {
		cfg.DownloadBatchSize = *parsed.DownloadBatchSize
	}
	if parsed.PrefetchCount != nil {
		cfg.PrefetchCount = *parsed.PrefetchCount
	}
	if parsed.PrefetchBytes != nil {
		cfg.PrefetchBytes = *parsed.PrefetchBytes
	}
	if parsed.DownloadConcurrency != nil {
		cfg.DownloadConcurrency = *parsed.DownloadConcurrency
	}
	if parsed.PollIntervalSec != nil {
		cfg.PollInterval = time.Duration(*parsed.PollIntervalSec) * time.Second
	}
	if parsed.RetryAttempts != nil {
		cfg.RetryAttempts = *parsed.RetryAttempts
	}
	if parsed.RetryBackoffSec != nil {
		cfg.RetryBackoff = time.Duration(*parsed.RetryBackoffSec) * time.Second
	}
	if parsed.DrainTimeoutSec != nil {
		cfg.DrainTimeout = time.Duration(*parsed.DrainTimeoutSec) * time.Second
	}
	if parsed.ControlPlaneTimeoutSec != nil {
		cfg.ControlPlaneTimeout = time.Duration(*parsed.ControlPlaneTimeoutSec) * time.Second
	}
	if parsed.DataPlaneTimeoutSec != nil {
		cfg.DataPlaneTimeout = time.Duration(*parsed.DataPlaneTimeoutSec) * time.Second
	}
	if parsed.HTTPSinkTimeoutSec != nil {
		cfg.HTTPSinkTimeout = time.Duration(*parsed.HTTPSinkTimeoutSec) * time.Second
	}
	if parsed.RefreshAfterSec != nil {
		cfg.RefreshAfter = time.Duration(*parsed.RefreshAfterSec) * time.Second
	}
	return nil
}

func mergeEnv(cfg *Config, lookup func(string) string) error {
	envText(lookup, "SIPHON_PATH_TEMPLATE", &cfg.Layout.Template)
	envText(lookup, "SIPHON_EXISTING_RESULT", &cfg.Layout.Conflict)
	envText(lookup, "SIPHON_OUTPUT_ACCESS", &cfg.Layout.Access)
	envText(lookup, "SIPHON_CONTROL_PLANE_URL", &cfg.ControlPlaneURL)
	envText(lookup, "SIPHON_DATA_PLANE_URL", &cfg.DataPlaneURL)
	envText(lookup, "SIPHON_TOKEN", &cfg.ConsumerToken)
	envText(lookup, "SIPHON_ENROLLMENT_TOKEN", &cfg.EnrollmentToken)
	envText(lookup, "SIPHON_STATE_PATH", &cfg.StatePath)
	envText(lookup, "SIPHON_FEED_ALIAS", &cfg.FeedAlias)
	envText(lookup, "SIPHON_DESTINATION_ALIAS", &cfg.DestinationAlias)
	envText(lookup, "SIPHON_ALIAS", &cfg.ConsumerAlias)
	envText(lookup, "SIPHON_SINK", &cfg.Sink)
	envText(lookup, "SIPHON_SPOOL_DIR", &cfg.SpoolDir)
	envText(lookup, "SIPHON_FILE_DIR", &cfg.FileDir)
	envText(lookup, "SIPHON_HTTP_SINK_URL", &cfg.HTTPSinkURL)
	if err := envInt64(lookup, "SIPHON_MAX_OBJECT_SIZE_BYTES", &cfg.MaxObjectSizeBytes); err != nil {
		return err
	}
	if err := envInt64(lookup, "SIPHON_SPOOL_MAX_BYTES", &cfg.SpoolMaxBytes); err != nil {
		return err
	}
	if err := envInt(lookup, "SIPHON_BATCH_SIZE", &cfg.BatchSize); err != nil {
		return err
	}
	if err := envInt(lookup, "SIPHON_DOWNLOAD_CONCURRENCY", &cfg.DownloadConcurrency); err != nil {
		return err
	}
	if err := envInt(lookup, "SIPHON_JOURNAL_BATCH_SIZE", &cfg.JournalBatchSize); err != nil {
		return err
	}
	if err := envInt(lookup, "SIPHON_JOURNAL_MAX_WAIT_MS", &cfg.JournalMaxWaitMillis); err != nil {
		return err
	}

	if err := envSeconds(lookup, "SIPHON_POLL_INTERVAL_SEC", &cfg.PollInterval); err != nil {
		return err
	}
	if err := envInt(lookup, "SIPHON_RETRY_ATTEMPTS", &cfg.RetryAttempts); err != nil {
		return err
	}
	if err := envSeconds(lookup, "SIPHON_RETRY_BACKOFF_SEC", &cfg.RetryBackoff); err != nil {
		return err
	}
	if err := envSeconds(lookup, "SIPHON_DRAIN_TIMEOUT_SEC", &cfg.DrainTimeout); err != nil {
		return err
	}
	if err := envSeconds(lookup, "SIPHON_CONTROL_PLANE_TIMEOUT_SEC", &cfg.ControlPlaneTimeout); err != nil {
		return err
	}
	if err := envSeconds(lookup, "SIPHON_DATA_PLANE_TIMEOUT_SEC", &cfg.DataPlaneTimeout); err != nil {
		return err
	}
	if err := envSeconds(lookup, "SIPHON_HTTP_SINK_TIMEOUT_SEC", &cfg.HTTPSinkTimeout); err != nil {
		return err
	}
	if err := envSeconds(lookup, "SIPHON_REFRESH_AFTER_SEC", &cfg.RefreshAfter); err != nil {
		return err
	}
	return nil
}

func (c Config) Validate() error {
	var errs []error
	c.validateRuntime(&errs)
	return errors.Join(errs...)
}

func (c Config) ValidateEnrollment() error {
	var errs []error
	requiredURL(&errs, "control_plane_url", c.ControlPlaneURL)
	requiredText(&errs, "enrollment_token", c.EnrollmentToken)
	requiredText(&errs, "state_path", c.StatePath)
	positiveDuration(&errs, "control_plane_timeout", c.ControlPlaneTimeout)
	return errors.Join(errs...)
}

func (c Config) HasRuntimeConfig() bool {
	return strings.TrimSpace(c.ControlPlaneURL) != "" &&
		strings.TrimSpace(c.DataPlaneURL) != "" &&
		strings.TrimSpace(c.ConsumerToken) != "" &&
		strings.TrimSpace(c.FeedAlias) != "" &&
		strings.TrimSpace(c.DestinationAlias) != ""
}

func ApplyRemoteConfig(local Config, runtimeToken string, runtime api.NodeRuntimeConfigResponse) (Config, error) {
	cfg := local
	cfg.ConsumerToken = strings.TrimSpace(runtimeToken)
	cfg.ConsumerAlias = strings.TrimSpace(runtime.ConsumerAlias)
	cfg.FeedAlias = strings.TrimSpace(runtime.FeedAlias)
	cfg.DestinationAlias = strings.TrimSpace(runtime.DestinationAlias)
	applyNodeConfig(&cfg, runtime.Config)
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func applyNodeConfig(cfg *Config, nodeConfig api.NodeConfig) {
	cfg.DataPlaneURL = strings.TrimSpace(nodeConfig.DataPlaneURL)
	cfg.Sink = strings.TrimSpace(nodeConfig.Sink)
	cfg.MaxObjectSizeBytes = nodeConfig.MaxObjectSizeBytes
	cfg.SpoolMaxBytes = nodeConfig.SpoolMaxBytes
	cfg.BatchSize = nodeConfig.BatchSize
	cfg.DownloadConcurrency = nodeConfig.DownloadConcurrency
	cfg.PollInterval = durationFromSeconds(nodeConfig.PollIntervalSec)
	cfg.RetryAttempts = nodeConfig.RetryAttempts
	cfg.RetryBackoff = durationFromSeconds(nodeConfig.RetryBackoffSec)
	cfg.DrainTimeout = durationFromSeconds(nodeConfig.DrainTimeoutSec)
	cfg.ControlPlaneTimeout = durationFromSeconds(nodeConfig.ControlPlaneTimeoutSec)
	cfg.DataPlaneTimeout = durationFromSeconds(nodeConfig.DataPlaneTimeoutSec)
	cfg.HTTPSinkTimeout = durationFromSeconds(nodeConfig.HTTPSinkTimeoutSec)
	cfg.RefreshAfter = time.Duration(nodeConfig.RefreshAfterSec) * time.Second
}

func (c Config) validateRuntime(errs *[]error) {
	requiredURL(errs, "control_plane_url", c.ControlPlaneURL)
	requiredURL(errs, "data_plane_url", c.DataPlaneURL)
	requiredText(errs, "consumer_token", c.ConsumerToken)
	requiredText(errs, "feed_alias", c.FeedAlias)
	requiredText(errs, "destination_alias", c.DestinationAlias)
	requiredText(errs, "spool_dir", c.SpoolDir)
	switch c.Sink {
	case SinkFile, SinkDirectory:
		requiredText(errs, "file_dir", c.FileDir)
	case SinkHTTP:
		requiredURL(errs, "http_sink_url", c.HTTPSinkURL)
	default:
		*errs = append(*errs, fmt.Errorf("sink must be %q, %q or %q", SinkFile, SinkHTTP, SinkDirectory))
	}
	positiveInt64(errs, "max_object_size_bytes", c.MaxObjectSizeBytes)
	positiveInt64(errs, "spool_max_bytes", c.SpoolMaxBytes)
	positiveInt(errs, "batch_size", c.BatchSize)
	if c.JournalBatchSize < 1 || c.JournalBatchSize > 32 || c.JournalMaxWaitMillis < 0 || c.JournalMaxWaitMillis > 10 {
		*errs = append(*errs, fmt.Errorf("journal_batch_size must be 1..32; journal_max_wait_ms must be 0..10"))
	}
	if c.DownloadBatchSize < 0 || c.DownloadBatchSize > MaxDownloadBatchSize {
		*errs = append(*errs, fmt.Errorf("download_batch_size must be between 0 and 32"))
	}
	if c.DownloadBatchSize > 0 && (c.PrefetchCount < c.DownloadBatchSize || c.PrefetchCount > MaxPrefetchCount || c.PrefetchBytes < 1 || c.PrefetchBytes > MaxPrefetchBytes) {
		*errs = append(*errs, fmt.Errorf("batch prefetch requires bounded count up to %d and bytes up to 64 MiB", MaxPrefetchCount))
	}
	if c.DownloadConcurrency < 1 || c.DownloadConcurrency > MaxDownloadConcurrency {
		*errs = append(*errs, fmt.Errorf("download_concurrency must be between 1 and %d", MaxDownloadConcurrency))
	}
	positiveDuration(errs, "poll_interval", c.PollInterval)
	positiveInt(errs, "retry_attempts", c.RetryAttempts)
	positiveDuration(errs, "retry_backoff", c.RetryBackoff)
	positiveDuration(errs, "drain_timeout", c.DrainTimeout)
	positiveDuration(errs, "control_plane_timeout", c.ControlPlaneTimeout)
	positiveDuration(errs, "data_plane_timeout", c.DataPlaneTimeout)
	positiveDuration(errs, "http_sink_timeout", c.HTTPSinkTimeout)
}

func envText(lookup func(string) string, name string, target *string) {
	if raw := strings.TrimSpace(lookup(name)); raw != "" {
		*target = raw
	}
}

func envInt(lookup func(string) string, name string, target *int) error {
	raw := strings.TrimSpace(lookup(name))
	if raw == "" {
		return nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fmt.Errorf("%s must be an integer", name)
	}
	*target = value
	return nil
}

func envInt64(lookup func(string) string, name string, target *int64) error {
	raw := strings.TrimSpace(lookup(name))
	if raw == "" {
		return nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fmt.Errorf("%s must be an integer", name)
	}
	*target = value
	return nil
}

func envSeconds(lookup func(string) string, name string, target *time.Duration) error {
	raw := strings.TrimSpace(lookup(name))
	if raw == "" {
		return nil
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return fmt.Errorf("%s must be seconds", name)
	}
	*target = time.Duration(value * float64(time.Second))
	return nil
}

func durationFromSeconds(value float64) time.Duration {
	return time.Duration(value * float64(time.Second))
}

func requiredText(errs *[]error, name string, value string) {
	if strings.TrimSpace(value) == "" {
		*errs = append(*errs, fmt.Errorf("%s is required", name))
	}
}

func requiredURL(errs *[]error, name string, value string) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		*errs = append(*errs, fmt.Errorf("%s is required", name))
		return
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		*errs = append(*errs, fmt.Errorf("%s must be an absolute URL", name))
	}
}

func positiveInt(errs *[]error, name string, value int) {
	if value <= 0 {
		*errs = append(*errs, fmt.Errorf("%s must be positive", name))
	}
}

func positiveInt64(errs *[]error, name string, value int64) {
	if value <= 0 {
		*errs = append(*errs, fmt.Errorf("%s must be positive", name))
	}
}

func positiveDuration(errs *[]error, name string, value time.Duration) {
	if value <= 0 {
		*errs = append(*errs, fmt.Errorf("%s must be positive", name))
	}
}

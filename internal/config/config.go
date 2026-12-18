package config

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/telemetry"
	"github.com/FlyTOmeLight/server-go/conf"
	"github.com/FlyTOmeLight/server-go/db"
	frameworkredis "github.com/FlyTOmeLight/server-go/redis"
	"github.com/jackc/pgx/v5"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

type Config struct {
	RunMode      string
	DB           db.Config
	Redis        frameworkredis.Config
	Worker       WorkerConfig
	Browser      BrowserConfig
	Attachments  AttachmentsConfig
	Credentials  CredentialsConfig
	ControlPlane ControlPlaneConfig
	Evaluator    EvaluatorConfig
	Pricing      PricingConfig
	Compaction   CompactionConfig
	ModelRetry   ModelRetryConfig
	Metrics      MetricsConfig
	HTTPServer   conf.HTTPServerConfig
	Telemetry    telemetry.Config
}

type MetricsConfig struct {
	AllowedModels []string
	MaxModels     int
}

func (c MetricsConfig) Policy() (engine.ModelMetricsPolicy, error) {
	if c.MaxModels < 0 || c.MaxModels > engine.MaxAllowedTrackedModels {
		return engine.ModelMetricsPolicy{}, fmt.Errorf(
			"Metrics.MaxModels must be between 0 and %d",
			engine.MaxAllowedTrackedModels,
		)
	}
	policy := engine.ModelMetricsPolicy{MaxModels: c.MaxModels}
	for _, raw := range c.AllowedModels {
		label, ok := engine.NormalizeModelMetricLabel(raw)
		if !ok {
			return engine.ModelMetricsPolicy{}, errors.New(
				"Metrics.AllowedModels entries must be valid model labels (1–128 ASCII letters, digits or ._:/@-, excluding other and unknown)",
			)
		}
		policy.AllowedModels = append(policy.AllowedModels, label)
	}
	return policy, nil
}

type AttachmentsConfig struct {
	ArtifactDirectEnabled bool
	PDFEnabled            bool
	TrustedModelOrigins   []string
}

func (c AttachmentsConfig) Policy() (engine.AttachmentsPolicy, error) {
	origins := make([]string, 0, len(c.TrustedModelOrigins))
	for _, raw := range c.TrustedModelOrigins {
		norm, ok := engine.NormalizeModelOrigin(raw)
		if !ok {
			return engine.AttachmentsPolicy{}, errors.New(
				"Attachments.TrustedModelOrigins entries must be https://host[:port] origins without paths or credentials",
			)
		}
		origins = append(origins, norm)
	}
	return engine.AttachmentsPolicy{
		ArtifactDirectEnabled: c.ArtifactDirectEnabled,
		PDFEnabled:            c.PDFEnabled,
		TrustedModelOrigins:   origins,
	}, nil
}

type CredentialsConfig struct {
	AllowedEnvPrefixes []string
	AllowedEnvVars     []string
}

type PricingConfig map[string]any

func (c PricingConfig) Validate() error {
	if len(c) != 0 {
		return errors.New(
			"worker Pricing configuration is no longer accepted; configure pricing on the API and use frozen Run snapshots",
		)
	}
	return nil
}

type CompactionConfig struct {
	MaxInputBytes         int
	ProactiveThresholdPct int
	SamePrefixEnabled     bool
	SamePrefixToolChoice  string
}

type ModelRetryConfig struct {
	Enabled    *bool
	MaxRetries *int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

func (c ModelRetryConfig) Policy() (engine.ModelRetryPolicy, error) {
	policy := engine.DefaultModelRetryPolicy()
	if c.Enabled != nil {
		policy.Enabled = *c.Enabled
	}
	if c.MaxRetries != nil {
		if *c.MaxRetries < 0 {
			return policy, errors.New("ModelRetry.MaxRetries must not be negative")
		}
		policy.MaxRetries = *c.MaxRetries
	}
	if c.BaseDelay != 0 {
		if c.BaseDelay < time.Millisecond {
			return policy, errors.New("ModelRetry.BaseDelay must be at least 1ms")
		}
		policy.BaseDelay = c.BaseDelay
	}
	if c.MaxDelay != 0 {
		if c.MaxDelay < time.Millisecond {
			return policy, errors.New("ModelRetry.MaxDelay must be at least 1ms")
		}
		policy.MaxDelay = c.MaxDelay
	}
	if policy.BaseDelay > policy.MaxDelay {
		return policy, errors.New("ModelRetry.BaseDelay must not exceed ModelRetry.MaxDelay")
	}
	return policy, nil
}

type BrowserConfig struct {
	Enabled bool
}

type WorkerConfig struct {
	Concurrency             int
	Lease                   time.Duration
	Poll                    time.Duration
	StreamFirstChunkTimeout time.Duration
	StreamIdleTimeout       time.Duration
}

// ControlPlaneConfig configures the optional API control-plane client used by
// built-in worker tools such as load_skill. Leave BaseURL empty when runs do
// not use control-plane backed features. TokenEnv names the environment
// variable holding the worker service credential; the secret value never enters
// configuration.
type ControlPlaneConfig struct {
	BaseURL  string
	TokenEnv string
}

// EvaluatorConfig configures the optional sandbox-backed goal evaluator.
// Leave BaseURL empty to keep the fail-closed UnavailableEvaluator. TokenEnv
// names the environment variable holding the sandbox-center credential; the
// secret value never enters configuration.
type EvaluatorConfig struct {
	BaseURL  string
	TokenEnv string
}

func (cfg Config) Validate() error {
	if err := cfg.Telemetry.Validate(); err != nil {
		return err
	}
	if cfg.DB.Driver != db.DriverPostgreSQL {
		return errors.New("DB.Driver must be PostgreSQL")
	}
	if cfg.DB.AutoMigrate {
		return errors.New(
			"DB.AutoMigrate must be false; schema initialization is managed outside the worker lifecycle",
		)
	}
	if strings.TrimSpace(cfg.DB.DSN) == "" {
		return errors.New("DB.DSN is required")
	}
	if _, err := pgx.ParseConfig(cfg.DB.DSN); err != nil {
		return errors.New("invalid DB.DSN")
	}
	for _, addr := range cfg.Redis.Addrs {
		if strings.TrimSpace(addr) == "" {
			return errors.New("Redis.Addrs entries must not be empty")
		}
	}
	if cfg.Worker.Concurrency < 1 {
		return errors.New("Worker.Concurrency must be positive")
	}
	if cfg.Worker.Lease < 300*time.Millisecond {
		return errors.New("Worker.Lease must be at least 300ms")
	}
	if cfg.Worker.Poll <= 0 {
		return errors.New("Worker.Poll must be positive")
	}
	if cfg.Worker.StreamFirstChunkTimeout < 0 {
		return errors.New("Worker.StreamFirstChunkTimeout must not be negative")
	}
	if cfg.Worker.StreamIdleTimeout < 0 {
		return errors.New("Worker.StreamIdleTimeout must not be negative")
	}
	for _, prefix := range cfg.Credentials.AllowedEnvPrefixes {
		if strings.TrimSpace(prefix) == "" || strings.TrimSpace(prefix) != prefix {
			return errors.New("Credentials.AllowedEnvPrefixes entries must be non-empty without spaces")
		}
	}
	for _, name := range cfg.Credentials.AllowedEnvVars {
		if strings.TrimSpace(name) == "" || strings.TrimSpace(name) != name {
			return errors.New("Credentials.AllowedEnvVars entries must be non-empty without spaces")
		}
	}
	if cfg.ControlPlane.BaseURL != "" && cfg.ControlPlane.TokenEnv == "" {
		return errors.New("ControlPlane.TokenEnv is required when BaseURL is set")
	}
	if cfg.Evaluator.BaseURL != "" && cfg.Evaluator.TokenEnv == "" {
		return errors.New("Evaluator.TokenEnv is required when BaseURL is set")
	}
	policy, err := cfg.Attachments.Policy()
	if err != nil {
		return err
	}
	if policy.ArtifactDirectEnabled {
		if cfg.ControlPlane.BaseURL == "" {
			return errors.New(
				"ControlPlane.BaseURL is required when Attachments.ArtifactDirectEnabled is true",
			)
		}
		if len(policy.TrustedModelOrigins) == 0 {
			return errors.New(
				"Attachments.TrustedModelOrigins must list trusted HTTPS model origins when Attachments.ArtifactDirectEnabled is true",
			)
		}
	}
	if pct := cfg.Compaction.ProactiveThresholdPct; pct != 0 && (pct < 50 || pct > 95) {
		return errors.New("Compaction.ProactiveThresholdPct must be 0 or between 50 and 95")
	}
	if choice := cfg.Compaction.SamePrefixToolChoice; choice != "" && choice != "none" {
		return errors.New(`Compaction.SamePrefixToolChoice must be "" or "none"`)
	}
	if cfg.Compaction.MaxInputBytes < 0 {
		return errors.New("Compaction.MaxInputBytes must not be negative")
	}
	if _, err := cfg.ModelRetry.Policy(); err != nil {
		return err
	}
	if _, err := cfg.Metrics.Policy(); err != nil {
		return err
	}
	if err := cfg.Pricing.Validate(); err != nil {
		return err
	}
	_, port, err := net.SplitHostPort(cfg.HTTPServer.Listen)
	number, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || number < 0 || number > 65535 {
		return errors.New("invalid HTTPServer.Listen")
	}
	return nil
}

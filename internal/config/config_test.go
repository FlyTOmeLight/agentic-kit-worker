package config

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/FlyTOmeLight/server-go/conf"
)

func writeConfig(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func decodeConfig(t *testing.T, path string) (Config, error) {
	t.Helper()
	snapshot, err := conf.Load(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	if err := snapshot.Unmarshal(&cfg); err != nil {
		return cfg, err
	}
	return cfg, cfg.Validate()
}

func TestCompactionSamePrefix(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	path := filepath.Join("..", "..", "conf", "server", "config.toml")
	for _, choice := range []string{"", "none", "auto", "required", "NONE", " none"} {
		t.Run(choice, func(t *testing.T) {
			t.Setenv("COMPACTION_SAME_PREFIX_ENABLED", "true")
			t.Setenv("COMPACTION_SAME_PREFIX_TOOL_CHOICE", choice)
			cfg, err := decodeConfig(t, path)
			if choice != "" && choice != "none" {
				if err == nil || !strings.Contains(err.Error(), "Compaction.SamePrefixToolChoice") {
					t.Fatalf("unexpected validation error: %v", err)
				}
				return
			}
			if err != nil || !cfg.Compaction.SamePrefixEnabled ||
				cfg.Compaction.SamePrefixToolChoice != choice {
				t.Fatalf("compaction=%+v error=%v", cfg.Compaction, err)
			}
		})
	}
}

func TestCompactionProactiveThresholdPct(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	path := filepath.Join("..", "..", "conf", "server", "config.toml")
	for _, pct := range []string{"0", "50", "80", "95", "-1", "49", "96"} {
		t.Run(pct, func(t *testing.T) {
			t.Setenv("COMPACTION_PROACTIVE_THRESHOLD_PCT", pct)
			cfg, err := decodeConfig(t, path)
			if pct == "-1" || pct == "49" || pct == "96" {
				if err == nil || !strings.Contains(err.Error(), "Compaction.ProactiveThresholdPct") {
					t.Fatalf("unexpected validation error: %v", err)
				}
				return
			}
			if err != nil || strconv.Itoa(cfg.Compaction.ProactiveThresholdPct) != pct {
				t.Fatalf("compaction=%+v error=%v", cfg.Compaction, err)
			}
		})
	}
}

func TestFrameworkConfig(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("GIN_MODE", "release")
	t.Setenv("LISTEN_ADDR", "127.0.0.1:9101")
	t.Setenv("WORKER_CONCURRENCY", "6")
	t.Setenv("WORKER_LEASE", "900ms")
	t.Setenv("WORKER_POLL", "20ms")
	t.Setenv("WORKER_STREAM_FIRST_CHUNK_TIMEOUT", "6m")
	t.Setenv("WORKER_STREAM_IDLE_TIMEOUT", "3m")
	t.Setenv("WORKER_MODEL_RETRY_ENABLED", "false")
	t.Setenv("WORKER_MODEL_RETRY_MAX_RETRIES", "0")
	t.Setenv("WORKER_MODEL_RETRY_BASE_DELAY", "20ms")
	t.Setenv("WORKER_MODEL_RETRY_MAX_DELAY", "1m")
	t.Setenv("COMPACTION_MAX_INPUT_BYTES", "32768")
	path := filepath.Join("..", "..", "conf", "server", "config.toml")
	cfg, err := decodeConfig(t, path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DB.DSN != "postgres://localhost/db" || cfg.HTTPServer.Listen != "127.0.0.1:9101" ||
		cfg.Worker.Concurrency != 6 || cfg.Worker.Lease != 900*time.Millisecond || cfg.Worker.Poll != 20*time.Millisecond ||
		cfg.Worker.StreamFirstChunkTimeout != 6*time.Minute ||
		cfg.Worker.StreamIdleTimeout != 3*time.Minute ||
		cfg.Compaction.MaxInputBytes != 32768 {
		t.Fatalf("configuration not decoded: %+v", cfg)
	}
	if cfg.DB.MaxOpenConns != 20 || cfg.DB.MaxIdleConns != 5 || cfg.DB.AutoMigrate {
		t.Fatal("framework database configuration not decoded")
	}
	if len(cfg.Redis.Addrs) != 0 {
		t.Fatalf("Redis must default to disabled: %v", cfg.Redis.Addrs)
	}
	if len(cfg.Credentials.AllowedEnvPrefixes) != 0 || len(cfg.Credentials.AllowedEnvVars) != 0 {
		t.Fatalf("Credentials allowlist must default to empty: %+v", cfg.Credentials)
	}
	if cfg.ControlPlane.BaseURL != "" || cfg.ControlPlane.TokenEnv != "AGENTIC_API_TOKEN" {
		t.Fatalf("ControlPlane defaults unexpected: %+v", cfg.ControlPlane)
	}
	if cfg.ModelRetry.Enabled == nil || *cfg.ModelRetry.Enabled ||
		cfg.ModelRetry.MaxRetries == nil || *cfg.ModelRetry.MaxRetries != 0 ||
		cfg.ModelRetry.BaseDelay != 20*time.Millisecond || cfg.ModelRetry.MaxDelay != time.Minute {
		t.Fatalf("ModelRetry configuration not decoded: %+v", cfg.ModelRetry)
	}
	if cfg.Attachments.ArtifactDirectEnabled || cfg.Attachments.PDFEnabled ||
		len(cfg.Attachments.TrustedModelOrigins) != 0 {
		t.Fatalf("Attachments must default disabled: %+v", cfg.Attachments)
	}
}

func TestAttachmentsConfiguration(t *testing.T) {
	const base = `AppName = "worker-test"
AppCode = 101
RunMode = "test"
[HTTPServer]
Listen = "127.0.0.1:0"
[DB]
Driver = "PostgreSQL"
DSN = "postgres://localhost/db"
[Worker]
Concurrency = 1
Lease = "30s"
Poll = "1s"
`
	for _, tc := range []struct {
		name    string
		extra   string
		wantErr string
	}{
		{name: "defaults disabled"},
		{name: "pdf enabled alone", extra: "[Attachments]\nPDFEnabled = true\n"},
		{
			name:    "artifact direct without control plane rejected",
			extra:   "[Attachments]\nArtifactDirectEnabled = true\nTrustedModelOrigins = [\"https://api.openai.com\"]\n",
			wantErr: "ControlPlane.BaseURL",
		},
		{
			name:    "artifact direct without trusted origins rejected",
			extra:   "[ControlPlane]\nBaseURL = \"http://api:8080\"\nTokenEnv = \"T\"\n[Attachments]\nArtifactDirectEnabled = true\n",
			wantErr: "TrustedModelOrigins",
		},
		{
			name:    "http trusted model origin rejected",
			extra:   "[Attachments]\nTrustedModelOrigins = [\"http://api.openai.com\"]\n",
			wantErr: "https://host[:port]",
		},
		{
			name:    "origin with path rejected",
			extra:   "[Attachments]\nTrustedModelOrigins = [\"https://api.openai.com/v1\"]\n",
			wantErr: "https://host[:port]",
		},
		{
			name:  "valid artifact direct and normalized https origin",
			extra: "[ControlPlane]\nBaseURL = \"http://api:8080\"\nTokenEnv = \"T\"\n[Attachments]\nArtifactDirectEnabled = true\nPDFEnabled = true\nTrustedModelOrigins = [\"https://API.OpenAI.com:443\"]\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := decodeConfig(t, writeConfig(t, base+tc.extra))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want error containing %q, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.name == "valid artifact direct and normalized https origin" {
				policy, pErr := cfg.Attachments.Policy()
				if pErr != nil || !policy.ArtifactDirectEnabled || !policy.PDFEnabled ||
					!policy.IsTrustedModelEndpoint("https://api.openai.com/v1") {
					t.Fatalf("policy = %+v, err=%v", policy, pErr)
				}
			}
		})
	}
}

func TestModelRetryConfiguration(t *testing.T) {
	const base = `AppName = "worker-test"
AppCode = 101
RunMode = "test"
[HTTPServer]
Listen = "127.0.0.1:0"
[DB]
Driver = "PostgreSQL"
DSN = "postgres://localhost/db"
[Worker]
Concurrency = 1
Lease = "30s"
Poll = "1s"
`
	for _, tc := range []struct {
		name, fields, wantErr string
		enabled               bool
		retries               int
	}{
		{name: "omitted", enabled: true, retries: 3},
		{name: "explicit false", fields: "Enabled = false", retries: 3},
		{name: "explicit zero", fields: "MaxRetries = 0", enabled: true},
		{name: "zero durations default", fields: "BaseDelay = 0\nMaxDelay = 0", enabled: true, retries: 3},
		{name: "negative retries", fields: "MaxRetries = -1", wantErr: "ModelRetry.MaxRetries"},
		{name: "negative base", fields: "BaseDelay = \"-1s\"", wantErr: "ModelRetry.BaseDelay"},
		{name: "negative max", fields: "MaxDelay = \"-1s\"", wantErr: "ModelRetry.MaxDelay"},
		{name: "integer base in nanoseconds", fields: "BaseDelay = 1", wantErr: "ModelRetry.BaseDelay"},
		{name: "integer max in nanoseconds", fields: "MaxDelay = 1", wantErr: "ModelRetry.MaxDelay"},
		{name: "base exceeds max", fields: "BaseDelay = \"2s\"\nMaxDelay = \"1s\"", wantErr: "ModelRetry.BaseDelay"},
		{name: "default base exceeds max", fields: "MaxDelay = \"500ms\"", wantErr: "ModelRetry.BaseDelay"},
		{name: "base exceeds default max", fields: "BaseDelay = \"31s\"", wantErr: "ModelRetry.BaseDelay"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := base
			if tc.fields != "" {
				raw += "\n[ModelRetry]\n" + tc.fields + "\n"
			}
			cfg, err := decodeConfig(t, writeConfig(t, raw))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want %s validation error, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			policy, err := cfg.ModelRetry.Policy()
			if err != nil || policy.Enabled != tc.enabled || policy.MaxRetries != tc.retries ||
				policy.BaseDelay != time.Second || policy.MaxDelay != 30*time.Second {
				t.Fatalf("policy=%+v err=%v", policy, err)
			}
		})
	}
}

func TestMetricsConfiguration(t *testing.T) {
	const base = `AppName = "worker-test"
AppCode = 101
RunMode = "test"
[HTTPServer]
Listen = "127.0.0.1:0"
[DB]
Driver = "PostgreSQL"
DSN = "postgres://localhost/db"
[Worker]
Concurrency = 1
Lease = "30s"
Poll = "1s"
`
	for _, tc := range []struct {
		name, fields, wantErr string
		maxModels             int
		allowed               []string
	}{
		{name: "omitted"},
		{name: "zero uses default", fields: `MaxModels = 0`},
		{name: "upper bound", fields: `MaxModels = 256`, maxModels: 256},
		{
			name:    "normalized allowlist",
			fields:  `AllowedModels = [" provider/model-v1 ", "` + strings.Repeat("a", 128) + `"]`,
			allowed: []string{"provider/model-v1", strings.Repeat("a", 128)},
		},
		{name: "negative limit", fields: `MaxModels = -1`, wantErr: "Metrics.MaxModels"},
		{name: "large limit", fields: `MaxModels = 257`, wantErr: "Metrics.MaxModels"},
		{name: "blank name", fields: `AllowedModels = [" "]`, wantErr: "Metrics.AllowedModels"},
		{name: "invalid name", fields: `AllowedModels = ["bad?name"]`, wantErr: "Metrics.AllowedModels"},
		{name: "reserved other", fields: `AllowedModels = [" other "]`, wantErr: "Metrics.AllowedModels"},
		{name: "reserved unknown", fields: `AllowedModels = ["unknown"]`, wantErr: "Metrics.AllowedModels"},
		{name: "long name", fields: `AllowedModels = ["` + strings.Repeat("a", 129) + `"]`, wantErr: "Metrics.AllowedModels"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := base
			if tc.fields != "" {
				raw += "\n[Metrics]\n" + tc.fields + "\n"
			}
			cfg, err := decodeConfig(t, writeConfig(t, raw))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want %s validation error, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			policy, err := cfg.Metrics.Policy()
			if err != nil || policy.MaxModels != tc.maxModels ||
				!slices.Equal(policy.AllowedModels, tc.allowed) {
				t.Fatalf("policy=%+v err=%v", policy, err)
			}
		})
	}
}

func TestBrowserConfiguration(t *testing.T) {
	const base = `AppName = "worker-test"
AppCode = 101
RunMode = "test"
[HTTPServer]
Listen = "127.0.0.1:0"
[DB]
Driver = "PostgreSQL"
DSN = "postgres://localhost/db"
[Worker]
Concurrency = 1
Lease = "30s"
Poll = "1s"
`
	for _, tc := range []struct {
		name, browser string
		enabled       bool
	}{
		{name: "omitted"},
		{name: "disabled", browser: "[Browser]\nEnabled = false\n"},
		{name: "enabled", browser: "[Browser]\nEnabled = true\n", enabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := decodeConfig(t, writeConfig(t, base+tc.browser))
			if err != nil || cfg.Browser.Enabled != tc.enabled {
				t.Fatalf("Browser.Enabled=%t, want %t, error=%v", cfg.Browser.Enabled, tc.enabled, err)
			}
		})
	}
}

func TestFrameworkSnapshot(t *testing.T) {
	t.Setenv("TEST_WORKER_DSN", "postgres://localhost/first")
	path := writeConfig(t, `AppName = "worker-test"
AppCode = 101
RunMode = "test"
[HTTPServer]
Listen = "127.0.0.1:0"
[DB]
Driver = "PostgreSQL"
DSN = "${env:TEST_WORKER_DSN}"
[Worker]
Concurrency = 4
Lease = "30s"
Poll = "1s"
`)
	t.Setenv("SERVER_CONFIG_PATH", path)
	snapshot, err := conf.Load("")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_WORKER_DSN", "postgres://localhost/second")
	var cfg Config
	if err := snapshot.Unmarshal(&cfg); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.DB.DSN != "postgres://localhost/first" || cfg.Worker.Concurrency != 4 ||
		cfg.Worker.Lease != 30*time.Second || cfg.Worker.Poll != time.Second {
		t.Fatal("startup snapshot changed or duration conversion failed")
	}
}

func TestInvalidConfiguration(t *testing.T) {
	base := `AppName = "worker-test"
AppCode = 101
RunMode = "test"
[HTTPServer]
Listen = "127.0.0.1:0"
[DB]
Driver = "PostgreSQL"
DSN = "postgres://localhost/db"
AutoMigrate = false
[Worker]
Concurrency = 4
Lease = "30s"
Poll = "1s"
[Compaction]
MaxInputBytes = 65536
`
	for _, tc := range []struct {
		name, old, value, want string
	}{
		{name: "wrong driver", old: `Driver = "PostgreSQL"`, value: `Driver = "SQLite"`, want: "DB.Driver"},
		{name: "auto migration", old: "AutoMigrate = false", value: "AutoMigrate = true", want: "DB.AutoMigrate"},
		{name: "missing database", old: `DSN = "postgres://localhost/db"`, value: `DSN = ""`, want: "DB.DSN"},
		{name: "invalid database", old: `DSN = "postgres://localhost/db"`, value: `DSN = "postgres://user:secret@host:bad/db"`, want: "invalid DB.DSN"},
		{name: "zero concurrency", old: "Concurrency = 4", value: "Concurrency = 0", want: "Worker.Concurrency"},
		{name: "invalid integer", old: "Concurrency = 4", value: `Concurrency = "bad"`, want: "Concurrency"},
		{name: "short lease", old: `Lease = "30s"`, value: `Lease = "1ms"`, want: "Worker.Lease"},
		{name: "invalid duration", old: `Lease = "30s"`, value: `Lease = "bad"`, want: "Lease"},
		{name: "zero poll", old: `Poll = "1s"`, value: `Poll = "0s"`, want: "Worker.Poll"},
		{name: "negative stream first chunk timeout", old: `Poll = "1s"`, value: "Poll = \"1s\"\nStreamFirstChunkTimeout = \"-1s\"", want: "Worker.StreamFirstChunkTimeout"},
		{name: "negative stream idle timeout", old: `Poll = "1s"`, value: "Poll = \"1s\"\nStreamIdleTimeout = \"-1s\"", want: "Worker.StreamIdleTimeout"},
		{name: "blank credential prefix", old: `Poll = "1s"`, value: "Poll = \"1s\"\n[Credentials]\nAllowedEnvPrefixes = [\" \"]", want: "Credentials.AllowedEnvPrefixes"},
		{name: "padded credential var", old: `Poll = "1s"`, value: "Poll = \"1s\"\n[Credentials]\nAllowedEnvVars = [\" KEY \"]", want: "Credentials.AllowedEnvVars"},
		{name: "negative compaction threshold", old: "MaxInputBytes = 65536", value: "MaxInputBytes = -1", want: "Compaction.MaxInputBytes"},
		{name: "invalid listen", old: `Listen = "127.0.0.1:0"`, value: `Listen = "bad"`, want: "HTTPServer.Listen"},
		{name: "invalid port", old: `Listen = "127.0.0.1:0"`, value: `Listen = "127.0.0.1:65536"`, want: "HTTPServer.Listen"},
		{name: "invalid run mode", old: `RunMode = "test"`, value: `RunMode = "invalid"`, want: "RunMode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decodeConfig(t, writeConfig(t, strings.Replace(base, tc.old, tc.value, 1)))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %s configuration error, got %v", tc.want, err)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatal("configuration error exposed database credentials")
			}
		})
	}
	if _, err := decodeConfig(t, filepath.Join(t.TempDir(), "missing.toml")); err == nil {
		t.Fatal("explicit missing file accepted")
	}
}

func TestPricingConfiguration(t *testing.T) {
	base := `AppName = "worker-test"
AppCode = 101
RunMode = "test"
[HTTPServer]
Listen = "127.0.0.1:0"
[DB]
Driver = "PostgreSQL"
DSN = "postgres://localhost/db"
AutoMigrate = false
[Worker]
Concurrency = 4
Lease = "30s"
Poll = "1s"
`

	for _, test := range []struct {
		name    string
		pricing string
		wantErr bool
	}{
		{name: "omitted"},
		{name: "empty table has no legacy options", pricing: "[Pricing]\n"},
		{name: "empty models", pricing: "[Pricing]\nModels = []\n", wantErr: true},
		{name: "configured models", pricing: "[[Pricing.Models]]\nName = \"test\"\nInputPerMillion = 1\nOutputPerMillion = 2\n", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := decodeConfig(t, writeConfig(t, base+test.pricing))
			if (err != nil) != test.wantErr {
				t.Fatalf("error=%v wantErr=%v", err, test.wantErr)
			}
			if err != nil && !strings.Contains(err.Error(), "no longer accepted") {
				t.Fatalf("missing migration instruction: %v", err)
			}
		})
	}
	if _, err := decodeConfig(t, writeConfig(t, base+`
[ControlPlane]
BaseURL = "https://api.example.com"
TokenEnv = ""
`)); err == nil || !strings.Contains(err.Error(), "ControlPlane.TokenEnv") {
		t.Fatalf("expected ControlPlane.TokenEnv validation error, got %v", err)
	}
}

func TestTelemetryConfig(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("TELEMETRY_ENABLED", "false")
	t.Setenv("TELEMETRY_SAMPLE_RATIO", "-1")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "unusable")
	t.Setenv("OTEL_EXPORTER_OTLP_INSECURE", "invalid")
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "always_on")
	t.Setenv("TELEMETRY_OTLP_ENDPOINT", "")
	t.Setenv("TELEMETRY_OTLP_INSECURE", "false")
	t.Setenv("METRICS_ENABLE", "false")
	path := filepath.Join("..", "..", "conf", "server", "config.toml")
	cfg, err := decodeConfig(t, path)
	if err != nil || cfg.Telemetry.Enabled || cfg.HTTPServer.MetricsEnable ||
		cfg.Telemetry.OTLPEndpoint != "" || cfg.Telemetry.Insecure {
		t.Fatalf(
			"disabled settings: metrics=%v telemetry=%+v err=%v",
			cfg.HTTPServer.MetricsEnable,
			cfg.Telemetry,
			err,
		)
	}
	t.Setenv("TELEMETRY_ENABLED", "true")
	if _, err = decodeConfig(t, path); err == nil || !strings.Contains(err.Error(), "Telemetry.SampleRatio") {
		t.Fatalf("invalid ratio should fail while enabled: %v", err)
	}
	t.Setenv("TELEMETRY_SAMPLE_RATIO", "0.25")
	t.Setenv("TELEMETRY_OTLP_ENDPOINT", "unusable")
	if _, err = decodeConfig(t, path); err == nil || !strings.Contains(err.Error(), "Telemetry.OTLPEndpoint") {
		t.Fatalf("invalid endpoint should fail while enabled: %v", err)
	}
	t.Setenv("TELEMETRY_SERVICE_NAME", "test-worker")
	t.Setenv("TELEMETRY_OTLP_ENDPOINT", "http://localhost:4318")
	t.Setenv("TELEMETRY_OTLP_INSECURE", "true")
	t.Setenv("METRICS_ENABLE", "true")
	t.Setenv("ADMIN_LISTEN_ADDR", "127.0.0.1:9090")
	cfg, err = decodeConfig(t, path)
	if err != nil || !cfg.Telemetry.Enabled || !cfg.Telemetry.Insecure ||
		cfg.Telemetry.OTLPEndpoint != "http://localhost:4318" ||
		cfg.Telemetry.ServiceName != "test-worker" || cfg.Telemetry.SampleRatio == nil || *cfg.Telemetry.SampleRatio != 0.25 ||
		!cfg.HTTPServer.MetricsEnable || cfg.HTTPServer.AdminListen != "127.0.0.1:9090" {
		t.Fatalf("enabled settings: metrics=%+v telemetry=%+v err=%v", cfg.HTTPServer, cfg.Telemetry, err)
	}
}

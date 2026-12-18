package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/FlyTOmeLight/server-go/app"
	"github.com/FlyTOmeLight/server-go/conf"
	"github.com/FlyTOmeLight/server-go/host"
	"github.com/FlyTOmeLight/server-go/logger"
	"go.opentelemetry.io/otel"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/config"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestNewEngineRejectsWorkerPricing(t *testing.T) {
	for _, test := range []struct {
		name    string
		pricing config.PricingConfig
	}{
		{name: "omitted"},
		{name: "empty", pricing: config.PricingConfig{}},
		{name: "configured", pricing: config.PricingConfig{"Models": []any{map[string]any{"Name": "test"}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			built, err := newEngine(&config.Config{
				Pricing:    test.pricing,
				Compaction: config.CompactionConfig{MaxInputBytes: 32768},
			}, nil)
			if len(test.pricing) != 0 {
				if err == nil || !strings.Contains(err.Error(), "no longer accepted") || built != nil {
					t.Fatalf("engine=%+v error=%v", built, err)
				}
				return
			}
			if err != nil || built.CompactionMaxBytes != 32768 {
				t.Fatalf("engine=%+v error=%v", built, err)
			}
		})
	}
}

func TestNewEngineSamePrefix(t *testing.T) {
	for _, configValue := range []config.CompactionConfig{{}, {SamePrefixEnabled: true}, {SamePrefixEnabled: true, SamePrefixToolChoice: "none"}} {
		built, err := newEngine(&config.Config{Compaction: configValue}, nil)
		if err != nil || built.CompactionSamePrefixEnabled != configValue.SamePrefixEnabled ||
			built.CompactionSamePrefixToolChoice != configValue.SamePrefixToolChoice {
			t.Fatalf("config=%+v engine=%+v error=%v", configValue, built, err)
		}
	}
}

func TestNewEngineCompactionThreshold(t *testing.T) {
	for _, pct := range []int{0, 50, 80, 95} {
		cfg := &config.Config{Compaction: config.CompactionConfig{ProactiveThresholdPct: pct}}
		built, err := newEngine(cfg, nil)
		if err != nil || built.CompactionProactiveThresholdPct != pct {
			t.Fatalf("threshold=%d engine=%+v error=%v", pct, built, err)
		}
	}
}

func TestNewEngineMetricsPolicy(t *testing.T) {
	first, err := newEngine(&config.Config{Metrics: config.MetricsConfig{MaxModels: 1}}, nil)
	if err != nil || first.Metrics == nil {
		t.Fatalf("first engine=%+v error=%v", first, err)
	}
	second, err := newEngine(&config.Config{Metrics: config.MetricsConfig{AllowedModels: []string{"test"}}}, nil)
	if err != nil || second.Metrics == nil || second.Metrics == first.Metrics {
		t.Fatalf("second engine=%+v error=%v", second, err)
	}
	for _, tc := range []struct {
		metrics config.MetricsConfig
		wantErr string
	}{
		{metrics: config.MetricsConfig{MaxModels: 257}, wantErr: "Metrics.MaxModels"},
		{metrics: config.MetricsConfig{AllowedModels: []string{"unknown"}}, wantErr: "Metrics.AllowedModels"},
	} {
		built, err := newEngine(&config.Config{Metrics: tc.metrics}, nil)
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) || built != nil {
			t.Fatalf("engine=%+v error=%v, want %s error", built, err, tc.wantErr)
		}
	}
}

func TestMetricsListenerAndReload(t *testing.T) {
	engine.DefaultMetrics()
	for _, admin := range []string{"", "127.0.0.1:0"} {
		name := "main listener"
		if admin != "" {
			name = "admin listener"
		}
		t.Run(name, func(t *testing.T) {
			settings, err := conf.FromSettings(map[string]any{
				"AppName": "worker", "AppCode": 101, "RunMode": "release",
				"HTTPServer": map[string]any{"Listen": "127.0.0.1:0", "AdminListen": admin},
			})
			if err != nil {
				t.Fatal(err)
			}
			manager, err := conf.NewManagerFromConfig(settings)
			if err != nil {
				t.Fatal(err)
			}
			defer manager.Close(context.Background())
			log, err := logger.NewLogger(
				&logger.Config{Outputs: []logger.Output{{Type: "Console", Level: "Error"}}},
			)
			if err != nil {
				t.Fatal(err)
			}
			defer log.Close()
			h, err := host.NewHTTPHost(manager, log, SetupHTTP)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- h.Run(ctx) }()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			deadline := time.After(3 * time.Second)
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for h.Address() == "" || (admin != "" && h.AdminAddress() == "") {
				select {
				case <-deadline:
					t.Fatal("HTTP listeners did not start")
				case <-ticker.C:
				}
			}
			client := &http.Client{Timeout: time.Second}
			defer client.CloseIdleConnections()
			check := func(address string, want int) {
				t.Helper()
				response, err := client.Get("http://" + address + "/metrics")
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				if err != nil || response.StatusCode != want {
					t.Fatalf(
						"%s/metrics: status=%d want=%d error=%v",
						address,
						response.StatusCode,
						want,
						err,
					)
				}
				if want == http.StatusOK &&
					strings.Count(string(body), "# TYPE agentic_worker_active_runs gauge") != 1 {
					t.Fatalf("expected exactly one worker gauge, got %s", body)
				}
			}
			for _, enabled := range []bool{false, true, false, true} {
				next := manager.Snapshot()
				next.HTTPServer.MetricsEnable = enabled
				if err := manager.Update(next); err != nil {
					t.Fatal(err)
				}
				want := http.StatusNotFound
				if enabled {
					want = http.StatusOK
				}
				if admin == "" {
					check(h.Address(), want)
				} else {
					check(h.Address(), http.StatusNotFound)
					check(h.AdminAddress(), want)
				}
			}
		})
	}
}

func TestStopKeepsClientsUntilWorkerExits(t *testing.T) {
	closed := 0
	worker := Worker{
		cancel:  func() {},
		done:    make(chan struct{}),
		closers: []func() error{func() error { closed++; return nil }},
	}
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := worker.Stop(expired); !errors.Is(err, context.DeadlineExceeded) || closed != 0 {
		t.Fatalf("timed out Stop = %v, closed %d", err, closed)
	}
	close(worker.done)
	for range 2 {
		if err := worker.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if closed != 1 {
		t.Fatalf("SDK closed %d times", closed)
	}
}

func TestBuildWithTelemetryDisabledPreservesGlobals(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL required")
	}
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("TELEMETRY_ENABLED", "false")
	t.Setenv("TELEMETRY_OTLP_ENDPOINT", "invalid")
	t.Setenv("TELEMETRY_OTLP_INSECURE", "false")
	t.Setenv("TELEMETRY_SAMPLE_RATIO", "1.0")
	t.Setenv("OTEL_EXPORTER_OTLP_INSECURE", "invalid")
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "always_on")
	t.Setenv("AGENTIC_API_URL", "")
	t.Setenv("SANDBOX_CENTER_URL", "")
	provider, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	options := app.Options{ConfigPath: filepath.Join("..", "..", "conf", "server", "config.toml"), Setup: SetupHTTP}
	built := false
	err := app.Run(ctx, options, func(ctx context.Context, runtime *app.Runtime, cfg *config.Config) error {
		if err := Build(ctx, runtime, cfg); err != nil {
			return err
		}
		built = true
		// Stop after successful assembly. app.Run still owns and closes all resources.
		cancel()
		return nil
	})
	if !built || !errors.Is(err, context.Canceled) {
		t.Fatalf("build with invalid ambient OTEL configuration: built=%v err=%v", built, err)
	}
	if otel.GetTracerProvider() != provider || otel.GetTextMapPropagator() != propagator {
		t.Fatal("disabled telemetry changed the process-wide provider or propagator")
	}
}

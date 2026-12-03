package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func workerRegistry(t *testing.T) (*prometheus.Registry, *engine.Metrics) {
	t.Helper()
	registry := prometheus.NewRegistry()
	metrics, err := engine.NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	return registry, metrics
}

func workerMetric(t *testing.T, registry *prometheus.Registry, name string, labels ...string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "agentic_worker_"+name {
			continue
		}
		for _, metric := range family.Metric {
			if len(metric.Label)*2 != len(labels) {
				continue
			}
			matches := true
			for i := 0; i < len(labels); i += 2 {
				matched := false
				for _, label := range metric.Label {
					if label.GetName() == labels[i] && label.GetValue() == labels[i+1] {
						matched = true
						break
					}
				}
				if !matched {
					matches = false
					break
				}
			}
			if matches {
				switch {
				case metric.Counter != nil:
					return metric.GetCounter().GetValue()
				case metric.Gauge != nil:
					return metric.GetGauge().GetValue()
				default:
					return float64(metric.GetHistogram().GetSampleCount())
				}
			}
		}
	}
	return 0
}

func checkWorkerMetric(t *testing.T, registry *prometheus.Registry, want float64, name string, labels ...string) {
	t.Helper()
	if got := workerMetric(t, registry, name, labels...); got != want {
		t.Fatalf("%s%v = %v, want %v", name, labels, got, want)
	}
}

func runObservedWorker(t *testing.T, worker *engine.Worker) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := worker.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	stop := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("worker did not finish")
		}
	}
	t.Cleanup(stop)
	return stop
}

func waitWorkerEvent(t *testing.T, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(5 * time.Second)
	for !condition() {
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatal("timed out waiting for worker observation")
		}
	}
}

func observedWorker(store *durable.Store, metrics *engine.Metrics, build engine.Build) *engine.Worker {
	return &engine.Worker{
		ID: "observed-worker", Concurrency: 1, Lease: 3 * time.Second, Poll: 20 * time.Millisecond,
		Engine:  &engine.Engine{Store: store, Build: build},
		Metrics: metrics,
	}
}

func TestWorkerMetricsCompareCommittedOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name, outcome, reason, action string
		attempts, retries             int
		status                        durable.Status
	}{
		{name: "complete", outcome: "completed", status: durable.Completed, attempts: 2},
		{name: "clarification", outcome: "paused", status: durable.WaitingClarification, attempts: 2},
		{name: "unknown consumption", outcome: "blocked", status: durable.Blocked, attempts: 2},
		{name: "workspace deferred", outcome: "requeued", status: durable.Queued, attempts: 2},
		{name: "workspace deadline", outcome: "failed", status: durable.Failed, attempts: 2},
		{name: "local 429 retry", outcome: "completed", status: durable.Completed, attempts: 2, retries: 1, reason: "http_429", action: "local_retry"},
		{name: "429 requeue", outcome: "requeued", status: durable.Queued, attempts: 2, reason: "http_429", action: "requeue"},
		{name: "429 attempt limit", outcome: "failed", status: durable.Failed, attempts: 1, reason: "http_429"},
		{name: "insufficient quota", outcome: "failed", status: durable.Failed, attempts: 2, reason: "insufficient_quota", action: "rejected_no_retry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			registry, metrics := workerRegistry(t)
			var calls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				ordinal := calls.Add(1)
				switch {
				case tc.outcome == "blocked":
					http.Error(w, "unknown", http.StatusInternalServerError)
				case tc.reason != "" && ordinal == 1:
					writeRateLimit(w, tc.reason)
				default:
					writeRetryModelSuccess(w, false, "done")
				}
			}))
			t.Cleanup(upstream.Close)
			stream := false
			spec := durable.AgentConfig{
				Model: durable.ModelSpec{
					Name:    "test",
					BaseURL: upstream.URL + "/v1",
					Stream:  &stream,
				},
				MaxTurns: 4,
			}
			build := adapters.Build
			ttl := time.Hour
			switch tc.name {
			case "clarification":
				spec.Tools = []durable.ToolSpec{{
					Name: "ask_for_clarification", URL: upstream.URL, Policy: durable.ReadOnly,
					Parameters: json.RawMessage(`{"type":"object"}`),
				}}
				build = func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
					return &fakeModel{
						generate: func(context.Context, []*schema.Message) (*schema.Message, error) {
							return toolReply("ask_for_clarification"), nil
						},
					}, map[string]engine.Binding{
						"ask_for_clarification": {
							Policy: durable.ReadOnly,
							Tool:   &fakeTool{name: "ask_for_clarification"},
						},
					}, nil
				}
			case "workspace deferred", "workspace deadline":
				if tc.name == "workspace deadline" {
					ttl = 900 * time.Millisecond
				}
				build = func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
					return nil, nil, workspacePendingError{}
				}
			}
			_, run := submitChatFixture(t, store, "owner", "metrics", spec, "do work", ttl, tc.attempts)
			worker := observedWorker(store, metrics, build)
			worker.Engine.ModelRetry = engine.DefaultModelRetryPolicy()
			worker.Engine.ModelRetry.MaxRetries = tc.retries
			worker.Engine.ModelRetry.BaseDelay = time.Millisecond
			stop := runObservedWorker(t, worker)
			waitWorkerEvent(t, func() bool {
				return workerMetric(t, registry, "run_duration_seconds", "outcome", tc.outcome) == 1
			})
			stop()
			saved, err := store.Get(t.Context(), run.OwnerID, run.ID)
			if err != nil {
				t.Fatal(err)
			}
			if saved.Status != tc.status {
				t.Fatalf("stored status = %s, want %s", saved.Status, tc.status)
			}
			for _, action := range []string{"local_retry", "requeue", "rejected_no_retry"} {
				var want float64
				if action == tc.action {
					want = 1
				}
				if tc.reason != "" {
					checkWorkerMetric(
						t,
						registry,
						want,
						"model_retry_total",
						"kind",
						"model",
						"reason",
						tc.reason,
						"action",
						action,
					)
				}
			}
			checkWorkerMetric(t, registry, 1, "claim_total", "kind", "run", "result", "claimed")
			checkWorkerMetric(t, registry, 1, "claim_duration_seconds", "kind", "run", "result", "claimed")
			checkWorkerMetric(t, registry, 0, "active_runs")
		})
	}
}

type workspacePendingError struct{}

func (workspacePendingError) Error() string { return "workspace pending" }

func (workspacePendingError) Deferrable() bool { return true }

func TestWorkerMetricsLeaseLossAndClaimResults(t *testing.T) {
	store, _ := testDB(t)
	registry, metrics := workerRegistry(t)
	entered := make(chan struct{})
	var first atomic.Bool
	worker := observedWorker(
		store,
		metrics,
		func(ctx context.Context, _ *durable.Store, _ durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			if first.CompareAndSwap(false, true) {
				close(entered)
			}
			<-ctx.Done()
			return nil, nil, ctx.Err()
		},
	)
	worker.Lease = 450 * time.Millisecond
	stop := runObservedWorker(t, worker)
	waitWorkerEvent(t, func() bool {
		return workerMetric(t, registry, "claim_total", "kind", "run", "result", "empty") > 0 &&
			workerMetric(t, registry, "claim_total", "kind", "evaluation", "result", "empty") > 0
	})
	run := submit(t, store, "submit", durable.ReadOnly)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not enter build")
	}
	checkWorkerMetric(t, registry, 1, "active_runs")
	waitWorkerEvent(t, func() bool {
		return workerMetric(t, registry, "lease_renew_total", "kind", "run", "result", "ok") > 0
	})
	// A replacement owns the run before this worker receives ErrLeaseLost.
	if err := store.DB().
		Exec("UPDATE durable_run SET epoch=epoch+1, worker_id='replacement' WHERE id=?", run.ID).
		Error; err != nil {
		t.Fatal(err)
	}
	waitWorkerEvent(t, func() bool {
		return workerMetric(t, registry, "run_duration_seconds", "outcome", "interrupted") == 1 &&
			workerMetric(t, registry, "active_runs") == 0
	})
	checkWorkerMetric(t, registry, 1, "lease_renew_total", "kind", "run", "result", "lease_lost")
	if got := workerMetric(t, registry, "lease_renew_duration_seconds", "kind", "run"); got < 2 {
		t.Fatalf("renew count = %v", got)
	}
	if err := store.DB().Exec("ALTER TABLE durable_run RENAME TO unavailable_run").Error; err != nil {
		t.Fatal(err)
	}
	waitWorkerEvent(t, func() bool {
		return workerMetric(t, registry, "claim_duration_seconds", "kind", "run", "result", "error") > 0 &&
			workerMetric(t, registry, "claim_duration_seconds", "kind", "evaluation", "result", "error") > 0
	})
	stop()
}

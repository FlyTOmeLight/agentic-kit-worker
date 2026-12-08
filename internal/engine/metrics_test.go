package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

type tokenSeries struct{ model, kind, tokenType string }

func modelTokenCounters(t *testing.T, registry *prometheus.Registry) map[tokenSeries]float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counters := make(map[tokenSeries]float64)
	for _, family := range families {
		if family.GetName() != "agentic_worker_model_tokens_total" {
			continue
		}
		if family.GetHelp() != "Best-effort model token usage observed by the worker by model, call kind, and token type." {
			t.Fatalf("unexpected model token metric help: %s", family.GetHelp())
		}
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if metric.Counter == nil || len(labels) != 3 {
				t.Fatalf("unexpected model token counter: %v", metric)
			}
			if v := metric.GetCounter().GetValue(); v > 0 {
				counters[tokenSeries{model: labels["model"], kind: labels["kind"], tokenType: labels["token_type"]}] = v
			}
		}
	}
	return counters
}

func checkModelTokenCounters(t *testing.T, registry *prometheus.Registry, want map[tokenSeries]float64) {
	t.Helper()
	if got := modelTokenCounters(t, registry); !maps.Equal(got, want) {
		t.Fatalf("model token counters = %v, want %v", got, want)
	}
}

func TestModelTokensAfterUsageCommit(t *testing.T) {
	for _, tc := range []struct {
		name, rejectCall, missingBreakdown string
	}{
		{name: "main and summary"},
		{name: "main usage rejected", rejectCall: "model"},
		{name: "summary usage rejected", rejectCall: "summary"},
		{name: "main cost error", missingBreakdown: "model"},
		{name: "summary cost error", missingBreakdown: "summary"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			registry, metrics := workerRegistry(t)
			if tc.rejectCall != "" {
				check := fmt.Sprintf(
					"ALTER TABLE durable_usage ADD CONSTRAINT reject_usage CHECK (call <> '%s')",
					tc.rejectCall,
				)
				if err := store.DB().Exec(check).Error; err != nil {
					t.Fatal(err)
				}
			}
			run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
				if tc.rejectCall == "" {
					pricedSpec(2, 10)(spec)
				}
				spec.History = []durable.Message{
					{Role: "user", Content: "previous question"},
					{Role: "assistant", Content: "previous answer"},
				}
			})
			usage := func(kind string) *schema.TokenUsage {
				if tc.missingBreakdown == kind {
					return &schema.TokenUsage{TotalTokens: 15}
				}
				return &schema.TokenUsage{
					PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15,
					PromptTokenDetails:      schema.PromptTokenDetails{CachedTokens: 4},
					CompletionTokensDetails: schema.CompletionTokensDetails{ReasoningTokens: 2},
				}
			}
			var modelCalls, summaryCalls int
			executor := &engine.Engine{
				Store:              store,
				Metrics:            metrics,
				CompactionMaxBytes: 1,
				Summarizer: summaryFunc(
					func(ctx context.Context, input engine.SummaryInput) (string, error) {
						summaryCalls++
						const summary = "previous work summary"
						return summary, input.RecordUsage(ctx, usage("summary"), 15, summary)
					},
				),
				Build: func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
					return &fakeModel{
						generate: func(context.Context, []*schema.Message) (*schema.Message, error) {
							modelCalls++
							msg := schema.AssistantMessage("done", nil)
							msg.ResponseMeta = &schema.ResponseMeta{Usage: usage("model")}
							return msg, nil
						},
					}, map[string]engine.Binding{
						"lookup": {Policy: durable.ReadOnly, Tool: &fakeTool{name: "lookup"}},
					}, nil
				},
			}
			ctx := t.Context()
			err := executor.Execute(ctx, getClaim(t, store))
			if err != nil && tc.rejectCall == "" && tc.missingBreakdown == "" {
				t.Fatal(err)
			}
			saved, err := store.Get(ctx, run.OwnerID, run.ID)
			if err != nil {
				t.Fatal(err)
			}
			want := make(map[tokenSeries]float64)
			var wantLedgerTokens int64
			add := func(kind string) {
				wantLedgerTokens += 15
				if tc.missingBreakdown == kind {
					want[tokenSeries{model: "test", kind: kind, tokenType: "unknown"}] = 15
					return
				}
				want[tokenSeries{model: "test", kind: kind, tokenType: "input"}] = 6
				want[tokenSeries{model: "test", kind: kind, tokenType: "cached_input"}] = 4
				want[tokenSeries{model: "test", kind: kind, tokenType: "output"}] = 5
			}
			if tc.rejectCall != "summary" {
				add("summary")
			}
			wantModelCalls := 0
			if tc.rejectCall != "summary" && tc.missingBreakdown != "summary" {
				wantModelCalls = 1
				if tc.rejectCall != "model" {
					add("model")
				}
			}
			if modelCalls != wantModelCalls || summaryCalls != 1 || saved.TokensUsed != wantLedgerTokens {
				t.Fatalf(
					"model calls=%d, summary calls=%d, persisted tokens=%d, status=%s",
					modelCalls,
					summaryCalls,
					saved.TokensUsed,
					saved.Status,
				)
			}
			if tc.rejectCall == "" && tc.missingBreakdown == "" && saved.Status != durable.Completed {
				t.Fatalf("stored status = %s, want completed", saved.Status)
			}
			checkModelTokenCounters(t, registry, want)
		})
	}
}

func TestModelTokensDefensiveSplitting(t *testing.T) {
	// Zero-value and nil Metrics must be no-op rather than panicking.
	var nilMetrics *engine.Metrics
	nilMetrics.ObserveModelTokens("m", "model", &schema.TokenUsage{PromptTokens: 1})
	if nilMetrics.WithModelPolicy(engine.ModelMetricsPolicy{}) != nil {
		t.Fatal("nil WithModelPolicy must return nil")
	}
	var zeroMetrics engine.Metrics
	zeroMetrics.ObserveModelTokens("m", "model", &schema.TokenUsage{PromptTokens: 1})

	registry, metrics := workerRegistry(t)
	metrics.ObserveModelTokens("clamped", "model", &schema.TokenUsage{
		PromptTokens: 3, CompletionTokens: -4, TotalTokens: 50,
		PromptTokenDetails: schema.PromptTokenDetails{CachedTokens: 8},
	})
	metrics.ObserveModelTokens("partial", "model", &schema.TokenUsage{
		PromptTokens: 3, CompletionTokens: 0, TotalTokens: 10,
	})
	metrics.ObserveModelTokens("overflow_guard", "model", &schema.TokenUsage{
		PromptTokens: math.MaxInt, CompletionTokens: 3, TotalTokens: 1,
	})
	metrics.ObserveModelTokens("negative_cache", "model", &schema.TokenUsage{
		PromptTokens: 5, TotalTokens: -10,
		PromptTokenDetails: schema.PromptTokenDetails{CachedTokens: -8},
	})
	metrics.ObserveModelTokens("total_only", "summary", &schema.TokenUsage{TotalTokens: 13})
	metrics.ObserveModelTokens("invalid", "model", &schema.TokenUsage{
		PromptTokens: -5, CompletionTokens: -7, TotalTokens: -10,
		PromptTokenDetails: schema.PromptTokenDetails{CachedTokens: -2},
	})
	metrics.ObserveModelTokens("zero", "model", &schema.TokenUsage{})
	metrics.ObserveModelTokens("nil", "summary", nil)
	metrics.ObserveModelTokens("clamped", "invalid_kind", &schema.TokenUsage{TotalTokens: 50})
	checkModelTokenCounters(t, registry, map[tokenSeries]float64{
		{model: "clamped", kind: "model", tokenType: "cached_input"}:  3,
		{model: "clamped", kind: "model", tokenType: "unknown"}:       47,
		{model: "partial", kind: "model", tokenType: "input"}:         3,
		{model: "partial", kind: "model", tokenType: "unknown"}:       7,
		{model: "overflow_guard", kind: "model", tokenType: "input"}:  float64(math.MaxInt),
		{model: "overflow_guard", kind: "model", tokenType: "output"}: 3,
		{model: "negative_cache", kind: "model", tokenType: "input"}:  5,
		{model: "total_only", kind: "summary", tokenType: "unknown"}:  13,
	})
}

func TestModelTokensPreinitAlertSeries(t *testing.T) {
	registry := prometheus.NewRegistry()
	if _, err := engine.NewMetricsWithOptions(registry, engine.ModelMetricsPolicy{
		AllowedModels: []string{"gpt-4o"},
	}); err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	hasSeries := func(metricName string, want map[string]string) bool {
		for _, family := range families {
			if family.GetName() != metricName {
				continue
			}
			for _, m := range family.Metric {
				if len(m.Label) != len(want) {
					continue
				}
				matched := true
				for _, l := range m.Label {
					if want[l.GetName()] != l.GetValue() {
						matched = false
						break
					}
				}
				if matched && m.GetCounter().GetValue() == 0 {
					return true
				}
			}
		}
		return false
	}
	for _, check := range []struct {
		metric string
		labels map[string]string
	}{
		{metric: "agentic_worker_model_retry_total", labels: map[string]string{"kind": "model", "reason": "insufficient_quota", "action": "rejected_no_retry"}},
		{metric: "agentic_worker_model_retry_total", labels: map[string]string{"kind": "summary", "reason": "insufficient_quota", "action": "rejected_no_retry"}},
		{metric: "agentic_worker_model_tokens_total", labels: map[string]string{"model": "other", "kind": "model", "token_type": "input"}},
		{metric: "agentic_worker_model_tokens_total", labels: map[string]string{"model": "gpt-4o", "kind": "model", "token_type": "input"}},
		{metric: "agentic_worker_model_tokens_total", labels: map[string]string{"model": "gpt-4o", "kind": "model", "token_type": "unknown"}},
		{metric: "agentic_worker_claim_total", labels: map[string]string{"kind": "run", "result": "error"}},
		{metric: "agentic_worker_lease_renew_total", labels: map[string]string{"kind": "run", "result": "lease_lost"}},
	} {
		if !hasSeries(check.metric, check.labels) {
			t.Fatalf("missing pre-initialized 0 series %s%v", check.metric, check.labels)
		}
	}
}

func TestModelTokensNormalizeAndLimitLabels(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := engine.NewMetricsWithOptions(registry, engine.ModelMetricsPolicy{MaxModels: 1})
	if err != nil {
		t.Fatal(err)
	}
	usage := &schema.TokenUsage{PromptTokens: 1}
	for _, name := range []string{" \t ", "has space", "模型", strings.Repeat("a", 129), "other", "unknown"} {
		metrics.ObserveModelTokens(name, "model", usage)
	}
	const name = "Provider/model_v1.@Tag:2"
	metrics.ObserveModelTokens(" \t"+name+"  ", "model", usage)
	metrics.ObserveModelTokens("overflow", "model", usage)
	metrics.ObserveModelTokens(name, "summary", usage)
	checkModelTokenCounters(t, registry, map[tokenSeries]float64{
		{model: "unknown", kind: "model", tokenType: "input"}: 1,
		{model: "other", kind: "model", tokenType: "input"}:   6,
		{model: name, kind: "model", tokenType: "input"}:      1,
		{model: name, kind: "summary", tokenType: "input"}:    1,
	})
}

func TestModelTokensWithModelPolicySharesCollectorsAndBudget(t *testing.T) {
	registry, metrics := workerRegistry(t)
	first := metrics.WithModelPolicy(engine.ModelMetricsPolicy{MaxModels: 1})
	second := metrics.WithModelPolicy(engine.ModelMetricsPolicy{MaxModels: 1})
	allowlist := metrics.WithModelPolicy(engine.ModelMetricsPolicy{
		AllowedModels: []string{" a ", "a", "b"}, MaxModels: 1,
	})
	usage := &schema.TokenUsage{PromptTokens: 1}
	// first admits "a" into the shared dynamic budget (cap=1); second reuses "a"
	// and overflows "b" to "other" so repeated newEngine calls cannot exceed cap.
	first.ObserveModelTokens("a", "model", usage)
	first.ObserveModelTokens("b", "model", usage)
	second.ObserveModelTokens("b", "model", usage)
	second.ObserveModelTokens("a", "model", usage)
	for _, model := range []string{"a", " b ", "denied"} {
		allowlist.ObserveModelTokens(model, "summary", usage)
	}
	checkModelTokenCounters(t, registry, map[tokenSeries]float64{
		{model: "a", kind: "model", tokenType: "input"}:       2,
		{model: "other", kind: "model", tokenType: "input"}:   2,
		{model: "a", kind: "summary", tokenType: "input"}:     1,
		{model: "b", kind: "summary", tokenType: "input"}:     1,
		{model: "other", kind: "summary", tokenType: "input"}: 1,
	})

	// A stricter view (MaxModels=1) must also enforce its own cap even after a
	// wider view (MaxModels=2) already admitted two models into sharedSeen.
	reg2, base2 := workerRegistry(t)
	wide := base2.WithModelPolicy(engine.ModelMetricsPolicy{MaxModels: 2})
	narrow := base2.WithModelPolicy(engine.ModelMetricsPolicy{MaxModels: 1})
	wide.ObserveModelTokens("a", "model", usage)
	wide.ObserveModelTokens("b", "model", usage)
	narrow.ObserveModelTokens("a", "summary", usage)
	narrow.ObserveModelTokens("b", "summary", usage)
	checkModelTokenCounters(t, reg2, map[tokenSeries]float64{
		{model: "a", kind: "model", tokenType: "input"}:       1,
		{model: "b", kind: "model", tokenType: "input"}:       1,
		{model: "a", kind: "summary", tokenType: "input"}:     1,
		{model: "other", kind: "summary", tokenType: "input"}: 1,
	})
}

func TestModelTokensConcurrentAdmission(t *testing.T) {
	registry, metrics := workerRegistry(t)
	const reports = 100
	usage := &schema.TokenUsage{CompletionTokens: 1}
	var wg sync.WaitGroup
	for n := range reports {
		wg.Go(func() {
			name := fmt.Sprintf("model-%d", n)
			metrics.ObserveModelTokens(name, "model", usage)
			metrics.ObserveModelTokens(name, "model", usage)
		})
	}
	wg.Wait()
	counters := modelTokenCounters(t, registry)
	const limit = engine.DefaultMaxTrackedModels
	if len(counters) != limit+1 ||
		counters[tokenSeries{model: "other", kind: "model", tokenType: "output"}] != 2*(reports-limit) {
		t.Fatalf("unexpected model admission: %v", counters)
	}
	for labels, count := range counters {
		if labels.model != "other" && count != 2 {
			t.Fatalf("%v = %v, want 2", labels, count)
		}
	}
}

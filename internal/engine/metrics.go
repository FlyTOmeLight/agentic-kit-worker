package engine

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/schema"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	runKind        = "run"
	evaluationKind = "evaluation"

	outcomeCompleted   = "completed"
	outcomeFailed      = "failed"
	outcomeBlocked     = "blocked"
	outcomePaused      = "paused"
	outcomeRequeued    = "requeued"
	outcomeInterrupted = "interrupted"

	DefaultMaxTrackedModels = 64
	MaxAllowedTrackedModels = 256
	ModelLabelOther         = "other"
	ModelLabelUnknown       = "unknown"
)

// ModelMetricsPolicy limits the model labels emitted by one Metrics instance.
// A non-empty AllowedModels list takes precedence over MaxModels.
type ModelMetricsPolicy struct {
	AllowedModels []string
	MaxModels     int
}

var modelMetricLabelPattern = regexp.MustCompile(`^[A-Za-z0-9._:/@-]+$`)

// NormalizeModelMetricLabel trims whitespace and validates a model label.
func NormalizeModelMetricLabel(raw string) (string, bool) {
	label := strings.TrimSpace(raw)
	if len(label) == 0 || len(label) > 128 || label == ModelLabelOther || label == ModelLabelUnknown ||
		!modelMetricLabelPattern.MatchString(label) {
		return "", false
	}
	if len(label) != len(raw) {
		label = strings.Clone(label)
	}
	return label, true
}

type modelSeenSet struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

type modelLabelTracker struct {
	allowed    map[string]struct{}
	maxModels  int
	sharedSeen *modelSeenSet
	localSeen  map[string]struct{}
}

func newModelLabelTracker(policy ModelMetricsPolicy, sharedSeen *modelSeenSet) *modelLabelTracker {
	if len(policy.AllowedModels) > 0 {
		allowed := make(map[string]struct{})
		for _, raw := range policy.AllowedModels {
			if label, ok := NormalizeModelMetricLabel(raw); ok {
				allowed[label] = struct{}{}
			}
		}
		return &modelLabelTracker{allowed: allowed, sharedSeen: sharedSeen}
	}
	limit := policy.MaxModels
	if limit <= 0 {
		limit = DefaultMaxTrackedModels
	}
	if sharedSeen == nil {
		sharedSeen = &modelSeenSet{seen: make(map[string]struct{})}
	}
	return &modelLabelTracker{
		maxModels:  min(limit, MaxAllowedTrackedModels),
		sharedSeen: sharedSeen,
		localSeen:  make(map[string]struct{}),
	}
}

func (t *modelLabelTracker) label(raw string) string {
	label, ok := NormalizeModelMetricLabel(raw)
	if !ok {
		if strings.TrimSpace(raw) == "" {
			return ModelLabelUnknown
		}
		return ModelLabelOther
	}
	if t.allowed != nil {
		if _, allowed := t.allowed[label]; allowed {
			return label
		}
		return ModelLabelOther
	}
	t.sharedSeen.mu.Lock()
	defer t.sharedSeen.mu.Unlock()
	if _, ok := t.localSeen[label]; ok {
		return label
	}
	if len(t.localSeen) >= t.maxModels {
		return ModelLabelOther
	}
	if _, seen := t.sharedSeen.seen[label]; !seen {
		if len(t.sharedSeen.seen) >= t.maxModels {
			return ModelLabelOther
		}
		t.sharedSeen.seen[label] = struct{}{}
	}
	t.localSeen[label] = struct{}{}
	return label
}

// Metrics records Worker operations with bounded label values.
type Metrics struct {
	claimDuration      *prometheus.HistogramVec
	claimTotal         *prometheus.CounterVec
	leaseRenewTotal    *prometheus.CounterVec
	leaseRenewDuration *prometheus.HistogramVec
	activeRuns         prometheus.Gauge
	runDuration        *prometheus.HistogramVec
	modelRetryTotal    *prometheus.CounterVec
	modelTokensTotal   *prometheus.CounterVec
	collectorSeen      *modelSeenSet
	modelLabels        *modelLabelTracker
}

func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	return NewMetricsWithOptions(reg, ModelMetricsPolicy{})
}

// NewMetricsWithOptions registers the Worker collectors and applies the model label policy.
func NewMetricsWithOptions(reg prometheus.Registerer, policy ModelMetricsPolicy) (*Metrics, error) {
	if reg == nil {
		return nil, errors.New("worker metrics registerer is required")
	}
	const namespace = "agentic_worker"
	storeBuckets := []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}
	kindResult := []string{"kind", "result"}
	m := &Metrics{
		claimDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "claim_duration_seconds", Help: "Time spent claiming work.",
			Buckets: storeBuckets,
		}, kindResult),
		claimTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "claim_total", Help: "Work claim operations.",
		}, kindResult),
		leaseRenewTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "lease_renew_total", Help: "Lease renewal operations.",
		}, kindResult),
		leaseRenewDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "lease_renew_duration_seconds", Help: "Time spent renewing leases.",
			Buckets: storeBuckets,
		}, []string{"kind"}),
		activeRuns: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "active_runs", Help: "Run execution epochs currently in progress.",
		}),
		runDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "run_duration_seconds", Help: "Run execution time per epoch.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600},
		}, []string{"outcome"}),
		modelRetryTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "model_retry_total",
			Help:      "Actions after a known zero-consumption model rejection.",
		}, []string{"kind", "reason", "action"}),
		modelTokensTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "model_tokens_total",
			Help:      "Best-effort model token usage observed by the worker by model, call kind, and token type.",
		}, []string{"model", "kind", "token_type"}),
	}
	m.collectorSeen = &modelSeenSet{seen: make(map[string]struct{})}
	m.modelLabels = newModelLabelTracker(policy, m.collectorSeen)
	m.preinitAlertSeries()
	collectors := []prometheus.Collector{
		m.claimDuration, m.claimTotal, m.leaseRenewTotal, m.leaseRenewDuration,
		m.activeRuns, m.runDuration, m.modelRetryTotal, m.modelTokensTotal,
	}
	for i, c := range collectors {
		if err := reg.Register(c); err != nil {
			for _, registered := range collectors[:i] {
				reg.Unregister(registered)
			}
			return nil, fmt.Errorf("register worker metrics: %w", err)
		}
	}
	return m, nil
}

// preinitAlertSeries initializes fixed alert-target CounterVec series to 0 so
// Prometheus increase()/rate() alerts trigger on the very first occurrence.
func (m *Metrics) preinitAlertSeries() {
	for _, kind := range []string{runKind, evaluationKind} {
		m.claimTotal.WithLabelValues(kind, "error")
		m.leaseRenewTotal.WithLabelValues(kind, "lease_lost")
	}
	for _, kind := range []string{"model", "summary"} {
		m.modelRetryTotal.WithLabelValues(kind, string(zeroQuota), "rejected_no_retry")
		m.modelRetryTotal.WithLabelValues(kind, string(zeroHTTP429), "local_retry")
		m.modelRetryTotal.WithLabelValues(kind, string(zeroHTTP429), "requeue")
		for _, tokenType := range []string{"input", "cached_input", "output", "unknown"} {
			m.modelTokensTotal.WithLabelValues(ModelLabelOther, kind, tokenType)
		}
	}
	m.preinitAllowedModels()
}

func (m *Metrics) preinitAllowedModels() {
	if m == nil || m.modelTokensTotal == nil || m.modelLabels == nil || len(m.modelLabels.allowed) == 0 {
		return
	}
	for model := range m.modelLabels.allowed {
		for _, kind := range []string{"model", "summary"} {
			for _, tokenType := range []string{"input", "cached_input", "output", "unknown"} {
				m.modelTokensTotal.WithLabelValues(model, kind, tokenType)
			}
		}
	}
}

// WithModelPolicy shares the registered collectors and dynamic model budget
// with a view enforcing the supplied model label policy.
func (m *Metrics) WithModelPolicy(policy ModelMetricsPolicy) *Metrics {
	if m == nil {
		return nil
	}
	configured := *m
	configured.modelLabels = newModelLabelTracker(policy, m.collectorSeen)
	configured.preinitAllowedModels()
	return &configured
}

var defaultMetrics = sync.OnceValue(func() *Metrics {
	m, err := NewMetrics(prometheus.DefaultRegisterer)
	if err != nil {
		panic(err)
	}
	return m
})

func DefaultMetrics() *Metrics { return defaultMetrics() }

func (m *Metrics) observeClaim(kind string, start time.Time, err error) {
	result := "claimed"
	switch {
	case errors.Is(err, durable.ErrNoWork):
		result = "empty"
	case err != nil:
		result = "error"
	}
	m.claimTotal.WithLabelValues(kind, result).Inc()
	m.claimDuration.WithLabelValues(kind, result).Observe(time.Since(start).Seconds())
}

func (m *Metrics) observeLeaseRenew(kind string, start time.Time, err error) {
	result := "ok"
	switch {
	case errors.Is(err, durable.ErrLeaseLost):
		result = "lease_lost"
	case err != nil:
		result = "error"
	}
	m.leaseRenewTotal.WithLabelValues(kind, result).Inc()
	m.leaseRenewDuration.WithLabelValues(kind).Observe(time.Since(start).Seconds())
}

// ObserveModelTokens records best-effort in-process model token throughput for
// a completed model or summary call. Authoritative billing remains in
// PostgreSQL durable_usage (process counters do not cover crash-before-scrape
// windows or deduplicate idempotent DB replay conflicts).
func (m *Metrics) ObserveModelTokens(model, kind string, usage *schema.TokenUsage) {
	if m == nil || m.modelTokensTotal == nil || m.modelLabels == nil || usage == nil ||
		(kind != "model" && kind != "summary") {
		return
	}
	prompt := max(usage.PromptTokens, 0)
	completion := max(usage.CompletionTokens, 0)
	total := max(usage.TotalTokens, 0)
	if prompt == 0 && completion == 0 && total == 0 {
		return
	}
	label := m.modelLabels.label(model)
	cached := min(max(usage.PromptTokenDetails.CachedTokens, 0), prompt)
	remainder := 0
	if total > prompt && total-prompt > completion {
		remainder = total - prompt - completion
	}
	for _, component := range []struct {
		tokenType string
		count     int
	}{
		{tokenType: "input", count: prompt - cached},
		{tokenType: "cached_input", count: cached},
		{tokenType: "output", count: completion},
		{tokenType: "unknown", count: remainder},
	} {
		if component.count > 0 {
			m.modelTokensTotal.WithLabelValues(label, kind, component.tokenType).
				Add(float64(component.count))
		}
	}
}

func (s *execution) observeModelTokens(ctx context.Context, kind string, usage *schema.TokenUsage) {
	observation := observationFromContext(ctx)
	if observation == nil || observation.metrics == nil {
		return
	}
	model := s.run.Spec.Model.Name
	if snapshot := s.run.Spec.PricingSnapshot; snapshot != nil && strings.TrimSpace(snapshot.Model) != "" {
		model = snapshot.Model
	}
	observation.metrics.ObserveModelTokens(model, kind, usage)
}

type executionObservationKey struct{}

type executionObservation struct {
	outcome       string
	metrics       *Metrics
	requeueReason zeroConsumption
	requeueKind   string
}

func (o *executionObservation) committed(outcome string, err error) error {
	if err == nil {
		o.outcome = outcome
	}
	return err
}

func observationFromContext(ctx context.Context) *executionObservation {
	value, _ := ctx.Value(executionObservationKey{}).(*executionObservation)
	return value
}

func (w *Worker) metrics() *Metrics {
	if w.Metrics != nil {
		return w.Metrics
	}
	if w.Engine.Metrics != nil {
		return w.Engine.Metrics
	}
	return DefaultMetrics()
}

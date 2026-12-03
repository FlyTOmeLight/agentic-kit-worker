package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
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
)

// Metrics records Worker operations using only fixed metric labels.
type Metrics struct {
	claimDuration      *prometheus.HistogramVec
	claimTotal         *prometheus.CounterVec
	leaseRenewTotal    *prometheus.CounterVec
	leaseRenewDuration *prometheus.HistogramVec
	activeRuns         prometheus.Gauge
	runDuration        *prometheus.HistogramVec
	modelRetryTotal    *prometheus.CounterVec
}

func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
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
	}
	collectors := []prometheus.Collector{
		m.claimDuration, m.claimTotal, m.leaseRenewTotal, m.leaseRenewDuration,
		m.activeRuns, m.runDuration, m.modelRetryTotal,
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

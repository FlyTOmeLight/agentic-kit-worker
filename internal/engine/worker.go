package engine

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/telemetry"
	"github.com/FlyTOmeLight/server-go/logger"
	einoOpenAI "github.com/cloudwego/eino-ext/components/model/openai"
	openai "github.com/meguminnnnnnnnn/go-openai"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	sandboxAdapter "github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters/sandbox"
)

const tracerName = "github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"

func recordSpanError(span trace.Span, err error) {
	if err == nil || !span.IsRecording() {
		return
	}
	// Errors can contain upstream response bodies or tool output. Export only the classification.
	code := spanErrorCode(err)
	span.SetStatus(codes.Error, code)
	span.SetAttributes(attribute.String("error.type", code))
}

func spanErrorCode(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, durable.ErrLeaseLost):
		return "lease_lost"
	case errors.Is(err, durable.ErrUsageBudgetExceeded):
		return "usage_budget_exceeded"
	case errors.Is(err, ErrModelPricingUnavailable):
		return "model_pricing_unavailable"
	case errors.Is(err, ErrContextCompressionExhausted):
		return "context_compression_exhausted"
	case errors.Is(err, errStreamIdleTimeout):
		return "stream_idle_timeout"
	}

	var sdkAPI *openai.APIError
	var einoAPI *einoOpenAI.APIError
	var request *openai.RequestError
	var dns *net.DNSError
	var op *net.OpError
	switch {
	case errors.As(err, &sdkAPI):
		return spanHTTPErrorCode(sdkAPI.HTTPStatusCode, sdkAPI.Code, sdkAPI.Type)
	case errors.As(err, &einoAPI):
		return spanHTTPErrorCode(einoAPI.HTTPStatusCode, einoAPI.Code, einoAPI.Type)
	case errors.As(err, &request):
		return spanHTTPErrorCode(request.HTTPStatusCode, nil, "")
	case errors.As(err, &dns):
		if dns.IsNotFound {
			return "dns_not_found"
		}
		return "dns_error"
	case errors.As(err, &op) && op.Op == "dial":
		return "tcp_dial"
	case errors.Is(err, ErrModelUsageUnavailable):
		return "model_usage_unavailable"
	default:
		return "execution_error"
	}
}

func spanHTTPErrorCode(status int, code any, kind string) string {
	if status == http.StatusTooManyRequests {
		providerCode, _ := code.(string)
		if strings.EqualFold(providerCode, string(zeroQuota)) || strings.EqualFold(kind, string(zeroQuota)) {
			return string(zeroQuota)
		}
		return string(zeroHTTP429)
	}
	if status >= 100 && status <= 599 {
		return "http_status_" + strconv.Itoa(status)
	}
	return "execution_error"
}

type Worker struct {
	Engine                      *Engine
	Metrics                     *Metrics
	Evaluator                   Evaluator
	Log                         *logger.Logger
	ID                          string
	Concurrency                 int
	Lease                       time.Duration
	Poll                        time.Duration
	ResumeEvaluationEnvironment func(context.Context, *durable.Run) (EvaluationEnvironment, error)
}

type EvaluationEnvironment interface {
	Close(context.Context, sandboxAdapter.ReleaseMode) error
	Detach()
}

func (w *Worker) Validate() error {
	if w.Engine == nil || w.Engine.Store == nil || w.ID == "" || w.Concurrency < 1 ||
		w.Lease < 300*time.Millisecond ||
		w.Poll <= 0 {
		return errors.New("invalid worker configuration")
	}
	return nil
}

func (w *Worker) Run(ctx context.Context) error {
	if err := w.Validate(); err != nil {
		return err
	}
	if w.Evaluator == nil {
		w.Evaluator = UnavailableEvaluator{}
	}
	var wg sync.WaitGroup
	for i := 0; i < w.Concurrency; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.loop(ctx) }()
	}
	wg.Wait()
	return ctx.Err()
}

func (w *Worker) loop(ctx context.Context) {
	metrics := w.metrics()
	for ctx.Err() == nil {
		evaluation, evaluationErr := w.claimEvaluation(ctx, "")
		if evaluationErr == nil {
			w.recoverEvaluation(ctx, evaluation)
			continue
		}
		if !errors.Is(evaluationErr, durable.ErrNoWork) && ctx.Err() == nil {
			w.logf("claim evaluation failed: %v", evaluationErr)
		}
		if _, iterationErr := w.Engine.Store.QueueGoalIteration(ctx); iterationErr != nil &&
			!errors.Is(iterationErr, durable.ErrNoWork) && ctx.Err() == nil {
			w.logf("queue goal iteration failed: %v", iterationErr)
		}
		started := time.Now()
		run, err := w.Engine.Store.Claim(ctx, w.ID, w.Lease)
		metrics.observeClaim(runKind, started, err)
		if err != nil {
			if !errors.Is(err, durable.ErrNoWork) && ctx.Err() == nil && w.Log != nil {
				w.Log.Errorf(ctx, "claim failed: %v", err)
			}
			t := time.NewTimer(w.Poll)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
			continue
		}
		w.execute(ctx, run)
	}
}

func (w *Worker) execute(parent context.Context, run *durable.Run) {
	started := time.Now()
	metrics := w.metrics()
	metrics.activeRuns.Inc()
	defer metrics.activeRuns.Dec()
	runParent := telemetry.ContextWithTraceParent(parent, run.TraceParent)
	runSpanCtx, runSpan := otel.Tracer(tracerName).Start(runParent, "worker.run.execute",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("run.id", run.ID),
			attribute.Int64("run.epoch", run.Epoch),
			attribute.Int("run.attempt", run.Attempt),
			attribute.String("run.goal_id", run.GoalID),
			attribute.String("run.parent_run_id", run.ParentRunID),
		),
	)
	defer runSpan.End()
	ctx, cancel := context.WithDeadline(runSpanCtx, run.Deadline)
	defer cancel()
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		ticker := time.NewTicker(w.Lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				renewCtx, stop := context.WithTimeout(ctx, w.Lease/3)
				renewStarted := time.Now()
				err := w.Engine.Store.Renew(renewCtx, run.Lease(), w.Lease)
				stop()
				metrics.observeLeaseRenew(runKind, renewStarted, err)
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	outcome, err := w.Engine.execute(
		ctx,
		run,
		func(current *durable.Run) (sandboxAdapter.ReleaseMode, *durable.Run) {
			cancel()
			<-heartbeatDone
			// Heartbeat cancellation ends this Run's lease, while Goal work
			// remains under the worker lifetime and within the Run span.
			goalParent := trace.ContextWithSpanContext(parent, runSpan.SpanContext())
			return w.advanceGoal(goalParent, current)
		},
		metrics,
	)
	runSpan.SetAttributes(attribute.String("run.outcome", outcome))
	recordSpanError(runSpan, err)
	metrics.runDuration.WithLabelValues(outcome).Observe(time.Since(started).Seconds())
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, durable.ErrLeaseLost) && w.Log != nil {
		w.Log.Errorf(
			parent,
			"run %s interrupted; lease expiry will trigger recovery: %s",
			run.ID,
			(*SecretRedactor)(nil).RedactError(err),
		)
	}
	// On process shutdown or lost lease, never overwrite a newer owner's state.
}

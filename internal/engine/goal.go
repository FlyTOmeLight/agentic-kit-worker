package engine

import (
	"context"
	"errors"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	sandboxAdapter "github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters/sandbox"
)

const (
	evaluationTimeout = 10 * time.Minute
	goalCommitTimeout = 30 * time.Second
)

func runReleaseMode(run *durable.Run) sandboxAdapter.ReleaseMode {
	switch {
	case run == nil:
		return sandboxAdapter.ReleaseDetach
	case run.Status != durable.Completed:
		return sandboxAdapter.ReleaseDestroy
	case run.GoalID != "":
		return sandboxAdapter.ReleaseDetach
	default:
		return sandboxAdapter.ReleaseIdle
	}
}

func (w *Worker) claimEvaluation(ctx context.Context, runID string) (*durable.Run, error) {
	started := time.Now()
	run, err := w.Engine.Store.ClaimEvaluation(ctx, w.ID, w.Lease, runID)
	w.metrics().observeClaim(evaluationKind, started, err)
	return run, err
}

func (w *Worker) advanceGoal(ctx context.Context, current *durable.Run) (sandboxAdapter.ReleaseMode, *durable.Run) {
	if current == nil || current.GoalID == "" || !current.Status.Terminal() {
		return runReleaseMode(current), nil
	}
	ctx, span := otel.Tracer(tracerName).Start(ctx, "worker.goal.advance", trace.WithAttributes(
		attribute.String("goal.id", current.GoalID), attribute.String("run.id", current.ID),
	))
	defer span.End()
	if current.EvaluationDeadline == nil {
		return w.advanceGoalState(ctx, current), nil
	}
	claimed, err := w.claimEvaluation(ctx, current.ID)
	if err != nil {
		recordSpanError(span, err)
		w.logf("run %s claim evaluation failed: %v", current.ID, err)
		return runReleaseMode(current), nil
	}
	var mode sandboxAdapter.ReleaseMode
	w.withEvaluationLease(ctx, claimed, func(evalCtx context.Context) {
		mode = w.advanceGoalState(evalCtx, claimed)
	})
	return mode, claimed
}

func (w *Worker) advanceGoalState(ctx context.Context, current *durable.Run) sandboxAdapter.ReleaseMode {
	fallback := runReleaseMode(current)
	goal, err := w.Engine.Store.GetGoal(ctx, current.OwnerID, current.GoalID)
	if err != nil {
		recordSpanError(trace.SpanFromContext(ctx), err)
		w.logf("run %s load goal %s failed: %v", current.ID, current.GoalID, err)
		return fallback
	}
	if goal.Status != durable.GoalActive || goal.ActiveRunID != current.ID {
		return sandboxAdapter.ReleaseDestroy
	}

	var status durable.EvaluationStatus
	if current.Status == durable.Completed && goal.Evaluator.Kind != durable.EvaluatorNone {
		status, err = w.ensureEvaluation(ctx, current, goal)
		if err != nil {
			recordSpanError(trace.SpanFromContext(ctx), err)
			w.logf("run %s ensure evaluation failed: %v", current.ID, err)
			return fallback
		}
	}
	progressCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), goalCommitTimeout)
	defer cancel()
	updated, err := w.Engine.Store.CheckGoalProgress(progressCtx, current.OwnerID, goal.ID)
	if err != nil {
		recordSpanError(trace.SpanFromContext(ctx), err)
		w.logf("run %s goal %s progress check failed: %v", current.ID, goal.ID, err)
	}
	if current.Status != durable.Completed || status == durable.EvaluationError {
		return sandboxAdapter.ReleaseDestroy
	}
	if err != nil {
		return fallback
	}
	if updated.Status == durable.GoalActive {
		return sandboxAdapter.ReleaseIdle
	}
	return sandboxAdapter.ReleaseDestroy
}

func (w *Worker) ensureEvaluation(
	ctx context.Context,
	run *durable.Run,
	goal *durable.Goal,
) (durable.EvaluationStatus, error) {
	receipt, err := w.Engine.Store.GetEvaluation(ctx, run.OwnerID, goal.ID, run.ID)
	if err == nil {
		return receipt.Status, nil
	}
	if !errors.Is(err, durable.ErrNotFound) {
		return "", err
	}
	if goal.Budget.MaxWallClockSeconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(
			ctx,
			goal.CreatedAt.Add(time.Duration(goal.Budget.MaxWallClockSeconds)*time.Second),
		)
		defer cancel()
	}
	status, output, evalErr := w.evaluate(ctx, goal.Evaluator, run)
	if run.EvaluationEpoch > 0 && ctx.Err() != nil {
		return "", ctx.Err()
	}
	if evalErr != nil {
		status = durable.EvaluationError
		if output == "" {
			output = evalErr.Error()
		} else {
			output += "\n" + evalErr.Error()
		}
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), goalCommitTimeout)
	defer cancel()
	if run.EvaluationEpoch > 0 {
		_, err = w.Engine.Store.RecordClaimedEvaluation(commitCtx, run, status, output)
	} else {
		_, err = w.Engine.Store.RecordEvaluation(commitCtx, run.OwnerID, goal.ID, run.ID, status, output)
	}
	return status, err
}

func (w *Worker) evaluate(
	ctx context.Context,
	spec durable.EvaluatorSpec,
	run *durable.Run,
) (durable.EvaluationStatus, string, error) {
	evalCtx, cancel := context.WithTimeout(ctx, evaluationTimeout)
	defer cancel()
	evalCtx, cancel = context.WithDeadline(evalCtx, run.Deadline)
	defer cancel()
	if run.EvaluationDeadline != nil {
		evalCtx, cancel = context.WithDeadline(evalCtx, *run.EvaluationDeadline)
		defer cancel()
	}
	if run.EvaluationEpoch > 0 {
		evalCtx = withEvaluationClaim(evalCtx, run)
	}
	if w.Evaluator == nil {
		return UnavailableEvaluator{}.Evaluate(evalCtx, spec, run)
	}
	return w.Evaluator.Evaluate(evalCtx, spec, run)
}

func (w *Worker) withEvaluationLease(ctx context.Context, run *durable.Run, work func(context.Context)) {
	ctx, cancel := context.WithDeadline(ctx, *run.EvaluationDeadline)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(w.Lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				renewCtx, stop := context.WithTimeout(ctx, w.Lease/3)
				started := time.Now()
				err := w.Engine.Store.RenewEvaluation(renewCtx, run, w.Lease)
				stop()
				w.metrics().observeLeaseRenew(evaluationKind, started, err)
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	work(ctx)
	cancel()
	<-done
}

func (w *Worker) recoverEvaluation(parent context.Context, run *durable.Run) {
	parent = telemetry.ContextWithTraceParent(parent, run.TraceParent)
	ctx, span := otel.Tracer(tracerName).Start(parent, "worker.evaluation.recover",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("goal.id", run.GoalID), attribute.String("run.id", run.ID)),
	)
	defer span.End()
	w.withEvaluationLease(ctx, run, func(evalCtx context.Context) {
		_, receiptErr := w.Engine.Store.GetEvaluation(evalCtx, run.OwnerID, run.GoalID, run.ID)
		mode := sandboxAdapter.ReleaseDetach
		switch {
		case receiptErr == nil:
			mode = w.advanceGoalState(evalCtx, run)
			if mode == sandboxAdapter.ReleaseDetach {
				return
			}
		case !errors.Is(receiptErr, durable.ErrNotFound):
			recordSpanError(span, receiptErr)
			w.logf("run %s load evaluation for recovery failed: %v", run.ID, receiptErr)
			return
		}
		if w.ResumeEvaluationEnvironment == nil {
			w.logf("run %s cannot resume evaluation environment", run.ID)
			return
		}
		env, err := w.ResumeEvaluationEnvironment(evalCtx, run)
		if err != nil {
			recordSpanError(span, err)
			w.logf("run %s resume evaluation environment failed: %v", run.ID, err)
			return
		}
		if receiptErr != nil {
			mode = w.advanceGoalState(evalCtx, run)
		}
		if mode == sandboxAdapter.ReleaseDetach {
			env.Detach()
			return
		}
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(evalCtx), goalCommitTimeout)
		defer cancel()
		releaseCtx = sandboxAdapter.WithReleaseEvaluationClaim(releaseCtx, run)
		if err = env.Close(releaseCtx, mode); err != nil {
			recordSpanError(span, err)
			w.logf("run %s release evaluation environment failed: %v", run.ID, err)
		}
	})
}

func (w *Worker) logf(format string, args ...any) {
	if w.Log != nil {
		w.Log.Errorf(context.Background(), format, args...)
	}
}

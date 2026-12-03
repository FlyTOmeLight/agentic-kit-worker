package engine_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/execution"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/telemetry"
	api "github.com/FlyTOmeLight/agentic-kit-api/service"
	"github.com/FlyTOmeLight/server-go/app"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	sandbox "github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters/sandbox"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

const incomingTrace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func recordWorkerSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	installWorkerTracer(t, sdktrace.WithSpanProcessor(recorder))
	return recorder
}

func installWorkerTracer(t *testing.T, option sdktrace.TracerProviderOption) {
	t.Helper()
	oldProvider, oldPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	provider := sdktrace.NewTracerProvider(option)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(oldProvider)
		otel.SetTextMapPropagator(oldPropagator)
	})
}

func spanAttr(span sdktrace.ReadOnlySpan, key attribute.Key) attribute.Value {
	for _, attr := range span.Attributes() {
		if attr.Key == key {
			return attr.Value
		}
	}
	return attribute.Value{}
}

func tracedSpan(
	t *testing.T,
	recorder *tracetest.SpanRecorder,
	name string,
	match func(sdktrace.ReadOnlySpan) bool,
) sdktrace.ReadOnlySpan {
	t.Helper()
	for _, span := range recorder.Ended() {
		if span.Name() == name && match(span) {
			return span
		}
	}
	t.Fatalf("span %q missing from %d finished spans", name, len(recorder.Ended()))
	return nil
}

func tracedParent(t *testing.T, header string) trace.SpanContext {
	t.Helper()
	link, ok := telemetry.LinkFromTraceParent(header)
	if !ok {
		t.Fatalf("invalid traceparent %q", header)
	}
	return link.SpanContext
}

func expectSpanParent(t *testing.T, child sdktrace.ReadOnlySpan, parent trace.SpanContext) {
	t.Helper()
	if child.SpanContext().TraceID() != parent.TraceID() || child.Parent().SpanID() != parent.SpanID() {
		t.Fatalf("%s trace=%s parent=%s want trace=%s parent=%s", child.Name(),
			child.SpanContext().TraceID(), child.Parent().SpanID(), parent.TraceID(), parent.SpanID())
	}
}

func tracedAPI(t *testing.T, dsn string, cache *redis.Options) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "api.toml")
	address := availableAddress(t)
	source := fmt.Sprintf(`AppName = "agentic-kit-api"
AppCode = 100
RunMode = "release"
[HTTPServer]
Listen = %q
[DB]
Driver = "PostgreSQL"
DSN = %q
[Redis]
Addrs = [%q]
Username = %q
Password = %q
DB = %d
[Tenant]
Endpoint = %q
ServiceAPIKey = "process-test-service-key-32chars"
[AgentArtifact]
Endpoint = %q
Timeout = 5000
`, address, dsn, cache.Addr, cache.Username, cache.Password, cache.DB, newFakeTenantServer(t).URL, newFakeArtifactServer(t).URL)
	if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- app.Run(ctx, app.Options{ConfigPath: path, Setup: api.SetupHTTP}, api.Build)
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	base := "http://" + address
	client := &http.Client{Timeout: 150 * time.Millisecond}
	defer client.CloseIdleConnections()
	waitWorkerEvent(t, func() bool {
		resp, err := client.Get(base + "/healthz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	return base
}

func TestTraceAPIWorkerOutboxAndSSE(t *testing.T) {
	store, dsn := testDB(t)
	redisURL := os.Getenv("TEST_REDIS_URL")
	if redisURL == "" {
		t.Skip("TEST_REDIS_URL required")
	}
	options, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cache := redis.NewClient(options)
	t.Cleanup(func() { _ = cache.Close() })
	if err := cache.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	recorder := recordWorkerSpans(t)
	apiURL := tracedAPI(t, dsn, options)

	type upstreamRequest struct{ path, parent string }
	received := make(chan upstreamRequest, 5)
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("tracestate") != "" {
			t.Errorf("unexpected tracestate at %s", r.URL.Path)
		}
		received <- upstreamRequest{path: r.URL.Path, parent: r.Header.Get("traceparent")}
		if r.URL.Path == "/tool" {
			fmt.Fprint(w, `{"result":"done"}`)
			return
		}
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(
				w,
				`{"id":"response","choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"call","type":"function","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":%s}`,
				modelStreamUsage,
			)
			return
		}
		writeRetryModelSuccess(w, false, "traced response")
	}))
	t.Cleanup(upstream.Close)
	session := configureConversation(t, apiURL, durable.Spec{
		Model: subAgentModelSpec("test-model", upstream.URL+"/v1"), MaxTurns: 4,
		Tools: []durable.ToolSpec{{
			Name: "lookup", URL: upstream.URL + "/tool", Policy: durable.ReadOnly,
			Parameters: json.RawMessage(`{"type":"object","properties":{}}`),
		}},
	})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL+"/v1/sessions/"+session.ID+"/messages",
		strings.NewReader(`{"query":"trace this"}`))
	if err != nil {
		t.Fatal(err)
	}
	authorizeProcessRequest(request)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "traced-run")
	request.Header.Set("traceparent", incomingTrace)
	request.Header.Set("tracestate", "vendor=private")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	var submitted durable.Run
	decodeErr := json.NewDecoder(response.Body).Decode(&submitted)
	response.Body.Close()
	if decodeErr != nil || response.StatusCode != http.StatusAccepted || submitted.ID == "" {
		t.Fatalf("submit status=%s run=%+v decode=%v", response.Status, submitted, decodeErr)
	}
	t.Cleanup(func() { _ = cache.Del(context.Background(), durable.StreamKey(submitted.ID)).Err() })
	stored, err := store.Get(ctx, processTestUserID, submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantTrace := tracedParent(t, incomingTrace)
	persisted := tracedParent(t, stored.TraceParent)
	producer := tracedSpan(t, recorder, "durable.submit", func(s sdktrace.ReadOnlySpan) bool {
		return s.SpanContext().SpanID() == persisted.SpanID()
	})
	submitHTTP := tracedSpan(t, recorder, "POST /v1/sessions/:id/messages", func(s sdktrace.ReadOnlySpan) bool {
		return s.SpanContext().SpanID() == producer.Parent().SpanID()
	})
	expectSpanParent(t, submitHTTP, wantTrace)
	expectSpanParent(t, producer, submitHTTP.SpanContext())

	_, metrics := workerRegistry(t)
	stop := runObservedWorker(t, observedWorker(store, metrics, adapters.Build))
	sseRequest, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		apiURL+"/v1/runs/"+submitted.ID+"/events",
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	authorizeProcessRequest(sseRequest)
	// The consumer request belongs to the original trace, while the API also
	// links the stream span to the durable submit producer.
	sseRequest.Header.Set("traceparent", strings.Replace(incomingTrace, "00f067aa0ba902b7", "10f067aa0ba902b7", 1))
	response, err = http.DefaultClient.Do(sseRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("SSE status %s", response.Status)
	}
	scanner := bufio.NewScanner(response.Body)
	seenCompleted := false
	for scanner.Scan() {
		if field, value, ok := strings.Cut(
			scanner.Text(),
			":",
		); ok && field == "event" &&
			strings.TrimSpace(value) == "RunCompleted" {
			seenCompleted = true
		}
	}
	if !seenCompleted || scanner.Err() != nil {
		t.Fatalf("SSE completed=%v err=%v", seenCompleted, scanner.Err())
	}
	stop()
	waitWorkerEvent(t, func() bool {
		// Redis is written before the SQL commit and span completion.
		var published bool
		for _, span := range recorder.Ended() {
			if span.Name() == "durable.outbox.publish" &&
				spanAttr(span, "run.id").AsString() == submitted.ID &&
				spanAttr(span, "event.kind").AsString() == "RunCompleted" {
				published = true
				break
			}
		}
		if !published {
			return false
		}
		messages, err := cache.XRange(ctx, durable.StreamKey(submitted.ID), "-", "+").Result()
		if err != nil {
			return false
		}
		for _, message := range messages {
			body, _ := message.Values["event"].(string)
			var event durable.Event
			if json.Unmarshal([]byte(body), &event) == nil && event.Kind == "RunCompleted" {
				return true
			}
		}
		return false
	})
	runSpan := tracedSpan(t, recorder, "worker.run.execute", func(s sdktrace.ReadOnlySpan) bool {
		return spanAttr(s, "run.id").AsString() == submitted.ID
	})
	expectSpanParent(t, runSpan, persisted)
	if runSpan.SpanKind() != trace.SpanKindConsumer || !runSpan.Parent().IsRemote() ||
		spanAttr(runSpan, "run.outcome").AsString() != "completed" {
		t.Fatalf(
			"unexpected Run span kind=%v parent=%v attributes=%v",
			runSpan.SpanKind(),
			runSpan.Parent(),
			runSpan.Attributes(),
		)
	}

	close(received)
	models, tools := 0, 0
	for outbound := range received {
		header := tracedParent(t, outbound.parent)
		spanName := "worker.model.call"
		if outbound.path == "/tool" {
			spanName = "worker.tool.call"
			tools++
		} else {
			models++
		}
		span := tracedSpan(t, recorder, spanName, func(s sdktrace.ReadOnlySpan) bool {
			return s.SpanContext().SpanID() == header.SpanID()
		})
		expectSpanParent(t, span, runSpan.SpanContext())
		if header.TraceID() != wantTrace.TraceID() || span.EndTime().After(runSpan.EndTime()) {
			t.Fatalf("invalid %s trace or lifetime", spanName)
		}
		if outbound.path == "/tool" {
			if spanAttr(span, "step.replayed").AsBool() || spanAttr(span, "step.id").AsString() == "" {
				t.Fatalf("unexpected tool attributes %v", span.Attributes())
			}
		} else if span.SpanKind() != trace.SpanKindClient || spanAttr(span, "usage.tokens").AsInt64() != 3 {
			t.Fatalf("unexpected model span kind=%v attributes=%v", span.SpanKind(), span.Attributes())
		}
	}
	if models != 2 || tools != 1 {
		t.Fatalf("expected two model requests and one tool request, got %d and %d", models, tools)
	}

	outbox := tracedSpan(t, recorder, "durable.outbox.publish", func(s sdktrace.ReadOnlySpan) bool {
		return spanAttr(s, "run.id").AsString() == submitted.ID &&
			spanAttr(s, "event.kind").AsString() == "RunCompleted"
	})
	expectSpanParent(t, outbox, persisted)
	stream := tracedSpan(t, recorder, "run.sse.stream", func(s sdktrace.ReadOnlySpan) bool {
		return spanAttr(s, "run.id").AsString() == submitted.ID
	})
	if stream.SpanContext().TraceID() != wantTrace.TraceID() || len(stream.Links()) != 1 ||
		stream.Links()[0].SpanContext.SpanID() != persisted.SpanID() {
		t.Fatalf("unrelated SSE span %v links=%v", stream.SpanContext(), stream.Links())
	}
}

func acceptTracedRun(t *testing.T, store *durable.Store, cfg durable.AgentConfig) *durable.Run {
	t.Helper()
	ctx := telemetry.ContextWithTraceParent(t.Context(), incomingTrace)
	id, version := createPublishedAgentFixture(t, store, "owner", "trace-test", cfg)
	session, err := store.CreateSession(ctx, "owner", id, "")
	if err != nil {
		t.Fatal(err)
	}
	prepare := durable.PrepareChatSubmission(cfg, id, version, nil)
	run, _, err := store.Accept(ctx, execution.SubmitCommand{
		Owner: "owner", RequestKey: durable.NewID(), RequestHash: durable.Hash([]byte(session.ID)),
		TTL: time.Minute, MaxAttempts: 4, Kind: execution.SubmitChat, SessionID: session.ID, Query: "do work",
	}, func(ctx context.Context, tx *gorm.DB, facts execution.SubmissionFacts) (execution.PreparedSubmission, error) {
		prepared, err := prepare(ctx, tx, facts)
		prepared.Spec.PricingFrozen = true
		return prepared, err
	})
	if err != nil {
		t.Fatal(err)
	}
	return run
}

func TestTraceContinuesAcrossDelegationAndGoalIterations(t *testing.T) {
	store, _ := testDB(t)
	recorder := recordWorkerSpans(t)
	modelURL, _ := subAgentModelServer(t, func(call int, request subAgentModelRequest) subAgentModelReply {
		if call == 1 && request.hasTool(delegateTool) {
			return subAgentDelegate(`{"task":"review","instruction":"check the draft"}`)
		}
		return subAgentModelReply{content: fmt.Sprintf("result %d", call)}
	})
	first := acceptTracedRun(t, store, durable.AgentConfig{
		Model: subAgentModelSpec("test-model", modelURL+"/v1"), MaxTurns: 5, SelfDelegate: true,
	})
	goal, _, err := store.CreateGoal(t.Context(), durable.Goal{
		OwnerID:     first.OwnerID,
		SessionID:   first.SessionID,
		RequestKey:  "trace-goal",
		RequestHash: "trace-goal",
		Objective:   "evaluate each result",
		Evaluator:   durable.EvaluatorSpec{Kind: durable.EvaluatorCommand, Config: "check"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.BindGoalToRun(t.Context(), first.OwnerID, goal.ID, first.ID); err != nil {
		t.Fatal(err)
	}
	registry, metrics := workerRegistry(t)
	worker := observedWorker(store, metrics, adapters.Build)
	var evaluations atomic.Int32
	traceID := tracedParent(t, first.TraceParent).TraceID()
	worker.Evaluator = iterationEvaluator(
		func(ctx context.Context, _ durable.EvaluatorSpec, _ *durable.Run) (durable.EvaluationStatus, string, error) {
			if err := ctx.Err(); err != nil {
				t.Errorf("Goal evaluation inherited canceled Run context: %v", err)
				return durable.EvaluationError, "", err
			}
			if trace.SpanContextFromContext(ctx).TraceID() != traceID {
				t.Error("Goal evaluation lost the Run trace")
			}
			if evaluations.Add(1) == 1 {
				return durable.EvaluationFailed, "try again", nil
			}
			return durable.EvaluationPassed, "accepted", nil
		},
	)
	stop := runObservedWorker(t, worker)
	var nextID string
	waitWorkerEvent(t, func() bool {
		current, err := store.GetGoal(t.Context(), first.OwnerID, goal.ID)
		if err != nil || current.Status != durable.GoalComplete {
			return false
		}
		nextID = current.ActiveRunID
		return nextID != "" && nextID != first.ID
	})
	stop()
	var child struct{ ID string }
	if err := store.DB().
		Table("durable_run").
		Select("id").
		Where("parent_run_id = ?", first.ID).
		Take(&child).
		Error; err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{first.ID, child.ID, nextID} {
		run := loadSubAgentRun(t, store, id)
		persisted := tracedParent(t, run.TraceParent)
		if persisted.TraceID() != traceID {
			t.Fatalf("run %s has different trace %s", id, persisted.TraceID())
		}
		span := tracedSpan(t, recorder, "worker.run.execute", func(span sdktrace.ReadOnlySpan) bool {
			return spanAttr(span, "run.id").AsString() == id &&
				spanAttr(span, "run.outcome").AsString() == "completed"
		})
		expectSpanParent(t, span, persisted)
		if id != child.ID {
			advance := tracedSpan(t, recorder, "worker.goal.advance", func(s sdktrace.ReadOnlySpan) bool {
				return s.Parent().SpanID() == span.SpanContext().SpanID()
			})
			expectSpanParent(t, advance, span.SpanContext())
			if advance.EndTime().After(span.EndTime()) {
				t.Fatal("Goal span outlived Run cleanup")
			}
		}
	}
	checkWorkerMetric(t, registry, 1, "run_duration_seconds", "outcome", "paused")
	for _, span := range recorder.Ended() {
		if span.Name() == "worker.tool.call" && spanAttr(span, "tool.name").AsString() == delegateTool &&
			!spanAttr(span, "step.replayed").AsBool() {
			t.Fatal("entering the delegated Run's external wait recorded a tool invocation")
		}
	}
	replay := tracedSpan(t, recorder, "worker.tool.call", func(s sdktrace.ReadOnlySpan) bool {
		return spanAttr(s, "tool.name").AsString() == delegateTool && spanAttr(s, "step.replayed").AsBool()
	})
	if replay.SpanContext().TraceID() != traceID {
		t.Fatal("resumed tool replay lost the trace")
	}
}

type observedEvaluationEnvironment struct{}

func (observedEvaluationEnvironment) Close(context.Context, sandbox.ReleaseMode) error { return nil }

func (observedEvaluationEnvironment) Detach() {}

func TestTraceEvaluationClaimAndLease(t *testing.T) {
	t.Run("immediate", func(t *testing.T) { testTraceEvaluationLease(t, false, false) })
	t.Run("recovered", func(t *testing.T) { testTraceEvaluationLease(t, true, false) })
	t.Run("recovery loses lease", func(t *testing.T) { testTraceEvaluationLease(t, true, true) })
}

func testTraceEvaluationLease(t *testing.T, recovered, loseLease bool) {
	store, _ := testDB(t)
	recorder := recordWorkerSpans(t)
	first := acceptTracedRun(t, store, durable.AgentConfig{
		Model: durable.ModelSpec{Name: "test", BaseURL: "http://localhost:11434/v1"}, MaxTurns: 3,
	})
	ctx := t.Context()
	goal, _, err := store.CreateGoal(ctx, durable.Goal{
		OwnerID:     first.OwnerID,
		SessionID:   first.SessionID,
		RequestKey:  "recover",
		RequestHash: "recover",
		Objective:   "accept recovered result",
		Evaluator:   durable.EvaluatorSpec{Kind: durable.EvaluatorCommand, Config: "check"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = store.BindGoalToRun(ctx, first.OwnerID, goal.ID, first.ID); err != nil {
		t.Fatal(err)
	}
	activate := func(ctx context.Context, lease durable.Lease) error {
		env, err := store.PrepareEnvironment(ctx, lease, "recover", "coding", 0)
		if err != nil {
			return err
		}
		_, err = store.ActivateEnvironment(ctx, lease, env.RequestKey, "sb", "lease", 1)
		return err
	}
	if recovered {
		claim := getClaim(t, store)
		if err := activate(ctx, claim.Lease()); err != nil {
			t.Fatal(err)
		}
		if err := store.CommitBoundary(ctx, claim.Lease(), durable.Boundary{
			Kind: durable.BoundaryComplete, State: json.RawMessage(`{}`), Output: "result",
		}); err != nil {
			t.Fatal(err)
		}
	}
	registry, metrics := workerRegistry(t)
	worker := observedWorker(
		store,
		metrics,
		func(ctx context.Context, _ *durable.Store, _ durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			run, ok := engine.BuildRunContext(ctx)
			if !ok {
				return nil, nil, errors.New("missing Run lease during environment preparation")
			}
			if err := activate(
				ctx,
				durable.Lease{RunID: run.RunID, WorkerID: run.WorkerID, Epoch: run.Epoch},
			); err != nil {
				return nil, nil, err
			}
			return &fakeModel{generate: func(context.Context, []*schema.Message) (*schema.Message, error) {
				return schema.AssistantMessage("result", nil), nil
			}}, nil, nil
		},
	)
	worker.Lease = 600 * time.Millisecond
	evalContext := make(chan trace.SpanContext, 1)
	verdict := make(chan struct{})
	worker.ResumeEvaluationEnvironment = func(ctx context.Context, _ *durable.Run) (engine.EvaluationEnvironment, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return observedEvaluationEnvironment{}, nil
	}
	worker.Evaluator = iterationEvaluator(
		func(ctx context.Context, _ durable.EvaluatorSpec, _ *durable.Run) (durable.EvaluationStatus, string, error) {
			evalContext <- trace.SpanContextFromContext(ctx)
			select {
			case <-verdict:
				return durable.EvaluationPassed, "accepted", nil
			case <-ctx.Done():
				return durable.EvaluationError, "", ctx.Err()
			}
		},
	)
	stop := runObservedWorker(t, worker)
	var evalSpan trace.SpanContext
	select {
	case evalSpan = <-evalContext:
	case <-time.After(5 * time.Second):
		t.Fatal("evaluation not recovered")
	}
	waitWorkerEvent(t, func() bool {
		return workerMetric(t, registry, "lease_renew_total", "kind", "evaluation", "result", "ok") > 0
	})
	if loseLease {
		if err := store.DB().Exec(`UPDATE durable_run SET evaluation_epoch=evaluation_epoch+1,
			evaluation_claim_worker_id='replacement', evaluation_lease_until=clock_timestamp()+interval '30 seconds'
			WHERE id=?`, first.ID).Error; err != nil {
			t.Fatal(err)
		}
		waitWorkerEvent(t, func() bool {
			return workerMetric(
				t,
				registry,
				"lease_renew_total",
				"kind",
				"evaluation",
				"result",
				"lease_lost",
			) == 1
		})
	} else {
		close(verdict)
		waitWorkerEvent(t, func() bool {
			current, err := store.GetGoal(ctx, first.OwnerID, goal.ID)
			return err == nil && current.Status == durable.GoalComplete
		})
	}
	stop()
	checkWorkerMetric(t, registry, 1, "claim_total", "kind", "evaluation", "result", "claimed")
	checkWorkerMetric(t, registry, 1, "claim_duration_seconds", "kind", "evaluation", "result", "claimed")
	if count := workerMetric(t, registry, "lease_renew_duration_seconds", "kind", "evaluation"); count < 1 {
		t.Fatal("evaluation renewal duration not recorded")
	}
	matchRun := func(s sdktrace.ReadOnlySpan) bool { return spanAttr(s, "run.id").AsString() == first.ID }
	if !recovered {
		advance := tracedSpan(t, recorder, "worker.goal.advance", matchRun)
		runSpan := tracedSpan(t, recorder, "worker.run.execute", matchRun)
		expectSpanParent(t, advance, runSpan.SpanContext())
		if advance.SpanContext().SpanID() != evalSpan.SpanID() {
			t.Fatal("immediate evaluation ran outside the Goal span")
		}
		return
	}
	recovery := tracedSpan(t, recorder, "worker.evaluation.recover", matchRun)
	expectSpanParent(t, recovery, tracedParent(t, first.TraceParent))
	if recovery.SpanKind() != trace.SpanKindConsumer || !recovery.Parent().IsRemote() ||
		recovery.SpanContext().SpanID() != evalSpan.SpanID() {
		t.Fatalf("evaluation ran outside the recovered consumer span (%+v)", recovery.SpanContext())
	}
}

func TestTraceSummaryDispatchAndLocalRetry(t *testing.T) {
	store, _ := testDB(t)
	recorder := recordWorkerSpans(t)
	var requests atomic.Int32
	parents := make(chan string, 20)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case parents <- r.Header.Get("traceparent"):
		default:
			t.Error("too many summary requests")
		}
		if r.Header.Get("tracestate") != "" {
			t.Error("summary propagated tracestate")
		}
		if requests.Add(1) == 1 {
			writeRateLimit(w, "rate_limit_exceeded")
			return
		}
		writeRetryModelSuccess(w, false, "## Goal\nlookup\n## Facts\nworking\n## Next\nfinish")
	}))
	t.Cleanup(upstream.Close)
	run := acceptTracedRun(t, store, durable.AgentConfig{
		Model: subAgentModelSpec("test-model", upstream.URL+"/v1"), MaxTurns: 5,
		Tools: []durable.ToolSpec{{
			Name: "lookup", URL: upstream.URL, Policy: durable.ReadOnly,
			Parameters: json.RawMessage(`{"type":"object","properties":{}}`),
		}},
	})
	var turns int
	registry, metrics := workerRegistry(t)
	worker := observedWorker(
		store,
		metrics,
		func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			return &fakeModel{generate: func(context.Context, []*schema.Message) (*schema.Message, error) {
				turns++
				if turns <= 3 {
					reply := toolReply("lookup")
					reply.ToolCalls = append(reply.ToolCalls, reply.ToolCalls[0])
					return reply, nil
				}
				return schema.AssistantMessage("done", nil), nil
			}}, map[string]engine.Binding{
				"lookup": {
					Policy: durable.ReadOnly,
					Tool: &fakeTool{
						name: "lookup",
						invoke: func(context.Context, string) (string, error) {
							return strings.Repeat("a lookup result ", 24), nil
						},
					},
				},
			}, nil
		},
	)
	worker.Engine.Summarizer = adapters.Summarizer{}
	worker.Engine.CompactionMaxBytes = 1
	worker.Engine.ModelRetry = engine.DefaultModelRetryPolicy()
	worker.Engine.ModelRetry.BaseDelay = time.Millisecond
	stop := runObservedWorker(t, worker)
	waitWorkerEvent(t, func() bool {
		return workerMetric(t, registry, "run_duration_seconds", "outcome", "completed") == 1
	})
	stop()
	checkWorkerMetric(
		t,
		registry,
		1,
		"model_retry_total",
		"kind",
		"summary",
		"reason",
		"http_429",
		"action",
		"local_retry",
	)
	span := tracedSpan(t, recorder, "worker.summary.call", func(s sdktrace.ReadOnlySpan) bool {
		return spanAttr(s, "summary.call").AsInt64() == 0
	})
	execution := tracedSpan(t, recorder, "worker.run.execute", func(s sdktrace.ReadOnlySpan) bool {
		return spanAttr(s, "run.id").AsString() == run.ID
	})
	expectSpanParent(t, span, execution.SpanContext())
	if span.SpanKind() != trace.SpanKindClient || spanAttr(span, "retry.count").AsInt64() != 1 || len(parents) < 2 {
		t.Fatalf("summary span=%v upstream requests=%d", span.Attributes(), len(parents))
	}
	first, retry := tracedParent(t, <-parents), tracedParent(t, <-parents)
	if first.SpanID() != span.SpanContext().SpanID() || first.TraceID() != span.SpanContext().TraceID() ||
		first.SpanID() != retry.SpanID() || first.TraceID() != retry.TraceID() {
		t.Fatal("summary retry lost the logical call span")
	}
}

func TestWorkerExportsOnlySafeErrorCodes(t *testing.T) {
	const secret = "secret-customer-payload-12345"
	for _, tc := range []struct {
		name       string
		failedSpan string
		errorCode  string
		outcome    string
	}{
		{name: "model HTTP 500", failedSpan: "worker.model.call", errorCode: "http_status_500", outcome: "blocked"},
		{name: "tool error awaiting review", failedSpan: "worker.tool.call", errorCode: "execution_error", outcome: "paused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			exporter := tracetest.NewInMemoryExporter()
			installWorkerTracer(t, sdktrace.WithSyncer(exporter))
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.URL.Path == "/tool":
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprintf(w, `{"error":{"message":%q}}`, secret)
				case tc.failedSpan == "worker.model.call":
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprintf(w, `{"error":{"code":"upstream","message":%q}}`, secret)
				default:
					fmt.Fprintf(
						w,
						`{"id":"response","choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"call","type":"function","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":%s}`,
						modelStreamUsage,
					)
				}
			}))
			t.Cleanup(upstream.Close)
			acceptTracedRun(t, store, durable.AgentConfig{
				Model: subAgentModelSpec("test-model", upstream.URL+"/v1"), MaxTurns: 3,
				Tools: []durable.ToolSpec{{
					Name: "lookup", URL: upstream.URL + "/tool", Policy: durable.Unsafe,
					Parameters: json.RawMessage(`{"type":"object","properties":{}}`),
				}},
			})
			registry, metrics := workerRegistry(t)
			stop := runObservedWorker(t, observedWorker(store, metrics, adapters.Build))
			waitWorkerEvent(t, func() bool {
				return workerMetric(t, registry, "run_duration_seconds", "outcome", tc.outcome) == 1
			})
			stop()

			failedSpans := 0
			for _, span := range exporter.GetSpans() {
				if strings.Contains(span.Status.Description, secret) ||
					strings.Contains(fmt.Sprint(span.Attributes), secret) ||
					strings.Contains(fmt.Sprint(span.Events), secret) {
					t.Fatalf("exported span %q contains the upstream response", span.Name)
				}
				if span.Name != tc.failedSpan {
					continue
				}
				failedSpans++
				if span.Status.Code != codes.Error || span.Status.Description != tc.errorCode ||
					spanAttr(span.Snapshot(), "error.type").AsString() != tc.errorCode {
					t.Fatalf(
						"span %q has unsafe or missing status: %+v %v",
						span.Name,
						span.Status,
						span.Attributes,
					)
				}
				for _, event := range span.Events {
					if event.Name == "exception" {
						t.Fatal("error telemetry exported an exception event")
					}
				}
			}
			if failedSpans != 1 {
				t.Fatalf("exported %d %q spans, want one", failedSpans, tc.failedSpan)
			}
		})
	}
}

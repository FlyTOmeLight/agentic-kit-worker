// Package engine connects Eino ADK execution to the platform's task leases and storage.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/agent"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/adk"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/compose"
	"github.com/cloudwego/eino/schema"
	"go.opentelemetry.io/otel/trace"

	sandboxAdapter "github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters/sandbox"
)

type Binding struct {
	EndRun         bool
	ReturnDirectly bool
	IsDelegate     bool
	Validate       func(string) error
	Tool           tool.InvokableTool
	Policy         durable.Policy
	FileAction     string
}

// Build resolves only the immutable configuration accepted for this run. The
// store is passed so an environment backend can record its durable intent
// under the caller's claim before touching the network.
type Build func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]Binding, error)

// RunContext is the caller's claim on the run, handed to Build so an
// environment backend can bind its lifecycle to the same lease.
type RunContext struct {
	RunID       string
	WorkerID    string
	Epoch       int64
	OwnerID     string
	TenantID    string
	ProjectID   string
	SessionID   string
	GoalID      string
	ParentRunID string
}

type runContextKey struct{}

// WithRunContext attaches the claim to the build context.
func WithRunContext(ctx context.Context, rc RunContext) context.Context {
	return context.WithValue(ctx, runContextKey{}, rc)
}

// BuildRunContext returns the claim attached by Execute, if any.
func BuildRunContext(ctx context.Context) (RunContext, bool) {
	v, ok := ctx.Value(runContextKey{}).(RunContext)
	return v, ok
}

type Engine struct {
	Store                           *durable.Store
	Metrics                         *Metrics
	Build                           Build
	Summarizer                      Summarizer
	ModelRetry                      ModelRetryPolicy
	SkillReader                     SkillReader
	MemoryProposer                  MemoryProposer
	AttachmentAccessor              AttachmentAccessor
	Attachments                     AttachmentsPolicy
	PDFValidator                    PDFValidator
	PublicPDFClient                 *http.Client
	CompactionMaxBytes              int
	CompactionProactiveThresholdPct int
	CompactionSamePrefixEnabled     bool
	CompactionSamePrefixToolChoice  string
	StreamFirstChunkTimeout         time.Duration
	StreamIdleTimeout               time.Duration
	NewDeltaPublisher               func(context.Context) DeltaPublisher
}

// DeltaPublisher accepts best-effort deltas from a single model stream.
// Publish must be nonblocking. Flush ends publishing and waits within ctx.
type DeltaPublisher interface {
	Publish(durable.StreamDelta)
	Flush(context.Context)
}

type operationKey struct{}

type stepIDKey struct{}

type executionKey struct{}

type Execution struct {
	RunID string
	Epoch int64
}

func ExecutionContext(ctx context.Context) Execution {
	v, _ := ctx.Value(executionKey{}).(Execution)
	return v
}

// OperationID remains stable across worker attempts and Eino checkpoint resumes.
func OperationID(ctx context.Context) string {
	v, _ := ctx.Value(operationKey{}).(string)
	return v
}

func (e *Engine) Execute(ctx context.Context, run *durable.Run) error {
	_, err := e.execute(ctx, run, nil, e.Metrics)
	return err
}

func (e *Engine) execute(
	ctx context.Context,
	run *durable.Run,
	beforeRelease func(*durable.Run) (sandboxAdapter.ReleaseMode, *durable.Run),
	metrics *Metrics,
) (string, error) {
	if metrics == nil {
		metrics = DefaultMetrics()
	}
	observation := &executionObservation{metrics: metrics, outcome: outcomeInterrupted}
	ctx = context.WithValue(ctx, executionObservationKey{}, observation)
	err := e.executeEpoch(ctx, run, beforeRelease, observation)
	return observation.outcome, err
}

func (e *Engine) executeEpoch(
	ctx context.Context,
	run *durable.Run,
	beforeRelease func(*durable.Run) (sandboxAdapter.ReleaseMode, *durable.Run),
	observation *executionObservation,
) error {
	var bindings map[string]Binding
	defer func() {
		cleanupCtx := context.WithoutCancel(ctx)
		var current *durable.Run
		if beforeRelease != nil || len(bindings) > 0 {
			readCtx, cancel := context.WithTimeout(cleanupCtx, goalCommitTimeout)
			latest, err := e.Store.Get(readCtx, run.OwnerID, run.ID)
			cancel()
			if err != nil {
				slog.WarnContext(
					cleanupCtx,
					"reload run for sandbox release failed",
					"runID",
					run.ID,
					"err",
					err,
				)
			} else if latest.Epoch == run.Epoch || latest.Status == durable.Canceled {
				current = latest
			}
		}
		mode := runReleaseMode(current)
		if beforeRelease != nil {
			var claim *durable.Run
			mode, claim = beforeRelease(current)
			if claim != nil {
				cleanupCtx = sandboxAdapter.WithReleaseEvaluationClaim(cleanupCtx, claim)
			}
		}
		finishSessions(cleanupCtx, bindings)
		finishEnvironments(cleanupCtx, bindings, mode)
	}()
	ctx = context.WithValue(ctx, executionKey{}, Execution{RunID: run.ID, Epoch: run.Epoch})
	var tenantID, projectID string
	if run.Scope != nil {
		tenantID, projectID = run.Scope.TenantID, run.Scope.ProjectID
	}
	ctx = WithRunContext(ctx, RunContext{
		RunID:       run.ID,
		WorkerID:    run.WorkerID,
		Epoch:       run.Epoch,
		OwnerID:     run.OwnerID,
		TenantID:    tenantID,
		ProjectID:   projectID,
		SessionID:   run.SessionID,
		GoalID:      run.GoalID,
		ParentRunID: run.ParentRunID,
	})
	s := &execution{
		store: e.Store, run: run,
		summarizer: e.Summarizer, skillReader: e.SkillReader, memoryProposer: e.MemoryProposer,
		attachmentAccessor:              e.AttachmentAccessor,
		attachmentsPolicy:               e.Attachments,
		pdfValidator:                    e.PDFValidator,
		publicPDFClient:                 e.PublicPDFClient,
		redactor:                        NewSecretRedactor(),
		compactionMaxBytes:              e.CompactionMaxBytes,
		compactionProactiveThresholdPct: e.CompactionProactiveThresholdPct,
		compactionSamePrefixEnabled:     e.CompactionSamePrefixEnabled,
		compactionSamePrefixToolChoice:  e.CompactionSamePrefixToolChoice,
		streamFirstChunkTimeout:         e.StreamFirstChunkTimeout,
		streamIdleTimeout:               e.StreamIdleTimeout,
		modelRetry:                      e.ModelRetry,
		newDeltaPublisher:               e.NewDeltaPublisher,
	}
	defer s.releaseAttachments()
	fail := func(cause error) error {
		if ctx.Err() == nil {
			recordSpanError(trace.SpanFromContext(ctx), cause)
		}
		return observation.committed(outcomeFailed, s.fail(ctx, cause))
	}
	block := func(detail string) error {
		recordSpanError(trace.SpanFromContext(ctx), errors.New(detail))
		return observation.committed(outcomeBlocked, s.block(ctx, detail))
	}
	snapshot, err := decodeSnapshot(run)
	if err != nil {
		return fail(err)
	}
	s.snapshot = snapshot
	if err := json.Unmarshal(run.State, &s.state); err != nil {
		return err
	}
	if s.state.Version != 0 && s.state.Version != 3 {
		return observation.committed(outcomeFailed, e.Store.CommitBoundary(ctx, run.Lease(), durable.Boundary{
			Kind:   durable.BoundaryFail,
			State:  run.State,
			Detail: "unsupported execution state; drain legacy runs before upgrading the worker",
		}))
	}
	s.state.Version = 3
	if s.state.InflightModel != nil {
		marker := s.state.InflightModel
		return block(fmt.Sprintf(
			"model dispatch #%d (%s) has unknown consumption; automatic replay is disabled",
			marker.Sequence, marker.Kind,
		))
	}
	if err := s.checkPricing(ctx); err != nil {
		return fail(err)
	}
	// Finish paid work even if the replacement worker cannot build the current
	// tool catalog. The model boundary also reconciles before consuming steers.
	if err := s.reconcilePendingCompaction(ctx); err != nil {
		return err
	}
	llm, bindings, err := e.Build(ctx, e.Store, run.Spec)
	if err != nil {
		var deferrable interface{ Deferrable() bool }
		if errors.As(err, &deferrable) && deferrable.Deferrable() {
			deferCtx := ctx
			deadline, hasDeadline := ctx.Deadline()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && hasDeadline &&
				!deadline.Before(run.Deadline) {
				var cancel context.CancelFunc
				deferCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), goalCommitTimeout)
				defer cancel()
			}
			if err := e.Store.Defer(
				deferCtx,
				run.Lease(),
				s.encode(),
				err.Error(),
				time.Second,
			); err != nil {
				return err
			}
			return observation.committed(e.deferredOutcome(ctx, run), nil)
		}
		var retryable interface{ Retryable() bool }
		if errors.As(err, &retryable) && retryable.Retryable() {
			return s.commitRetry(ctx, observation, err, time.Second*time.Duration(run.Attempt))
		}
		return fail(err)
	}
	s.model = llm
	var tools []tool.BaseTool
	hasReturnDirectly := false
	for _, spec := range run.Spec.Tools {
		binding, ok := bindings[spec.Name]
		if !ok || binding.Policy != spec.Policy {
			return fail(fmt.Errorf("tool binding mismatch: %s", spec.Name))
		}
		binding.ReturnDirectly = spec.ReturnDirectly
		bindings[spec.Name] = binding
		tools = append(tools, binding.Tool)
		if spec.ReturnDirectly || binding.EndRun {
			hasReturnDirectly = true
		}
	}
	dynamicTools := len(run.Spec.MCPServers) > 0 || slices.ContainsFunc(run.Spec.Toolsets, func(name string) bool {
		return name != durable.ToolsetMemory
	})
	if dynamicTools {
		configured := map[string]bool{}
		for _, t := range run.Spec.Tools {
			configured[t.Name] = true
		}
		names := make([]string, 0, len(bindings))
		for name := range bindings {
			if !configured[name] && bindings[name].Tool != nil {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		for _, name := range names {
			tools = append(tools, bindings[name].Tool)
		}
	}
	if bindings == nil {
		bindings = make(map[string]Binding)
	}
	if len(run.Spec.Skills) > 0 {
		if _, exists := bindings[loadSkillToolName]; exists {
			return fail(fmt.Errorf("duplicate reserved tool: %s", loadSkillToolName))
		}
		binding, err := loadSkillBinding(s)
		if err != nil {
			return fail(err)
		}
		bindings[loadSkillToolName] = binding
		tools = append(tools, binding.Tool)
		dynamicTools = true
	}
	if _, exists := bindings[durable.DelegateSubAgentToolName]; !exists && canDelegate(run) {
		binding, err := delegateSubAgentBinding(s)
		if err != nil {
			return fail(err)
		}
		bindings[durable.DelegateSubAgentToolName] = binding
		tools = append(tools, binding.Tool)
		dynamicTools = true
	}
	if run.ParentRunID == "" && slices.Contains(run.Spec.Toolsets, durable.ToolsetMemory) {
		if s.memoryProposer == nil {
			return fail(errors.New("memory toolset requires control-plane memory proposer"))
		}
		if _, exists := bindings[proposeMemoryToolName]; exists {
			return fail(fmt.Errorf("duplicate reserved tool: %s", proposeMemoryToolName))
		}
		binding, err := proposeMemoryBinding(s)
		if err != nil {
			return fail(err)
		}
		bindings[proposeMemoryToolName] = binding
		tools = append(tools, binding.Tool)
		dynamicTools = true
	}
	snapshot = s.modelSnapshot()
	hasTools := len(run.Spec.Tools) > 0 || dynamicTools
	mountHistory := hasSessionHistory(snapshot) ||
		(snapshot.Policy.Version == contextbuilder.PolicyVersionV5 && hasTools)
	if !mountHistory && s.store != nil {
		page, err := s.store.ListSessionHistory(ctx, run.Lease(), 0, 1)
		if err != nil {
			switch {
			case errors.Is(err, durable.ErrLeaseLost):
				return err
			case ctx.Err() != nil:
				return ctx.Err()
			case errors.Is(err, durable.ErrInvalid):
				return fail(err)
			default:
				return s.commitRetry(ctx, observation, err, time.Second*time.Duration(run.Attempt))
			}
		}
		mountHistory = len(page.Items) > 0
	}
	if _, exists := bindings[readStepResultTool]; !exists && (hasTools || mountHistory) {
		binding, err := readStepResultBinding(s)
		if err != nil {
			return fail(err)
		}
		bindings[readStepResultTool] = binding
		tools = append(tools, binding.Tool)
	}
	if len(tools) > 128 {
		return fail(fmt.Errorf("tool count %d exceeds limit of 128", len(tools)))
	}
	if _, exists := bindings[listHistoryToolName]; !exists && len(tools) < 128 && mountHistory {
		binding, err := listHistoryBinding(s)
		if err != nil {
			return fail(err)
		}
		bindings[listHistoryToolName] = binding
		tools = append(tools, binding.Tool)
	}
	bindings[invalidInputTool] = Binding{Policy: durable.ReadOnly}
	s.bindings = bindings
	s.hasTools = len(tools) > 0
	maxIterations := run.Spec.MaxTurns
	if hasReturnDirectly {
		// A successful terminal tool uses one internal synthetic response, without
		// spending another user-configured model turn.
		maxIterations++
	}
	chatAgent, err := adk.NewChatModelAgent(ctx, &adk.ChatModelAgentConfig{
		Name:          "agent",
		Instruction:   run.Spec.SystemPrompt,
		Model:         llm,
		MaxIterations: maxIterations,
		// Published prompts are literal text, not templates.
		GenModelInput: func(_ context.Context, _ string, input *adk.AgentInput) ([]*schema.Message, error) {
			return input.Messages, nil
		},
		ToolsConfig: adk.ToolsConfig{ToolsNodeConfig: compose.ToolsNodeConfig{
			Tools: tools, ExecuteSequentially: true,
			UnknownToolsHandler: func(ctx context.Context, name, args string) (string, error) {
				feedback := args
				switch {
				case name == invalidInputTool:
				case strings.HasPrefix(name, agent.MCPToolPrefix):
					bindings[name] = Binding{Policy: durable.ReadOnly}
					message, _ := json.Marshal(
						fmt.Sprintf("MCP tool %q is no longer available", name),
					)
					feedback = `{"error":{"code":"TOOL_UNAVAILABLE","message":` + string(
						message,
					) + `}}`
				default:
					return "", fmt.Errorf("unknown tool: %s", name)
				}
				out, err := s.wrapTool(
					func(context.Context, *compose.ToolInput) (*compose.ToolOutput, error) {
						return &compose.ToolOutput{Result: feedback}, nil
					},
				)(
					ctx,
					&compose.ToolInput{
						Name:      name,
						Arguments: args,
						CallID:    compose.GetToolCallID(ctx),
					},
				)
				if err != nil {
					return "", err
				}
				return out.Result, nil
			},
			ToolCallMiddlewares: []compose.ToolMiddleware{{Invokable: s.wrapTool}},
		}},
		Handlers: []adk.ChatModelAgentMiddleware{s},
	})
	if err != nil {
		return fail(err)
	}
	runner := adk.NewRunner(ctx, adk.RunnerConfig{
		Agent: chatAgent, CheckPointStore: observedCheckpoint{execution: s, observation: observation},
	})
	var iter *adk.AsyncIterator[*adk.AgentEvent]
	if len(s.state.Checkpoint) > 0 {
		iter, err = runner.Resume(ctx, run.ID)
	} else {
		iter = runner.Run(
			ctx,
			[]*schema.Message{schema.UserMessage(run.Spec.Query)},
			adk.WithCheckPointID(run.ID),
		)
	}
	// Eino owns the ReAct loop. This loop consumes events and resumes automatic
	// tool-boundary checkpoints after their database transaction has committed.
	for err == nil {
		var interrupted bool
		var final *schema.Message
		for event, ok := iter.Next(); ok; event, ok = iter.Next() {
			if event.Err != nil && err == nil {
				err = event.Err
			}
			if event.Action != nil && event.Action.Interrupted != nil {
				interrupted = true
			}
			if event.Output != nil && event.Output.MessageOutput != nil {
				msg := event.Output.MessageOutput.Message
				if msg != nil && msg.Role == schema.Assistant && len(msg.ToolCalls) == 0 {
					final = msg
				}
			}
		}
		// Drain the iterator before returning: no ADK goroutine may outlive this lease.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			break
		}
		if s.pending != nil {
			return nil
		} // Set atomically saved pause and checkpoint.
		if interrupted {
			iter, err = runner.Resume(ctx, run.ID)
			continue
		}
		if s.state.Final != nil {
			final = schema.AssistantMessage(*s.state.Final, nil)
		}
		if final == nil {
			return fail(errors.New("Eino runner ended without a final response"))
		}
		return observation.committed(
			outcomeCompleted,
			e.Store.CommitBoundary(ctx, run.Lease(), durable.Boundary{
				Kind:   durable.BoundaryComplete,
				State:  s.encode(),
				Output: s.redactor.RedactString(final.Content),
			}),
		)
	}
	if errors.Is(err, durable.ErrLeaseLost) || ctx.Err() != nil {
		return err
	}
	if marker := s.state.InflightModel; marker != nil {
		return block(fmt.Sprintf(
			"model dispatch #%d (%s) has unknown consumption; automatic replay is disabled: %s",
			marker.Sequence, marker.Kind, s.redactor.RedactError(err),
		))
	}
	if s.retry {
		delay := s.retryDelay
		if delay <= 0 {
			delay = time.Second * time.Duration(run.Attempt)
		}
		return s.commitRetry(ctx, observation, err, delay)
	}
	return fail(err)
}

// The Run row can already belong to a new epoch when Defer returns. The first
// deferral or failure event after this claim is the result of our committed Defer.
func (e *Engine) deferredOutcome(ctx context.Context, run *durable.Run) string {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), goalCommitTimeout)
	defer cancel()
	after := run.EventSeq
	for {
		events, err := e.Store.Events(ctx, run.OwnerID, run.ID, after)
		if err != nil || len(events) == 0 {
			slog.WarnContext(ctx, "read committed workspace deferral outcome", "runID", run.ID, "err", err)
			break
		}
		for _, event := range events {
			switch event.Kind {
			case "RunDeferred":
				return outcomeRequeued
			case "RunFailed":
				return outcomeFailed
			}
			after = event.Seq
		}
	}
	// Defer already committed, so use the deadline only when its event cannot be read.
	if time.Now().Before(run.Deadline) {
		return outcomeRequeued
	}
	return outcomeFailed
}

func (s *execution) commitRetry(
	ctx context.Context,
	obs *executionObservation,
	cause error,
	delay time.Duration,
) error {
	if err := s.store.Retry(ctx, s.run.Lease(), s.encode(), s.redactor.RedactError(cause), delay); err != nil {
		return err
	}
	// Attempt and MaxAttempts are fixed under the successfully committed lease.
	if s.run.Attempt >= s.run.MaxAttempts {
		recordSpanError(trace.SpanFromContext(ctx), cause)
		return obs.committed(outcomeFailed, nil)
	}
	if obs.requeueReason != ZeroConsumptionNone {
		obs.metrics.modelRetryTotal.WithLabelValues(obs.requeueKind, string(obs.requeueReason), "requeue").Inc()
	}
	return obs.committed(outcomeRequeued, nil)
}

// The ADK checkpoint store commits pauses (including delegated child creation).
// Capture that commit even if cancellation follows it before the iterator wakes.
type observedCheckpoint struct {
	*execution
	observation *executionObservation
}

func (c observedCheckpoint) Set(ctx context.Context, id string, checkpoint []byte) error {
	pausing := c.decision == nil && c.pending != nil
	err := c.execution.Set(ctx, id, checkpoint)
	if pausing {
		return c.observation.committed(outcomePaused, err)
	}
	return err
}

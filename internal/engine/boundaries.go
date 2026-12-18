package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/agent"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	executionpkg "github.com/FlyTOmeLight/agentic-kit-api/pkg/execution"
	"github.com/cloudwego/eino/adk"
	"github.com/cloudwego/eino/callbacks"
	"github.com/cloudwego/eino/components"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/compose"
	"github.com/cloudwego/eino/schema"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	sandboxAdapter "github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters/sandbox"
)

const (
	defaultStreamFirstChunkTimeout       = 5 * time.Minute
	defaultStreamIdleTimeout             = 2 * time.Minute
	streamFlushTimeout                   = 200 * time.Millisecond
	subtaskDelegationUnavailableFeedback = `{"error":{"code":"SUBTASK_DELEGATION_UNAVAILABLE","message":"subtask cannot delegate further subtasks; finish the task directly with available tools"}}`
)

var errStreamIdleTimeout = errors.New("model stream idle timeout")

// WrapModel binds boundaryModel directly around s.model so collectStream controls
// streaming and callback delivery. Keep ADK ModelFailoverConfig and ModelRetryConfig
// disabled so every dispatch is controlled by the durable boundary.
func (s *execution) WrapModel(
	_ context.Context,
	_ model.BaseChatModel,
	_ *adk.ModelContext,
) (model.BaseChatModel, error) {
	return &boundaryModel{BaseChatModel: s.model, execution: s}, nil
}

type boundaryModel struct {
	model.BaseChatModel
	execution *execution
}

func (m *boundaryModel) Generate(
	ctx context.Context, input []*schema.Message, opts ...model.Option,
) (*schema.Message, error) {
	return m.call(ctx, input, opts...)
}

func (m *boundaryModel) Stream(
	ctx context.Context, input []*schema.Message, opts ...model.Option,
) (*schema.StreamReader[*schema.Message], error) {
	msg, err := m.call(ctx, input, opts...)
	if err != nil {
		return nil, err
	}
	return schema.StreamReaderFromArray([]*schema.Message{msg}), nil
}

func (m *boundaryModel) useStreaming() bool {
	return m.execution.run.Spec.Model.Streaming() && !m.execution.state.StreamFallback
}

func (m *boundaryModel) generateOnce(
	ctx context.Context, input []*schema.Message, opts ...model.Option,
) (result *schema.Message, resultErr error) {
	s := m.execution
	if !components.IsCallbacksEnabled(m.BaseChatModel) {
		ctx = callbacks.OnStart(ctx, input)
		defer func() {
			if resultErr != nil {
				callbacks.OnError(ctx, errors.New(s.redactor.RedactError(resultErr)))
				return
			}
			callbacks.OnEnd(ctx, s.redactor.RedactMessage(result))
		}()
	}
	msg, err := m.BaseChatModel.Generate(ctx, input, opts...)
	if err == nil && msg != nil {
		adk.EnsureMessageID(msg)
	}
	return msg, err
}

func (m *boundaryModel) collectStream(
	ctx context.Context, input []*schema.Message, opts ...model.Option,
) (result *schema.Message, streamEstablished bool, resultErr error) {
	s := m.execution
	if !components.IsCallbacksEnabled(m.BaseChatModel) {
		ctx = callbacks.OnStart(ctx, input)
		defer func() {
			if resultErr != nil {
				callbacks.OnError(ctx, errors.New(s.redactor.RedactError(resultErr)))
				return
			}
			callbacks.OnEnd(ctx, s.redactor.RedactMessage(result))
		}()
	}
	streamCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idleTimeout := m.execution.streamIdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = defaultStreamIdleTimeout
	}
	firstChunkTimeout := m.execution.streamFirstChunkTimeout
	if firstChunkTimeout <= 0 {
		if m.execution.streamIdleTimeout > 0 {
			firstChunkTimeout = m.execution.streamIdleTimeout
		} else {
			firstChunkTimeout = defaultStreamFirstChunkTimeout
		}
	}
	timer := time.AfterFunc(firstChunkTimeout, func() { cancel(errStreamIdleTimeout) })
	defer timer.Stop()
	reader, err := m.BaseChatModel.Stream(streamCtx, input, opts...)
	streamEstablished = err == nil && reader != nil
	if reader != nil {
		defer reader.Close()
	}
	if ctx.Err() == nil && streamCtx.Err() != nil {
		return nil, streamEstablished, context.Cause(streamCtx)
	}
	if err != nil {
		return nil, streamEstablished, err
	}
	if reader == nil {
		return nil, streamEstablished, errors.New("model returned no stream")
	}
	var publisher DeltaPublisher
	if s.newDeltaPublisher != nil {
		publisher = s.newDeltaPublisher(context.WithoutCancel(ctx))
	}
	delta := durable.StreamDelta{RunID: s.run.ID, Epoch: s.run.Epoch, Turn: int64(s.state.Turn)}
	var reasoningOffset, contentOffset int64
	publish := func(kind, text string, offset *int64) {
		if text == "" || publisher == nil {
			return
		}
		delta.Kind, delta.Delta, delta.Offset, delta.CreatedAt = kind, text, *offset, time.Now().UTC()
		publisher.Publish(delta)
		*offset += int64(len(text))
	}
	reasoningRedactor := NewStreamingRedactor(s.redactor)
	contentRedactor := NewStreamingRedactor(s.redactor)
	if publisher != nil {
		defer func() {
			publish(durable.EventModelReasoningDelta, reasoningRedactor.Flush(), &reasoningOffset)
			publish(durable.EventModelContentDelta, contentRedactor.Flush(), &contentOffset)
			timer.Stop()
			cancel(nil)
			flushCtx, cancelFlush := context.WithTimeout(context.WithoutCancel(ctx), streamFlushTimeout)
			defer cancelFlush()
			publisher.Flush(flushCtx)
		}()
	}
	var chunks []*schema.Message
	var streamErr error
	for {
		chunk, receiveErr := reader.Recv()
		if ctx.Err() == nil && streamCtx.Err() != nil {
			return nil, streamEstablished, context.Cause(streamCtx)
		}
		if chunk != nil {
			timer.Reset(idleTimeout)
			chunks = append(chunks, chunk)
			if publisher != nil {
				publish(
					durable.EventModelReasoningDelta,
					reasoningRedactor.Write(chunk.ReasoningContent),
					&reasoningOffset,
				)
				publish(
					durable.EventModelContentDelta,
					contentRedactor.Write(chunk.Content),
					&contentOffset,
				)
			}
		}
		if receiveErr != nil {
			if !errors.Is(receiveErr, io.EOF) {
				streamErr = receiveErr
			}
			break
		}
	}
	if len(chunks) == 0 {
		return nil, streamEstablished, streamErr
	}
	msg, err := schema.ConcatMessages(chunks)
	if err != nil {
		return nil, streamEstablished, err
	}
	if streamErr == nil {
		adk.EnsureMessageID(msg)
	}
	return msg, streamEstablished, streamErr
}

func (m *boundaryModel) call(
	ctx context.Context, input []*schema.Message, opts ...model.Option,
) (_ *schema.Message, retErr error) {
	s := m.execution
	if err := s.checkPricing(ctx); err != nil {
		return nil, err
	}
	if s.state.Final != nil {
		return schema.AssistantMessage(*s.state.Final, nil), nil
	}
	if s.state.PendingModel != nil {
		return m.applyResponse(ctx, s.state.PendingModel)
	}
	var span trace.Span
	var callParent context.Context
	var retryCount int
	var tokens int64
	var previous *durable.ContextInfo
	var targetTokens, targetBytes int64
	var outbound *OutboundMedia
	defer func() {
		if outbound != nil {
			outbound.Release()
		}
	}()
	for attempt := 0; ; attempt++ {
		if outbound != nil {
			outbound.Release()
			outbound = nil
		}
		var prepared []*schema.Message
		var info *durable.ContextInfo
		var err error
		prepared, outbound, info, err = m.prepareAttempt(
			ctx,
			input,
			attempt,
			targetTokens,
			targetBytes,
			opts...)
		if err != nil {
			return nil, err
		}
		if span == nil {
			callParent, span = otel.Tracer(tracerName).Start(ctx, "worker.model.call",
				trace.WithSpanKind(trace.SpanKindClient),
				trace.WithAttributes(
					attribute.Int("turn", s.state.Turn),
					attribute.String("model.name", s.run.Spec.Model.Name),
					attribute.Bool("streaming", m.useStreaming()),
				),
			)
			defer func() {
				span.SetAttributes(
					attribute.Int("retry.count", retryCount),
					attribute.Int64("usage.tokens", tokens),
				)
				recordSpanError(span, retErr)
				span.End()
			}()
		} else {
			retryCount++ // A new model request after context overflow.
		}
		var callErr error
		for transientRetry := 0; ; transientRetry++ {
			streaming := m.useStreaming()
			callCtx, observed := observeModelAttempt(callParent)
			callCtx = WithSecretRedactor(WithOutboundMedia(callCtx, outbound), s.redactor)
			var msg *schema.Message
			var streamEstablished bool
			if streaming {
				msg, streamEstablished, callErr = m.collectStream(callCtx, prepared, opts...)
			} else {
				msg, callErr = m.generateOnce(callCtx, prepared, opts...)
			}
			if streaming && !streamEstablished && !hasModelOutput(msg) && !hasModelUsage(msg) &&
				observed.allowsHTTPRejection(http.StatusBadRequest) &&
				isStreamOptionsUnsupportedError(callErr) {
				s.state.StreamFallback = true
				retryCount++
				// Clear InflightModel durably before refreshing attachments or re-checking
				// lease/budget so a crash mid-refresh never falsely blocks the run.
				marker := s.state.InflightModel
				s.state.InflightModel = nil
				if s.store != nil {
					if saveErr := s.store.SaveState(
						ctx,
						s.run.Lease(),
						s.encode(),
					); saveErr != nil {
						s.state.InflightModel = marker
						return nil, saveErr
					}
				}
				refreshed, refreshErr := s.refreshOutboundMedia(ctx, outbound)
				if refreshErr != nil {
					if !errors.Is(refreshErr, durable.ErrLeaseLost) {
						s.retry = isRetryableAttachmentError(refreshErr)
					}
					return nil, refreshErr
				}
				outbound = refreshed
				if s.store != nil {
					if budgetErr := s.store.CheckUsageBudget(ctx, s.run.Lease()); budgetErr != nil {
						return nil, budgetErr
					}
				}
				s.state.InflightModel = marker
				if s.store != nil {
					if saveErr := s.store.SaveState(
						ctx,
						s.run.Lease(),
						s.encode(),
					); saveErr != nil {
						s.state.InflightModel = nil
						return nil, saveErr
					}
				}
				callCtx, observed = observeModelAttempt(callParent)
				callCtx = WithSecretRedactor(WithOutboundMedia(callCtx, outbound), s.redactor)
				msg, callErr = m.generateOnce(callCtx, prepared, opts...)
			}
			generated, hasUsage := hasModelOutput(msg), hasModelUsage(msg)
			reason := s.modelRetry.classify(
				ctx,
				callErr,
				callCtx.Err(),
				generated,
				hasUsage,
				streamEstablished,
				observed,
			)
			if hasUsage {
				tokens = reportedTokens(msg.ResponseMeta.Usage)
			}
			if reason != ZeroConsumptionNone {
				if err := s.retryModel(
					ctx,
					transientRetry,
					reason,
					time.Duration(observed.retryAfter.Load()),
					callErr,
					func(refreshCtx context.Context) error {
						refreshed, refreshErr := s.refreshOutboundMedia(refreshCtx, outbound)
						if refreshErr != nil {
							s.retry = isRetryableAttachmentError(refreshErr)
							return refreshErr
						}
						outbound = refreshed
						return nil
					},
				); err != nil {
					return nil, err
				}
				retryCount++
				continue
			}
			if !generated && !hasUsage && !streamEstablished &&
				observed.allowsHTTPRejection(http.StatusBadRequest) &&
				isContextOverflowError(callErr) {
				break
			}
			// Match Eino's bypassed callback wrapper, which drops partial messages
			// returned alongside an error when the underlying model disables callbacks.
			if callErr != nil && !components.IsCallbacksEnabled(m.BaseChatModel) {
				msg = nil
			}
			response, completeErr := m.complete(callParent, msg, callErr)
			if completeErr == nil {
				s.lastDispatched = s.preparedPrefix
			}
			s.preparedPrefix = nil
			return response, completeErr
		}
		marker := s.state.InflightModel
		s.state.InflightModel = nil
		if err := s.store.RecordModelOverflow(
			ctx,
			s.run.Lease(),
			attempt+1,
			s.redactor.RedactError(callErr),
			s.encode(),
		); err != nil {
			s.state.InflightModel = marker
			return nil, err
		}

		tokenFloor := max(1, info.TokenLimit/10)
		byteFloor := max(1, info.ByteLimit/10)
		if info.TokenLimit == 0 && info.ByteLimit == 0 {
			// An unconfigured upstream window can still reject input. Use
			// the first rejected byte size as the reference for its floor.
			byteFloor = max(1, info.InputBytes/10)
			if previous != nil {
				byteFloor = max(1, previous.InputBytes/10)
			}
		}
		atFloor := false
		targetTokens, targetBytes = 0, 0
		if info.TokenLimit > 0 {
			atFloor = info.InputTokens <= tokenFloor
			targetTokens = max(tokenFloor, info.InputTokens*7/10)
		}
		if info.ByteLimit > 0 || info.TokenLimit == 0 {
			atFloor = atFloor || info.InputBytes <= byteFloor
			targetBytes = max(byteFloor, info.InputBytes*7/10)
		}
		noShrink := previous != nil && info.InputTokens >= previous.InputTokens &&
			info.InputBytes >= previous.InputBytes
		if attempt >= maxReactiveOverflowAttempts || atFloor || noShrink {
			s.retry = false
			return nil, fmt.Errorf(
				"%w: %s",
				ErrContextCompressionExhausted,
				s.redactor.RedactError(callErr),
			)
		}
		previous = info
	}
}

func hasModelOutput(msg *schema.Message) bool {
	return msg != nil && (msg.Content != "" || msg.ReasoningContent != "" || len(msg.ToolCalls) > 0)
}

func reportedTokens(usage *schema.TokenUsage) int64 {
	if usage.TotalTokens != 0 {
		return int64(usage.TotalTokens)
	}
	return int64(usage.PromptTokens) + int64(usage.CompletionTokens)
}

func hasModelUsage(msg *schema.Message) bool {
	return msg != nil && msg.ResponseMeta != nil && msg.ResponseMeta.Usage != nil
}

func (m *boundaryModel) prepareAttempt(
	ctx context.Context, input []*schema.Message, attempt int, targetTokens, targetBytes int64,
	opts ...model.Option,
) ([]*schema.Message, *OutboundMedia, *durable.ContextInfo, error) {
	s := m.execution
	if err := s.reconcilePendingCompaction(ctx); err != nil {
		return nil, nil, nil, err
	}
	if s.state.Turn >= s.run.Spec.MaxTurns {
		return nil, nil, nil, fmt.Errorf("model turn limit exceeded: %d", s.run.Spec.MaxTurns)
	}
	if s.store != nil {
		if err := s.store.CheckUsageBudget(ctx, s.run.Lease()); err != nil {
			return nil, nil, nil, err
		}
		_, err := s.store.TakePendingSteer(ctx, s.run.Lease(), func(steer string) json.RawMessage {
			s.state.Steers = append(s.state.Steers, steer)
			return s.encode()
		})
		if err != nil {
			return nil, nil, nil, err
		}
	}
	options := model.GetCommonOptions(&model.Options{}, opts...)
	input, projected, info, _, err := s.prepareModelInputWithProjection(
		ctx, input, options.Tools, attempt, targetTokens, targetBytes,
	)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := s.waitRetryNotBefore(ctx); err != nil {
		return nil, nil, nil, err
	}
	// Materialize, validate, and budget-check all direct attachments BEFORE
	// persisting InflightModel so pre-dispatch failures never block as unknown consumption.
	outbound, err := s.materializeDirectAttachments(ctx, input, projected)
	if err != nil {
		if !errors.Is(err, durable.ErrLeaseLost) {
			s.retry = isRetryableAttachmentError(err)
		}
		return nil, nil, nil, err
	}
	if err := s.store.CheckUsageBudget(ctx, s.run.Lease()); err != nil {
		outbound.Release()
		return nil, nil, nil, err
	}
	turn := int64(s.state.Turn)
	s.state.InflightModel = &InflightModel{Kind: "model", Sequence: turn}
	if err := s.store.CommitBoundary(ctx, s.run.Lease(), durable.Boundary{
		Kind:    durable.BoundaryModelStarted,
		State:   s.encode(),
		Context: info,
		Turn:    &turn,
	}); err != nil {
		s.state.InflightModel = nil
		outbound.Release()
		return nil, nil, nil, err
	}
	return input, outbound, info, nil
}

func (m *boundaryModel) complete(ctx context.Context, msg *schema.Message, callErr error) (*schema.Message, error) {
	s := m.execution
	if msg == nil {
		if callErr != nil {
			s.retry = true
			return nil, callErr
		}
		return nil, ErrModelUsageUnavailable
	}
	if !hasModelUsage(msg) {
		return nil, errors.Join(ErrModelUsageUnavailable, callErr)
	}
	usage := msg.ResponseMeta.Usage
	tokens := reportedTokens(usage)
	cost, costErr := s.usageCost(usage)
	previousState := s.state
	if costErr != nil {
		s.state.PricingFailure = costErr.Error()
	}
	callTurn := s.state.Turn
	s.state.Turn++
	s.state.ReturnDirectlyStep = ""
	s.state.InflightModel = nil
	if callErr == nil {
		msg = s.redactor.RedactMessage(msg)
		s.state.PendingModel = msg
		s.state.UsageAnchor = &UsageAnchor{
			Turn: callTurn, PromptTokens: int64(usage.PromptTokens),
			EstimatedInputTokens: s.lastEstimatedInputTokens,
		}
	}
	if err := s.store.RecordUsageWithCost(
		ctx,
		s.run.Lease(),
		int64(callTurn),
		"model",
		tokens,
		cost,
		s.encode(),
	); err != nil {
		s.state = previousState
		return nil, err
	}
	s.observeModelTokens(ctx, "model", usage)
	if costErr != nil {
		return nil, errors.Join(costErr, callErr)
	}
	if callErr != nil {
		s.retry = true
		return nil, callErr
	}
	return m.applyResponse(ctx, msg)
}

func (m *boundaryModel) applyResponse(ctx context.Context, msg *schema.Message) (*schema.Message, error) {
	s := m.execution
	if msg.ResponseMeta != nil &&
		(msg.ResponseMeta.FinishReason == "length" || msg.ResponseMeta.FinishReason == "content_filter") {
		return nil, fmt.Errorf("incomplete model response: %s", msg.ResponseMeta.FinishReason)
	}
	if err := s.store.CheckUsageBudget(ctx, s.run.Lease()); err != nil {
		return nil, err
	}

	if len(msg.ToolCalls) > 0 {
		var batchError error
		if len(msg.ToolCalls) > 1 {
			for _, call := range msg.ToolCalls {
				if s.bindings[call.Function.Name].EndRun {
					batchError = errors.New(
						"finish must be the only tool in a batch; no operation in this batch was executed",
					)
				}
			}
		}
		decision := &durable.Message{Role: "assistant", Content: msg.Content}
		for i := range msg.ToolCalls {
			call := &msg.ToolCalls[i]
			call.ID = fmt.Sprintf("turn_%d_tool_%d", s.state.Turn, i)
			mcpTool := len(s.run.Spec.MCPServers) > 0 &&
				strings.HasPrefix(call.Function.Name, agent.MCPToolPrefix)
			if mcpTool && strings.TrimSpace(call.Function.Arguments) == "" {
				call.Function.Arguments = "{}"
			}
			binding, known := s.bindings[call.Function.Name]
			subtaskDelegateCall := s.hasTools && !known && s.run.ParentRunID != "" &&
				call.Function.Name == durable.DelegateSubAgentToolName
			if !known && !mcpTool && !subtaskDelegateCall {
				return nil, fmt.Errorf("model requested unknown tool: %s", call.Function.Name)
			}
			inputError := batchError
			switch {
			case subtaskDelegateCall:
				if inputError == nil {
					inputError = errors.New("subtask cannot delegate further subtasks")
				}
			case binding.IsDelegate:
				if !json.Valid([]byte(call.Function.Arguments)) {
					if inputError == nil {
						inputError = errors.New("invalid JSON arguments for delegate_subagent")
					}
				} else if inputError == nil && binding.Validate != nil {
					inputError = binding.Validate(call.Function.Arguments)
				}
			default:
				if !json.Valid([]byte(call.Function.Arguments)) {
					return nil, errors.New("invalid tool arguments")
				}
				if inputError == nil && binding.EndRun && binding.Validate != nil {
					inputError = binding.Validate(call.Function.Arguments)
				}
			}
			if inputError == nil && s.state.ReturnDirectlyStep == "" &&
				(binding.EndRun || binding.ReturnDirectly) {
				s.state.ReturnDirectlyStep = call.ID
			}
			if inputError != nil {
				call.Function.Name = invalidInputTool
				if subtaskDelegateCall {
					call.Function.Arguments = subtaskDelegationUnavailableFeedback
				} else {
					call.Function.Arguments = toolInputFeedback(inputError)
				}
			}
			decision.ToolCalls = append(
				decision.ToolCalls,
				durable.ToolCall{
					ID:        call.ID,
					Name:      call.Function.Name,
					Arguments: call.Function.Arguments,
				},
			)
		}
		s.decision = decision
	}
	return msg, nil
}

func (s *execution) wrapTool(next compose.InvokableToolEndpoint) compose.InvokableToolEndpoint {
	return func(ctx context.Context, input *compose.ToolInput) (*compose.ToolOutput, error) {
		// Every call in this response interrupts before side effects. Runner stores
		// its native checkpoint and the public model decision in one transaction.
		if s.decision != nil || s.pending != nil {
			return nil, tool.Interrupt(ctx, "save execution boundary")
		}
		// Eino's sequential ToolsNode visits later calls even if an earlier one failed.
		if s.toolError != nil {
			return nil, s.toolError
		}
		binding := s.bindings[input.Name]
		intent := durable.StepIntent{
			ID:     input.CallID,
			Input:  input.Name + "\x00" + input.Arguments,
			Policy: binding.Policy,
		}
		decision, err := s.store.BeginStep(ctx, s.run.Lease(), intent)
		if errors.Is(err, durable.ErrConflict) && binding.Tool == nil &&
			strings.HasPrefix(input.Name, agent.MCPToolPrefix) {
			serverName, remoteName, found := strings.Cut(
				strings.TrimPrefix(input.Name, agent.MCPToolPrefix),
				"__",
			)
			for _, server := range s.run.Spec.MCPServers {
				if found && server.Name == serverName && server.PolicyFor(remoteName) != intent.Policy {
					intent.Policy = server.PolicyFor(remoteName)
					decision, err = s.store.BeginStep(ctx, s.run.Lease(), intent)
					break
				}
			}
		}
		if err != nil {
			s.toolError = err
			return nil, err
		}
		switch decision.Outcome {
		case durable.StepUncertain:
			return s.pause(
				ctx,
				input.CallID,
				durable.InteractionReview,
				"tool outcome unknown: "+input.Name,
			)
		case durable.StepReplay:
			_, span := startToolSpan(ctx, input, intent.Policy, true)
			span.End()
			s.recordReturnDirectly(input.CallID, decision.Result)
			return &compose.ToolOutput{Result: decision.Result}, nil
		case durable.StepExternalWait:
			return s.awaitExternal(
				ctx,
				input.CallID,
				input.Name+": "+input.Arguments,
			)
		}
		if input.Name == "ask_for_clarification" {
			if s.run.ParentRunID != "" {
				const feedback = `{"error":{"code":"CLARIFICATION_UNAVAILABLE","message":"subtask cannot request user clarification directly; finish with available context or explain what information is missing for the parent agent"}}`
				return s.finishToolFeedback(ctx, input.CallID, feedback)
			}
			return s.pause(ctx, input.CallID, durable.InteractionClarification, input.Arguments)
		}
		if binding.Validate != nil {
			if validationErr := binding.Validate(input.Arguments); validationErr != nil {
				return s.finishToolFeedback(ctx, input.CallID, toolInputFeedback(validationErr))
			}
		}
		if binding.IsDelegate {
			request, err := parseSubAgentRequest(input.Arguments)
			if err != nil {
				return s.finishToolFeedback(ctx, input.CallID, toolInputFeedback(err))
			}
			request.StepID = input.CallID
			detail := "awaiting delegated subtask"
			if request.SubAgent != "" {
				detail = "awaiting subagent " + request.SubAgent
			}
			s.pendingSpawn = &request
			s.pending = &durable.Boundary{
				Kind: durable.BoundaryAwaitExternal, Detail: detail, WaitingStep: input.CallID,
			}
			return nil, tool.Interrupt(ctx, "save execution boundary")
		}
		ctx = context.WithValue(ctx, operationKey{}, s.run.ID+":"+input.CallID)
		ctx = context.WithValue(ctx, stepIDKey{}, input.CallID)
		ctx = sandboxAdapter.WithOperationID(ctx, s.run.ID+":"+input.CallID)
		var collector artifactCollector
		ctx = context.WithValue(ctx, artifactCollectorKey{}, &collector)
		output, err := func() (*compose.ToolOutput, error) {
			if binding.Tool == nil {
				// The unknown-tool handler returns synthetic feedback.
				return next(ctx, input)
			}
			toolCtx, span := startToolSpan(ctx, input, intent.Policy, false)
			defer span.End()
			result, err := next(toolCtx, input)
			recordSpanError(span, err)
			return result, err
		}()
		if err != nil {
			if errors.Is(err, durable.ErrLeaseLost) {
				s.toolError = err
				return nil, err
			}
			var unknown interface{ OutcomeUnknown() bool }
			var review interface{ ReviewRequired() bool }
			if (errors.As(err, &unknown) && unknown.OutcomeUnknown()) ||
				(errors.As(err, &review) && review.ReviewRequired()) {
				return s.pause(ctx, input.CallID, durable.InteractionReview, err.Error())
			}
			if ctx.Err() != nil {
				s.toolError = ctx.Err()
				return nil, ctx.Err()
			}
			var correctable interface{ Correctable() bool }
			if errors.As(err, &correctable) && correctable.Correctable() {
				return s.finishToolFeedback(ctx, input.CallID, toolInputFeedback(err))
			}
			if binding.Policy == durable.Unsafe {
				return s.pause(ctx, input.CallID, durable.InteractionReview, err.Error())
			}
			s.retry = true
			s.toolError = err
			return nil, err
		}
		// After a crash, BeginStep supplies this committed result to Eino without
		// invoking the external tool again, even if the checkpoint precedes the batch.
		var artifacts []durable.FileArtifact
		if (len(collector.files) > 0 || binding.FileAction != "") && !toolHasError(output.Result) {
			artifacts = collector.files
			if binding.FileAction != "" {
				artifacts = append(
					artifacts,
					fileArtifacts(s.run.Spec.Filesystem, binding.FileAction, input.Arguments)...)
			}
		}
		if err = executionpkg.ValidateFileArtifacts(artifacts); err != nil {
			s.toolError = err
			return nil, err
		}
		previousFinal := s.state.Final
		previousFiles := s.state.ArtifactFiles
		s.recordReturnDirectly(input.CallID, output.Result)
		for _, artifact := range artifacts {
			s.state.ArtifactFiles = indexArtifact(s.state.ArtifactFiles, artifact)
		}
		if err = s.store.FinishStepWithArtifacts(
			ctx, s.run.Lease(), input.CallID, output.Result, artifacts, s.encode(),
		); err != nil {
			s.state.Final = previousFinal
			s.state.ArtifactFiles = previousFiles
			s.toolError = err
			return nil, err
		}
		return output, nil
	}
}

func startToolSpan(
	ctx context.Context,
	input *compose.ToolInput,
	policy durable.Policy,
	replayed bool,
) (context.Context, trace.Span) {
	return otel.Tracer(tracerName).Start(ctx, "worker.tool.call", trace.WithAttributes(
		attribute.String("tool.name", input.Name),
		attribute.String("step.id", input.CallID),
		attribute.String("tool.policy", string(policy)),
		attribute.Bool("step.replayed", replayed),
	))
}

func fileArtifacts(
	filesystem *durable.FilesystemBinding, action, arguments string,
) []durable.FileArtifact {
	var input struct {
		Path string `json:"file_path"`
	}
	if filesystem == nil || json.Unmarshal([]byte(arguments), &input) != nil || input.Path == "" {
		return nil
	}
	workspace := path.Clean(filesystem.Workspace)
	if !path.IsAbs(workspace) {
		return nil
	}
	cleanPath := path.Clean(input.Path)
	if !path.IsAbs(cleanPath) {
		cleanPath = path.Join(workspace, cleanPath)
	}
	if cleanPath != workspace && !strings.HasPrefix(cleanPath, strings.TrimSuffix(workspace, "/")+"/") {
		return nil
	}
	artifacts := []durable.FileArtifact{
		{Path: cleanPath, Name: path.Base(cleanPath), Action: action, Provider: filesystem.Provider},
	}
	if executionpkg.ValidateFileArtifacts(artifacts) != nil {
		// Preserve the completed tool result even when its path cannot be indexed.
		return nil
	}
	return artifacts
}

func indexArtifact(
	previous []contextbuilder.FileIndexEntry,
	artifact durable.FileArtifact,
) []contextbuilder.FileIndexEntry {
	return indexWorkspaceFile(previous, contextbuilder.FileIndexEntry{
		URI: artifact.Path, Name: artifact.Name, MediaType: artifact.MediaType, SizeBytes: artifact.SizeBytes,
		Source: "workspace", Action: artifact.Action, Accessible: true,
	})
}

func indexWorkspaceFile(
	previous []contextbuilder.FileIndexEntry,
	entry contextbuilder.FileIndexEntry,
) []contextbuilder.FileIndexEntry {
	files := make([]contextbuilder.FileIndexEntry, 1, min(len(previous)+1, contextbuilder.MaxFileIndexEntries))
	files[0] = entry
	for _, file := range previous {
		if len(files) == contextbuilder.MaxFileIndexEntries {
			break
		}
		if file.URI != entry.URI {
			files = append(files, file)
		}
	}
	return files
}

func (s *execution) finishToolFeedback(ctx context.Context, stepID, feedback string) (*compose.ToolOutput, error) {
	if err := s.store.FinishStep(ctx, s.run.Lease(), stepID, feedback, s.encode()); err != nil {
		return nil, err
	}
	return &compose.ToolOutput{Result: feedback}, nil
}

func (s *execution) recordReturnDirectly(callID, result string) {
	if callID == s.state.ReturnDirectlyStep && !toolHasError(result) {
		final := s.redactor.RedactString(result)
		s.state.Final = &final
	}
}

func (s *execution) pause(
	ctx context.Context,
	step string,
	kind durable.InteractionKind,
	detail string,
) (*compose.ToolOutput, error) {
	boundaryKind := durable.BoundaryAwaitReview
	if kind == durable.InteractionClarification {
		boundaryKind = durable.BoundaryAwaitClarification
	}
	s.pending = &durable.Boundary{Kind: boundaryKind, Detail: detail, WaitingStep: step}
	return nil, tool.Interrupt(ctx, "save execution boundary")
}

// awaitExternal suspends the run until the external system callback arrives.
// The tool itself is not invoked; the step record committed by BeginStep is
// the anchor for SupplyExternalResult.
func (s *execution) awaitExternal(
	ctx context.Context,
	step string,
	detail string,
) (*compose.ToolOutput, error) {
	s.pending = &durable.Boundary{
		Kind:        durable.BoundaryAwaitExternal,
		Detail:      detail,
		WaitingStep: step,
		ExternalRef: step,
	}
	return nil, tool.Interrupt(ctx, "save execution boundary")
}

// environmentBackend is the release contract of an environment-owning
// backend such as the sandbox adapter.
type environmentBackend interface {
	Released() bool
	Detach()
	Close(context.Context, sandboxAdapter.ReleaseMode) error
}

type sessionCloser interface {
	CloseSession(context.Context) error
}

func finishSessions(ctx context.Context, bindings map[string]Binding) {
	var closing sync.WaitGroup
	for _, binding := range bindings {
		if session, ok := binding.Tool.(sessionCloser); ok {
			closing.Go(func() { _ = session.CloseSession(ctx) })
		}
	}
	closing.Wait()
}

func finishEnvironments(ctx context.Context, bindings map[string]Binding, mode sandboxAdapter.ReleaseMode) {
	for _, binding := range bindings {
		backend, ok := binding.Tool.(environmentBackend)
		if !ok || backend.Released() {
			continue
		}
		if mode == sandboxAdapter.ReleaseDetach {
			backend.Detach()
			continue
		}
		releaseCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		_ = backend.Close(releaseCtx, mode) // Backend logs release failures with the lease binding.
		cancel()
	}
}

package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/execution"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"gorm.io/gorm"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

const historyFixtureQuery = "historical question"

func completeHistoryFixture(
	t *testing.T,
	store *durable.Store,
	config durable.AgentConfig,
	results ...string,
) (*durable.Session, *durable.Run) {
	t.Helper()
	session, run := submitChatFixture(t, store, "owner", "history", config, historyFixtureQuery, time.Hour, 4)
	lease := claimSubAgentRun(t, store, run.ID).Lease()
	state := json.RawMessage(`{}`)
	if len(results) > 0 {
		decision := durable.Message{Role: "assistant"}
		for i := range results {
			decision.ToolCalls = append(decision.ToolCalls, durable.ToolCall{
				ID: fmt.Sprintf(
					"prior-%d",
					i,
				),
				Name:      "lookup",
				Arguments: `{"query":"hidden tool input"}`,
			})
		}
		if err := store.RecordDecision(t.Context(), lease, state, decision); err != nil {
			t.Fatal(err)
		}
		for i, result := range results {
			call := decision.ToolCalls[i]
			if _, err := store.BeginStep(t.Context(), lease, durable.StepIntent{
				ID: call.ID, Policy: durable.ReadOnly,
			}); err != nil {
				t.Fatal(err)
			}
			if err := store.FinishStep(t.Context(), lease, call.ID, result, state); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.CommitBoundary(t.Context(), lease, durable.Boundary{
		Kind: durable.BoundaryComplete, State: state, Output: "historical final",
	}); err != nil {
		t.Fatal(err)
	}
	return session, run
}

func acceptHistoryTurn(
	t *testing.T,
	store *durable.Store,
	session *durable.Session,
	config durable.AgentConfig,
) *durable.Run {
	t.Helper()
	run, _, err := store.Accept(t.Context(), execution.SubmitCommand{
		Owner:       "owner",
		RequestKey:  durable.NewID(),
		RequestHash: "follow-up",
		Kind:        execution.SubmitChat,
		SessionID:   session.ID,
		Query:       "current question",
		TTL:         time.Hour,
		MaxAttempts: 4,
	}, func(ctx context.Context, tx *gorm.DB, facts execution.SubmissionFacts) (execution.PreparedSubmission, error) {
		prepared, err := durable.PrepareChatSubmission(config, session.AgentID, 1, nil)(ctx, tx, facts)
		prepared.Spec.PricingFrozen = true
		return prepared, err
	})
	if err != nil {
		t.Fatal(err)
	}
	return run
}

func TestListHistoryPagesAndReadsHistoricalResult(t *testing.T) {
	store, _ := testDB(t)
	read := func(handle string) subAgentModelReply {
		return subAgentModelReply{calls: []schema.ToolCall{
			subAgentReplyCall(durable.ReadStepResultToolName, fmt.Sprintf(`{"step_id":%q}`, handle)),
		}}
	}
	list := func(args string) subAgentModelReply {
		return subAgentModelReply{
			calls: []schema.ToolCall{subAgentReplyCall(durable.ListHistoryMessagesToolName, args)},
		}
	}
	var priorID string
	var seen []string
	var historicalStep durable.SessionHistoryItem
	var lastSeq int64
	const original = "original tool result"
	url, calls := subAgentModelServer(t, func(turn int, request subAgentModelRequest) subAgentModelReply {
		if len(request.Tools) != 2 || !request.hasTool(durable.ListHistoryMessagesToolName) ||
			!request.hasTool(durable.ReadStepResultToolName) {
			t.Errorf("tools on historical run: %+v", request.Tools)
		}
		results := request.toolResults()
		switch turn {
		case 1:
			return list(`{"before_seq":-1,"limit":31,"extra":true}`)
		case 2:
			if !strings.Contains(results[len(results)-1], "INVALID_TOOL_INPUT") {
				t.Errorf("invalid argument feedback: %q", results)
			}
			return list(`{"limit":1}`)
		case 3, 4, 5, 6:
			var page durable.SessionHistoryPage
			raw := results[len(results)-1]
			if err := json.Unmarshal([]byte(raw), &page); err != nil || len(page.Items) != 1 {
				t.Errorf("history page %d: %q, %v", turn-2, raw, err)
				return subAgentModelReply{content: "bad history page"}
			}
			item := page.Items[0]
			seen = append(seen, item.Kind)
			if item.RunID != priorID || (lastSeq != 0 && item.Seq >= lastSeq) || item.Seq <= 0 {
				t.Errorf("history page out of sequence: %+v after %d", item, lastSeq)
			}
			lastSeq = item.Seq
			if item.Kind == "Tool" {
				wantID := fmt.Sprintf("prior-%d", 5-turn)
				if item.StepID == "prior-0" {
					historicalStep = item
				}
				if item.ToolName != "lookup" || item.StepID != wantID || item.Content != "" ||
					strings.Contains(raw, "hidden tool input") || strings.Contains(raw, original) {
					t.Errorf("history directory entry: %s", raw)
				}
			}
			if turn < 6 {
				if !page.HasMore || page.NextBeforeSeq != item.Seq {
					t.Errorf("missing exact next cursor for history: %+v", page)
				}
				return list(fmt.Sprintf(`{"before_seq":%d,"limit":1}`, page.NextBeforeSeq))
			}
			if page.HasMore || page.NextBeforeSeq != 0 ||
				!slices.Equal(seen, []string{"Final", "Tool", "Tool", "User"}) {
				t.Errorf("last history page: %+v, kinds=%v", page, seen)
			}
			return read("prior-0")
		case 7:
			if got := results[len(results)-1]; !strings.Contains(got, "INVALID_TOOL_INPUT") {
				t.Errorf("bare ID read historical step: %q", got)
			}
			return read(priorID + ":prior-0")
		case 8:
			var got struct {
				Content string `json:"content"`
				RunID   string `json:"run_id"`
			}
			if err := json.Unmarshal(
				[]byte(results[len(results)-1]),
				&got,
			); err != nil || got.Content != "current result under a colon ID" ||
				got.RunID != "" {
				t.Errorf("legacy exact lookup: %+v err=%v", got, err)
			}
			return subAgentModelReply{
				calls: []schema.ToolCall{
					subAgentReplyCall(
						durable.ReadStepResultToolName,
						fmt.Sprintf(
							`{"run_id":%q,"step_id":%q}`,
							" "+historicalStep.RunID+" ",
							historicalStep.StepID,
						),
					),
				},
			}
		default:
			var got struct {
				Content string `json:"content"`
				RunID   string `json:"run_id"`
				StepID  string `json:"step_id"`
			}
			if err := json.Unmarshal(
				[]byte(results[len(results)-1]),
				&got,
			); err != nil || got.Content != original ||
				got.RunID != priorID ||
				got.StepID != "prior-0" {
				t.Errorf("structured historical lookup: %+v err=%v", got, err)
			}
			return subAgentModelReply{content: "history complete"}
		}
	})
	config := durable.AgentConfig{Model: subAgentModelSpec("history", url), MaxTurns: 10}
	session, prior := completeHistoryFixture(t, store, config, original, "second result")
	priorID = prior.ID
	run := acceptHistoryTurn(t, store, session, config)
	worker := &engine.Engine{Store: store, Build: adapters.Build}
	claim := claimSubAgentRun(t, store, run.ID)
	collision := priorID + ":prior-0"
	if _, err := store.BeginStep(
		t.Context(),
		claim.Lease(),
		durable.StepIntent{ID: collision, Policy: durable.ReadOnly},
	); err != nil {
		t.Fatal(err)
	}
	// The collision is seeded directly so it does not appear as an unpaired
	// current tool message alongside the model conversation.
	if err := store.DB().Table("durable_step").Where("run_id = ? AND step_id = ?", run.ID, collision).
		Updates(map[string]any{"status": "Completed", "result": "current result under a colon ID"}).
		Error; err != nil {
		t.Fatal(err)
	}
	done := executeSubAgentRun(t, worker, claim)
	if done.Status != durable.Completed || done.Output != "history complete" || calls.Load() != 9 {
		t.Fatalf(
			"run status=%s output=%q error=%q modelCalls=%d",
			done.Status,
			done.Output,
			done.Error,
			calls.Load(),
		)
	}
}

func TestListHistoryMountRespectsHistorySlotsAndNames(t *testing.T) {
	for _, tc := range []struct {
		name           string
		v5             bool
		delegate       bool
		history        bool
		staticCount    int
		ownHistoryTool bool
		wantCount      int
		wantList       bool
		wantRead       bool
	}{
		{name: "first turn"},
		{name: "v4 first with tools", staticCount: 1, wantCount: 2, wantRead: true},
		{name: "v5 first", v5: true},
		{name: "v5 dialogue", v5: true, history: true, wantCount: 2, wantList: true, wantRead: true},
		{name: "v5 first with tools", v5: true, staticCount: 1, wantCount: 3, wantList: true, wantRead: true},
		{name: "v5 full", v5: true, staticCount: 127, wantCount: 128, wantRead: true},
		{name: "v5 full with delegation", v5: true, staticCount: 126, delegate: true, wantCount: 128, wantRead: true},
		{name: "v5 custom", v5: true, staticCount: 1, ownHistoryTool: true, wantCount: 2, wantList: true, wantRead: true},
		{name: "dialogue without tool calls", history: true, wantCount: 2, wantList: true, wantRead: true},
		{name: "128 tools with history", history: true, staticCount: 127, wantCount: 128, wantRead: true},
		{name: "custom same name", history: true, staticCount: 1, ownHistoryTool: true, wantCount: 2, wantList: true, wantRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			if tc.v5 {
				store.WithContextPolicyVersion(contextbuilder.PolicyVersionV5)
			}
			url, calls := subAgentModelServer(
				t,
				func(_ int, request subAgentModelRequest) subAgentModelReply {
					if request.hasTool(delegateTool) != tc.delegate ||
						len(request.Tools) != tc.wantCount ||
						request.hasTool(durable.ListHistoryMessagesToolName) != tc.wantList ||
						request.hasTool(durable.ReadStepResultToolName) != tc.wantRead {
						t.Errorf(
							"advertised %d tools: list=%t read=%t",
							len(request.Tools),
							request.hasTool(
								durable.ListHistoryMessagesToolName,
							),
							request.hasTool(durable.ReadStepResultToolName),
						)
					}
					if tc.ownHistoryTool {
						for _, tool := range request.Tools {
							if tool.Function.Name == durable.ListHistoryMessagesToolName &&
								tool.Function.Description != "custom tool" {
								t.Errorf("custom tool was replaced: %+v", tool.Function)
							}
						}
					}
					return subAgentModelReply{content: "done"}
				},
			)
			config := durable.AgentConfig{
				Model:        subAgentModelSpec("tools", url),
				MaxTurns:     3,
				SelfDelegate: tc.delegate,
			}
			for i := range tc.staticCount {
				name := fmt.Sprintf("static_%03d", i)
				if tc.ownHistoryTool {
					name = durable.ListHistoryMessagesToolName
				}
				config.Tools = append(config.Tools, durable.ToolSpec{
					Name:        name,
					URL:         url,
					Policy:      durable.ReadOnly,
					Description: "custom tool",
					Parameters:  json.RawMessage(`{"type":"object"}`),
				})
			}
			var run *durable.Run
			if tc.history {
				session, _ := completeHistoryFixture(t, store, config)
				run = acceptHistoryTurn(t, store, session, config)
			} else {
				_, run = submitChatFixture(t, store, "owner", "first", config, "hello", time.Hour, 4)
			}
			worker := &engine.Engine{Store: store, Build: adapters.Build}
			done := executeSubAgentRun(t, worker, claimSubAgentRun(t, store, run.ID))
			if done.Status != durable.Completed || calls.Load() != 1 {
				t.Fatalf("status=%s error=%q calls=%d", done.Status, done.Error, calls.Load())
			}
		})
	}
}

func TestListHistoryCompletedPageReplaysAfterTakeover(t *testing.T) {
	store, _ := testDB(t)
	config := durable.AgentConfig{
		Model:    durable.ModelSpec{Name: "history", BaseURL: "http://localhost/v1"},
		MaxTurns: 3,
		Tools: []durable.ToolSpec{
			{
				Name:       "gate",
				Policy:     durable.ReadOnly,
				URL:        "http://localhost/gate",
				Parameters: json.RawMessage(`{"type":"object"}`),
			},
		},
	}
	session, prior := completeHistoryFixture(t, store, config)
	run := acceptHistoryTurn(t, store, session, config)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	modelCalls, gateCalls := 0, 0
	worker := &engine.Engine{
		Store: store,
		Build: func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			return &fakeModel{
				generate: func(_ context.Context, in []*schema.Message) (*schema.Message, error) {
					modelCalls++
					if modelCalls == 1 {
						return schema.AssistantMessage("", []schema.ToolCall{
							subAgentReplyCall(
								durable.ListHistoryMessagesToolName,
								`{}`,
							),
							subAgentReplyCall("gate", `{}`),
						}), nil
					}
					page, gate := in[len(in)-2], in[len(in)-1]
					if page.Role != schema.Tool ||
						!strings.Contains(page.Content, historyFixtureQuery) ||
						strings.Contains(page.Content, "source changed") ||
						gate.Content != "resumed" {
						return nil, fmt.Errorf(
							"takeover did not replay saved history page: %q, %q",
							page.Content,
							gate.Content,
						)
					}
					return schema.AssistantMessage("recovered", nil), nil
				},
			}, map[string]engine.Binding{
				"gate": {Policy: durable.ReadOnly, Tool: &fakeTool{
					name: "gate",
					invoke: func(toolCtx context.Context, _ string) (string, error) {
						gateCalls++
						if gateCalls == 1 {
							cancel()
							return "", toolCtx.Err()
						}
						return "resumed", nil
					},
				}},
			}, nil
		},
	}
	claim := claimSubAgentRun(t, store, run.ID)
	if err := worker.Execute(ctx, claim); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted run: %v", err)
	}
	result, policy := integrationMCPStep(t, store, run.ID, "turn_1_tool_0")
	if policy != durable.ReadOnly || !strings.Contains(result, historyFixtureQuery) {
		t.Fatalf("saved page: policy=%s result=%q", policy, result)
	}
	if err := store.DB().Exec(
		`UPDATE agent_message SET message = jsonb_set(message, '{content}', '"source changed"') WHERE run_id = ? AND kind = 'User'`,
		prior.ID,
	).
		Error; err != nil {
		t.Fatal(err)
	}
	done := executeSubAgentRun(t, worker, expireSubAgentLease(t, store, claim))
	if done.Status != durable.Completed || done.Output != "recovered" || modelCalls != 2 || gateCalls != 2 {
		t.Fatalf(
			"status=%s error=%q modelCalls=%d gateCalls=%d",
			done.Status,
			done.Error,
			modelCalls,
			gateCalls,
		)
	}
}

func TestHistoryToolsRecoverLegacyAndIncompleteTurns(t *testing.T) {
	for _, tc := range []struct {
		name   string
		legacy bool
		mixed  bool
	}{
		{name: "legacy snapshot", legacy: true},
		{name: "incomplete turn only"},
		{name: "complete dialogue followed by incomplete tool batch", mixed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			config := durable.AgentConfig{
				Model:    subAgentModelSpec("history", "http://localhost/v1"),
				MaxTurns: 4,
			}
			var session *durable.Session
			var prior *durable.Run
			if tc.mixed {
				session, _ = completeHistoryFixture(t, store, config)
				prior = acceptHistoryTurn(t, store, session, config)
			} else {
				session, prior = submitChatFixture(
					t,
					store,
					"owner",
					"history",
					config,
					historyFixtureQuery,
					time.Hour,
					4,
				)
			}
			lease := claimSubAgentRun(t, store, prior.ID).Lease()
			state := json.RawMessage(`{}`)
			if !tc.legacy {
				if err := store.RecordDecision(t.Context(), lease, state, durable.Message{
					Role: "assistant", ToolCalls: []durable.ToolCall{
						{ID: "a", Name: "lookup", Arguments: "{}"},
						{ID: "unfinished", Name: "lookup", Arguments: "{}"},
					},
				}); err != nil {
					t.Fatal(err)
				}
				if _, err := store.BeginStep(
					t.Context(),
					lease,
					durable.StepIntent{ID: "a", Policy: durable.ReadOnly},
				); err != nil {
					t.Fatal(err)
				}
				if err := store.FinishStep(
					t.Context(),
					lease,
					"a",
					"complete result in incomplete round",
					state,
				); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.CommitBoundary(t.Context(), lease, durable.Boundary{
				Kind: durable.BoundaryFail, State: state, Detail: "fixture interrupted",
			}); err != nil {
				t.Fatal(err)
			}
			url, calls := subAgentModelServer(
				t,
				func(turn int, req subAgentModelRequest) subAgentModelReply {
					if !req.hasTool(durable.ListHistoryMessagesToolName) ||
						!req.hasTool(durable.ReadStepResultToolName) {
						t.Errorf("history tools: %+v", req.Tools)
					}
					switch turn {
					case 1:
						return subAgentModelReply{
							calls: []schema.ToolCall{
								subAgentReplyCall(
									durable.ListHistoryMessagesToolName,
									`{}`,
								),
							},
						}
					case 2:
						results := req.toolResults()
						var page durable.SessionHistoryPage
						if len(results) != 1 ||
							json.Unmarshal([]byte(results[0]), &page) != nil ||
							len(page.Items) < 1 {
							t.Errorf("history directory response: %q", results)
							return subAgentModelReply{content: "invalid response"}
						}
						if tc.legacy {
							if page.Items[0].Content != historyFixtureQuery {
								t.Errorf("legacy history: %+v", page)
							}
							return subAgentModelReply{content: "history recovered"}
						}
						item := page.Items[0]
						wantCount := 2
						if tc.mixed {
							wantCount += 2
						}
						if len(page.Items) != wantCount || item.StepID != "a" ||
							item.RunID != prior.ID ||
							page.Items[1].Kind != "User" {
							t.Errorf("incomplete round history: %+v", page)
						}
						return subAgentModelReply{
							calls: []schema.ToolCall{
								subAgentReplyCall(
									durable.ReadStepResultToolName,
									fmt.Sprintf(
										`{"run_id":%q,"step_id":%q}`,
										item.RunID,
										item.StepID,
									),
								),
							},
						}
					default:
						if results := req.toolResults(); len(results) != 2 ||
							!strings.Contains(
								results[1],
								"complete result in incomplete round",
							) {
							t.Errorf("incomplete round readback: %q", results)
						}
						return subAgentModelReply{content: "history recovered"}
					}
				},
			)
			config.Model = subAgentModelSpec("history", url)
			run := acceptHistoryTurn(t, store, session, config)
			claim := claimSubAgentRun(t, store, run.ID)
			wantCalls := int32(3)
			if tc.legacy {
				claim.ContextSnapshot = durable.ContextSnapshot{}
				claim.Spec.History = []durable.Message{
					{
						Role:    "user",
						Content: historyFixtureQuery,
					},
					{Role: "assistant", Content: "legacy reply"},
				}
				wantCalls = 2
			} else {
				frozen := claim.ContextSnapshot
				snapshot, err := contextbuilder.DecodeSnapshot(contextbuilder.Envelope{
					Format:        frozen.Format,
					PolicyVersion: frozen.PolicyVersion,
					Digest:        frozen.Digest,
					Payload:       frozen.Payload,
				})
				if err != nil {
					t.Fatal(err)
				}
				wantGroups := 0
				if tc.mixed {
					wantGroups = 1
				}
				if len(snapshot.Materials.History) != wantGroups {
					t.Fatalf(
						"frozen history must only include the complete dialogue: %+v",
						snapshot.Materials.History,
					)
				}
				for _, group := range snapshot.Materials.History {
					for _, msg := range group.Messages {
						if len(msg.ToolCalls) != 0 || msg.ToolCallID != "" {
							t.Fatalf(
								"incomplete tools leaked into frozen history: %+v",
								msg,
							)
						}
					}
				}
			}
			done := executeSubAgentRun(t, &engine.Engine{Store: store, Build: adapters.Build}, claim)
			if done.Status != durable.Completed || done.Output != "history recovered" ||
				calls.Load() != wantCalls {
				t.Fatalf("status=%s error=%q model calls=%d", done.Status, done.Error, calls.Load())
			}
		})
	}
}

func TestHistoryProbeRetriesStorageErrorsAndPropagatesLeaseLoss(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "transient storage error", err: errors.New("history probe lock timeout")},
		{name: "lease lost", err: durable.ErrLeaseLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			url, modelCalls := subAgentModelServer(
				t,
				func(_ int, _ subAgentModelRequest) subAgentModelReply {
					return subAgentModelReply{content: "completed after probe"}
				},
			)
			_, run := submitChatFixture(t, store, "owner", "history probe", durable.AgentConfig{
				Model: subAgentModelSpec("history", url), MaxTurns: 3,
			}, "first turn", time.Hour, 4)
			probes := 0
			if err := store.DB().
				Callback().
				Row().
				Before("gorm:row").
				Register("test:history_probe_failure", func(query *gorm.DB) {
					if slices.Contains(query.Statement.Selects, "COALESCE(MIN(seq), 0)") {
						probes++
						if probes == 1 {
							_ = query.AddError(tc.err)
						}
					}
				}); err != nil {
				t.Fatal(err)
			}
			claim := claimSubAgentRun(t, store, run.ID)
			initial := loadSubAgentRun(t, store, run.ID)
			worker := &engine.Engine{Store: store, Build: adapters.Build}
			err := worker.Execute(ctx, claim)
			first, _, events := compressionResult(t, store, run)
			if probes != 1 || modelCalls.Load() != 0 || events.counts["RunFailed"] != 0 {
				t.Fatalf(
					"first probe status=%s probes=%d modelCalls=%d events=%v",
					first.Status,
					probes,
					modelCalls.Load(),
					events.counts,
				)
			}
			if errors.Is(tc.err, durable.ErrLeaseLost) {
				if !errors.Is(err, durable.ErrLeaseLost) || first.Status != durable.Running ||
					first.EventSeq != initial.EventSeq {
					t.Fatalf(
						"lease loss changed run: status=%s seq=%d (was %d), err=%v",
						first.Status,
						first.EventSeq,
						initial.EventSeq,
						err,
					)
				}
				return
			}
			if err != nil || first.Status != durable.Queued || events.counts["RunRetry"] != 1 {
				t.Fatalf(
					"storage failure did not requeue: status=%s error=%v events=%v",
					first.Status,
					err,
					events.counts,
				)
			}
			second := waitForRetryClaim(t, ctx, store)
			if second.ID != run.ID || second.Attempt != claim.Attempt+1 {
				t.Fatalf("replacement claim: %+v", second)
			}
			if err := worker.Execute(ctx, second); err != nil {
				t.Fatal(err)
			}
			done := loadSubAgentRun(t, store, run.ID)
			if done.Status != durable.Completed || done.Output != "completed after probe" || probes != 2 ||
				modelCalls.Load() != 1 {
				t.Fatalf(
					"status=%s output=%q probes=%d modelCalls=%d",
					done.Status,
					done.Output,
					probes,
					modelCalls.Load(),
				)
			}
		})
	}
}

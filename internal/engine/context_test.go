package engine_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func sampleSnapshot(t *testing.T, budget contextbuilder.Budget) durable.ContextSnapshot {
	t.Helper()
	envelope, err := contextbuilder.EncodeSnapshot(contextbuilder.Snapshot{
		MemoryMode: contextbuilder.MemoryRecall,
		Materials: contextbuilder.FrozenMaterials{
			SystemInstruction: "You are a helpful agent.",
			Tools: []contextbuilder.ToolDefinition{{
				Name:        "lookup",
				Description: "query something",
				Parameters:  json.RawMessage(`{"type":"object"}`),
			}},
			Memory: []contextbuilder.ContextBlock{
				{
					Source: contextbuilder.Source{
						Kind: contextbuilder.SourceMemory,
						ID:   "mem-low",
					},
					Content: "Low priority reference info. " + strings.Repeat(
						"older material ",
						115,
					),
					Priority: 10,
				},
				{
					Source: contextbuilder.Source{
						Kind: contextbuilder.SourceMemory,
						ID:   "mem-high",
					},
					Content:  "High priority reference info.",
					Priority: 100,
				},
			},
			History: []contextbuilder.MessageGroup{
				{
					Source: contextbuilder.Source{Kind: contextbuilder.SourceHistory, ID: "turn-1"},
					Messages: []contextbuilder.Message{
						{Role: contextbuilder.RoleUser, Content: "turn 1 question"},
						{
							Role:    contextbuilder.RoleAssistant,
							Content: "searching",
							ToolCalls: []contextbuilder.ToolCall{
								{ID: "c1", Name: "lookup", Arguments: "{}"},
							},
						},
						{
							Role:       contextbuilder.RoleTool,
							ToolCallID: "c1",
							Content:    "turn 1 result",
						},
						{Role: contextbuilder.RoleAssistant, Content: "turn 1 answer"},
					},
				},
			},
		},
		Policy: contextbuilder.Policy{Version: contextbuilder.PolicyVersionV5},
		Budget: budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	return durable.ContextSnapshot{
		Format:        envelope.Format,
		PolicyVersion: envelope.PolicyVersion,
		Digest:        envelope.Digest,
		Payload:       envelope.Payload,
	}
}

func TestEinoExecutesWithContextSnapshot(t *testing.T) {
	s, _ := testDB(t)
	ctx := context.Background()
	r := submit(t, s, "read", durable.ReadOnly)

	claimed := getClaim(t, s)
	claimed.ContextSnapshot = sampleSnapshot(t, contextbuilder.Budget{})

	var modelCalls int
	e := &engine.Engine{
		Store: s,
		Build: func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			return &fakeModel{
				generate: func(_ context.Context, msgs []*schema.Message) (*schema.Message, error) {
					modelCalls++
					if len(msgs) != 7 || msgs[0].Role != schema.System ||
						msgs[0].Content != "You are a helpful agent." {
						t.Fatalf("unexpected system instruction or message count: %+v", msgs)
					}
					if msgs[1].Content != "turn 1 question" || len(msgs[2].ToolCalls) != 1 ||
						msgs[2].ToolCalls[0].ID != "c1" || msgs[3].ToolCallID != "c1" ||
						msgs[3].Content != "turn 1 result" || msgs[4].Content != "turn 1 answer" {
						t.Errorf("incomplete previous turn: %+v", msgs[1:5])
					}
					if msgs[5].Role != schema.User ||
						!strings.HasPrefix(msgs[5].Content, "[Turn context]") ||
						!strings.Contains(msgs[5].Content, "High priority reference info.") ||
						!strings.Contains(msgs[5].Content, "Low priority reference info.") {
						t.Errorf("missing turn memory after history: %+v", msgs[5])
					}
					// Must end with the current turn query
					if msgs[len(msgs)-1].Role != schema.User ||
						msgs[len(msgs)-1].Content != "do work" {
						t.Errorf("current turn query mismatch: %+v", msgs[len(msgs)-1])
					}
					return schema.AssistantMessage("finished successfully", nil), nil
				},
			}, map[string]engine.Binding{
				"read": {Policy: durable.ReadOnly, Tool: &fakeTool{name: "read"}},
			}, nil
		},
	}

	if err := e.Execute(ctx, claimed); err != nil {
		t.Fatal(err)
	}
	done, err := s.Get(ctx, "owner", r.ID)
	if err != nil || done.Status != durable.Completed || done.Output != "finished successfully" || modelCalls != 1 {
		t.Fatalf("done=%+v err=%v calls=%d", done, err, modelCalls)
	}
}

func TestEinoTrimsContextUnderBudget(t *testing.T) {
	s, _ := testDB(t)
	ctx := context.Background()
	r := submit(t, s, "read", durable.ReadOnly)

	claimed := getClaim(t, s)
	// Leave room for both built-in tool schemas and high-priority memory at the compaction target.
	claimed.ContextSnapshot = sampleSnapshot(t, contextbuilder.Budget{
		MaxInputBytes: 3580,
	})

	var modelCalls int
	e := &engine.Engine{
		Store: s,
		Build: func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			return &fakeModel{
				generate: func(_ context.Context, msgs []*schema.Message) (*schema.Message, error) {
					modelCalls++
					if len(msgs) < 2 ||
						!strings.HasPrefix(msgs[len(msgs)-2].Content, "[Turn context]") ||
						!strings.Contains(
							msgs[len(msgs)-2].Content,
							"High priority reference info.",
						) {
						t.Errorf("high priority memory missing: %+v", msgs)
					}
					for _, msg := range msgs {
						if strings.Contains(msg.Content, "Low priority reference info.") {
							t.Errorf("low priority memory was not trimmed: %s", msg.Content)
						}
					}
					return schema.AssistantMessage("trimmed successfully", nil), nil
				},
			}, map[string]engine.Binding{
				"read": {Policy: durable.ReadOnly, Tool: &fakeTool{name: "read"}},
			}, nil
		},
	}

	if err := e.Execute(ctx, claimed); err != nil {
		t.Fatal(err)
	}
	done, err := s.Get(ctx, "owner", r.ID)
	if err != nil || done.Status != durable.Completed || done.Output != "trimmed successfully" || modelCalls != 1 {
		t.Fatalf("done=%+v err=%v calls=%d", done, err, modelCalls)
	}
}

func TestEinoFailsImmediatelyWhenContextBudgetExceeded(t *testing.T) {
	s, _ := testDB(t)
	ctx := context.Background()
	r := submit(t, s, "read", durable.ReadOnly)

	claimed := getClaim(t, s)
	// Budget is impossible for required inputs (system prompt + query + tool defs)
	claimed.ContextSnapshot = sampleSnapshot(t, contextbuilder.Budget{
		MaxInputBytes: 20,
	})

	e := &engine.Engine{
		Store: s,
		Build: func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			return &fakeModel{
				generate: func(_ context.Context, _ []*schema.Message) (*schema.Message, error) {
					t.Fatal("model must not be called when budget is exceeded")
					return nil, nil
				},
			}, map[string]engine.Binding{
				"read": {Policy: durable.ReadOnly, Tool: &fakeTool{name: "read"}},
			}, nil
		},
	}

	if err := e.Execute(ctx, claimed); err != nil {
		t.Fatal(err)
	}

	done, err := s.Get(ctx, "owner", r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != durable.Failed {
		t.Fatalf("expected run status Failed, got %s", done.Status)
	}
	if !strings.Contains(done.Error, "budget") {
		t.Fatalf("expected error detail to mention budget, got: %s", done.Error)
	}
}

func TestEinoFailsWhenToolOutputExceedsBudgetDuringExecution(t *testing.T) {
	s, _ := testDB(t)
	ctx := context.Background()
	r := submit(t, s, "read", durable.ReadOnly)

	claimed := getClaim(t, s)
	// The prompt and built-in schemas fit initially. The current tool result exceeds the hard limit.
	claimed.ContextSnapshot = sampleSnapshot(t, contextbuilder.Budget{
		MaxInputBytes: 2100,
	})

	var modelCalls int
	e := &engine.Engine{
		Store: s,
		Build: func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			return &fakeModel{
				generate: func(_ context.Context, msgs []*schema.Message) (*schema.Message, error) {
					modelCalls++
					if msgs[len(msgs)-1].Role == schema.Tool {
						t.Fatal(
							"second model call must not happen if tool output exceeded budget",
						)
					}
					// First call: emit tool call
					return &schema.Message{
						Role: schema.Assistant,
						ToolCalls: []schema.ToolCall{{
							ID:       "c1",
							Type:     "function",
							Function: schema.FunctionCall{Name: "read", Arguments: "{}"},
						}},
					}, nil
				},
			}, map[string]engine.Binding{
				"read": {
					Policy: durable.ReadOnly,
					Tool: &fakeTool{
						name: "read",
						invoke: func(_ context.Context, _ string) (string, error) {
							return strings.Repeat("huge tool output block ", 50), nil
						},
					},
				},
			}, nil
		},
	}

	if err := e.Execute(ctx, claimed); err != nil {
		t.Fatal(err)
	}

	done, err := s.Get(ctx, "owner", r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != durable.Failed {
		t.Fatalf("expected run status Failed, got %s", done.Status)
	}
	if !strings.Contains(done.Error, "budget") {
		t.Fatalf("expected error detail to mention budget, got: %s", done.Error)
	}
	if modelCalls != 1 {
		t.Fatalf("expected exactly 1 model call, got %d", modelCalls)
	}
}

func TestEinoCorruptSnapshotFailsCleanly(t *testing.T) {
	s, _ := testDB(t)
	ctx := context.Background()
	r := submit(t, s, "read", durable.ReadOnly)

	claimed := getClaim(t, s)
	snapshot := sampleSnapshot(t, contextbuilder.Budget{})
	snapshot.Digest = "tampered_digest"
	claimed.ContextSnapshot = snapshot

	e := &engine.Engine{
		Store: s,
		Build: func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			t.Fatal("must not build model for corrupt snapshot")
			return nil, nil, nil
		},
	}

	if err := e.Execute(ctx, claimed); err != nil {
		t.Fatal(err)
	}

	done, err := s.Get(ctx, "owner", r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != durable.Failed {
		t.Fatalf("expected run status Failed, got %s", done.Status)
	}
	if !strings.Contains(done.Error, "snapshot") {
		t.Fatalf("expected error to mention snapshot, got: %s", done.Error)
	}
}

package engine_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestInvalidArgumentsReturnToModelWithoutMutation(t *testing.T) {
	s, _ := testDB(t)
	recorder := recordWorkerSpans(t)
	ctx := context.Background()
	r := submit(t, s, "edit_file", durable.Unsafe)
	validate, err := engine.CompileArguments(
		&schema.ToolInfo{
			Name: "edit_file",
			ParamsOneOf: schema.NewParamsOneOfByParams(
				map[string]*schema.ParameterInfo{"path": {Type: schema.String, Required: true}},
			),
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	modelCalls, mutations := 0, 0
	var executedStep string
	e := engine.Engine{
		Store: s,
		Build: func(context.Context, *durable.Store, durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			llm := &fakeModel{
				generate: func(_ context.Context, in []*schema.Message) (*schema.Message, error) {
					modelCalls++
					if modelCalls == 1 {
						return toolReply("edit_file"), nil
					}
					if modelCalls == 2 {
						if !strings.Contains(in[len(in)-1].Content, "INVALID_TOOL_INPUT") {
							t.Fatalf(
								"missing correction feedback: %s",
								in[len(in)-1].Content,
							)
						}
						msg := toolReply("edit_file")
						msg.ToolCalls[0].Function.Arguments = `{"path":"calc.py"}`
						return msg, nil
					}
					return schema.AssistantMessage("done", nil), nil
				},
			}
			return llm, map[string]engine.Binding{
				"edit_file": {
					Policy:   durable.Unsafe,
					Validate: validate,
					Tool: &fakeTool{
						name: "edit_file",
						invoke: func(ctx context.Context, _ string) (string, error) {
							mutations++
							executedStep = strings.TrimPrefix(
								engine.OperationID(ctx),
								r.ID+":",
							)
							return "edited", nil
						},
					},
				},
			}, nil
		},
	}
	claimed, err := s.Claim(ctx, "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err = e.Execute(ctx, claimed); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, "owner", r.ID)
	if err != nil || got.Status != durable.Completed || modelCalls != 3 || mutations != 1 {
		t.Fatalf("status=%s model=%d mutations=%d err=%v", got.Status, modelCalls, mutations, err)
	}
	toolSpans := 0
	for _, span := range recorder.Ended() {
		if span.Name() != "worker.tool.call" {
			continue
		}
		toolSpans++
		if spanAttr(span, "tool.name").AsString() != "edit_file" ||
			executedStep == "" || spanAttr(span, "step.id").AsString() != executedStep ||
			spanAttr(span, "step.replayed").AsBool() {
			t.Fatalf("expected a span for the valid edit only, got %v", span.Attributes())
		}
	}
	if toolSpans != 1 {
		t.Fatalf("exported %d tool spans for one valid invocation", toolSpans)
	}
}

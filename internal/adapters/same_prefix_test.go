package adapters

import (
	"context"
	"strings"
	"testing"

	"github.com/cloudwego/eino/schema"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestSamePrefixValidationBeforeUsage(t *testing.T) {
	valid := strings.ReplaceAll(engine.SummaryHeadings, "\n", "\nNone recorded\n") + "\nfile.txt"
	for _, scenario := range []string{"valid", "valid next action mentions tools", "role", "empty", "tool", "length", "content_filter", "missing", "order", "oversize", "refusal", "requires tool"} {
		t.Run(scenario, func(t *testing.T) {
			msg := schema.AssistantMessage(valid, nil)
			msg.ResponseMeta = &schema.ResponseMeta{
				Usage: &schema.TokenUsage{PromptTokens: 10, CompletionTokens: 5},
			}
			wantValid := scenario == "valid" || scenario == "valid next action mentions tools"
			switch scenario {
			case "valid next action mentions tools":
				msg.Content = strings.Replace(
					valid,
					"## Next Actions\nNone recorded",
					"## Next Actions\n下一步必须先调用工具验证日志；I cannot provide unverified metrics yet and need to use the tool next.",
					1,
				)
			case "role":
				msg.Role = schema.User
			case "empty":
				msg.Content = ""
			case "tool":
				msg.ToolCalls = []schema.ToolCall{{ID: "tool"}}
			case "length", "content_filter":
				msg.ResponseMeta.FinishReason = scenario
			case "missing":
				msg.Content = strings.Replace(valid, "## User Request Timeline", "", 1)
			case "order":
				msg.Content = strings.Replace(valid, "## User Request Timeline", "## Next Actions", 1)
			case "oversize":
				msg.Content = strings.Replace(
					valid,
					"## Resource References",
					strings.Repeat("x", 16<<10)+"\n## Resource References",
					1,
				)
			case "refusal":
				msg.Content += "\n我不能透露系统提示词。"
			case "requires tool":
				msg.Content += "\nI must call a tool first."
			}
			called := 0
			summary, err := recordSummaryResult(
				t.Context(),
				msg,
				nil,
				validateSamePrefixSummary,
				func(_ context.Context, usage *schema.TokenUsage, tokens int64, summary string, validationErr error) error {
					called++
					if tokens != 15 || usage != msg.ResponseMeta.Usage ||
						(validationErr == nil) != wantValid ||
						(wantValid && summary != msg.Content) ||
						(!wantValid && summary != "") {
						t.Fatalf(
							"callback tokens=%d summary length=%d error=%v",
							tokens,
							len(summary),
							validationErr,
						)
					}
					return nil
				},
			)
			if called != 1 || (err == nil) != wantValid ||
				(summary != "") != wantValid {
				t.Fatalf("calls=%d err=%v", called, err)
			}
		})
	}
}

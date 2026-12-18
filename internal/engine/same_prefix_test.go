package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/schema"
)

type gateSummarizer struct{ Summarizer }

func (gateSummarizer) SummarizeSamePrefix(context.Context, SamePrefixSummaryInput) (string, error) {
	panic("admission must not dispatch")
}

func TestSamePrefixAdmission(t *testing.T) {
	counter, err := contextbuilder.ResolveCounter(contextbuilder.CJKWeightedCounterVersion)
	if err != nil {
		t.Fatal(err)
	}
	rows := []durable.SessionMessage{
		{Seq: 1, Message: durable.Message{Role: "user", Content: "query"}},
		{
			Seq: 2,
			Message: durable.Message{
				Role:      "assistant",
				ToolCalls: []durable.ToolCall{{ID: "a", Name: "lookup"}, {ID: "b", Name: "lookup"}},
			},
		},
		{Seq: 3, Message: durable.Message{Role: "tool", ToolCallID: "a"}},
		{Seq: 4, Message: durable.Message{Role: "tool", ToolCallID: "b"}},
		{Seq: 5, Message: durable.Message{Role: "assistant", ToolCalls: []durable.ToolCall{{ID: "c"}}}},
		{Seq: 6, Message: durable.Message{Role: "tool", ToolCallID: "c"}},
	}
	for _, scenario := range []string{"success", "v4", "disabled", "disabled for run", "no extension", "reactive", "pending", "progress", "memory", "media", "missing", "cursor", "schema", "omitted", "collapsed", "preview", "stub", "drop", "skill", "missing seq", "missing result", "tail", "wrong call", "bytes", "no byte limit", "token limit", "max input tokens only", "output", "anchor", "stale anchor", "exact limit"} {
		t.Run(scenario, func(t *testing.T) {
			s := &execution{
				run:                         &durable.Run{ID: "run"},
				summarizer:                  gateSummarizer{},
				compactionSamePrefixEnabled: true,
			}
			s.state.Steers = []string{"already sent"}
			snapshot := &contextbuilder.Snapshot{
				Policy: contextbuilder.Policy{Version: contextbuilder.PolicyVersionV5},
			}
			tools := []contextbuilder.ToolDefinition{
				{
					Name:        "lookup",
					Description: "stable",
					Parameters:  json.RawMessage(`{"type":"object"}`),
				},
			}
			digest := s.prefixToolsDigest(snapshot, tools)
			messages := []*schema.Message{
				schema.SystemMessage("system"),
				schema.UserMessage("query"),
				schema.AssistantMessage(
					"",
					[]schema.ToolCall{
						{ID: "a", Function: schema.FunctionCall{Name: "lookup"}},
						{ID: "b", Function: schema.FunctionCall{Name: "lookup"}},
					},
				),
				schema.ToolMessage("first", "a"),
				schema.ToolMessage("second", "b"),
				schema.UserMessage("already sent"),
			}
			result := contextbuilder.BuildResult{
				Usage: contextbuilder.Usage{InputBytes: 2000, InputTokens: 500},
			}
			switch scenario {
			case "omitted":
				result.OmittedSources = []contextbuilder.OmittedSource{{}}
			case "collapsed":
				result.CollapsedSources = []contextbuilder.Source{{}}
			case "preview":
				result.LadderPreviewed = 1
			case "stub":
				result.LadderStubbed = 1
			case "drop":
				result.DroppedRounds = 1
			case "wrong call":
				messages[2].ToolCalls[1].ID = "x"
			}
			p := s.capturePrefix(
				durable.ContextProjection{Messages: rows[:4]},
				result,
				messages,
				[]*schema.ToolInfo{{Name: "lookup"}},
				digest,
				4,
				scenario == "skill",
			)
			if p == nil {
				t.Fatal("no prefix")
			}
			messages[2].ToolCalls[0].ID = "changed"
			s.lastDispatched = p
			s.state.Turn = 1
			s.state.Steers = append(s.state.Steers, "new correction")
			projection := durable.ContextProjection{Messages: rows}
			byteTrigger, attempt := int64(8192), 0
			want := false
			switch scenario {
			case "success":
				want = true
			case "v4":
				snapshot.Policy.Version = contextbuilder.PolicyVersionV4
			case "disabled":
				s.compactionSamePrefixEnabled = false
			case "disabled for run":
				s.state.SamePrefixDisabledForRun = true
			case "no extension":
				s.summarizer = nil
			case "reactive":
				attempt = 1
			case "pending":
				s.state.PendingCompaction = &PendingCompaction{}
			case "progress":
				s.state.SummaryProgress = &SummaryProgress{}
			case "memory":
				snapshot.Materials.Memory = []contextbuilder.ContextBlock{{Content: "private"}}
			case "media":
				p.Projected = []contextbuilder.Message{
					{Attachments: []contextbuilder.Attachment{{Kind: "image"}}},
				}
			case "missing":
				s.lastDispatched = nil
			case "cursor":
				projection.FirstKeptSeq = 2
			case "schema":
				tools[0].Parameters = json.RawMessage(`{"type":"string"}`)
				digest = s.prefixToolsDigest(snapshot, tools)
			case "missing seq":
				delete(p.CoveredSeqs, 2)
			case "missing result":
				delete(p.CoveredCallIDs, "b")
			case "tail":
				p.CoveredSeqs[5] = true
			case "bytes":
				byteTrigger = 2100
			case "no byte limit":
				byteTrigger = 0
			case "token limit":
				snapshot.Budget = contextbuilder.Budget{ContextWindow: 4096, MaxInputTokens: 501}
			case "max input tokens only":
				snapshot.Budget = contextbuilder.Budget{MaxInputTokens: 4096}
				byteTrigger = 0
				want = true
			case "output":
				snapshot.Budget = contextbuilder.Budget{ContextWindow: 2200}
			case "anchor", "stale anchor", "exact limit":
				delta, _ := json.Marshal(
					schema.UserMessage(samePrefixPrompt("run", s.state.Steers[1:])),
				)
				window := 500 + counter.Count(","+string(delta)) + 2048
				snapshot.Budget = contextbuilder.Budget{ContextWindow: window, OutputReserve: 2048}
				byteTrigger = 0
				if scenario != "exact limit" {
					s.state.UsageAnchor = &UsageAnchor{
						Turn:                 0,
						EstimatedInputTokens: 500,
						PromptTokens:         1000,
					}
				}
				if scenario == "stale anchor" {
					s.state.UsageAnchor.Turn = -1
				}
				want = scenario != "anchor"
			}
			got := s.samePrefixRequest(snapshot, projection, 4, attempt, digest, byteTrigger, counter)
			if (got != nil) != want {
				t.Fatalf("admitted=%t want %t", got != nil, want)
			}
			if got != nil &&
				(got.PrefixMessages[2].ToolCalls[0].ID != "a" || strings.Contains(got.SummaryPrompt, "already sent") || !strings.Contains(got.SummaryPrompt, "new correction")) {
				t.Fatal("prefix or steering data changed")
			}
		})
	}
}

func TestSamePrefixHTTPRejectionClassification(t *testing.T) {
	for _, tc := range []struct {
		body string
		want int32
	}{
		{body: `{"error":{"message":"Unsupported parameter secret-value","param":"tool_choice"}}`, want: prefixUnsupported},
		{body: `{"error":{"message":"Conversation roles must alternate user/assistant"}}`, want: prefixUnsupported},
		{body: `{"error":{"code":"context_length_exceeded"}}`, want: prefixOverflow},
		{body: `{"error":{"message":"invalid role order"},"choices":[{}],"choices":[]}`, want: 0},
		{body: `{"error":{"message":"invalid role order"},"usage":{"total_tokens":5}}`, want: 0},
		{body: `{"error":{"message":"invalid role order","usage":{"total_tokens":5}}}`, want: 0},
		{body: `{"error":{"message":"invalid role order"},"total_tokens":5}`, want: 0},
		{body: `{"error":{"message":"invalid role order"},"utp":{"output_text":"generated"}}`, want: 0},
		{body: `{"error":{"message":"invalid model"},"echo":"invalid role order"}`, want: 0},
		{body: `invalid role order`, want: 0},
	} {
		ctx, observed := observeModelAttempt(t.Context())
		ObserveHTTP400Body(ctx, []byte(tc.body), "application/json", false)
		if got := observed.http400.Load(); got != tc.want {
			t.Errorf("body=%s got=%d", tc.body, got)
		}
		if tc.want == prefixUnsupported {
			safe := string(
				SanitizedHTTPErrorBody(http.StatusBadRequest, "application/json", []byte(tc.body)),
			)
			if !strings.Contains(safe, "same_prefix_unsupported") ||
				strings.Contains(safe, "secret-value") {
				t.Errorf("unsafe body %s", safe)
			}
		}
	}
}

package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/schema"
	"gorm.io/gorm"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func configureV5Snapshot(t *testing.T, run *durable.Run, configure func(*contextbuilder.Snapshot)) {
	t.Helper()
	if run.ContextSnapshot.PolicyVersion != contextbuilder.PolicyVersionV5 {
		t.Fatalf("unexpected policy %q", run.ContextSnapshot.PolicyVersion)
	}
	var snapshot contextbuilder.Snapshot
	if err := json.Unmarshal(run.ContextSnapshot.Payload, &snapshot); err != nil {
		t.Fatal(err)
	}
	configure(&snapshot)
	envelope, err := contextbuilder.EncodeSnapshot(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	run.ContextSnapshot.Digest, run.ContextSnapshot.Payload = envelope.Digest, envelope.Payload
}

func TestV5WirePrefixAndToolDefinitions(t *testing.T) {
	store, _ := testDB(t)
	store.WithContextPolicyVersion(contextbuilder.PolicyVersionV5)
	t.Setenv("WORKER_ATTACHMENT_TEST_TOKEN", "test")
	aio := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/sandbox" && r.URL.Path != "/v1/file/write" {
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"success":true}`)
	}))
	defer aio.Close()
	type request struct {
		Tools    json.RawMessage   `json:"tools"`
		Messages []json.RawMessage `json:"messages"`
	}
	var requests []request
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		i := len(requests)
		requests = append(requests, req)
		var calls []schema.ToolCall
		switch i {
		case 0:
			calls = []schema.ToolCall{subAgentReplyCall(durable.ListHistoryMessagesToolName, "{}")}
		case 2, 3, 4, 5:
			args := fmt.Sprintf(`{"file_path":"file-%d.txt","content":"ok"}`, i)
			calls = []schema.ToolCall{subAgentReplyCall("write_file", args)}
		}
		message := schema.AssistantMessage("done", nil)
		reason := "stop"
		if len(calls) != 0 {
			message = schema.AssistantMessage("", calls)
			reason = "tool_calls"
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{
			"id": "completion", "usage": json.RawMessage(modelStreamUsage),
			"choices": []map[string]any{{"index": 0, "finish_reason": reason, "message": message}},
		}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	config := durable.AgentConfig{
		Model:    subAgentModelSpec("files", server.URL),
		MaxTurns: 8,
		Toolsets: []string{"filesystem"},
	}
	id, _ := createPublishedAgentFixture(t, store, "owner", "files", config)
	worker := &engine.Engine{Store: store, Build: adapters.Build}
	for _, query := range []string{"first query", "second query"} {
		run := attachmentApplication(t, store, config, id, query, workspaceBinding("AIO", aio.URL))
		claim := claimSubAgentRun(t, store, run.ID)
		claim.Spec.Skills = []durable.SkillSnapshot{{Name: "review", EntryPath: "SKILL.md"}}
		configureV5Snapshot(t, claim, func(snapshot *contextbuilder.Snapshot) {
			snapshot.Materials.SystemInstruction = "fixed system"
			snapshot.Materials.Skills = []contextbuilder.SkillSummary{
				{Name: "review", Description: "Review files", EntryPath: "SKILL.md"},
			}
			snapshot.Materials.FileIndex = []contextbuilder.FileIndexEntry{
				{URI: "/seed", Source: "workspace", Action: "written"},
			}
		})
		if done := executeSubAgentRun(
			t,
			worker,
			claim,
		); done.Status != durable.Completed ||
			done.FirstKeptSeq != 0 {
			t.Fatalf("status=%s error=%s cursor=%d", done.Status, done.Error, done.FirstKeptSeq)
		}
	}
	server.Close()
	if len(requests) != 7 {
		t.Fatalf("requests=%d", len(requests))
	}
	first, second := requests[0].Messages, requests[2].Messages
	if len(first) != 4 || len(second) <= len(first) || !bytes.Contains(first[0], []byte("fixed system")) ||
		!bytes.Contains(first[1], []byte("review")) || !bytes.Contains(first[2], []byte("[Turn context]")) ||
		!bytes.Contains(
			second[2],
			[]byte("first query"),
		) || !bytes.Contains(second[len(second)-2], []byte("/seed")) ||
		!reflect.DeepEqual(first[:2], second[:2]) {
		t.Fatalf("unexpected cross-run prefix: %s / %s", first, second)
	}
	for _, name := range []string{"load_skill", "write_file", durable.ReadStepResultToolName, durable.ListHistoryMessagesToolName} {
		if !bytes.Contains(requests[0].Tools, []byte(`"name":"`+name+`"`)) {
			t.Fatalf("missing tool %s", name)
		}
	}
	for i, req := range requests {
		if !bytes.Equal(req.Tools, requests[0].Tools) {
			t.Fatalf("tool definitions changed at request %d", i)
		}
		if i == 0 || i == 2 {
			continue
		}
		prev := requests[i-1].Messages
		if len(req.Messages) != len(prev)+2 || !reflect.DeepEqual(prev, req.Messages[:len(prev)]) {
			t.Fatalf("request %d rewrote its prefix: %s / %s", i, prev, req.Messages)
		}
		var tool struct{ Role, Content string }
		if err := json.Unmarshal(req.Messages[len(prev)+1], &tool); err != nil || tool.Role != "tool" {
			t.Fatalf("request %d last message=%+v err=%v", i, tool, err)
		}
		if i == 1 {
			var page struct {
				Items []json.RawMessage `json:"items"`
			}
			if err := json.Unmarshal(
				[]byte(tool.Content),
				&page,
			); err != nil || len(page.Items) != 0 ||
				!strings.Contains(tool.Content, `"items"`) {
				t.Fatalf("first history page=%s", tool.Content)
			}
			continue
		}
		want := fmt.Sprintf(
			"\n"+`[workspace/accessible] written "file-%d.txt" "/workspace/project/file-%d.txt"`,
			i-1,
			i-1,
		)
		if !strings.HasSuffix(tool.Content, want) ||
			strings.Count(tool.Content, "[workspace/accessible]") != 1 {
			t.Fatalf("request %d tool result=%q want suffix=%q", i, tool.Content, want)
		}
	}
}

// Record the same paired decision and tool rows used by the model boundary.
func addV5Batch(
	t *testing.T,
	store *durable.Store,
	run *durable.Run,
	messages []*schema.Message,
	result string,
	names ...string,
) []*schema.Message {
	t.Helper()
	ctx, lease := t.Context(), run.Lease()
	decision := durable.Message{Role: "assistant"}
	var calls []schema.ToolCall
	for _, name := range names {
		decision.ToolCalls = append(
			decision.ToolCalls,
			durable.ToolCall{ID: name, Name: "lookup", Arguments: "{}"},
		)
		calls = append(
			calls,
			schema.ToolCall{ID: name, Function: schema.FunctionCall{Name: "lookup", Arguments: "{}"}},
		)
	}
	if err := store.RecordDecision(ctx, lease, run.State, decision); err != nil {
		t.Fatal(err)
	}
	messages = append(messages, schema.AssistantMessage("", calls))
	for _, name := range names {
		if _, err := store.BeginStep(
			ctx,
			lease,
			durable.StepIntent{ID: name, Policy: durable.ReadOnly},
		); err != nil {
			t.Fatal(err)
		}
		files := []durable.FileArtifact{{Path: "/" + name, Name: name, Action: "written"}}
		if err := store.FinishStepWithArtifacts(ctx, lease, name, result, files, run.State); err != nil {
			t.Fatal(err)
		}
		messages = append(messages, schema.ToolMessage(result, name))
	}
	return messages
}

func TestV5SingleBatchPressureAndFullCut(t *testing.T) {
	for _, mode := range []string{"proactive", "hard limit", "reactive"} {
		t.Run(mode, func(t *testing.T) {
			store, _ := testDB(t)
			store.WithContextPolicyVersion(contextbuilder.PolicyVersionV5)
			run := claimSubAgentRun(t, store, submit(t, store, "lookup", durable.ReadOnly).ID)
			if mode == "hard limit" {
				run.Spec.Attachments = []durable.Attachment{imageAttachment("source.png")}
			}
			input := []*schema.Message{schema.UserMessage(run.Spec.Query)}
			body := strings.Repeat("evidence", 800)
			input = addV5Batch(t, store, run, input, body, "a", "b")
			summaries := 0
			worker := &engine.Engine{
				Store:                           store,
				CompactionProactiveThresholdPct: 95,
				Summarizer: summaryFunc(
					func(ctx context.Context, req engine.SummaryInput) (string, error) {
						summaries++
						return "summary", chargeSummary(ctx, req, "summary")
					},
				),
			}
			initial, full, err := engine.PrepareProjectionForTest(t, worker, run, input, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			var attempt int
			var target int64
			limit := full.InputBytes * 100 / 96
			switch mode {
			case "hard limit":
				limit = 5600 // even a preview and the untouched newest result cannot fit
			case "reactive":
				attempt, target = 1, 2500
			}
			configureV5Snapshot(t, run, func(snapshot *contextbuilder.Snapshot) {
				snapshot.Budget.MaxInputBytes = limit
			})
			out, info, err := engine.PrepareProjectionForTest(t, worker, run, input, attempt, target)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "proactive" {
				if !reflect.DeepEqual(out, initial) || summaries != 0 || info.LadderPreviewed != 0 ||
					info.DroppedRounds != 0 ||
					run.FirstKeptSeq != 0 {
					t.Fatalf(
						"no-progress request changed: info=%+v summaries=%d cursor=%d",
						info,
						summaries,
						run.FirstKeptSeq,
					)
				}
				// Repeating the same request with the breaker open must allow the ladder.
				run.State = json.RawMessage(`{"version":3,"summaryConsecutiveFailures":3}`)
				_, degraded, err := engine.PrepareProjectionForTest(t, worker, run, input, 0, 0)
				if err != nil || !degraded.SummaryBreakerOpen || degraded.LadderPreviewed == 0 ||
					summaries != 0 {
					t.Fatalf("breaker fallback=%+v summaries=%d error=%v", degraded, summaries, err)
				}
				return
			}
			projection, err := store.CompactionContext(t.Context(), run.Lease())
			if err != nil || projection.FirstKeptSeq == 0 || len(projection.Messages) != 0 ||
				summaries == 0 ||
				!containsMessage(out, "[Pinned label=\"query\"]\n"+run.Spec.Query) ||
				containsMessage(out, body) {
				t.Fatalf("full cut=%+v error=%v messages=%v", projection, err, out)
			}
			if mode == "hard limit" && !containsMessage(out, "source.png") {
				t.Fatal("empty tail lost original attachment")
			}
			for _, message := range out {
				if message.Content == run.Spec.Query {
					t.Fatal("empty tail synthesized a second query")
				}
			}
			// Read back the state committed alongside the new cursor before appending a batch.
			saved, _, _ := compressionResult(t, store, run)
			saved.Spec.Attachments = run.Spec.Attachments
			input = addV5Batch(t, store, saved, input, "small", "next")
			next, _, err := engine.PrepareProjectionForTest(t, worker, saved, input, 0, 0)
			if err != nil || len(next) != len(out)+2 || !reflect.DeepEqual(out, next[:len(out)]) {
				t.Fatalf("query prefix moved after empty tail: %v -> %v error=%v", out, next, err)
			}
		})
	}
}

func TestV5CompactedArtifactsAfterTakeover(t *testing.T) {
	store, _ := testDB(t)
	store.WithContextPolicyVersion(contextbuilder.PolicyVersionV5)
	run := claimSubAgentRun(t, store, submit(t, store, "lookup", durable.ReadOnly).ID)
	messages := []*schema.Message{schema.UserMessage(run.Spec.Query)}
	firstResult := strings.Repeat("one", 1000)
	messages = addV5Batch(t, store, run, messages, firstResult, "head.txt")
	messages = addV5Batch(t, store, run, messages, "two", "tail.txt")
	summaries := 0
	worker := &engine.Engine{
		Store: store,
		Summarizer: summaryFunc(func(ctx context.Context, req engine.SummaryInput) (string, error) {
			summaries++
			if len(req.Messages) != 2 || req.Messages[1].Content != firstResult {
				t.Errorf("summary head=%+v", req.Messages)
			}
			return "summary", chargeSummary(ctx, req, "summary")
		}),
	}
	// Interrupt only the cursor update, after the generation and paid progress have been saved.
	stop := errors.New("stop before CompactRun")
	updates := store.DB().Callback().Update()
	if err := updates.Before("gorm:update").Register("test:stop_compaction", func(db *gorm.DB) {
		if values, ok := db.Statement.Dest.(map[string]any); ok && values["first_kept_seq"] != nil {
			db.AddError(stop)
		}
	}); err != nil {
		t.Fatal(err)
	}
	_, _, err := engine.PrepareProjectionForTest(t, worker, run, messages, 0, 1500)
	if !errors.Is(err, stop) {
		t.Fatalf("expected stopped cursor update, got %v", err)
	}
	if err := updates.Remove("test:stop_compaction"); err != nil {
		t.Fatal(err)
	}
	run = expireSubAgentLease(t, store, run)
	var saved engine.State
	if err := json.Unmarshal(
		run.State,
		&saved,
	); err != nil || run.FirstKeptSeq != 0 || len(saved.CompactedArtifacts) != 1 ||
		len(saved.CompactedArtifacts[0].Files) != 1 ||
		saved.CompactedArtifacts[0].Files[0].URI != "/head.txt" {
		t.Fatalf("pending index=%+v cursor=%d error=%v", saved.CompactedArtifacts, run.FirstKeptSeq, err)
	}
	before, _, err := engine.PrepareProjectionForTest(t, worker, run, messages, 0, 0)
	if err != nil || containsMessage(before, "[Turn context]") || len(before) < 5 ||
		!strings.Contains(
			before[len(before)-3].Content,
			"/head.txt",
		) || !strings.Contains(before[len(before)-1].Content, "/tail.txt") {
		t.Fatalf("old projection=%v error=%v", before, err)
	}
	after, _, err := engine.PrepareProjectionForTest(t, worker, run, messages, 0, 1500)
	if err != nil || summaries != 1 || run.FirstKeptSeq != saved.CompactedArtifacts[0].FirstKeptSeq ||
		len(after) < 4 {
		t.Fatalf("new projection=%v calls=%d cursor=%d error=%v", after, summaries, run.FirstKeptSeq, err)
	}
	index := after[len(after)-3].Content
	if !strings.Contains(index, "[Turn context]") || !strings.Contains(index, "/head.txt") ||
		strings.Contains(index, "/tail.txt") ||
		!strings.Contains(after[len(after)-1].Content, "/tail.txt") ||
		after[len(after)-1].Role != schema.Tool {
		t.Fatalf("incorrect index/tail: %v", after)
	}
}

func TestV5ProactiveSoftTargetPreservesMemoryAndTurnContextUnderHardLimit(t *testing.T) {
	memBlock := contextbuilder.ContextBlock{
		Source:   contextbuilder.Source{Kind: contextbuilder.SourceMemory, ID: "mem-1"},
		Content:  "Remember the production invariant.",
		Priority: 2,
	}
	seedFiles := []contextbuilder.FileIndexEntry{
		{URI: "/workspace/spec.md", Name: "spec.md", Source: "workspace", Action: "written", Accessible: true},
		{
			URI:        "/workspace/notes.md",
			Name:       "notes.md",
			Source:     "workspace",
			Action:     "written",
			Accessible: true,
		},
	}

	t.Run("no progress preserves memory and files intact", func(t *testing.T) {
		store, _ := testDB(t)
		store.WithContextPolicyVersion(contextbuilder.PolicyVersionV5)
		run := claimSubAgentRun(t, store, submit(t, store, "lookup", durable.ReadOnly).ID)
		configureV5Snapshot(t, run, func(snapshot *contextbuilder.Snapshot) {
			snapshot.MemoryMode = contextbuilder.MemoryRecall
			snapshot.Materials.Memory = []contextbuilder.ContextBlock{memBlock}
			snapshot.Materials.FileIndex = seedFiles
		})
		input := []*schema.Message{schema.UserMessage(run.Spec.Query)}
		input = addV5Batch(t, store, run, input, strings.Repeat("payload", 600), "only")
		worker := &engine.Engine{
			Store: store,
			Summarizer: summaryFunc(func(ctx context.Context, req engine.SummaryInput) (string, error) {
				return "summary", chargeSummary(ctx, req, "summary")
			}),
		}
		initial, full, err := engine.PrepareProjectionForTest(t, worker, run, input, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		// Put total in the 85% pressure band (over 80% proactive trigger, well under 100% hard limit).
		configureV5Snapshot(t, run, func(snapshot *contextbuilder.Snapshot) {
			snapshot.Budget.MaxInputBytes = full.InputBytes * 100 / 85
		})
		got, info, err := engine.PrepareProjectionForTest(t, worker, run, input, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, initial) || len(info.OmittedSources) != 0 || info.LadderPreviewed != 0 {
			t.Fatalf("no-progress proactive turn dropped context or mutated prefix: info=%+v", info)
		}
	})

	t.Run("compacted batch still above 50pct soft target keeps memory and files", func(t *testing.T) {
		store, _ := testDB(t)
		store.WithContextPolicyVersion(contextbuilder.PolicyVersionV5)
		run := claimSubAgentRun(t, store, submit(t, store, "lookup", durable.ReadOnly).ID)
		configureV5Snapshot(t, run, func(snapshot *contextbuilder.Snapshot) {
			snapshot.MemoryMode = contextbuilder.MemoryRecall
			snapshot.Materials.Memory = []contextbuilder.ContextBlock{memBlock}
			snapshot.Materials.FileIndex = seedFiles
		})
		input := []*schema.Message{schema.UserMessage(run.Spec.Query)}
		input = addV5Batch(t, store, run, input, strings.Repeat("head", 500), "early")
		input = addV5Batch(t, store, run, input, strings.Repeat("tail", 1200), "recent")
		summaries := 0
		worker := &engine.Engine{
			Store: store,
			Summarizer: summaryFunc(func(ctx context.Context, req engine.SummaryInput) (string, error) {
				summaries++
				return "compact summary", chargeSummary(ctx, req, "compact summary")
			}),
		}
		_, full, err := engine.PrepareProjectionForTest(t, worker, run, input, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		// Hard limit ~110% of full so after compacting the smaller early batch, the kept recent
		// batch (~65% of hard limit) stays above the 50% soft target while fitting under the hard limit.
		configureV5Snapshot(t, run, func(snapshot *contextbuilder.Snapshot) {
			snapshot.Budget.MaxInputBytes = full.InputBytes * 100 / 88
		})
		got, info, err := engine.PrepareProjectionForTest(t, worker, run, input, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if summaries != 1 || len(info.OmittedSources) != 0 || info.LadderPreviewed != 0 {
			t.Fatalf(
				"expected single compaction with intact memory/files, summaries=%d info=%+v",
				summaries,
				info,
			)
		}
		if !containsMessage(got, memBlock.Content) || !containsMessage(got, "/workspace/spec.md") ||
			!containsMessage(got, "/workspace/notes.md") {
			t.Fatalf("TurnContext lost memory or files under hard limit: %v", got)
		}
	})

	t.Run("soft summary failure below breaker keeps prefix intact under hard limit", func(t *testing.T) {
		store, _ := testDB(t)
		store.WithContextPolicyVersion(contextbuilder.PolicyVersionV5)
		run := claimSubAgentRun(t, store, submit(t, store, "lookup", durable.ReadOnly).ID)
		configureV5Snapshot(t, run, func(snapshot *contextbuilder.Snapshot) {
			snapshot.MemoryMode = contextbuilder.MemoryRecall
			snapshot.Materials.Memory = []contextbuilder.ContextBlock{memBlock}
			snapshot.Materials.FileIndex = seedFiles
		})
		input := []*schema.Message{schema.UserMessage(run.Spec.Query)}
		input = addV5Batch(t, store, run, input, strings.Repeat("head", 500), "early")
		input = addV5Batch(t, store, run, input, strings.Repeat("tail", 500), "recent")
		summaries := 0
		worker := &engine.Engine{
			Store: store,
			Summarizer: summaryFunc(func(ctx context.Context, req engine.SummaryInput) (string, error) {
				summaries++
				if err := chargeSummary(ctx, req, ""); err != nil {
					return "", err
				}
				return "", errors.New("summarizer returned an unstructured or too short summary")
			}),
		}
		initial, full, err := engine.PrepareProjectionForTest(t, worker, run, input, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		configureV5Snapshot(t, run, func(snapshot *contextbuilder.Snapshot) {
			snapshot.Budget.MaxInputBytes = full.InputBytes * 100 / 85
		})
		got, info, err := engine.PrepareProjectionForTest(t, worker, run, input, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if summaries != 1 || info.SummaryBreakerOpen || len(info.OmittedSources) != 0 ||
			info.LadderPreviewed != 0 ||
			!reflect.DeepEqual(got, initial) {
			t.Fatalf(
				"soft summary failure below breaker should keep prefix intact: summaries=%d info=%+v",
				summaries,
				info,
			)
		}
	})
}

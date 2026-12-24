package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/memory"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/cloudwego/eino/schema"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

const memoryArguments = `{"scope_kind":"OwnerPrivate","kind":"Preference","subject_key":"report-locale","summary":"Reports use Chinese","body":{"locale":"zh-CN"},"task_tags":["reporting"],"tool_names":["write_file"],"target_entry_id":"existing","base_revision":3,"rationale":"Update the recalled preference"}`

func memoryToolReply(arguments string) subAgentModelReply {
	return subAgentModelReply{calls: []schema.ToolCall{subAgentReplyCall(durable.ProposeMemoryToolName, arguments)}}
}

func submitMemoryToolRun(t *testing.T, store *durable.Store, modelURL string) *durable.Run {
	t.Helper()
	_, run := submitChatFixture(t, store, "owner", "memory tools", durable.AgentConfig{
		Model: subAgentModelSpec("memory", modelURL), MaxTurns: 4, Toolsets: []string{durable.ToolsetMemory},
	}, "remember my report locale", time.Hour, 4)
	return run
}

func memoryProposerHTTP(t *testing.T, handler http.HandlerFunc) engine.HTTPMemoryProposer {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := sdk.NewClient(server.URL, "test-worker", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return engine.HTTPMemoryProposer{Client: client}
}

func TestMemoryProposalReplaysStartedStepWithServerStatus(t *testing.T) {
	store, _ := testDB(t)
	modelURL, modelCalls := subAgentModelServer(t, func(turn int, request subAgentModelRequest) subAgentModelReply {
		if len(request.Tools) != 3 || !request.hasTool(durable.ProposeMemoryToolName) ||
			!request.hasTool(
				durable.ReadStepResultToolName,
			) || !request.hasTool(durable.ListHistoryMessagesToolName) {
			t.Errorf("memory-only run tools: %+v", request.Tools)
		}
		if turn == 1 {
			return memoryToolReply(memoryArguments)
		}
		var receipt memory.WorkerProposalReceipt
		results := request.toolResults()
		if len(results) != 1 || json.Unmarshal([]byte(results[0]), &receipt) != nil ||
			receipt.ID != "proposal-one" || receipt.Status != memory.ProposalApproved || receipt.ScopeKind != memory.ScopeOwnerPrivate {
			t.Errorf("resumed model received %q", results)
		}
		return subAgentModelReply{content: "proposal receipt processed"}
	})
	run := submitMemoryToolRun(t, store, modelURL)
	first := claimSubAgentRun(t, store, run.ID)
	if first.Spec.Filesystem != nil {
		t.Fatal("test must run with memory as the only configured toolset and no filesystem")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	proposer := memoryProposerHTTP(t, func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		wantPath := "/internal/v1/worker/runs/" + run.ID + "/memory-proposals"
		if r.Method != http.MethodPost || r.URL.Path != wantPath ||
			r.Header.Get("Authorization") != "Bearer test-worker" {
			t.Errorf("unexpected SDK request: %s %s", r.Method, r.URL.Path)
		}
		var req sdk.CreateWorkerMemoryProposalRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("request decode: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Verify the step has already started under the real PostgreSQL lease.
		var persisted struct {
			Status    string
			Policy    durable.Policy
			InputHash string
			WorkerID  string
			Epoch     int64
		}
		err := store.DB().WithContext(r.Context()).Table("durable_step AS step").
			Select("step.status, step.policy, step.input_hash, run.worker_id, run.epoch").
			Joins("JOIN durable_run AS run ON run.id = step.run_id").
			Where("step.run_id = ? AND step.step_id = ?", run.ID, req.StepID).
			Take(&persisted).Error
		if err != nil || req.StepID != "turn_1_tool_0" || persisted.Status != "Started" ||
			persisted.Policy != durable.Idempotent ||
			persisted.InputHash != durable.Hash(
				[]byte(durable.ProposeMemoryToolName+"\x00"+memoryArguments),
			) ||
			req.WorkerID != persisted.WorkerID ||
			req.Epoch != persisted.Epoch || req.Epoch != first.Epoch+int64(call-1) {
			t.Errorf("step=%q epoch=%d persisted=%+v err=%v", req.StepID, req.Epoch, persisted, err)
		}
		var message json.RawMessage
		err = store.DB().WithContext(r.Context()).Table("agent_message").Select("message").
			Where("run_id = ? AND kind = 'Assistant'", run.ID).Row().Scan(&message)
		var decision durable.Message
		if err != nil || json.Unmarshal(message, &decision) != nil || len(decision.ToolCalls) != 1 ||
			decision.ToolCalls[0].ID != req.StepID || decision.ToolCalls[0].Name != durable.ProposeMemoryToolName ||
			decision.ToolCalls[0].Arguments != memoryArguments {
			t.Errorf("worker proposal doesn't match the frozen decision: %s, %v", message, err)
		}
		if req.ScopeKind != memory.ScopeOwnerPrivate || req.Document.Kind != memory.KindPreference ||
			req.Document.Scope != (memory.Scope{}) || req.Document.AgentID != "" || req.Document.OutputVisibility != "" ||
			req.Document.SubjectKey != "report-locale" || req.Document.Summary != "Reports use Chinese" ||
			string(req.Document.Body) != `{"locale":"zh-CN"}` ||
			!slices.Equal(req.Document.Conditions.TaskTags, []string{"reporting"}) ||
			!slices.Equal(req.Document.Conditions.ToolNames, []string{"write_file"}) ||
			req.TargetEntryID != "existing" || req.BaseRevision != 3 || req.Rationale != "Update the recalled preference" {
			t.Errorf("worker proposal fields: %+v", req)
		}
		if call == 1 {
			// The mock control plane accepted the proposal. Interrupt before its
			// receipt can reach the worker and simulate approval before takeover.
			cancel()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(
			[]byte(
				`{"id":"proposal-one","status":"Approved","scopeKind":"OwnerPrivate","internal":"server-only field"}`,
			),
		)
	})
	worker := &engine.Engine{Store: store, Build: adapters.Build, MemoryProposer: proposer}
	if err := worker.Execute(ctx, first); !errors.Is(err, context.Canceled) {
		t.Fatalf("first worker returned %v", err)
	}
	done := executeSubAgentRun(t, worker, expireSubAgentLease(t, store, first))
	result, policy := integrationMCPStep(t, store, run.ID, "turn_1_tool_0")
	if done.Status != durable.Completed || done.Output != "proposal receipt processed" ||
		calls.Load() != 2 || modelCalls.Load() != 2 || policy != durable.Idempotent ||
		result != `{"id":"proposal-one","status":"Approved","scopeKind":"OwnerPrivate"}` {
		t.Fatalf("status=%s error=%q HTTP=%d model=%d policy=%s result=%s", done.Status, done.Error,
			calls.Load(), modelCalls.Load(), policy, result)
	}
}

func TestMemoryProposalHTTPRejectionAndLeaseLoss(t *testing.T) {
	const echoed = "sk-test-0123456789abcdefghij"
	for _, tc := range []struct {
		name, code, feedback string
		status               int
	}{
		{name: "sensitive content", status: 400, code: "InvalidParameter", feedback: "disallowed sensitive information"},
		{name: "forbidden scope", status: 403, code: "Forbidden", feedback: "not allowed for this scope"},
		{name: "conflict", status: 409, code: "Conflict", feedback: "conflicts with existing state"},
		{name: "lost lease", status: 409, code: "LeaseLost"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			var proposals atomic.Int32
			proposer := memoryProposerHTTP(t, func(w http.ResponseWriter, r *http.Request) {
				proposals.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": tc.code, "message": echoed})
			})
			modelURL, modelCalls := subAgentModelServer(
				t,
				func(turn int, request subAgentModelRequest) subAgentModelReply {
					if turn == 1 {
						return memoryToolReply(
							strings.Replace(
								memoryArguments,
								"Update the recalled preference",
								echoed,
								1,
							),
						)
					}
					results := request.toolResults()
					if len(results) != 1 || !strings.Contains(results[0], "INVALID_TOOL_INPUT") ||
						!strings.Contains(
							results[0],
							tc.feedback,
						) || strings.Contains(results[0], echoed) {
						t.Errorf("unsafe or unclear feedback: %q", results)
					}
					return subAgentModelReply{content: "handled"}
				},
			)
			run := submitMemoryToolRun(t, store, modelURL)
			worker := &engine.Engine{Store: store, Build: adapters.Build, MemoryProposer: proposer}
			err := worker.Execute(t.Context(), claimSubAgentRun(t, store, run.ID))
			done := loadSubAgentRun(t, store, run.ID)
			if proposals.Load() != 1 {
				t.Fatalf("control plane sent %d requests", proposals.Load())
			}
			if tc.code == "LeaseLost" {
				if !errors.Is(err, durable.ErrLeaseLost) || modelCalls.Load() != 1 ||
					done.Status != durable.Running {
					t.Fatalf(
						"execution continued after lease loss: status=%s calls=%d err=%v",
						done.Status,
						modelCalls.Load(),
						err,
					)
				}
				return
			}
			if err != nil || modelCalls.Load() != 2 || done.Status != durable.Completed ||
				done.Output != "handled" {
				t.Fatalf(
					"status=%s error=%q calls=%d err=%v",
					done.Status,
					done.Error,
					modelCalls.Load(),
					err,
				)
			}
		})
	}
}

func TestMemoryToolsetChildAndMissingProposer(t *testing.T) {
	store, _ := testDB(t)
	modelURL, calls := subAgentModelServer(t, func(_ int, request subAgentModelRequest) subAgentModelReply {
		if request.hasTool(durable.ProposeMemoryToolName) {
			t.Error("child run received the memory proposal tool")
		}
		return subAgentModelReply{content: "child done"}
	})
	worker := &engine.Engine{Store: store, Build: adapters.Build}
	root := submitMemoryToolRun(t, store, modelURL)
	done := executeSubAgentRun(t, worker, claimSubAgentRun(t, store, root.ID))
	if done.Status != durable.Failed ||
		!strings.Contains(done.Error, "memory toolset requires control-plane memory proposer") ||
		calls.Load() != 0 {
		t.Fatalf("missing proposer: status=%s error=%q calls=%d", done.Status, done.Error, calls.Load())
	}
	child := submitMemoryToolRun(t, store, modelURL)
	claim := claimSubAgentRun(t, store, child.ID)
	// The API rejects new subagent configurations with this toolset. Simulate
	// a frozen child claim containing it to exercise the worker-side guard.
	claim.ParentRunID = root.ID
	worker.MemoryProposer = memoryProposerHTTP(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("child run reached the control plane memory route")
		w.WriteHeader(http.StatusForbidden)
	})
	done = executeSubAgentRun(t, worker, claim)
	if done.Status != durable.Completed || done.Output != "child done" || calls.Load() != 1 {
		t.Fatalf("child status=%s error=%q calls=%d", done.Status, done.Error, calls.Load())
	}
}

func TestMemoryToolsetRejectsDuplicate(t *testing.T) {
	_, _, err := adapters.Build(
		t.Context(),
		nil,
		durable.Spec{Toolsets: []string{durable.ToolsetMemory, durable.ToolsetMemory}},
	)
	if err == nil || !strings.Contains(err.Error(), `duplicate toolset "memory"`) {
		t.Fatalf("duplicate memory toolset: %v", err)
	}
}

func TestMemoryProposalLocalFeedbackRedactsUnknownKeysAndChecksUTF8Bytes(t *testing.T) {
	const secret = "sk-secret-key-name-1234567890"
	store, _ := testDB(t)
	proposer := memoryProposerHTTP(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("invalid memory arguments reached the control plane")
		w.WriteHeader(http.StatusBadRequest)
	})
	url, calls := subAgentModelServer(t, func(turn int, req subAgentModelRequest) subAgentModelReply {
		switch turn {
		case 1:
			return memoryToolReply(
				strings.TrimSuffix(memoryArguments, "}") + `,"` + secret + `":"unknown"}`,
			)
		case 2:
			results := req.toolResults()
			if len(results) != 1 || !strings.Contains(results[0], "invalid memory proposal arguments") ||
				strings.Contains(results[0], secret) {
				t.Errorf("unknown property feedback: %q", results)
			}
			return memoryToolReply(
				strings.Replace(memoryArguments, "Reports use Chinese", strings.Repeat("界", 100), 1),
			)
		default:
			results := req.toolResults()
			if len(results) != 2 ||
				!strings.Contains(results[1], "summary must be at most 200 UTF-8 bytes") ||
				strings.Contains(results[1], "界") {
				t.Errorf("overlong summary feedback: %q", results)
			}
			return subAgentModelReply{content: "local validation complete"}
		}
	})
	run := submitMemoryToolRun(t, store, url)
	done := executeSubAgentRun(t, &engine.Engine{Store: store, Build: adapters.Build, MemoryProposer: proposer},
		claimSubAgentRun(t, store, run.ID))
	if done.Status != durable.Completed || done.Output != "local validation complete" || calls.Load() != 3 {
		t.Fatalf("status=%s error=%q calls=%d", done.Status, done.Error, calls.Load())
	}
	for _, check := range []struct{ id, want, hidden string }{
		{id: "turn_1_tool_0", want: "invalid memory proposal arguments", hidden: secret},
		{id: "turn_2_tool_0", want: "summary must be at most 200 UTF-8 bytes", hidden: "界"},
	} {
		result, policy := integrationMCPStep(t, store, run.ID, check.id)
		if policy != durable.Idempotent || !strings.Contains(result, check.want) ||
			strings.Contains(result, check.hidden) {
			t.Errorf("persisted tool feedback for %s: %q policy=%s", check.id, result, policy)
		}
	}
}

func TestMemoryProposalMergesRecalledTargetWithoutSubjectKeyThroughAPI(t *testing.T) {
	store, dsn := testDB(t)
	apiURL := startAPI(t, buildAPI(t), dsn, `
[Redis]
Addrs = ["127.0.0.1:1"]
[Worker]
AllowedServices = ["allowed"]
`)
	httpClient := &http.Client{Timeout: 5 * time.Second}
	callUser := func(method, path string, input, output any, wantStatus int) {
		t.Helper()
		var body io.Reader
		if input != nil {
			raw, err := json.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			body = bytes.NewReader(raw)
		}
		req, err := http.NewRequestWithContext(t.Context(), method, apiURL+path, body)
		if err != nil {
			t.Fatal(err)
		}
		authorizeProcessRequest(req)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", durable.NewID())
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != wantStatus {
			data, _ := io.ReadAll(resp.Body)
			t.Fatalf("%s %s: got %d, want %d, body=%s", method, path, resp.StatusCode, wantStatus, data)
		}
		if err := json.NewDecoder(resp.Body).Decode(output); err != nil {
			t.Fatal(err)
		}
	}

	const (
		subject    = "locale.internal.subject"
		oldSummary = "Reports use Chinese"
		newSummary = "Reports use Traditional Chinese"
	)
	validUntil := time.Now().Add(time.Hour).Unix()
	var entry memory.Entry
	callUser(http.MethodPost, "/v1/memories", sdk.CreateMemoryRequest{
		Document: memory.Document{
			Scope: memory.Scope{Kind: memory.ScopeOwnerPrivate, Tenant: processTestTenantID},
			Kind:  memory.KindPreference, SubjectKey: subject, Summary: oldSummary,
			Body: json.RawMessage(`{"locale":"zh-CN"}`), OutputVisibility: memory.OutputPrivate,
			Source: memory.Source{Class: memory.SourceHumanConfirmed}, ValidUntil: &validUntil,
		},
	}, &entry, http.StatusCreated)

	var receipt memory.WorkerProposalReceipt
	modelURL, modelCalls := subAgentModelServer(t, func(turn int, req subAgentModelRequest) subAgentModelReply {
		if turn == 1 {
			var recalled bool
			ref := fmt.Sprintf("[memory id=%q revision=%d", entry.ID, entry.Revision)
			for _, msg := range req.Messages {
				recalled = recalled ||
					(strings.Contains(msg.Content, ref) && strings.Contains(msg.Content, oldSummary))
				if strings.Contains(msg.Content, subject) {
					t.Error("model received the internal subject key")
				}
			}
			if !recalled || !req.hasTool(durable.ProposeMemoryToolName) {
				t.Errorf(
					"model request missing recall or tool: recalled=%t propose_memory=%t",
					recalled,
					req.hasTool(durable.ProposeMemoryToolName),
				)
				return subAgentModelReply{content: "recall unavailable"}
			}
			return memoryToolReply(fmt.Sprintf(
				`{"scope_kind":"OwnerPrivate","kind":"Preference","summary":%q,"body":{"locale":"zh-TW"},"target_entry_id":%q,"base_revision":%d}`,
				newSummary,
				entry.ID,
				entry.Revision,
			))
		}
		results := req.toolResults()
		if len(results) != 1 || json.Unmarshal([]byte(results[0]), &receipt) != nil ||
			receipt.ID == "" || receipt.Status != memory.ProposalPendingReview {
			t.Errorf("expected real API proposal receipt: %q", results)
		}
		return subAgentModelReply{content: "proposal queued for review"}
	})

	var agent durable.Agent
	callUser(http.MethodPost, "/v1/agents", sdk.CreateAgentRequest{
		Name: "memory merge test",
		Config: durable.AgentConfig{
			Prompt:   &durable.PromptSpec{Inline: "System instructions."},
			Model:    subAgentModelSpec("memory", modelURL),
			Toolsets: []string{durable.ToolsetMemory},
			MaxTurns: 4,
		},
	}, &agent, http.StatusCreated)
	var version durable.AgentVersion
	callUser(http.MethodPost, "/v1/agents/"+agent.ID+"/publish", sdk.PublishAgentRequest{Revision: agent.Revision},
		&version, http.StatusOK)
	var session durable.Session
	callUser(
		http.MethodPost,
		"/v1/sessions",
		sdk.CreateSessionRequest{AgentID: agent.ID},
		&session,
		http.StatusCreated,
	)
	var submitted sdk.Run
	callUser(http.MethodPost, "/v1/sessions/"+session.ID+"/messages", sdk.SendMessageRequest{
		Query: "Reports", Memory: string(memory.SelectionRecall),
	}, &submitted, http.StatusAccepted)
	workerClient, err := sdk.NewClient(apiURL, "process-test-worker-service-key-32chars", httpClient)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = workerClient.Close() })
	worker := &engine.Engine{
		Store:          store,
		Build:          adapters.Build,
		MemoryProposer: engine.HTTPMemoryProposer{Client: workerClient},
	}
	done := executeSubAgentRun(t, worker, claimSubAgentRun(t, store, submitted.ID))
	if done.Status != durable.Completed || done.Output != "proposal queued for review" || modelCalls.Load() != 2 ||
		receipt.ID == "" {
		t.Fatalf(
			"run status=%s error=%q modelCalls=%d receipt=%+v",
			done.Status,
			done.Error,
			modelCalls.Load(),
			receipt,
		)
	}

	var proposal memory.Proposal
	callUser(http.MethodGet, "/v1/memory-proposals/"+receipt.ID, nil, &proposal, http.StatusOK)
	if proposal.TargetEntryID != entry.ID || proposal.BaseRevision != entry.Revision ||
		proposal.Document.SubjectKey != subject || proposal.Document.ValidUntil == nil || *proposal.Document.ValidUntil != validUntil {
		t.Fatalf("proposal did not inherit the target subject and expiry: %+v", proposal)
	}
	var approved memory.Proposal
	callUser(http.MethodPost, "/v1/memory-proposals/"+receipt.ID+"/approve", sdk.ReviewMemoryProposalRequest{},
		&approved, http.StatusOK)
	var updated memory.Entry
	callUser(http.MethodGet, "/v1/memories/"+entry.ID, nil, &updated, http.StatusOK)
	if approved.Status != memory.ProposalApproved || approved.AppliedEntryID != entry.ID ||
		updated.SubjectKey != subject || updated.Revision != entry.Revision+1 || updated.Summary != newSummary ||
		updated.ValidUntil == nil || *updated.ValidUntil != validUntil {
		t.Fatalf("approved merge did not update the same expiring entry: %+v, %+v", approved, updated)
	}
}

package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestSandboxSearchDurableReplayAndFeedback(t *testing.T) {
	store, _ := testDB(t)
	if _, err := exec.LookPath("python3"); err != nil {
		t.Fatal(err)
	}
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(workspace, "notes.txt")
	if err := os.WriteFile(
		file,
		[]byte("before\nneedle\n"+strings.Repeat("import foo; import bar\n", 9)),
		0o600,
	); err != nil {
		t.Fatal(err)
	}
	url, dispatches := startSandboxSearchCenter(t)
	t.Setenv("WORKER_SEARCH_TEST_TOKEN", "test")
	config := durable.AgentConfig{
		Model:    durable.ModelSpec{Name: "test", BaseURL: "http://localhost:11434/v1"},
		MaxTurns: 5,
		Toolsets: []string{durable.ToolsetFilesystem},
		Tools: []durable.ToolSpec{{
			Name: "barrier", URL: url + "/barrier", Policy: durable.ReadOnly,
			Parameters: json.RawMessage(`{"type":"object"}`),
		}},
	}
	agentID, _ := createPublishedAgentFixture(t, store, "owner", "search", config)
	run := attachmentApplication(
		t,
		store,
		config,
		agentID,
		"find needle in my workspace",
		&durable.FilesystemBinding{
			Provider: "Sandbox", URL: url, TokenEnv: "WORKER_SEARCH_TEST_TOKEN", Workspace: workspace,
		},
	)
	interrupted, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := []struct{ name, args, want string }{
		{name: "glob", args: `{"pattern":"*.txt","path":"."}`, want: file},
		{name: "grep", args: `{"pattern":"needle","output_mode":"content"}`, want: file + ":2:needle"},
		{name: "grep", args: `{"pattern":"["}`, want: "invalid grep regular expression"},
		{
			name: "grep",
			args: `{"pattern":"^import","multiline":true,"output_mode":"count"}`,
			want: file + ":9\n\nFound 9 total occurrences across 1 file.",
		},
		{name: "barrier", args: `{}`, want: "resumed"},
	}
	worker := func(llm *fakeModel, stop bool) *engine.Engine {
		return &engine.Engine{
			Store: store,
			Build: func(ctx context.Context, store *durable.Store, spec durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
				_, bindings, err := adapters.Build(ctx, store, spec)
				if err != nil {
					return nil, nil, err
				}
				binding := bindings["barrier"]
				binding.Tool = &fakeTool{
					name: "barrier",
					invoke: func(context.Context, string) (string, error) {
						if stop {
							cancel()
							return "", context.Canceled
						}
						return "resumed", nil
					},
				}
				bindings["barrier"] = binding
				return llm, bindings, nil
			},
		}
	}
	first := worker(
		&fakeModel{generate: func(_ context.Context, messages []*schema.Message) (*schema.Message, error) {
			if messages[len(messages)-1].Role == schema.Tool {
				return nil, errors.New("first worker continued past the barrier")
			}
			reply := schema.AssistantMessage("", nil)
			for i, call := range calls {
				step := toolReply(call.name).ToolCalls[0]
				step.Index = new(i)
				step.Function.Arguments = call.args
				reply.ToolCalls = append(reply.ToolCalls, step)
			}
			return reply, nil
		}},
		true,
	)
	initial := getClaim(t, store)
	if err := first.Execute(interrupted, initial); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupt after storing search results: %v", err)
	}
	searchCalls := calls[:len(calls)-1]
	if len(dispatches) != len(searchCalls) {
		var steps []struct{ StepID, Result, Status string }
		if err := store.DB().
			WithContext(t.Context()).
			Table("durable_step").
			Select("step_id", "result", "status").
			Where("run_id = ?", run.ID).
			Order("step_id").
			Find(&steps).
			Error; err != nil {
			t.Fatal(err)
		}
		t.Fatalf(
			"first worker made %d sandbox operations, want %d; durable steps: %+v",
			len(dispatches),
			len(searchCalls),
			steps,
		)
	}
	saved := make([]string, 0, len(searchCalls))
	for i, call := range searchCalls {
		stepID := fmt.Sprintf("turn_1_tool_%d", i)
		req := <-dispatches
		if want := call.name + ":" + run.ID + ":" + stepID; req.RequestKey != want {
			t.Fatalf("sandbox request key = %q, want %q", req.RequestKey, want)
		}
		result, policy := integrationMCPStep(t, store, run.ID, stepID)
		if policy != durable.ReadOnly || !strings.Contains(result, call.want) {
			t.Fatalf("%s policy=%s result=%q, want ReadOnly and %q", stepID, policy, result, call.want)
		}
		if i == 2 && !strings.Contains(result, `{"changed":false,"error":{"code":"INVALID_TOOL_INPUT"`) {
			t.Fatalf("bad regular expression did not produce correctable feedback: %q", result)
		}
		saved = append(saved, result)
	}

	second := worker(&fakeModel{
		generate: func(_ context.Context, messages []*schema.Message) (*schema.Message, error) {
			var seen []string
			for _, msg := range messages {
				if msg.Role == schema.Tool {
					seen = append(seen, msg.Content)
				}
			}
			if len(seen) != len(calls) {
				return nil, fmt.Errorf("model saw %d tool outputs, want %d", len(seen), len(calls))
			}
			for i, want := range saved {
				if seen[i] != want {
					return nil, fmt.Errorf("tool output %d changed on replay: %q", i, seen[i])
				}
			}
			if seen[len(seen)-1] != calls[len(calls)-1].want {
				return nil, fmt.Errorf("barrier result after resume = %q", seen[len(seen)-1])
			}
			return schema.AssistantMessage("search results replayed", nil), nil
		},
	}, false)
	if err := second.Execute(t.Context(), claimAfterExpiry(t, store)); err != nil {
		t.Fatal(err)
	}
	done, err := store.Get(t.Context(), run.OwnerID, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != durable.Completed || done.Output != "search results replayed" ||
		done.Attempt != initial.Attempt+1 || len(dispatches) != 0 {
		t.Fatalf("status=%s result=%q error=%q attempt=%d resumed operations=%d",
			done.Status, done.Output, done.Error, done.Attempt, len(dispatches))
	}
}

func startSandboxSearchCenter(t *testing.T) (string, chan sdk.ExecSandboxRequest) {
	t.Helper()
	dispatches := make(chan sdk.ExecSandboxRequest, 8)
	const base = "/v1/sandboxes"
	const sandboxID = "search-sandbox"
	const sandboxURL = base + "/" + sandboxID
	const leaseID = "search-lease"
	const generation = 1
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var response any
		switch r.Method + " " + r.URL.Path {
		case "POST " + base, "GET " + sandboxURL:
			response = sdk.SandboxView{
				Sandbox: &sdk.Sandbox{
					ID:         sandboxID,
					Status:     sdk.SandboxStatusActive,
					LeaseID:    leaseID,
					Generation: generation,
				},
				Lease: &sdk.SandboxLease{
					ID:            leaseID,
					Status:        "Active",
					Revision:      1,
					HardExpiresAt: time.Now().Add(time.Minute),
				},
			}
		case "POST " + sandboxURL + "/operations":
			var req sdk.ExecSandboxRequest
			if !decodeBrowserRequest(t, w, r, &req) {
				return
			}
			if req.LeaseID != leaseID || req.Generation != generation {
				t.Errorf("search requested lease %q generation %d", req.LeaseID, req.Generation)
			}
			select {
			case dispatches <- req:
			default:
				t.Error("too many search operations")
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			cmd := exec.CommandContext(r.Context(), "/bin/sh", "-c", req.Script)
			out, err := cmd.Output()
			code, status := 0, sdk.SandboxOpSucceeded
			if err != nil {
				var exit *exec.ExitError
				if !errors.As(err, &exit) {
					t.Errorf("start search: %v", err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				code, status = exit.ExitCode(), sdk.SandboxOpFailed
			}
			frame, _ := json.Marshal(map[string]any{"type": "stdout", "text": string(out)})
			response = sdk.SandboxOperation{
				ID:       "op-" + req.RequestKey,
				Status:   status,
				ExitCode: &code,
				Output: fmt.Sprintf(
					"data: %s\n\ndata: {\"type\":\"execution_complete\",\"exitCode\":%d}\n\n",
					frame,
					code,
				),
			}
		case "POST " + sandboxURL + "/release":
			response = sdk.Sandbox{ID: sandboxID, Status: sdk.SandboxStatusDestroyed}
		default:
			t.Errorf("unexpected search Sandbox Center request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	return server.URL, dispatches
}

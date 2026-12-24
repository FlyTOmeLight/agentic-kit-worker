package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/agent"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/browserpolicy"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/execution"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/workspace"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/cloudwego/eino/schema"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

const (
	browserWorkspace             = "/workspace/sub"
	browserSession               = "browser-session"
	browserOperation             = "browser-operation"
	browserScreenshotPath        = "/workspace/.browser-screenshots/screenshot-browser-operation.png"
	browserScreenshotDisplayPath = browserWorkspace + "/.browser-screenshots/screenshot-browser-operation.png"
	browserWorkerConfig          = "\n[Browser]\nEnabled = true\n"
	browserScreenshotEntry       = `written "screenshot-browser-operation.png" "` + browserScreenshotPath + `" (image/png) 254 bytes`
	browserScreenshotNote        = "[workspace/accessible] " + browserScreenshotEntry
)

var buildBrowser = adapters.NewBuilder(adapters.BuilderOptions{BrowserEnabled: true}).Build

type browserCenter struct {
	acquires     chan sdk.AcquireSandboxRequest
	browserCalls chan sdk.BrowserActionRequest
	execCalls    chan sdk.ExecSandboxRequest
	releases     chan sdk.ReleaseSandboxRequest
	lookups      atomic.Int32
}

func startBrowserCenter(
	t *testing.T,
	receipt browserpolicy.Receipt,
	lookupStatus string,
) (*durable.FilesystemBinding, *browserCenter) {
	t.Helper()
	center := &browserCenter{
		acquires: make(
			chan sdk.AcquireSandboxRequest,
			16,
		),
		browserCalls: make(chan sdk.BrowserActionRequest, 16),
		execCalls:    make(chan sdk.ExecSandboxRequest, 16),
		releases:     make(chan sdk.ReleaseSandboxRequest, 16),
	}
	if receipt.BrowserSessionID == "" {
		receipt.BrowserSessionID = browserSession
	}
	payload, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	var dispatched atomic.Pointer[sdk.SandboxOperation]
	const base = "/v1/sandboxes"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		id, endpoint, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, base+"/"), "/")
		leaseID := "lease-" + id
		var response any
		switch {
		case r.Method == http.MethodPost && r.URL.Path == base:
			var req sdk.AcquireSandboxRequest
			if !decodeBrowserRequest(t, w, r, &req) {
				return
			}
			center.acquires <- req
			id = "sandbox-" + req.RequestKey
			leaseID = "lease-" + id
			response = sdk.SandboxView{
				Sandbox: &sdk.Sandbox{
					ID:           id,
					LeaseID:      leaseID,
					Generation:   2,
					Status:       sdk.SandboxStatusActive,
					RequiredSave: req.RequiredSave,
				},
				Lease: &sdk.SandboxLease{
					ID:            leaseID,
					Status:        "Active",
					Revision:      1,
					HardExpiresAt: time.Now().Add(time.Minute),
				},
			}
		case r.Method == http.MethodGet && endpoint == "":
			response = sdk.SandboxView{Sandbox: &sdk.Sandbox{ID: id, Status: sdk.SandboxStatusActive}}
		case r.Method == http.MethodPost && endpoint == "browser":
			var req sdk.BrowserActionRequest
			if !decodeBrowserRequest(t, w, r, &req) {
				return
			}
			req.ID = id
			center.browserCalls <- req
			if req.LeaseID != leaseID || req.Generation != 2 {
				t.Errorf("invalid browser lease: %+v", req)
			}
			op := &sdk.SandboxOperation{
				ID: browserOperation, SandboxID: id, LeaseID: leaseID, RequestKey: req.RequestKey,
				Kind: "browser:" + req.Action, Status: sdk.SandboxOpSucceeded,
			}
			if lookupStatus != "" {
				op.Status, op.Output = lookupStatus, string(payload)
				dispatched.Store(op)
				w.Header().Set("X-Sandbox-Operation-ID", browserOperation)
				w.WriteHeader(http.StatusBadGateway)
				_, _ = w.Write([]byte(`{"code":"OutcomeUnknown","message":"upstream response lost"}`))
				return
			}
			if receipt.Error != "" {
				op.Status = sdk.SandboxOpFailed
			}
			response = sdk.SandboxBrowserResult{Operation: op, Receipt: receipt}
		case r.Method == http.MethodGet && endpoint == "operations/"+browserOperation && lookupStatus != "":
			center.lookups.Add(1)
			op := dispatched.Load()
			if op == nil || op.SandboxID != id {
				t.Errorf("receipt lookup for sandbox %q without matching dispatch", id)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			response = op
		case r.Method == http.MethodPost && endpoint == "operations":
			var req sdk.ExecSandboxRequest
			if !decodeBrowserRequest(t, w, r, &req) {
				return
			}
			req.ID = id
			center.execCalls <- req
			response = sdk.SandboxOperation{
				ID:        "shell-operation",
				SandboxID: id,
				LeaseID:   leaseID,
				Status:    sdk.SandboxOpSucceeded,
				ExitCode:  new(0),
			}
		case r.Method == http.MethodPost && endpoint == "release":
			var req sdk.ReleaseSandboxRequest
			if !decodeBrowserRequest(t, w, r, &req) {
				return
			}
			req.ID = id
			center.releases <- req
			if req.LeaseID != leaseID || req.Generation != 2 || !req.ForceDestroy {
				t.Errorf("invalid sandbox release: %+v", req)
			}
			response = sdk.Sandbox{ID: id, Status: sdk.SandboxStatusDestroyed}
		default:
			t.Errorf("unexpected Sandbox Center request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("WORKER_BROWSER_TEST_TOKEN", "test")
	return &durable.FilesystemBinding{
		Provider:  "Sandbox",
		URL:       server.URL,
		TokenEnv:  "WORKER_BROWSER_TEST_TOKEN",
		Workspace: browserWorkspace,
	}, center
}

func decodeBrowserRequest(t *testing.T, w http.ResponseWriter, r *http.Request, dest any) bool {
	t.Helper()
	if err := json.NewDecoder(r.Body).Decode(dest); err != nil {
		t.Errorf("decode %s: %v", r.URL.Path, err)
		w.WriteHeader(http.StatusBadRequest)
		return false
	}
	return true
}

func assertBrowserTools(t *testing.T, request subAgentModelRequest, browser, filesystem bool) {
	t.Helper()
	if (browser || filesystem) && (!request.hasTool(durable.ListHistoryMessagesToolName) ||
		!request.hasTool(durable.ReadStepResultToolName)) {
		t.Error("toolset must mount both history tools")
	}
	browserCount := 0
	for _, tool := range request.Tools {
		name := tool.Function.Name
		if strings.HasPrefix(name, durable.BrowserToolPrefix) {
			browserCount++
		}
		if !filesystem && !strings.HasPrefix(name, durable.BrowserToolPrefix) &&
			name != durable.ReadStepResultToolName && name != durable.ListHistoryMessagesToolName && name != delegateTool {
			t.Errorf("unexpected tool %q when filesystem is disabled", name)
		}
	}
	wantCount := 0
	if browser {
		wantCount = 9
	}
	if browserCount != wantCount || request.hasTool("execute") != filesystem ||
		request.hasTool("read_file") != filesystem {
		t.Errorf(
			"browser tools=%d want=%d filesystem=%t tools=%+v",
			browserCount,
			wantCount,
			filesystem,
			request.Tools,
		)
	}
}

func TestBrowserToolsetMountsAndReleasesSandbox(t *testing.T) {
	for _, tc := range []struct {
		name                string
		toolsets            []string
		browser, filesystem bool
	}{
		{name: "browser-only", toolsets: []string{durable.ToolsetBrowser}, browser: true},
		{name: "filesystem-only", toolsets: []string{durable.ToolsetFilesystem}, filesystem: true},
		{name: "shared", toolsets: []string{durable.ToolsetFilesystem, durable.ToolsetBrowser}, browser: true, filesystem: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			fs, center := startBrowserCenter(
				t,
				browserpolicy.Receipt{
					Result:     json.RawMessage(`{"text":"visible","truncated":false}`),
					SideEffect: new(false),
				},
				"",
			)
			modelURL, _ := subAgentModelServer(
				t,
				func(call int, request subAgentModelRequest) subAgentModelReply {
					assertBrowserTools(t, request, tc.browser, tc.filesystem)
					if call != 1 {
						return subAgentModelReply{content: "done"}
					}
					var calls []schema.ToolCall
					if tc.browser {
						calls = append(
							calls,
							subAgentReplyCall(durable.BrowserSnapshotToolName, `{}`),
						)
					}
					if tc.filesystem {
						command := subAgentReplyCall("execute", `{"command":"printf test"}`)
						command.ID = "upstream-shell-call"
						calls = append(calls, command)
					}
					return subAgentModelReply{calls: calls}
				},
			)
			config := durable.AgentConfig{
				Model:    subAgentModelSpec("browser", modelURL),
				Toolsets: tc.toolsets,
				MaxTurns: 5,
			}
			agentID, _ := createPublishedAgentFixture(t, store, "owner", tc.name, config)
			run := attachmentApplication(t, store, config, agentID, "use bound tools", fs)
			worker := &engine.Engine{Store: store, Build: buildBrowser}
			done := assertRunCompleted(t, worker, run)
			if len(center.acquires) != 1 || len(center.releases) != 1 {
				t.Fatalf("acquired=%d released=%d", len(center.acquires), len(center.releases))
			}
			acquire, release := <-center.acquires, <-center.releases
			if acquire.BrowserEnabled != tc.browser || acquire.RunID != run.ID || release.RunID != run.ID ||
				release.RunEpoch != done.Epoch ||
				release.WorkerID != acquire.WorkerID {
				t.Fatalf("acquire=%+v release=%+v", acquire, release)
			}
			if len(center.browserCalls) > 1 || (len(center.browserCalls) == 1) != tc.browser ||
				len(center.execCalls) > 1 || (len(center.execCalls) == 1) != tc.filesystem {
				t.Fatalf(
					"browser calls=%d shell calls=%d",
					len(center.browserCalls),
					len(center.execCalls),
				)
			}
			if tc.browser {
				req := <-center.browserCalls
				if req.ID != release.ID || req.LeaseID != release.LeaseID ||
					req.Generation != release.Generation ||
					req.RequestKey != "browser:snapshot:"+run.ID+":turn_1_tool_0" {
					t.Errorf("unexpected snapshot dispatch: %+v", req)
				}
			}
			if tc.filesystem {
				req := <-center.execCalls
				if req.ID != release.ID || req.LeaseID != release.LeaseID ||
					req.Generation != release.Generation ||
					req.Script != "printf test" {
					t.Errorf("unexpected shell dispatch: %+v", req)
				}
			}
		})
	}
}

func screenshotReceipt(filename string) browserpolicy.Receipt {
	return browserpolicy.Receipt{SideEffect: new(true), Artifact: &browserpolicy.Artifact{
		Path:         filename,
		RelativePath: ".browser-screenshots/screenshot-browser-operation.png",
		DisplayPath:  browserScreenshotDisplayPath,
		SizeBytes:    254,
		SHA256:       strings.Repeat("a", 64),
	}}
}

func checkScreenshotPersistence(t *testing.T, store *durable.Store, run *durable.Run) {
	t.Helper()
	result, policy := integrationMCPStep(t, store, run.ID, "turn_1_tool_0")
	var output struct {
		Session      string `json:"browser_session_id"`
		Path         string `json:"path"`
		RelativePath string `json:"relative_path"`
		DisplayPath  string `json:"display_path"`
		SizeBytes    int64  `json:"size_bytes"`
		SHA256       string `json:"sha256"`
	}
	artifact := screenshotReceipt(browserScreenshotPath).Artifact
	if err := json.Unmarshal([]byte(result), &output); err != nil || policy != durable.Unsafe ||
		output.Session != browserSession || output.Path != artifact.Path ||
		output.RelativePath != artifact.RelativePath || output.DisplayPath != artifact.DisplayPath ||
		output.SizeBytes != artifact.SizeBytes || output.SHA256 != artifact.SHA256 {
		t.Fatalf("screenshot step result=%s policy=%s err=%v", result, policy, err)
	}
	want := []durable.FileArtifact{
		{
			Path:      browserScreenshotPath,
			Name:      "screenshot-browser-operation.png",
			MediaType: "image/png",
			SizeBytes: artifact.SizeBytes,
			Action:    "written",
			Provider:  "Sandbox",
		},
	}
	if got := storedFileArtifacts(t, store, run); !reflect.DeepEqual(got, want) {
		t.Fatalf("Tool message artifacts = %+v, want %+v", got, want)
	}
	var count int64
	if err := store.DB().
		Table("agent_message").
		Where("run_id = ? AND message->>'toolCallID' = ?", run.ID, "turn_1_tool_0").
		Count(&count).
		Error; err != nil ||
		count != 1 {
		t.Fatalf("Tool messages for completed step=%d err=%v", count, err)
	}
}

func TestBrowserScreenshotRecoversReceiptAndIndexesFileAcrossRuns(t *testing.T) {
	store, _ := testDB(t)
	fs, center := startBrowserCenter(t, screenshotReceipt(browserScreenshotPath), sdk.SandboxOpSucceeded)
	modelURL, capture := attachmentModelServer(t, func(i int, _ attachmentModelRequest) subAgentModelReply {
		if i == 0 {
			return subAgentModelReply{
				calls: []schema.ToolCall{subAgentReplyCall(durable.BrowserScreenshotToolName, `{}`)},
			}
		}
		return subAgentModelReply{content: "done"}
	})
	config := durable.AgentConfig{
		Model:    subAgentModelSpec("browser", modelURL),
		Toolsets: []string{durable.ToolsetBrowser},
		MaxTurns: 5,
	}
	agentID, _ := createPublishedAgentFixture(t, store, "owner", "screenshot agent", config)
	first := attachmentApplication(t, store, config, agentID, "capture a screenshot", fs)
	worker := &engine.Engine{Store: store, Build: buildBrowser}
	checkScreenshotPersistence(t, store, assertRunCompleted(t, worker, first))
	if len(center.browserCalls) != 1 || center.lookups.Load() != 1 {
		t.Fatalf("browser calls=%d receipt lookups=%d", len(center.browserCalls), center.lookups.Load())
	}
	followup := attachmentApplication(t, store, config, agentID, "find the screenshot", fs)
	if files := frozenFileIndex(t, followup); followup.SessionID != first.SessionID || len(files) != 1 ||
		files[0].URI != browserScreenshotPath || files[0].MediaType != "image/png" || files[0].SizeBytes != 254 ||
		files[0].Action != "written" || files[0].Accessible {
		t.Fatalf("follow-up FileIndex in session %s = %+v", followup.SessionID, files)
	}
	assertRunCompleted(t, worker, followup)
	requests := capture()
	if len(requests) != 3 {
		t.Fatalf("got %d model requests, want 3", len(requests))
	}
	assertLiveFiles(t, requests[1], browserScreenshotNote)
	if got := pinnedFiles(t, requests[2]); got != "[workspace/historical] "+browserScreenshotEntry {
		t.Fatalf("wrong historical screenshot pin: %s", got)
	}
}

func TestBrowserToolFeedbackAndReview(t *testing.T) {
	for _, tc := range []struct {
		name, tool, args string
		receipt          browserpolicy.Receipt
		lookup           string
		correctable      bool
	}{
		{
			name: "input feedback", tool: durable.BrowserClickToolName, args: `{"ref":"e1","browser_session_id":"browser-session"}`,
			receipt: browserpolicy.Receipt{Error: "stale element", Correctable: true, SideEffect: new(false)}, correctable: true,
		},
		{
			name: "side effect", tool: durable.BrowserClickToolName, args: `{"ref":"e1","browser_session_id":"browser-session"}`,
			receipt: browserpolicy.Receipt{Error: "click dispatched before failure", Correctable: true, SideEffect: new(true)},
		},
		{
			name: "unconfirmed side effect on a read-only call", tool: durable.BrowserSnapshotToolName, args: `{}`,
			receipt: browserpolicy.Receipt{Error: "snapshot failed", Correctable: true},
		},
		{name: "missing screenshot artifact", tool: durable.BrowserScreenshotToolName, args: `{}`},
		{name: "unknown read-only", tool: durable.BrowserSnapshotToolName, args: `{}`, lookup: sdk.SandboxOpUnknown},
		{
			name: "escape screenshot path", tool: durable.BrowserScreenshotToolName, args: `{}`,
			receipt: screenshotReceipt(browserWorkspace + "/.browser-screenshots/../../escape.png"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			fs, center := startBrowserCenter(t, tc.receipt, tc.lookup)
			modelURL, modelCalls := subAgentModelServer(
				t,
				func(call int, request subAgentModelRequest) subAgentModelReply {
					if call == 1 {
						return subAgentModelReply{
							calls: []schema.ToolCall{subAgentReplyCall(tc.tool, tc.args)},
						}
					}
					results := request.toolResults()
					if len(results) != 1 || !strings.Contains(results[0], "INVALID_TOOL_INPUT") ||
						!strings.Contains(
							results[0],
							tc.receipt.Error,
						) || strings.Contains(results[0], "[workspace/") {
						t.Errorf("tool feedback=%q", results)
					}
					return subAgentModelReply{content: "done"}
				},
			)
			config := durable.AgentConfig{
				Model:    subAgentModelSpec("browser", modelURL),
				Toolsets: []string{durable.ToolsetBrowser},
				MaxTurns: 5,
			}
			agentID, _ := createPublishedAgentFixture(t, store, "owner", tc.name, config)
			run := attachmentApplication(t, store, config, agentID, "use browser tool", fs)
			worker := &engine.Engine{Store: store, Build: buildBrowser}
			done := executeSubAgentRun(t, worker, claimSubAgentRun(t, store, run.ID))
			if tc.correctable {
				if done.Status != durable.Completed || modelCalls.Load() != 2 {
					t.Fatalf(
						"correctable run status=%s model calls=%d error=%q",
						done.Status,
						modelCalls.Load(),
						done.Error,
					)
				}
			} else {
				if done.Status != durable.NeedsReview ||
					done.WaitingKind != durable.InteractionReview ||
					done.WaitingStep != "turn_1_tool_0" ||
					modelCalls.Load() != 1 {
					t.Fatalf(
						"review status=%s waiting=%s/%s model calls=%d error=%q",
						done.Status,
						done.WaitingKind,
						done.WaitingStep,
						modelCalls.Load(),
						done.Error,
					)
				}
				if _, err := store.Claim(
					t.Context(),
					"retry-worker",
					time.Minute,
				); !errors.Is(
					err,
					durable.ErrNoWork,
				) {
					t.Fatalf("review step was available for automatic retry: %v", err)
				}
			}
			if len(center.browserCalls) != 1 || (center.lookups.Load() == 1) != (tc.lookup != "") {
				t.Fatalf(
					"browser calls=%d receipt lookups=%d",
					len(center.browserCalls),
					center.lookups.Load(),
				)
			}
			if got := storedFileArtifacts(t, store, run); len(got) != 0 {
				t.Fatalf("unexpected files in Tool messages: %+v", got)
			}
		})
	}
}

func TestBrowserToolCountWithoutMCP(t *testing.T) {
	for _, static := range []int{118, 119} {
		t.Run(fmt.Sprintf("%d tools", static+10), func(t *testing.T) {
			store, _ := testDB(t)
			fs, center := startBrowserCenter(t, browserpolicy.Receipt{}, "")
			modelURL, modelCalls := subAgentModelServer(
				t,
				func(_ int, request subAgentModelRequest) subAgentModelReply {
					if len(request.Tools) != 128 ||
						!request.hasTool(durable.ReadStepResultToolName) ||
						!request.hasTool(durable.BrowserScreenshotToolName) {
						t.Errorf("unexpected final tool count: %d", len(request.Tools))
					}
					return subAgentModelReply{content: "done"}
				},
			)
			config := durable.AgentConfig{
				Model:    subAgentModelSpec("browser", modelURL),
				Toolsets: []string{durable.ToolsetBrowser},
				MaxTurns: 5,
			}
			for i := range static {
				config.Tools = append(config.Tools, durable.ToolSpec{
					Name: fmt.Sprintf(
						"tool_%d",
						i,
					),
					URL:        modelURL,
					Policy:     durable.ReadOnly,
					Parameters: json.RawMessage(`{"type":"object"}`),
				})
			}
			agentID, _ := createPublishedAgentFixture(t, store, "owner", "tool count", config)
			run := attachmentApplication(t, store, config, agentID, "check count", fs)
			worker := &engine.Engine{Store: store, Build: buildBrowser}
			done := executeSubAgentRun(t, worker, claimSubAgentRun(t, store, run.ID))
			if static == 118 {
				if done.Status != durable.Completed || modelCalls.Load() != 1 {
					t.Fatalf(
						"status=%s model calls=%d error=%q",
						done.Status,
						modelCalls.Load(),
						done.Error,
					)
				}
			} else if done.Status != durable.Failed || !strings.Contains(done.Error, "tool count 129 exceeds limit of 128") || modelCalls.Load() != 0 {
				t.Fatalf(
					"status=%s model calls=%d error=%q",
					done.Status,
					modelCalls.Load(),
					done.Error,
				)
			}
			if len(center.releases) != 1 {
				t.Fatalf("sandbox releases=%d", len(center.releases))
			}
		})
	}
}

func TestBrowserSubAgentUsesFrozenToolsetAndPolicy(t *testing.T) {
	for _, self := range []bool{false, true} {
		name := "configured"
		if self {
			name = "self-delegate"
		}
		t.Run(name, func(t *testing.T) {
			store, _ := testDB(t)
			store.WithBrowserEnabled(true)
			fs, center := startBrowserCenter(
				t,
				browserpolicy.Receipt{
					Result:     json.RawMessage(`{"url":"https://child.test/"}`),
					SideEffect: new(true),
				},
				"",
			)
			policy := &browserpolicy.Policy{AllowedDomains: []string{"child.test"}, MaxTimeoutSec: 17}
			modelURL, modelCalls := subAgentModelServer(
				t,
				func(call int, request subAgentModelRequest) subAgentModelReply {
					switch call {
					case 1:
						assertBrowserTools(t, request, self, !self)
						if !request.hasTool(delegateTool) {
							t.Error("parent is missing its delegate tool")
						}
						if self {
							return subAgentDelegate(`{"task":"inspect the site"}`)
						}
						return subAgentDelegate(
							`{"subagent":"review","task":"inspect the site"}`,
						)
					case 2:
						assertBrowserTools(t, request, true, false)
						if request.hasTool(delegateTool) {
							t.Error("child received a delegate tool")
						}
						return subAgentModelReply{
							calls: []schema.ToolCall{
								subAgentReplyCall(
									durable.BrowserNavigateToolName,
									`{"url":"https://parent.test/"}`,
								),
							},
						}
					case 3:
						results := request.toolResults()
						if len(results) != 1 ||
							!strings.Contains(results[0], "INVALID_TOOL_INPUT") {
							t.Errorf("child policy feedback=%q", results)
						}
						return subAgentModelReply{
							calls: []schema.ToolCall{
								subAgentReplyCall(
									durable.BrowserNavigateToolName,
									`{"url":"https://child.test/"}`,
								),
							},
						}
					case 4:
						results := request.toolResults()
						if len(results) != 2 ||
							!strings.Contains(
								results[1],
								`"browser_session_id":"browser-session"`,
							) ||
							!strings.Contains(results[1], `"url":"https://child.test/"`) {
							t.Errorf("child browser results=%q", results)
						}
						return subAgentModelReply{content: "child checked site"}
					default:
						expectSubAgentResults(t, request, "child checked site")
						return subAgentModelReply{content: "done"}
					}
				},
			)
			config := durable.AgentConfig{
				Model:        subAgentModelSpec("parent", modelURL),
				MaxTurns:     5,
				SelfDelegate: self,
			}
			var subAgents []durable.SubAgentSnapshot
			if self {
				config.Toolsets, config.Browser = []string{durable.ToolsetBrowser}, policy
			} else {
				config.Toolsets = []string{durable.ToolsetFilesystem}
				specialist := subAgentSpecialist(t, store, modelURL)
				specialist.Toolsets, specialist.Browser = []string{durable.ToolsetBrowser}, policy
				subAgents = []durable.SubAgentSnapshot{specialist}
				config.SubAgents = []agent.SubAgentSpec{
					{Name: specialist.Name, AgentID: specialist.AgentID, Version: 1},
				}
			}
			agentID, _ := createPublishedAgentFixture(t, store, "owner", name, config)
			root := attachmentApplication(t, store, config, agentID, "check the site", fs, subAgents...)
			worker := &engine.Engine{Store: store, Build: buildBrowser}
			child := waitingChild(
				t,
				store,
				executeSubAgentRun(t, worker, claimSubAgentRun(t, store, root.ID)),
			)
			if !reflect.DeepEqual(child.Spec.Toolsets, []string{durable.ToolsetBrowser}) ||
				!reflect.DeepEqual(
					child.Spec.Browser,
					policy,
				) || child.Spec.Filesystem == nil || child.Spec.Filesystem.Provider != "Sandbox" {
				t.Fatalf(
					"child Toolsets=%v Browser=%+v Filesystem=%+v",
					child.Spec.Toolsets,
					child.Spec.Browser,
					child.Spec.Filesystem,
				)
			}
			done := executeSubAgentRun(t, worker, claimSubAgentRun(t, store, child.ID))
			if done.Status != durable.Completed || done.Output != "child checked site" {
				t.Fatalf("child status=%s output=%q error=%q", done.Status, done.Output, done.Error)
			}
			assertRunCompleted(t, worker, root)
			if len(center.acquires) != 3 || len(center.releases) != 3 || len(center.browserCalls) != 1 ||
				modelCalls.Load() != 5 {
				t.Fatalf(
					"acquired=%d released=%d browser calls=%d model calls=%d",
					len(center.acquires),
					len(center.releases),
					len(center.browserCalls),
					modelCalls.Load(),
				)
			}
			first, childAcquire, resumed := <-center.acquires, <-center.acquires, <-center.acquires
			if first.BrowserEnabled != self || resumed.BrowserEnabled != self ||
				!childAcquire.BrowserEnabled ||
				childAcquire.RunID != child.ID {
				t.Fatalf(
					"unexpected acquire sequence: parent=%+v child=%+v resumed=%+v",
					first,
					childAcquire,
					resumed,
				)
			}
			req := <-center.browserCalls
			if req.Action != "navigate" || req.TimeoutSeconds != policy.MaxTimeoutSec ||
				string(req.Params) != `{"url":"https://child.test/"}` {
				t.Fatalf("child browser request=%+v params=%s", req, req.Params)
			}
		})
	}
}

func TestWorkerBrowserDisabledBlocksGoalIterationAndSubAgent(t *testing.T) {
	store, dsn := testDB(t)
	fs, center := startBrowserCenter(t, browserpolicy.Receipt{}, "")
	modelURL, modelCalls := subAgentModelServer(t, func(_ int, request subAgentModelRequest) subAgentModelReply {
		assertBrowserTools(t, request, false, true)
		return subAgentDelegate(`{"subagent":"review","task":"inspect the site"}`)
	})
	browserConfig := durable.AgentConfig{
		Model: subAgentModelSpec("browser", modelURL), Toolsets: []string{durable.ToolsetBrowser}, MaxTurns: 5,
	}
	agentID, _ := createPublishedAgentFixture(t, store, "owner", "browser goal", browserConfig)
	previous := attachmentApplication(t, store, browserConfig, agentID, "inspect the site", fs)
	ctx := t.Context()
	goal, _, err := store.CreateGoal(ctx, durable.Goal{
		OwnerID:    "owner",
		SessionID:  previous.SessionID,
		RequestKey: "browser-goal",
		Objective:  "verify the site",
		Evaluator:  durable.EvaluatorSpec{Kind: durable.EvaluatorCommand, Config: "check"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.BindGoalToRun(ctx, "owner", goal.ID, previous.ID); err != nil {
		t.Fatal(err)
	}
	claim := claimSubAgentRun(t, store, previous.ID)
	if err := store.CommitBoundary(ctx, claim.Lease(), durable.Boundary{
		Kind: durable.BoundaryComplete, State: json.RawMessage(`{"version":3}`), Output: "checked",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecordEvaluation(
		ctx,
		"owner",
		goal.ID,
		previous.ID,
		durable.EvaluationFailed,
		"needs another pass",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CheckGoalProgress(ctx, "owner", goal.ID); err != nil {
		t.Fatal(err)
	}

	specialist := subAgentSpecialist(t, store, modelURL)
	specialist.Toolsets = []string{durable.ToolsetBrowser}
	parentConfig := durable.AgentConfig{
		Model: subAgentModelSpec(
			"parent",
			modelURL,
		),
		Toolsets:  []string{durable.ToolsetFilesystem},
		MaxTurns:  5,
		SubAgents: []agent.SubAgentSpec{{Name: specialist.Name, AgentID: specialist.AgentID, Version: 1}},
	}
	parentID, _ := createPublishedAgentFixture(t, store, "owner", "browser delegate", parentConfig)
	parent := acceptAttachmentRun(t, store, execution.SubmitCommand{
		Kind: execution.SubmitApplication, SubAgents: []durable.SubAgentSnapshot{specialist},
		ExecutionSpec: execution.ExecutionSpec{
			Scope: &workspace.Scope{
				TenantID: "tenant",
				ActorID:  "owner",
				TaskID:   "delegate",
				RoundID:  "first",
			},
			AgentID:      parentID,
			AgentVersion: 1,
			Query:        "delegate the check",
			Filesystem:   fs,
		},
	}, durable.PrepareApplicationSubmission(parentConfig, parentID, 1, nil))
	worker := startWorker(t, buildWorker(t), dsn, "127.0.0.1:0", "", "\n[Browser]\nEnabled = false\n")

	const disabled = "browser toolset is disabled"
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		current, err := store.GetGoal(ctx, "owner", goal.ID)
		if err != nil {
			t.Fatal(err)
		}
		done := loadSubAgentRun(t, store, parent.ID)
		if current.Status == durable.GoalBlocked && done.Status.Terminal() {
			if current.ActiveRunID != previous.ID || done.Status != durable.Failed ||
				!strings.Contains(done.Error, disabled) {
				t.Fatalf(
					"goal active run=%s parent status=%s error=%q",
					current.ActiveRunID,
					done.Status,
					done.Error,
				)
			}
			break
		}
		select {
		case <-worker.done:
			t.Fatalf("worker exited before rejecting browser continuation and delegation: %v", worker.err)
		case <-deadline.C:
			t.Fatalf("goal status=%s parent status=%s error=%q", current.Status, done.Status, done.Error)
		case <-ticker.C:
		}
	}
	events, err := store.Events(ctx, "owner", previous.ID, 0)
	if err != nil || len(events) == 0 {
		t.Fatalf("goal events=%+v err=%v", events, err)
	}
	last := events[len(events)-1]
	if last.Kind != "GoalBlocked" || !strings.Contains(string(last.Payload), disabled) {
		t.Fatalf("goal event=%+v", last)
	}
	runs, err := store.SessionRuns(ctx, "owner", previous.SessionID, "", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("goal session runs=%d err=%v", len(runs), err)
	}
	countSubAgentChildren(t, store, parent.ID, 0)
	if modelCalls.Load() != 1 || len(center.browserCalls) != 0 || len(center.acquires) != 1 {
		t.Fatalf(
			"model calls=%d browser calls=%d sandbox acquires=%d",
			modelCalls.Load(),
			len(center.browserCalls),
			len(center.acquires),
		)
	}
	if acquire := <-center.acquires; acquire.BrowserEnabled || acquire.RunID != parent.ID {
		t.Fatalf("unexpected acquisition: %+v", acquire)
	}
}

func TestBrowserScreenshotReplayAfterWorkerProcessKill(t *testing.T) {
	store, dsn := testDB(t)
	binary := buildWorker(t)
	fs, center := startBrowserCenter(t, screenshotReceipt(browserScreenshotPath), "")
	blocked := make(chan struct{})
	unblock := make(chan struct{})
	var toolCalls atomic.Int32
	toolServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if toolCalls.Add(1) == 1 {
			close(blocked)
			select {
			case <-r.Context().Done():
			case <-unblock:
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"read":"done"}`))
	}))
	t.Cleanup(toolServer.Close)
	t.Cleanup(func() { close(unblock) })
	modelURL, modelCalls := subAgentModelServer(t, func(call int, request subAgentModelRequest) subAgentModelReply {
		if call == 1 {
			read := subAgentReplyCall("read_receipt", `{}`)
			read.ID = "upstream-read-call"
			return subAgentModelReply{
				calls: []schema.ToolCall{
					subAgentReplyCall(durable.BrowserScreenshotToolName, `{}`),
					read,
				},
			}
		}
		results := request.toolResults()
		if len(results) != 2 || results[1] != `{"read":"done"}` {
			t.Errorf("replayed tool results=%q", results)
		} else if result, note, _ := strings.Cut(results[0], "\n"); !strings.Contains(result, browserScreenshotPath) ||
			note != browserScreenshotNote {
			t.Errorf("replayed screenshot result=%q note=%q", result, note)
		}
		return subAgentModelReply{content: "recovered"}
	})
	config := durable.AgentConfig{
		Model:    subAgentModelSpec("browser", modelURL),
		Toolsets: []string{durable.ToolsetBrowser},
		MaxTurns: 5,
		Tools: []durable.ToolSpec{
			{
				Name:       "read_receipt",
				URL:        toolServer.URL,
				Policy:     durable.ReadOnly,
				Parameters: json.RawMessage(`{"type":"object"}`),
			},
		},
	}
	agentID, _ := createPublishedAgentFixture(t, store, "owner", "screenshot recovery", config)
	run := attachmentApplication(t, store, config, agentID, "capture then read", fs)
	first := startWorker(t, binary, dsn, "127.0.0.1:0", "", browserWorkerConfig)
	select {
	case <-blocked:
	case <-first.done:
		t.Fatalf("worker exited before the tool batch reached the kill point: %v", first.err)
	case <-time.After(15 * time.Second):
		t.Fatal("worker did not reach the tool batch kill point")
	}
	checkScreenshotPersistence(t, store, loadSubAgentRun(t, store, run.ID))
	if err := first.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := first.wait(t, 5*time.Second); err == nil {
		t.Fatal("first worker exited successfully after kill")
	}
	replacement := startWorker(t, binary, dsn, "127.0.0.1:0", "", browserWorkerConfig)
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		done := loadSubAgentRun(t, store, run.ID)
		if done.Status.Terminal() || done.Status == durable.Blocked || done.Status == durable.NeedsReview {
			if done.Status != durable.Completed || done.Epoch != 2 || done.Output != "recovered" ||
				toolCalls.Load() != 2 || modelCalls.Load() != 2 || len(center.browserCalls) != 1 {
				t.Fatalf(
					"replayed status=%s epoch=%d output=%q error=%q reads=%d models=%d browser calls=%d",
					done.Status,
					done.Epoch,
					done.Output,
					done.Error,
					toolCalls.Load(),
					modelCalls.Load(),
					len(center.browserCalls),
				)
			}
			checkScreenshotPersistence(t, store, done)
			return
		}
		select {
		case <-replacement.done:
			t.Fatalf("replacement worker exited before replay: %v", replacement.err)
		case <-deadline.C:
			t.Fatalf("worker replay timed out with Run status=%s error=%q", done.Status, done.Error)
		case <-ticker.C:
		}
	}
}

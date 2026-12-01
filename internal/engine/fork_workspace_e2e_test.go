package engine_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/execution"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/workspace"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/FlyTOmeLight/agentic-kit-api/testutil/sandboxe2e"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"gorm.io/gorm"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestEmptyForkReusesTemporarySandbox(t *testing.T) {
	if os.Getenv("SANDBOX_E2E_K8S_CONTEXT") == "" {
		t.Skip("SANDBOX_E2E_K8S_CONTEXT is required")
	}
	store, dsn := testDB(t)
	cluster := sandboxe2e.StartOnSchema(t, dsn)
	t.Setenv("FORK_WORKSPACE_TEST_TOKEN", "local-e2e")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	const owner, contents = "owner", "written in the first fork run"
	config := durable.AgentConfig{
		Model:    durable.ModelSpec{Name: "test", BaseURL: "http://localhost:11434/v1"},
		Toolsets: []string{"filesystem"}, MaxTurns: 5,
	}
	agentID, version := createPublishedAgentFixture(t, store, owner, "temporary workspace", config)
	source, err := store.CreateSession(ctx, owner, agentID, "")
	if err != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	fork, err := store.ForkSession(ctx, owner, source.ID, durable.ForkSessionOptions{ThroughSeq: &zero})
	if err != nil || fork.ParentSessionID != source.ID || fork.ForkedThroughSeq == nil ||
		*fork.ForkedThroughSeq != 0 || fork.MessageSeq != 0 || fork.RestoreFromSandboxID != "" {
		t.Fatalf("empty fork = %+v, %v", fork, err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		var ids []string
		if err := store.DB().WithContext(cleanup).Table("sandbox").
			Where("session_id = ?", fork.ID).Pluck("id", &ids).Error; err != nil {
			t.Errorf("find fork sandboxes for cleanup: %v", err)
		}
		for _, id := range ids {
			cluster.CleanupSandbox(t, id)
		}
	}()

	prepare := durable.PrepareApplicationSubmission(config, agentID, version, nil)
	execute := func(round, toolName, arguments string) (*durable.RunEnvironment, *sdk.Sandbox) {
		t.Helper()
		run, _, err := store.Accept(ctx, execution.SubmitCommand{
			Owner: owner, RequestKey: round, RequestHash: round, TTL: time.Minute, MaxAttempts: 1,
			Kind: execution.SubmitApplication,
			ExecutionSpec: execution.ExecutionSpec{
				Scope: &workspace.Scope{
					TenantID: "tenant",
					ActorID:  owner,
					TaskID:   "temporary-fork",
					RoundID:  round,
				},
				SessionID:    fork.ID,
				AgentID:      agentID,
				AgentVersion: version,
				Query:        round,
				Filesystem: &durable.FilesystemBinding{
					Provider: "Sandbox", URL: cluster.URL, TokenEnv: "FORK_WORKSPACE_TEST_TOKEN",
					Workspace: "/workspace", IdleTTLSeconds: 120, PersistWorkspace: false,
				},
			},
		}, func(ctx context.Context, tx *gorm.DB, facts execution.SubmissionFacts) (execution.PreparedSubmission, error) {
			prepared, err := prepare(ctx, tx, facts)
			prepared.Spec.PricingFrozen = true
			return prepared, err
		})
		if err != nil {
			t.Fatal(err)
		}
		fs := run.Spec.Filesystem
		if fs == nil || fs.PersistWorkspace || fs.RestoreFromSandboxID != "" || fs.IdleTTLSeconds != 120 {
			t.Fatalf("%s frozen workspace options = %+v", round, fs)
		}
		claimed, err := store.Claim(ctx, "fork-worker", 90*time.Second)
		if err != nil || claimed.ID != run.ID {
			t.Fatalf("%s claim = %+v, %v", round, claimed, err)
		}
		e := &engine.Engine{
			Store: store,
			Build: func(ctx context.Context, store *durable.Store, spec durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
				_, bindings, err := adapters.Build(ctx, store, spec)
				return &fakeModel{
					generate: func(_ context.Context, messages []*schema.Message) (*schema.Message, error) {
						last := messages[len(messages)-1]
						if last.Role != schema.Tool {
							return schema.AssistantMessage(
								"",
								[]schema.ToolCall{
									subAgentReplyCall(toolName, arguments),
								},
							), nil
						}
						if toolName == "read_file" &&
							!strings.Contains(last.Content, contents) {
							return nil, fmt.Errorf("read_file returned %q", last.Content)
						}
						return schema.AssistantMessage("done "+round, nil), nil
					},
				}, bindings, err
			},
		}
		if err := e.Execute(ctx, claimed); err != nil {
			t.Fatalf("%s execute: %v", round, err)
		}
		current, err := store.Get(ctx, owner, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if current.Status != durable.Completed || current.Output != "done "+round {
			t.Fatalf(
				"%s run status=%s output=%q error=%q",
				round,
				current.Status,
				current.Output,
				current.Error,
			)
		}
		env, err := store.GetEnvironment(ctx, run.ID, fmt.Sprintf("%s:env:%d", run.ID, claimed.Epoch))
		if err != nil || env.Status != durable.EnvironmentIdle || env.SandboxID == "" || env.LeaseID == "" ||
			env.SavedCheckpoint != "" {
			t.Fatalf("%s idle environment = %+v, %v", round, env, err)
		}
		view, err := cluster.Client.Sandboxes.Get(ctx, env.SandboxID)
		if err != nil || view.Sandbox == nil || view.Sandbox.Status != sdk.SandboxStatusIdle ||
			view.Sandbox.RequiredSave || !view.Sandbox.Reusable {
			t.Fatalf("%s idle sandbox = %+v, %v", round, view, err)
		}
		return env, view.Sandbox
	}

	first, firstSandbox := execute("write", "write_file", `{"file_path":"fork-test.txt","content":"`+contents+`"}`)
	second, secondSandbox := execute("read", "read_file", `{"file_path":"fork-test.txt","offset":1,"limit":10}`)
	if second.SandboxID != first.SandboxID || second.LeaseID == first.LeaseID ||
		second.Generation != first.Generation+1 || secondSandbox.Generation != firstSandbox.Generation+1 {
		t.Fatalf("expected hot acquisition under a new lease: first=%+v second=%+v", first, second)
	}
}

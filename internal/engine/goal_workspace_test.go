package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestGoalIterationAcquiresSavedWorkspace(t *testing.T) {
	t.Run("cold checkpoint", func(t *testing.T) { testGoalIterationWorkspace(t, 0) })
	t.Run("same sandbox next generation", func(t *testing.T) { testGoalIterationWorkspace(t, 30) })
	t.Run("cold recovery after workspace deferrals", func(t *testing.T) {
		testGoalIterationWorkspace(t, 0, "SaveBlocked", "NotReady", "SaveBlocked")
	})
}

func testGoalIterationWorkspace(t *testing.T, idleTTL int64, pendingCodes ...string) {
	t.Helper()
	store, dsn := testDB(t)
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	first := submit(t, store, "submit", durable.ReadOnly)
	checkpoint := fmt.Sprintf("sha256:%064x:%064x", 1, 2)
	acquired := make(chan sdk.AcquireSandboxRequest, 4)
	type release struct {
		id      string
		request sdk.ReleaseSandboxRequest
	}
	released := make(chan release, 4)
	var mutex sync.Mutex
	views := make(map[string]sdk.SandboxView)
	waited := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		mutex.Lock()
		defer mutex.Unlock()
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/v1/sandboxes":
			var input sdk.AcquireSandboxRequest
			if err := json.NewDecoder(request.Body).Decode(&input); err != nil {
				t.Error(err)
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			if !input.RequiredSave || input.ReuseSession != (idleTTL > 0) ||
				input.IdleTTLSeconds != idleTTL ||
				input.SessionID != first.SessionID {
				t.Errorf("goal acquire = %+v", input)
			}
			if input.RunID == first.ID && waited < len(pendingCodes) {
				writer.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(writer).
					Encode(map[string]string{"code": pendingCodes[waited], "message": "previous workspace is saving"})
				waited++
				return
			}
			sandboxID := "sandbox-" + input.RunID
			generation := int64(1)
			reused := idleTTL > 0 && input.RunID != first.ID
			if reused {
				sandboxID = "sandbox-" + first.ID
				if views[sandboxID].Sandbox.Status != sdk.SandboxStatusIdle {
					t.Error("next generation acquired before previous generation went idle")
				}
				generation = 2
			}
			sandbox := &sdk.Sandbox{
				ID:                   sandboxID,
				Status:               sdk.SandboxStatusActive,
				RequiredSave:         input.RequiredSave,
				LeaseID:              "lease-" + input.RunID,
				Generation:           generation,
				Reusable:             idleTTL > 0,
				RestoreFromSandboxID: input.RestoreFromSandboxID,
			}
			if input.RestoreFromSandboxID != "" {
				sandbox.ResumeCheckpoint = checkpoint
			}
			view := sdk.SandboxView{
				Sandbox: sandbox,
				Reused:  reused,
				Lease: &sdk.SandboxLease{
					ID:            sandbox.LeaseID,
					Revision:      1,
					Status:        "Active",
					HardExpiresAt: time.Now().Add(time.Minute),
				},
			}
			if input.RunID == first.ID && len(pendingCodes) > 0 {
				view.ResolvedRestoreSandboxID = "previous-workspace"
				sandbox.RestoreFromSandboxID = view.ResolvedRestoreSandboxID
				sandbox.ResumeCheckpoint = checkpoint
			}
			views[sandboxID] = view
			acquired <- input
			_ = json.NewEncoder(writer).Encode(view)
		case request.Method == http.MethodGet:
			view, ok := views[strings.TrimPrefix(request.URL.Path, "/v1/sandboxes/")]
			if !ok {
				writer.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(writer).Encode(view)
		case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/operations"):
			id := strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/v1/sandboxes/"), "/operations")
			view := views[id]
			var input sdk.ExecSandboxRequest
			if err := json.NewDecoder(request.Body).Decode(&input); err != nil || view.Sandbox == nil ||
				input.LeaseID != view.Lease.ID || input.Generation != view.Sandbox.Generation || input.RequestKey != "eval-"+view.Lease.ID ||
				input.Script != "check" || input.EvaluationWorkerID != "workspace-worker" || input.EvaluationEpoch != 1 {
				t.Errorf("evaluation for %s = %+v, err=%v", id, input, err)
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			exitCode, status, output := 0, sdk.SandboxOpSucceeded, "accepted"
			if input.LeaseID == "lease-"+first.ID {
				exitCode, status, output = 1, sdk.SandboxOpFailed, "fix the file"
			}
			_ = json.NewEncoder(writer).Encode(sdk.SandboxOperation{
				ID:         "op-" + input.LeaseID,
				SandboxID:  id,
				LeaseID:    input.LeaseID,
				RequestKey: input.RequestKey,
				Status:     status,
				ExitCode:   &exitCode,
				Output:     output,
			})
		case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/release"):
			id := strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/v1/sandboxes/"), "/release")
			view, ok := views[id]
			if !ok {
				writer.WriteHeader(http.StatusNotFound)
				return
			}
			var input sdk.ReleaseSandboxRequest
			if err := json.NewDecoder(request.Body).
				Decode(&input); err != nil || input.LeaseID != view.Lease.ID ||
				input.Generation != view.Sandbox.Generation || input.EvaluationWorkerID != "workspace-worker" ||
				input.EvaluationEpoch != 1 {
				t.Errorf("release for %s = %+v, err=%v", id, input, err)
			}
			view.Sandbox.Status = sdk.SandboxStatusSaveBlocked
			if input.RunID == first.ID && idleTTL > 0 {
				if input.ForceDestroy || input.IdleTTLSeconds != idleTTL {
					t.Errorf("first hot release = %+v", input)
				}
				updated := db.WithContext(request.Context()).Table("durable_run_environment").
					Where("run_id = ? AND lease_id = ? AND generation = ? AND status = ?",
						input.RunID, input.LeaseID, input.Generation, durable.EnvironmentActive).
					Update("status", durable.EnvironmentIdle)
				if updated.Error != nil || updated.RowsAffected != 1 {
					t.Errorf("idle projection rows=%d err=%v", updated.RowsAffected, updated.Error)
				}
				view.Sandbox.Status = sdk.SandboxStatusIdle
			} else if !input.ForceDestroy || input.IdleTTLSeconds != 0 {
				t.Errorf("expected forced release, got %+v", input)
			}
			released <- release{id: id, request: input}
			_ = json.NewEncoder(writer).Encode(view.Sandbox)
		default:
			t.Errorf("unexpected sandbox request: %s %s", request.Method, request.URL.Path)
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("WORKSPACE_TEST_TOKEN", "test")
	spec := first.Spec
	spec.Toolsets = []string{"filesystem"}
	spec.Filesystem = &durable.FilesystemBinding{
		Provider:       "Sandbox",
		URL:            server.URL,
		TokenEnv:       "WORKSPACE_TEST_TOKEN",
		Workspace:      "/workspace/project",
		IdleTTLSeconds: idleTTL,
	}
	data, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Table("durable_run").Where("id = ?", first.ID).
		Updates(map[string]any{"spec": string(data), "max_attempts": 1}).Error; err != nil {
		t.Fatal(err)
	}
	goal, _, err := store.CreateGoal(ctx, durable.Goal{
		OwnerID:    "owner",
		SessionID:  first.SessionID,
		RequestKey: "workspace",
		Objective:  "fix the project",
		Evaluator:  durable.EvaluatorSpec{Kind: durable.EvaluatorCommand, Config: "check"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = store.BindGoalToRun(ctx, "owner", goal.ID, first.ID); err != nil {
		t.Fatal(err)
	}
	client, err := sdk.NewClient(server.URL, "test", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	worker := engine.Worker{
		ID:          "workspace-worker",
		Concurrency: 1,
		Lease:       5 * time.Second,
		Poll:        10 * time.Millisecond,
		Evaluator: engine.SandboxEvaluator{
			Store:  store,
			Runner: engine.HTTPSandboxRunner{Client: client.Sandboxes},
		},
		Engine: &engine.Engine{
			Store: store,
			Build: func(ctx context.Context, store *durable.Store, spec durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
				_, bindings, err := adapters.Build(ctx, store, spec)
				return &fakeModel{
					generate: func(context.Context, []*schema.Message) (*schema.Message, error) {
						return schema.AssistantMessage("done", nil), nil
					},
				}, bindings, err
			},
		},
	}
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("worker did not stop")
		}
	}()
	select {
	case firstRelease := <-released:
		if firstRelease.id != "sandbox-"+first.ID || firstRelease.request.RunID != first.ID {
			t.Fatalf("first release = %+v", firstRelease)
		}
	case <-ctx.Done():
		t.Fatal("first run did not reach workspace saving")
	}
	firstAcquire := <-acquired
	if firstAcquire.RestoreFromSandboxID != "" || firstAcquire.RunID != first.ID {
		t.Fatalf("unexpected first acquire: %+v", firstAcquire)
	}
	if len(pendingCodes) > 0 {
		current, err := store.Get(ctx, first.OwnerID, first.ID)
		if err != nil || current.Status != durable.Completed || current.Attempt != 1 ||
			current.Epoch != int64(len(pendingCodes)+1) || firstAcquire.RunEpoch != current.Epoch {
			t.Fatalf("first run after workspace waits = %+v, %v", current, err)
		}
		events, err := store.Events(ctx, first.OwnerID, first.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		deferred := 0
		for _, event := range events {
			if event.Kind == "RunDeferred" {
				deferred++
			}
		}
		if deferred != len(pendingCodes) {
			t.Fatalf("RunDeferred events = %d, want %d", deferred, len(pendingCodes))
		}
		for i := range pendingCodes {
			key := fmt.Sprintf("%s:env:%d", first.ID, i+1)
			env, err := store.GetEnvironment(ctx, first.ID, key)
			if err != nil || env.Status != durable.EnvironmentLost || env.SandboxID != "" {
				t.Fatalf("environment after acquire wait = %+v, %v", env, err)
			}
		}
	}
	var restoreSource string
	if idleTTL == 0 {
		if next, err := store.QueueGoalIteration(ctx); !errors.Is(err, durable.ErrNoWork) || next != nil {
			t.Fatalf("iteration started before checkpoint confirmation: %+v %v", next, err)
		}
		restoreSource = "sandbox-" + first.ID
		if err = db.Table("durable_run_environment").
			Where("run_id = ? AND run_epoch = ? AND status = ?", first.ID, firstAcquire.RunEpoch, durable.EnvironmentActive).
			Updates(map[string]any{"status": durable.EnvironmentReleased, "saved_checkpoint": checkpoint}).
			Error; err != nil {
			t.Fatal(err)
		}
	}
	var secondAcquire sdk.AcquireSandboxRequest
	select {
	case secondAcquire = <-acquired:
	case <-ctx.Done():
		t.Fatal("saved workspace did not produce the next acquire")
	}
	if !secondAcquire.RequiredSave || secondAcquire.RestoreFromSandboxID != restoreSource ||
		secondAcquire.RunID == first.ID {
		t.Fatalf("next run did not request the saved workspace: %+v", secondAcquire)
	}
	select {
	case secondRelease := <-released:
		wantID := "sandbox-" + secondAcquire.RunID
		if idleTTL > 0 {
			wantID = "sandbox-" + first.ID
		}
		if secondRelease.id != wantID || secondRelease.request.RunID != secondAcquire.RunID ||
			!secondRelease.request.ForceDestroy {
			t.Fatalf("second release = %+v", secondRelease)
		}
	case <-ctx.Done():
		t.Fatal("second run did not complete")
	}
	current, err := store.GetGoal(ctx, "owner", goal.ID)
	if err != nil || current.Status != durable.GoalComplete || current.ActiveRunID != secondAcquire.RunID {
		t.Fatalf("goal=%+v err=%v", current, err)
	}
	firstReceipt, err := store.GetEvaluation(ctx, "owner", goal.ID, first.ID)
	if err != nil || firstReceipt.Status != durable.EvaluationFailed {
		t.Fatalf("first receipt=%+v err=%v", firstReceipt, err)
	}
	secondReceipt, err := store.GetEvaluation(ctx, "owner", goal.ID, secondAcquire.RunID)
	if err != nil || secondReceipt.Status != durable.EvaluationPassed {
		t.Fatalf("second receipt=%+v err=%v", secondReceipt, err)
	}
	runs, err := store.SessionRuns(ctx, "owner", first.SessionID, "", 100)
	if err != nil || len(runs) != 2 {
		t.Fatalf("unexpected iterations: %+v %v", runs, err)
	}
}

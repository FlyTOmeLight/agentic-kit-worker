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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"

	sandboxAdapter "github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters/sandbox"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestEvaluationRecoveryChild(t *testing.T) {
	if os.Getenv("EVALUATION_RECOVERY_CHILD") != "1" {
		return
	}
	ctx := context.Background()
	store, err := durable.Open(ctx, os.Getenv("EVALUATION_RECOVERY_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	run, err := store.ClaimEvaluation(
		ctx,
		"worker-before-crash",
		400*time.Millisecond,
		os.Getenv("EVALUATION_RECOVERY_RUN"),
	)
	if err != nil {
		t.Fatal(err)
	}
	client, err := sdk.NewClient(os.Getenv("EVALUATION_RECOVERY_URL"), "test-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("EVALUATION_RECOVERY_LEGACY") == "1" {
		env, err := store.ActiveEnvironment(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Sandboxes.Exec(ctx, &sdk.ExecSandboxRequest{
			ID: env.SandboxID, RequestKey: "eval-" + env.SandboxID, Script: "true",
			EvaluationWorkerID: run.EvaluationClaimWorkerID, EvaluationEpoch: run.EvaluationEpoch,
		})
		t.Fatalf("legacy worker should be killed during execution for run %s: %v", run.ID, err)
	}
	evaluator := engine.SandboxEvaluator{Store: store, Runner: engine.HTTPSandboxRunner{Client: client.Sandboxes}}
	_, _, err = evaluator.Evaluate(engine.WithEvaluationClaim(ctx, run),
		durable.EvaluatorSpec{Kind: durable.EvaluatorCommand, Config: "true"}, run)
	t.Fatalf("worker should be killed during execution for run %s: %v", run.ID, err)
}

func TestStoredEvaluationAdvancesWithoutSandbox(t *testing.T) {
	cases := []struct {
		status durable.EvaluationStatus
		goal   durable.GoalStatus
		stalls int
	}{
		{status: durable.EvaluationPassed, goal: durable.GoalComplete, stalls: 0},
		{status: durable.EvaluationFailed, goal: durable.GoalActive, stalls: 1},
	}
	for _, test := range cases {
		t.Run(string(test.status), func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			run := submit(t, store, "stored-acceptance", durable.ReadOnly)
			goal, _, err := store.CreateGoal(ctx, durable.Goal{
				OwnerID: "owner", SessionID: run.SessionID, RequestKey: "stored-goal",
				RequestHash: "stored-goal", Objective: "accept the stored result",
				Evaluator: durable.EvaluatorSpec{Kind: durable.EvaluatorCommand, Config: "true"},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err = store.BindGoalToRun(ctx, "owner", goal.ID, run.ID); err != nil {
				t.Fatal(err)
			}
			original, err := store.Claim(ctx, "execution-worker", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			env, err := store.PrepareEnvironment(ctx, original.Lease(), "stored-env", "coding", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = store.ActivateEnvironment(
				ctx,
				original.Lease(),
				env.RequestKey,
				"sb-stored",
				"lease-stored",
				1,
			); err != nil {
				t.Fatal(err)
			}
			if err = store.CommitBoundary(ctx, original.Lease(), durable.Boundary{
				Kind: durable.BoundaryComplete, State: json.RawMessage(`{}`), Output: "done",
			}); err != nil {
				t.Fatal(err)
			}
			if _, err = store.RecordEvaluation(
				ctx,
				"owner",
				goal.ID,
				run.ID,
				test.status,
				"stored verdict",
			); err != nil {
				t.Fatal(err)
			}
			type observation struct {
				goal *durable.Goal
				err  error
			}
			observed := make(chan observation, 1)
			worker := engine.Worker{
				ID:          "cleanup-worker",
				Concurrency: 1,
				Lease:       time.Second,
				Poll:        10 * time.Millisecond,
				Engine:      &engine.Engine{Store: store},
				ResumeEvaluationEnvironment: func(ctx context.Context, _ *durable.Run) (engine.EvaluationEnvironment, error) {
					current, err := store.GetGoal(ctx, "owner", goal.ID)
					observed <- observation{goal: current, err: err}
					return nil, errors.New("original sandbox is unavailable")
				},
			}
			done := make(chan error, 1)
			go func() { done <- worker.Run(ctx) }()
			var result observation
			select {
			case result = <-observed:
			case <-ctx.Done():
				t.Error("replacement did not reach environment cleanup")
			}
			cancel()
			if err = <-done; !errors.Is(err, context.Canceled) &&
				!errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("worker exit: %v", err)
			}
			if result.err != nil || result.goal == nil {
				t.Fatalf("load goal during cleanup: %+v", result)
			}
			if result.goal.Status != test.goal || result.goal.StallCount != test.stalls {
				t.Fatalf("stored receipt was not applied before cleanup: goal=%+v", result.goal)
			}
			receipt, err := store.GetEvaluation(context.Background(), "owner", goal.ID, run.ID)
			if err != nil || receipt.Status != test.status || receipt.Output != "stored verdict" {
				t.Fatalf("stored receipt changed: %+v %v", receipt, err)
			}
		})
	}
}

func TestEvaluationRecoversAfterWorkerKilled(t *testing.T) {
	t.Run("legacy single-use Succeeded", func(t *testing.T) {
		testEvaluationRecoversAfterWorkerKilled(t, sdk.SandboxOpSucceeded)
	})
	t.Run("legacy single-use Unknown", func(t *testing.T) {
		testEvaluationRecoversAfterWorkerKilled(t, sdk.SandboxOpUnknown)
	})
	t.Run("failed returns to idle", func(t *testing.T) {
		testEvaluationRecoversAfterWorkerKilled(t, sdk.SandboxOpFailed)
	})
}

func testEvaluationRecoversAfterWorkerKilled(t *testing.T, operationStatus string) {
	t.Helper()
	store, dsn := testDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	workerCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	returnIdle := operationStatus == sdk.SandboxOpFailed
	var idleTTL int64
	wantEvaluation, wantGoal := durable.EvaluationPassed, durable.GoalComplete
	exitCode := new(0)
	requestKey := "eval-sb-recovery"
	wantQueries := int32(0)
	if returnIdle {
		idleTTL = 30
		wantEvaluation, wantGoal = durable.EvaluationFailed, durable.GoalActive
		exitCode = new(1)
		requestKey = "eval-lease-recovery"
	}
	if operationStatus == sdk.SandboxOpUnknown {
		wantEvaluation, wantGoal = durable.EvaluationError, durable.GoalActive
		exitCode = nil
		wantQueries = 1
	}
	run := submit(t, store, "acceptance", durable.ReadOnly, func(spec *durable.Spec) {
		spec.Filesystem = &durable.FilesystemBinding{
			Provider:       "Sandbox",
			Workspace:      "/workspace",
			IdleTTLSeconds: idleTTL,
		}
	})
	goal, _, err := store.CreateGoal(ctx, durable.Goal{
		OwnerID: "owner", SessionID: run.SessionID, RequestKey: "recover-goal",
		RequestHash: "recover-goal", Objective: "accept the result",
		Evaluator: durable.EvaluatorSpec{Kind: durable.EvaluatorCommand, Config: "true"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = store.BindGoalToRun(ctx, "owner", goal.ID, run.ID); err != nil {
		t.Fatal(err)
	}
	original, err := store.Claim(ctx, "execution-worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	env, err := store.PrepareEnvironment(ctx, original.Lease(), "recover-env", "coding", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.ActivateEnvironment(
		ctx,
		original.Lease(),
		env.RequestKey,
		"sb-recovery",
		"lease-recovery",
		1,
	); err != nil {
		t.Fatal(err)
	}
	if err = store.CommitBoundary(ctx, original.Lease(), durable.Boundary{
		Kind: durable.BoundaryComplete, State: json.RawMessage(`{}`), Output: "done",
	}); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	released := make(chan struct{}, 1)
	var requests, dispatches, queries atomic.Int32
	operation := sdk.SandboxOperation{
		ID: "op-recovery", SandboxID: "sb-recovery", LeaseID: "lease-recovery",
		RequestKey: requestKey, Kind: "command", Status: operationStatus,
		ExitCode: exitCode, Output: "stored result",
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch {
		case request.Method == http.MethodGet && request.URL.Path == "/v1/sandboxes/sb-recovery":
			_ = json.NewEncoder(writer).Encode(sdk.SandboxView{
				Sandbox: &sdk.Sandbox{
					ID:         "sb-recovery",
					OwnerID:    "owner",
					Status:     sdk.SandboxStatusActive,
					LeaseID:    "lease-recovery",
					Generation: 1,
					Reusable:   returnIdle,
				},
				Lease: &sdk.SandboxLease{
					ID:                "lease-recovery",
					SandboxID:         "sb-recovery",
					SandboxGeneration: 1,
					HolderRunID:       run.ID,
					HolderRunEpoch:    original.Epoch,
					WorkerID:          "execution-worker",
					Revision:          1,
					Status:            "Active",
					HardExpiresAt:     time.Now().Add(3 * time.Second),
				},
			})
		case request.Method == http.MethodPost && request.URL.Path == "/v1/sandboxes/sb-recovery/renew":
			var input sdk.RenewSandboxRequest
			if err := json.NewDecoder(request.Body).Decode(&input); err != nil {
				t.Error(err)
				return
			}
			_ = json.NewEncoder(writer).
				Encode(sdk.SandboxLease{ID: "lease-recovery", Revision: input.Revision, Status: "Active", HardExpiresAt: time.Now().Add(3 * time.Second)})
		case request.Method == http.MethodPost && request.URL.Path == "/v1/sandboxes/sb-recovery/operations":
			var input sdk.ExecSandboxRequest
			call := requests.Add(1)
			key, leaseID, generation := "eval-lease-recovery", "lease-recovery", int64(1)
			if call == 1 && !returnIdle {
				key, leaseID, generation = requestKey, "", 0
			}
			if err := json.NewDecoder(request.Body).Decode(&input); err != nil || input.RequestKey != key ||
				input.LeaseID != leaseID || input.Generation != generation || input.Script != "true" {
				t.Errorf("unexpected evaluation request: %+v, %v", input, err)
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			if call == 1 {
				dispatches.Add(1)
				close(entered)
				<-request.Context().Done()
				return
			}
			if operation.Status == sdk.SandboxOpUnknown {
				writer.Header().Set("X-Sandbox-Operation-ID", operation.ID)
				writer.WriteHeader(http.StatusBadGateway)
				_, _ = writer.Write(
					[]byte(`{"code":"OutcomeUnknown","message":"query original operation"}`),
				)
				return
			}
			_ = json.NewEncoder(writer).Encode(operation)
		case request.Method == http.MethodGet && request.URL.Path == "/v1/sandboxes/sb-recovery/operations/op-recovery":
			queries.Add(1)
			_ = json.NewEncoder(writer).Encode(operation)
		case request.Method == http.MethodPost && request.URL.Path == "/v1/sandboxes/sb-recovery/release":
			var input sdk.ReleaseSandboxRequest
			if err := json.NewDecoder(request.Body).
				Decode(&input); err != nil || input.ForceDestroy == returnIdle || input.IdleTTLSeconds != idleTTL ||
				input.LeaseID != "lease-recovery" || input.Generation != 1 || input.RunID != run.ID ||
				input.RunEpoch != original.Epoch || input.WorkerID != "execution-worker" ||
				input.EvaluationWorkerID != "worker-after-crash" ||
				input.EvaluationEpoch != 2 {
				t.Errorf("takeover release request = %+v, err=%v", input, err)
			}
			receipt, receiptErr := store.GetEvaluation(request.Context(), "owner", goal.ID, run.ID)
			current, goalErr := store.GetGoal(request.Context(), "owner", goal.ID)
			if receiptErr != nil || receipt.Status != wantEvaluation || goalErr != nil ||
				current.Status != wantGoal {
				t.Errorf(
					"release before persisted result: receipt=%+v goal=%+v errors=%v/%v",
					receipt,
					current,
					receiptErr,
					goalErr,
				)
			}
			status := sdk.SandboxStatusDestroyed
			if returnIdle {
				// Stop the replacement Worker before publishing Idle, which enables a new iteration.
				stopWorker()
				updated := store.DB().WithContext(request.Context()).Table("durable_run_environment").
					Where("id = ? AND lease_id = ? AND generation = ? AND status = ?", env.ID, input.LeaseID, input.Generation, durable.EnvironmentActive).
					Update("status", durable.EnvironmentIdle)
				if updated.Error != nil || updated.RowsAffected != 1 {
					t.Errorf(
						"takeover idle projection rows=%d err=%v",
						updated.RowsAffected,
						updated.Error,
					)
				}
				status = sdk.SandboxStatusIdle
			}
			_, _ = fmt.Fprintf(writer, `{"id":"sb-recovery","status":%q}`, status)
			released <- struct{}{}
		default:
			t.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, binary, "-test.run=^TestEvaluationRecoveryChild$")
	child.Env = append(os.Environ(), "EVALUATION_RECOVERY_CHILD=1", "EVALUATION_RECOVERY_DSN="+dsn,
		"EVALUATION_RECOVERY_RUN="+run.ID, "EVALUATION_RECOVERY_URL="+server.URL)
	if !returnIdle {
		child.Env = append(child.Env, "EVALUATION_RECOVERY_LEGACY=1")
	}
	if err = child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("original evaluation did not reach sandbox")
	}
	if err = child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	if _, err = store.GetEvaluation(ctx, "owner", goal.ID, run.ID); !errors.Is(err, durable.ErrNotFound) {
		t.Fatalf("receipt unexpectedly present after crash: %v", err)
	}
	client, err := sdk.NewClient(server.URL, "test-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	worker := engine.Worker{
		ID:          "worker-after-crash",
		Concurrency: 1,
		Lease:       400 * time.Millisecond,
		Poll:        10 * time.Millisecond,
		Engine:      &engine.Engine{Store: store},
		Evaluator: engine.SandboxEvaluator{
			Store:  store,
			Runner: engine.HTTPSandboxRunner{Client: client.Sandboxes},
		},
		ResumeEvaluationEnvironment: func(ctx context.Context, run *durable.Run) (engine.EvaluationEnvironment, error) {
			return sandboxAdapter.ResumeEvaluation(ctx, store, client.Sandboxes, run)
		},
	}
	done := make(chan error, 1)
	go func() { done <- worker.Run(workerCtx) }()
	select {
	case <-released:
	case <-ctx.Done():
		t.Fatal("replacement did not finish evaluation and release")
	}
	stopWorker()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("worker exit: %v", err)
	}
	if dispatches.Load() != 1 || requests.Load() != 2 || queries.Load() != wantQueries {
		t.Fatalf(
			"requests=%d dispatches=%d queries=%d, want one dispatch and %d queries",
			requests.Load(),
			dispatches.Load(),
			queries.Load(),
			wantQueries,
		)
	}
	receipt, err := store.GetEvaluation(ctx, "owner", goal.ID, run.ID)
	if err != nil || receipt.Status != wantEvaluation || !strings.HasPrefix(receipt.Output, operation.Output) ||
		(operationStatus == sdk.SandboxOpUnknown && !strings.Contains(receipt.Output, "operation Unknown")) {
		t.Fatalf("stored evaluation = %+v, %v", receipt, err)
	}
	stored, err := store.GetEnvironment(ctx, run.ID, env.RequestKey)
	wantEnvironment := durable.EnvironmentReleased
	if returnIdle {
		wantEnvironment = durable.EnvironmentIdle
	}
	if err != nil || stored.Status != wantEnvironment {
		t.Fatalf("environment=%+v err=%v, want %s", stored, err, wantEnvironment)
	}
}

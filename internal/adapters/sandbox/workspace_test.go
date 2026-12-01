package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
)

type workspaceAcquireClient struct {
	sdk.SandboxAPI
	view    *sdk.SandboxView
	request *sdk.AcquireSandboxRequest
}

func (client *workspaceAcquireClient) Acquire(
	_ context.Context,
	request *sdk.AcquireSandboxRequest,
) (*sdk.SandboxView, error) {
	client.request = request
	return client.view, nil
}

func TestAcquireRejectsMismatchedWorkspace(t *testing.T) {
	for _, scenario := range []string{"missing response", "ephemeral", "wrong source", "missing checkpoint"} {
		t.Run(scenario, func(t *testing.T) {
			view := &sdk.SandboxView{
				Sandbox: &sdk.Sandbox{
					ID: "new", Status: sdk.SandboxStatusActive, RequiredSave: true,
					RestoreFromSandboxID: "previous", ResumeCheckpoint: "checkpoint",
				},
				Lease: &sdk.SandboxLease{HardExpiresAt: time.Now().Add(time.Minute)},
			}
			switch scenario {
			case "missing response":
				view = nil
			case "ephemeral":
				view.Sandbox.RequiredSave = false
			case "wrong source":
				view.Sandbox.RestoreFromSandboxID = "other"
			case "missing checkpoint":
				view.Sandbox.ResumeCheckpoint = ""
			}
			client := &workspaceAcquireClient{view: view}
			backend := &Backend{
				client: client,
				cfg:    Config{RequiredSave: true, RestoreFromSandboxID: "previous"},
			}
			if err := backend.acquire(
				context.Background(),
				&durable.RunEnvironment{RequestKey: "acquire"},
			); err == nil {
				t.Fatal("unconfirmed restore was activated")
			}
			if client.request == nil || !client.request.RequiredSave ||
				client.request.RestoreFromSandboxID != "previous" {
				t.Fatalf("persistence intent was not transmitted: %+v", client.request)
			}
		})
	}
}

func TestClosePreservesUnconfirmedWorkspace(t *testing.T) {
	for _, scenario := range []struct {
		name            string
		status          string
		requiredSave    bool
		centerFinalized bool
		wantReleased    bool
	}{
		{name: "saving", status: sdk.SandboxStatusSaveBlocked, requiredSave: true, centerFinalized: false, wantReleased: false},
		{name: "releasing", status: sdk.SandboxStatusReleasing, requiredSave: true, centerFinalized: false, wantReleased: false},
		{name: "destroyed awaiting center projection", status: sdk.SandboxStatusDestroyed, requiredSave: true, centerFinalized: false, wantReleased: false},
		{name: "center finalized persistent workspace", status: sdk.SandboxStatusDestroyed, requiredSave: true, centerFinalized: true, wantReleased: true},
		{name: "center finalized ephemeral workspace", status: sdk.SandboxStatusDestroyed, requiredSave: false, centerFinalized: true, wantReleased: true},
		{name: "destroyed ephemeral workspace", status: sdk.SandboxStatusDestroyed, requiredSave: false, centerFinalized: false, wantReleased: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store := evaluationStore(t)
			run, env := evaluationEnvironment(t, store, true)
			client := evaluationClient{
				get: func(context.Context, string) (*sdk.SandboxView, error) { return evaluationView(run, env), nil },
				release: func(ctx context.Context, id string) (*sdk.Sandbox, error) {
					if scenario.centerFinalized {
						if err := store.MarkEnvironmentReleased(ctx, env.ID); err != nil {
							return nil, err
						}
					}
					return &sdk.Sandbox{
						ID:           id,
						Status:       scenario.status,
						RequiredSave: scenario.requiredSave,
					}, nil
				},
			}
			backend, err := ResumeEvaluation(context.Background(), store, client, run)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Detach)
			if err = backend.Close(context.Background(), ReleaseDestroy); err != nil {
				t.Fatal(err)
			}
			current, err := store.GetEnvironment(context.Background(), run.ID, env.RequestKey)
			if err != nil {
				t.Fatal(err)
			}
			wantStatus := durable.EnvironmentActive
			if scenario.wantReleased {
				wantStatus = durable.EnvironmentReleased
			}
			if current.Status != wantStatus || !backend.Released() {
				t.Fatalf("environment=%+v want=%s", current, wantStatus)
			}
		})
	}
}

func TestAcquireSessionWorkspace(t *testing.T) {
	store := evaluationStore(t)
	for _, tc := range []struct {
		name, requested, original, resolved, checkpoint string
		reused, reusable, wantError                     bool
	}{
		{name: "fresh", reusable: true},
		{name: "explicit recovery", requested: "parent", original: "parent", checkpoint: "checkpoint", reusable: true},
		{name: "hot reuse of restored sandbox", original: "parent", reused: true, reusable: true},
		{name: "hot reuse requires reusable sandbox", original: "parent", reused: true, wantError: true},
		{name: "automatic cold recovery", original: "idle-expired", resolved: "idle-expired", checkpoint: "checkpoint", reusable: true},
		{name: "automatic cold recovery requires checkpoint", original: "idle-expired", resolved: "idle-expired", reusable: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, pending := submitChatFixture(t, store, "owner", durable.NewID(), durable.AgentConfig{
				Model: durable.ModelSpec{Name: "test", BaseURL: "http://localhost/v1"}, MaxTurns: 2,
			}, "work", time.Hour, 2)
			run, err := store.Claim(t.Context(), "worker", time.Minute)
			if err != nil || run.ID != pending.ID {
				t.Fatalf("claim = %+v, %v", run, err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req sdk.AcquireSandboxRequest
				if err := json.NewDecoder(r.Body).
					Decode(&req); err != nil || r.Method != http.MethodPost ||
					r.URL.Path != "/v1/sandboxes" || req.SessionID != run.SessionID || req.ProjectID != "project" ||
					!req.ReuseSession || req.IdleTTLSeconds != 25 || !req.RequiredSave ||
					req.RestoreFromSandboxID != tc.requested || req.RunID != run.ID ||
					req.RunEpoch != run.Epoch {
					t.Errorf("acquire request = %+v, err=%v", req, err)
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(sdk.SandboxView{
					Reused:                   tc.reused,
					ResolvedRestoreSandboxID: tc.resolved,
					Sandbox: &sdk.Sandbox{
						ID:                   "sandbox-" + run.ID,
						Status:               sdk.SandboxStatusActive,
						RequiredSave:         true,
						Reusable:             tc.reusable,
						Generation:           7,
						RestoreFromSandboxID: tc.original,
						ResumeCheckpoint:     tc.checkpoint,
					},
					Lease: &sdk.SandboxLease{
						ID:            "lease-" + run.ID,
						Revision:      3,
						HardExpiresAt: time.Now().Add(time.Minute),
					},
				})
			}))
			defer server.Close()
			cfg := Config{
				Endpoint:             server.URL,
				Token:                "test",
				Workspace:            "/workspace",
				AcquireKey:           "acquire-" + run.ID,
				RunID:                run.ID,
				WorkerID:             run.WorkerID,
				Epoch:                run.Epoch,
				ProjectID:            "project",
				SessionID:            run.SessionID,
				IdleTTLSeconds:       25,
				RequiredSave:         true,
				RestoreFromSandboxID: tc.requested,
			}
			backend, err := New(t.Context(), store, cfg)
			if tc.wantError {
				if err == nil || backend != nil {
					t.Fatalf("unexpected acquire success: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Detach()
			env, err := store.GetEnvironment(t.Context(), run.ID, cfg.AcquireKey)
			if err != nil || env.Status != durable.EnvironmentActive ||
				env.SandboxID != backend.sandboxID ||
				env.LeaseID != backend.leaseID ||
				env.Generation != 7 ||
				backend.generation != 7 ||
				backend.revision != 3 ||
				backend.envID != env.ID ||
				backend.reusable != tc.reusable {
				t.Fatalf("activated binding = %+v, err=%v", env, err)
			}
		})
	}
}

func TestAcquireDefersOnlyTemporaryCenterErrors(t *testing.T) {
	for _, tc := range []struct {
		status   int
		code     string
		deferRun bool
	}{
		{status: http.StatusConflict, code: "SaveBlocked", deferRun: true},
		{status: http.StatusConflict, code: "NotReady", deferRun: true},
		{status: http.StatusServiceUnavailable, code: "NotReady", deferRun: true},
		{status: http.StatusServiceUnavailable, code: "ServiceUnavailable"},
		{status: http.StatusConflict, code: "Conflict"},
		{status: http.StatusConflict, code: "LeaseClosed"},
		{status: http.StatusBadRequest, code: "InvalidParameter"},
		{status: http.StatusForbidden, code: "Forbidden"},
	} {
		t.Run(tc.code+"/"+http.StatusText(tc.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).
					Encode(map[string]string{"code": tc.code, "message": "test acquire rejection"})
			}))
			defer server.Close()
			client, err := sdk.NewClient(server.URL, "test", server.Client())
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			backend := &Backend{
				client: client.Sandboxes,
				cfg:    Config{IdleTTLSeconds: 30, RequiredSave: true},
			}
			err = backend.acquire(t.Context(), &durable.RunEnvironment{RequestKey: "acquire"})
			var deferrable interface{ Deferrable() bool }
			if err == nil || (errors.As(err, &deferrable) && deferrable.Deferrable()) != tc.deferRun {
				t.Fatalf("acquire = %v, want deferrable %t", err, tc.deferRun)
			}
		})
	}
}

func TestAcquireAbandonsUnboundPreparingEnvironment(t *testing.T) {
	for _, scenario := range []string{"SaveBlocked", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			store := evaluationStore(t)
			_, pending := submitChatFixture(t, store, "owner", "workspace", durable.AgentConfig{
				Model: durable.ModelSpec{Name: "test", BaseURL: "http://localhost/v1"}, MaxTurns: 2,
			}, "work", time.Hour, 2)
			run, err := store.Claim(t.Context(), "worker", time.Minute)
			if err != nil || run.ID != pending.ID {
				t.Fatalf("claim = %+v, %v", run, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if scenario == "canceled" {
					_, _ = io.Copy(io.Discard, r.Body)
					cancel()
					<-r.Context().Done()
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"code":"SaveBlocked","message":"required save is incomplete"}`))
			}))
			defer server.Close()
			backend, err := New(ctx, store, Config{
				Endpoint: server.URL, Token: "test", Workspace: "/workspace", AcquireKey: "acquire",
				RunID: run.ID, Epoch: run.Epoch, WorkerID: run.WorkerID,
			})
			if err == nil || backend != nil {
				t.Fatalf("backend = %+v, %v", backend, err)
			}
			if scenario == "canceled" && !errors.Is(err, context.Canceled) {
				t.Fatalf("acquire error = %v, want cancellation", err)
			}
			env, err := store.GetEnvironment(t.Context(), run.ID, "acquire")
			if err != nil || env.Status != durable.EnvironmentLost || env.SandboxID != "" {
				t.Fatalf("environment = %+v, %v, want unbound Lost", env, err)
			}
		})
	}
}

func TestBackendExecAndCloseUseCurrentGeneration(t *testing.T) {
	var logOutput bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logOutput, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	execs := make(chan sdk.ExecSandboxRequest, 1)
	releases := make(chan sdk.ReleaseSandboxRequest, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/sandboxes/hot/operations":
			var req sdk.ExecSandboxRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			execs <- req
			_, _ = w.Write([]byte(`{"id":"command","status":"Succeeded","exitCode":0}`))
		case "/v1/sandboxes/hot/release":
			var req sdk.ReleaseSandboxRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			releases <- req
			switch {
			case req.ForceDestroy:
				_, _ = w.Write([]byte(`{"id":"hot","status":"Destroyed"}`))
			case len(releases) == 1:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"NotReady","message":"try again"}`))
			default:
				_, _ = w.Write([]byte(`{"id":"hot","status":"Idle"}`))
			}
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := sdk.NewClient(server.URL, "test", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	newBackend := func(ttl int64) *Backend {
		return &Backend{
			client: client.Sandboxes, sandboxID: "hot", leaseID: "lease", generation: 4, reusable: true,
			cfg: Config{RunID: "run", Epoch: 2, WorkerID: "worker", IdleTTLSeconds: ttl},
		}
	}
	backend := newBackend(31)
	// A nil store and an environment ID make a second projection on Idle fail the test.
	backend.envID = "environment"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err = backend.executeScript(WithOperationID(ctx, "run:step"), "command", "true"); err != nil {
		t.Fatal(err)
	}
	if req := <-execs; req.LeaseID != "lease" || req.Generation != 4 || req.RequestKey != "command:run:step" {
		t.Fatalf("exec = %+v", req)
	}
	if err = backend.Close(
		ctx,
		ReleaseDetach,
	); err != nil || backend.Released() || !backend.detached ||
		len(releases) != 0 {
		t.Fatalf("detach = %v, released=%t, requests=%d", err, backend.Released(), len(releases))
	}
	if err = backend.Close(ctx, ReleaseIdle); err == nil || backend.Released() {
		t.Fatalf("failed release = %v, released=%t", err, backend.Released())
	}
	var warning map[string]any
	if err := json.Unmarshal(logOutput.Bytes(), &warning); err != nil || warning["level"] != "WARN" ||
		warning["runID"] != "run" || warning["sandboxID"] != "hot" || warning["leaseID"] != "lease" ||
		warning["generation"] != float64(4) || warning["mode"] != "idle" || warning["err"] == nil {
		t.Fatalf("release warning = %s, err=%v", logOutput.String(), err)
	}
	if err = backend.Close(ctx, ReleaseIdle); err != nil || !backend.Released() {
		t.Fatalf("release retry = %v, released=%t", err, backend.Released())
	}
	for _, entry := range []struct {
		backend *Backend
		mode    ReleaseMode
	}{
		{backend: newBackend(31), mode: ReleaseDestroy}, {backend: newBackend(0), mode: ReleaseIdle},
	} {
		if err = entry.backend.Close(ctx, entry.mode); err != nil || !entry.backend.Released() {
			t.Fatalf("destroy = %v, released=%t", err, entry.backend.Released())
		}
	}
	if len(releases) != 4 {
		t.Fatalf("release requests = %d", len(releases))
	}
	for i := range 4 {
		req := <-releases
		wantTTL := int64(31)
		if i >= 2 {
			wantTTL = 0
		}
		if req.LeaseID != "lease" || req.Generation != 4 || req.RunID != "run" || req.RunEpoch != 2 ||
			req.WorkerID != "worker" || req.ForceDestroy != (i >= 2) || req.IdleTTLSeconds != wantTTL {
			t.Fatalf("release %d = %+v", i, req)
		}
	}
}

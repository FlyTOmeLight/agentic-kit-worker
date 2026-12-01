package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestSandboxEnvironmentConfig(t *testing.T) {
	for _, test := range []struct {
		name        string
		goalID      string
		parentID    string
		restoreID   string
		persist     bool
		requireSave bool
	}{
		{name: "standalone root"},
		{name: "Goal root", goalID: "goal", requireSave: true},
		{name: "Goal child", goalID: "goal", parentID: "parent", requireSave: true},
		{name: "child with explicit restore", parentID: "parent", restoreID: "source", requireSave: true},
		{name: "persistent workspace without explicit restore", persist: true, requireSave: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := sandboxEnvironmentConfig(durable.Spec{
				Filesystem: &durable.FilesystemBinding{
					RestoreFromSandboxID: test.restoreID,
					PersistWorkspace:     test.persist,
					IdleTTLSeconds:       37,
				},
			}, engine.RunContext{GoalID: test.goalID, ParentRunID: test.parentID, SessionID: "session", ProjectID: "project"})
			if config.SessionID != "session" || config.ProjectID != "project" ||
				config.IdleTTLSeconds != 37 {
				t.Fatalf("session reuse config = %+v", config)
			}
			if config.RequiredSave != test.requireSave || config.RestoreFromSandboxID != test.restoreID {
				t.Fatalf(
					"RequiredSave=%t, restore=%q",
					config.RequiredSave,
					config.RestoreFromSandboxID,
				)
			}
		})
	}
}

func TestHTTPToolContract(t *testing.T) {
	for _, kind := range []string{"", "HTTP"} {
		t.Run("kind="+kind, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/tools/search" ||
					r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("unexpected request: %s %s %v", r.Method, r.URL.Path, r.Header)
				}
				var body map[string]string
				if err := json.NewDecoder(r.Body).
					Decode(&body); err != nil || body["q"] != "value" ||
					len(body) != 1 {
					t.Errorf("arguments changed: %v, %v", body, err)
				}
				fmt.Fprint(w, `{"result":"ok"}`)
			}))
			defer server.Close()
			_, bindings, err := Build(
				context.Background(),
				nil,
				durable.Spec{
					Model: durable.ModelSpec{Name: "model", BaseURL: server.URL},
					Tools: []durable.ToolSpec{
						{
							Name:       "search",
							Kind:       kind,
							URL:        server.URL + "/tools/search",
							Policy:     durable.ReadOnly,
							Parameters: json.RawMessage(`{"type":"object"}`),
						},
					},
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			got, err := bindings["search"].Tool.InvokableRun(context.Background(), `{"q":"value"}`)
			if err != nil || got != `{"result":"ok"}` {
				t.Fatalf("got %q, error %v", got, err)
			}
		})
	}
}

func TestBuildRejectsUnsupportedToolKind(t *testing.T) {
	_, _, err := Build(
		context.Background(),
		nil,
		durable.Spec{
			Model: durable.ModelSpec{Name: "model", BaseURL: "http://localhost"},
			Tools: []durable.ToolSpec{
				{
					Name:       "search",
					Kind:       "unsupported",
					Policy:     durable.ReadOnly,
					Parameters: json.RawMessage(`{"type":"object"}`),
				},
			},
		},
	)
	if err == nil || !strings.Contains(err.Error(), "unsupported tool kind") {
		t.Fatalf("expected unsupported kind error, got %v", err)
	}
}

func TestToolScopeComesFromFrozenRunNotModelArguments(t *testing.T) {
	scope := durable.Scope{
		TenantID:  "tenant",
		ProjectID: "project",
		ActorID:   "actor",
		TaskID:    "task",
		RoundID:   "round",
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got durable.Scope
		if err := json.Unmarshal([]byte(r.Header.Get("X-Agentic-Scope")), &got); err != nil || got != scope {
			t.Errorf("scope: %+v %v", got, err)
		}
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer server.Close()
	_, bindings, err := Build(
		context.Background(),
		nil,
		durable.Spec{
			Scope: &scope,
			Model: durable.ModelSpec{Name: "model", BaseURL: server.URL},
			Tools: []durable.ToolSpec{
				{
					Name:       "read_file",
					URL:        server.URL,
					Policy:     durable.ReadOnly,
					Parameters: json.RawMessage(`{"type":"object"}`),
				},
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = bindings["read_file"].Tool.InvokableRun(
		context.Background(),
		`{"roundID":"forged","path":"source.go"}`,
	); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPToolRetainsStructuredFailureReason(t *testing.T) {
	cases := []struct{ body, want string }{
		{body: `{"error":"before must match exactly once"}`, want: "before must match exactly once"},
		{
			body: `{"error":{"code":"EXECUTION_REVOKED","message":"execution stopped"}}`,
			want: "EXECUTION_REVOKED: execution stopped",
		},
		{body: `<html>unavailable</html>`, want: "HTTP 409"},
	}
	for _, tc := range cases {
		t.Run(tc.want, func(t *testing.T) {
			server := httptest.NewServer(
				http.HandlerFunc(
					func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(409); fmt.Fprint(w, tc.body) },
				),
			)
			defer server.Close()
			tool := &httpTool{
				spec:   durable.ToolSpec{Name: "edit_file", Kind: "HTTP", URL: server.URL},
				client: server.Client(),
			}
			_, err := tool.InvokableRun(context.Background(), `{}`)
			if err == nil || !strings.Contains(err.Error(), tc.want) ||
				!strings.Contains(err.Error(), "edit_file") {
				t.Fatalf("failure reason lost: %v", err)
			}
		})
	}
}

func TestBuildRejectsInvalidToolsets(t *testing.T) {
	builder := NewBuilder(BuilderOptions{BrowserEnabled: true})
	for _, tc := range []struct {
		name       string
		toolsets   []string
		filesystem *durable.FilesystemBinding
		want       string
	}{
		{name: "unknown", toolsets: []string{"unknown"}, want: `unknown toolset "unknown"`},
		{name: "duplicate filesystem", toolsets: []string{"filesystem", "filesystem"}, want: `duplicate toolset "filesystem"`},
		{name: "duplicate browser", toolsets: []string{"browser", "browser"}, want: `duplicate toolset "browser"`},
		{name: "browser without sandbox", toolsets: []string{"browser"}, want: "requires a Sandbox filesystem binding"},
		{name: "browser with AIO", toolsets: []string{"browser"}, filesystem: &durable.FilesystemBinding{Provider: "AIO"}, want: "requires a Sandbox filesystem binding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := builder.Build(
				t.Context(),
				nil,
				durable.Spec{Toolsets: tc.toolsets, Filesystem: tc.filesystem},
			)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("build error=%v, want %q", err, tc.want)
			}
		})
	}
}

func TestBuildRejectsBrowserToolsetByDefault(t *testing.T) {
	_, _, err := Build(t.Context(), nil, durable.Spec{
		Toolsets:   []string{durable.ToolsetBrowser},
		Filesystem: &durable.FilesystemBinding{Provider: "Sandbox", Workspace: "/workspace"},
	})
	if err == nil || err.Error() != "browser toolset is disabled" {
		t.Fatalf("build error=%v", err)
	}
}

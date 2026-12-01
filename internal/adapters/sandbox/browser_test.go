package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/cloudwego/eino/adk/filesystem"
)

type browserReceiptClient struct {
	sdk.SandboxAPI
	invoke func(*sdk.BrowserActionRequest) (*sdk.SandboxBrowserResult, error)
	lookup func(*sdk.GetSandboxOperationRequest) (*sdk.SandboxOperation, error)
}

func (c browserReceiptClient) BrowserAction(
	_ context.Context,
	req *sdk.BrowserActionRequest,
) (*sdk.SandboxBrowserResult, error) {
	return c.invoke(req)
}

func (c browserReceiptClient) GetOperation(
	_ context.Context,
	req *sdk.GetSandboxOperationRequest,
) (*sdk.SandboxOperation, error) {
	return c.lookup(req)
}

func TestBrowserActionVerifiesDirectAndRecoveredReceipts(t *testing.T) {
	const success = `{"browserSessionId":"driver-session","result":{"text":"original snapshot"},"sideEffect":false}`
	const screenshotOK = `{"browserSessionId":"driver-session","result":{"captured":true},"sideEffect":false,"artifact":{"path":"/workspace/.browser-screenshots/screenshot-op.png","relativePath":".browser-screenshots/screenshot-op.png","displayPath":"/workspace/sub/.browser-screenshots/screenshot-op.png","sizeBytes":512,"sha256":"abc"}}`
	const screenshotOtherOp = `{"browserSessionId":"driver-session","result":{"captured":true},"sideEffect":false,"artifact":{"path":"/workspace/.browser-screenshots/screenshot-other.png","relativePath":".browser-screenshots/screenshot-other.png","sizeBytes":512,"sha256":"abc"}}`
	const screenshotBadDisplay = `{"browserSessionId":"driver-session","result":{"captured":true},"sideEffect":false,"artifact":{"path":"/workspace/.browser-screenshots/screenshot-op.png","relativePath":".browser-screenshots/screenshot-op.png","displayPath":"/workspace/sub/.browser-screenshots/screenshot-other.png","sizeBytes":512,"sha256":"abc"}}`
	const screenshotBadRel = `{"browserSessionId":"driver-session","result":{"captured":true},"sideEffect":false,"artifact":{"path":"/workspace/.browser-screenshots/screenshot-op.png","relativePath":".browser-screenshots/screenshot-other.png","sizeBytes":512,"sha256":"abc"}}`
	const failure = `{"browserSessionId":"driver-session","error":"stale ref","correctable":true,"sideEffect":false}`
	cause := errors.New("response lost")
	lookupErr := errors.New("lookup unavailable")
	for _, path := range []string{"direct", "transport recovery", "unknown status recovery"} {
		t.Run(path, func(t *testing.T) {
			for _, tc := range []struct {
				name, action, output string
				change               func(*sdk.SandboxOperation)
				wantUnknown          bool
				recoveryOnly         bool
				missingOp            bool
				lookupError          error
			}{
				{name: "succeeded", output: success},
				{name: "failed", output: failure, change: func(op *sdk.SandboxOperation) { op.Status = sdk.SandboxOpFailed }},
				{name: "missing operation ID", output: success, change: func(op *sdk.SandboxOperation) { op.ID = "" }, wantUnknown: true},
				{name: "other operation ID", output: success, change: func(op *sdk.SandboxOperation) { op.ID = "other" }, wantUnknown: true},
				{name: "other sandbox", output: success, change: func(op *sdk.SandboxOperation) { op.SandboxID = "other" }, wantUnknown: true},
				{name: "other lease", output: success, change: func(op *sdk.SandboxOperation) { op.LeaseID = "other" }, wantUnknown: true},
				{name: "other request key", output: success, change: func(op *sdk.SandboxOperation) { op.RequestKey = "other" }, wantUnknown: true},
				{name: "other kind", output: success, change: func(op *sdk.SandboxOperation) { op.Kind = "browser:click" }, wantUnknown: true},
				{name: "pending", output: success, change: func(op *sdk.SandboxOperation) { op.Status = sdk.SandboxOpPending }, wantUnknown: true},
				{name: "dispatch started", output: success, change: func(op *sdk.SandboxOperation) { op.Status = "DispatchStarted" }, wantUnknown: true},
				{name: "empty status", output: success, change: func(op *sdk.SandboxOperation) { op.Status = "" }, wantUnknown: true},
				{name: "unknown", output: success, change: func(op *sdk.SandboxOperation) { op.Status = sdk.SandboxOpUnknown }, wantUnknown: true},
				{name: "failed without error", output: success, change: func(op *sdk.SandboxOperation) { op.Status = sdk.SandboxOpFailed }, wantUnknown: true},
				{name: "succeeded with error", output: failure, wantUnknown: true},
				{name: "missing session", output: `{"result":{}}`, wantUnknown: true},
				{name: "missing screenshot artifact", action: "screenshot", output: success, wantUnknown: true},
				{name: "valid screenshot artifact", action: "screenshot", output: screenshotOK},
				{name: "screenshot from another operation", action: "screenshot", output: screenshotOtherOp, wantUnknown: true},
				{name: "screenshot display filename mismatch", action: "screenshot", output: screenshotBadDisplay, wantUnknown: true},
				{name: "screenshot relative filename mismatch", action: "screenshot", output: screenshotBadRel, wantUnknown: true},
				{name: "malformed persisted output", output: `[]`, wantUnknown: true, recoveryOnly: true},
				{name: "missing operation", output: success, wantUnknown: true, missingOp: true},
				{name: "lookup failed", output: success, wantUnknown: true, recoveryOnly: true, lookupError: lookupErr},
			} {
				direct := path == "direct"
				if direct && tc.recoveryOnly {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					action := tc.action
					if action == "" {
						action = "snapshot"
					}
					key := "browser:" + action + ":run:step"
					op := &sdk.SandboxOperation{
						ID:         "op",
						SandboxID:  "sb",
						LeaseID:    "current",
						RequestKey: key,
						Kind:       "browser:" + action,
						Status:     sdk.SandboxOpSucceeded,
						Output:     tc.output,
					}
					if tc.change != nil {
						tc.change(op)
					}
					if tc.missingOp {
						op = nil
					}
					wantDispatch := &sdk.BrowserActionRequest{
						ID:             "sb",
						LeaseID:        "current",
						Generation:     2,
						Action:         action,
						RequestKey:     key,
						TimeoutSeconds: 17,
						Params:         json.RawMessage(`{}`),
					}
					var calls, lookups int
					backend := &Backend{
						cfg: Config{
							BrowserEnabled: true,
						},
						sandboxID:  "sb",
						leaseID:    "current",
						generation: 2,
						client: browserReceiptClient{
							invoke: func(req *sdk.BrowserActionRequest) (*sdk.SandboxBrowserResult, error) {
								calls++
								if !reflect.DeepEqual(req, wantDispatch) {
									t.Fatalf(
										"dispatch request=%+v, want %+v",
										req,
										wantDispatch,
									)
								}
								result := &sdk.SandboxBrowserResult{OperationID: "op"}
								switch path {
								case "direct":
									result.Operation = op
									if err := json.Unmarshal(
										[]byte(tc.output),
										&result.Receipt,
									); err != nil {
										t.Fatal(err)
									}
								case "transport recovery":
									return result, cause
								case "unknown status recovery":
									result.Status = sdk.SandboxOpUnknown
								}
								return result, nil
							},
							lookup: func(req *sdk.GetSandboxOperationRequest) (*sdk.SandboxOperation, error) {
								lookups++
								if req.ID != "sb" || req.OperationID != "op" {
									t.Fatalf("lookup request=%+v", req)
								}
								if tc.lookupError != nil {
									return nil, tc.lookupError
								}
								return op, nil
							},
						},
					}
					receipt, err := backend.BrowserAction(
						WithOperationID(t.Context(), "run:step"),
						action,
						json.RawMessage(`{}`),
						17,
					)
					wantLookups := 0
					if !direct || (op != nil && op.Status == sdk.SandboxOpUnknown) {
						wantLookups = 1
					}
					if calls != 1 || lookups != wantLookups {
						t.Fatalf(
							"calls=%d lookups=%d, want 1 and %d",
							calls,
							lookups,
							wantLookups,
						)
					}
					if tc.wantUnknown {
						var unknown *OutcomeUnknown
						if receipt != nil || !errors.As(err, &unknown) ||
							unknown.OperationID != "op" ||
							(path == "transport recovery" && !errors.Is(err, cause)) {
							t.Fatalf("receipt=%+v err=%v", receipt, err)
						}
						return
					}
					if err != nil || receipt == nil ||
						receipt.BrowserSessionID != "driver-session" ||
						!receipt.ConfirmedNoSideEffect() {
						t.Fatalf("receipt=%+v err=%v", receipt, err)
					}
					if op.Status == sdk.SandboxOpFailed {
						if receipt.Error != "stale ref" || !receipt.Correctable {
							t.Fatalf("failed receipt=%+v", receipt)
						}
					} else if action == "screenshot" {
						if receipt.Artifact == nil ||
							receipt.Artifact.Path != "/workspace/.browser-screenshots/screenshot-op.png" {
							t.Fatalf("screenshot receipt=%+v", receipt)
						}
					} else if string(receipt.Result) != `{"text":"original snapshot"}` {
						t.Fatalf("result=%s", receipt.Result)
					}
				})
			}
		})
	}
}

func TestBrowserActionRequiresEnabledRunAndOperationID(t *testing.T) {
	noDispatch := browserReceiptClient{invoke: func(*sdk.BrowserActionRequest) (*sdk.SandboxBrowserResult, error) {
		t.Fatal("unbound operation reached Sandbox Center")
		return nil, nil
	}}
	for _, b := range []*Backend{
		{client: noDispatch},
		{client: noDispatch, evaluationOnly: true, cfg: Config{BrowserEnabled: true}},
		{client: noDispatch, detached: true, cfg: Config{BrowserEnabled: true}},
	} {
		if _, err := b.BrowserAction(
			WithOperationID(t.Context(), "run:step"),
			"snapshot",
			nil,
			10,
		); err == nil {
			t.Error("expected a browser capability or lease error")
		}
	}
	b := &Backend{client: noDispatch, cfg: Config{BrowserEnabled: true}}
	if _, err := b.BrowserAction(t.Context(), "snapshot", nil, 10); err == nil {
		t.Error("expected a missing operation ID error")
	}
}

func TestExecPreservesOperationIDOnBadGateway(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/sandboxes/sb/operations" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Sandbox-Operation-ID", "exec-op")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"code":"OutcomeUnknown","message":"outcome unknown"}`))
	}))
	defer server.Close()
	client, err := sdk.NewClient(server.URL, "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	backend := &Backend{sandboxID: "sb", leaseID: "lease", generation: 1, client: client.Sandboxes}
	result, err := backend.Execute(
		WithOperationID(t.Context(), "run:step"),
		&filesystem.ExecuteRequest{Command: "true"},
	)
	var unknown *OutcomeUnknown
	if result != nil || !errors.As(err, &unknown) || unknown.OperationID != "exec-op" || unknown.Unwrap() == nil {
		t.Fatalf("exec result=%+v err=%v", result, err)
	}
}

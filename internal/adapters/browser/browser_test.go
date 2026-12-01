package browser

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/browserpolicy"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
)

type actionBackend func(string, json.RawMessage, int) (*browserpolicy.Receipt, error)

func (b actionBackend) BrowserAction(
	_ context.Context,
	action string,
	params json.RawMessage,
	timeout int,
) (*browserpolicy.Receipt, error) {
	return b(action, params, timeout)
}

func TestBrowserActions(t *testing.T) {
	const screenshot = "/workspace/.browser-screenshots/screenshot-op.png"
	const displayScreenshot = "/workspace/sub/.browser-screenshots/screenshot-op.png"
	cases := []struct {
		action, input, params, result string
		timeout                       int
	}{
		{
			action:  "navigate",
			input:   `{"url":"https://example.com/","timeout_seconds":3}`,
			params:  `{"url":"https://example.com/"}`,
			result:  `{"url":"https://example.com/"}`,
			timeout: 3,
		},
		{
			action:  "snapshot",
			input:   `{"timeout_seconds":0}`,
			params:  `{}`,
			result:  `{"text":"e1: link","truncated":false}`,
			timeout: 17,
		},
		{
			action:  "click",
			input:   `{"ref":"e1","browser_session_id":"session"}`,
			params:  `{"ref":"e1","browserSessionId":"session"}`,
			result:  `{"url":"https://example.com/"}`,
			timeout: 17,
		},
		{
			action:  "type",
			input:   `{"ref":"e2","browser_session_id":"session","text":""}`,
			params:  `{"ref":"e2","browserSessionId":"session","text":""}`,
			result:  `{}`,
			timeout: 17,
		},
		{action: "press_key", input: `{"key":"Escape"}`, params: `{"key":"Escape"}`, result: `{}`, timeout: 17},
		{
			action:  "press_key",
			input:   `{"key":"Enter","ref":"e2","browser_session_id":"session"}`,
			params:  `{"key":"Enter","ref":"e2","browserSessionId":"session"}`,
			result:  `{}`,
			timeout: 17,
		},
		{
			action:  "select",
			input:   `{"ref":"e3","browser_session_id":"session","value":""}`,
			params:  `{"ref":"e3","browserSessionId":"session","value":""}`,
			result:  `{}`,
			timeout: 17,
		},
		{
			action:  "scroll",
			input:   `{"x":-3.5,"y":10000}`,
			params:  `{"x":-3.5,"y":10000}`,
			result:  `{}`,
			timeout: 17,
		},
		{
			action:  "tabs",
			input:   `{"command":"list"}`,
			params:  `{"command":"list"}`,
			result:  `{"tabs":[{"index":0,"url":"https://example.com/","active":true}]}`,
			timeout: 17,
		},
		{
			action:  "tabs",
			input:   `{"command":"new","url":"https://example.com/"}`,
			params:  `{"command":"new","url":"https://example.com/"}`,
			result:  `{"tabs":[]}`,
			timeout: 17,
		},
		{
			action:  "tabs",
			input:   `{"command":"new","url":""}`,
			params:  `{"command":"new"}`,
			result:  `{"tabs":[]}`,
			timeout: 17,
		},
		{
			action:  "tabs",
			input:   `{"command":"switch","index":0}`,
			params:  `{"command":"switch","index":0}`,
			result:  `{"tabs":[]}`,
			timeout: 17,
		},
		{
			action:  "tabs",
			input:   `{"command":"close","index":0}`,
			params:  `{"command":"close","index":0}`,
			result:  `{"tabs":[]}`,
			timeout: 17,
		},
		{action: "screenshot", input: `{}`, params: `{}`, result: `{"captured":true}`, timeout: 17},
	}
	for _, tc := range cases {
		t.Run(tc.action+"/"+tc.input, func(t *testing.T) {
			calls := 0
			backend := actionBackend(
				func(action string, params json.RawMessage, timeout int) (*browserpolicy.Receipt, error) {
					calls++
					if action != tc.action || timeout != tc.timeout ||
						!reflect.DeepEqual(
							jsonObject(t, string(params)),
							jsonObject(t, tc.params),
						) {
						t.Fatalf("dispatch %s %s timeout=%d", action, params, timeout)
					}
					return &browserpolicy.Receipt{
						BrowserSessionID: "session",
						Result:           json.RawMessage(tc.result),
						Artifact: &browserpolicy.Artifact{
							Path:         screenshot,
							RelativePath: ".browser-screenshots/screenshot-op.png",
							DisplayPath:  displayScreenshot,
							SizeBytes:    512,
							SHA256:       "abc",
						},
					}, nil
				},
			)
			bindings, err := Bindings(backend, "/workspace/sub", &browserpolicy.Policy{MaxTimeoutSec: 17})
			if err != nil || len(bindings) != 9 {
				t.Fatalf("build browser tools: count=%d err=%v", len(bindings), err)
			}
			binding := bindings["browser_"+tc.action]
			wantPolicy := durable.Unsafe
			if tc.action == "snapshot" {
				wantPolicy = durable.ReadOnly
			}
			if binding.Tool == nil || binding.Policy != wantPolicy {
				t.Fatalf("binding=%+v, want policy %s", binding, wantPolicy)
			}
			result, err := binding.Tool.InvokableRun(t.Context(), tc.input)
			if err != nil || calls != 1 {
				t.Fatalf("calls=%d result=%s err=%v", calls, result, err)
			}
			want := jsonObject(t, tc.result)
			want["browser_session_id"] = "session"
			if tc.action == "screenshot" {
				want["path"], want["relative_path"] = screenshot, ".browser-screenshots/screenshot-op.png"
				want["display_path"] = displayScreenshot
				want["size_bytes"], want["sha256"] = float64(512), "abc"
			}
			if !reflect.DeepEqual(jsonObject(t, result), want) {
				t.Fatalf("result=%s, want=%v", result, want)
			}
		})
	}
}

func jsonObject(t *testing.T, raw string) map[string]any {
	t.Helper()
	var result map[string]any
	if err := json.Unmarshal([]byte(raw), &result); err != nil || result == nil {
		t.Fatalf("expected JSON object, got %s: %v", raw, err)
	}
	return result
}

func isCorrectable(err error) bool {
	var input interface{ Correctable() bool }
	return errors.As(err, &input) && input.Correctable()
}

func TestBrowserRejectsInvalidArgumentsBeforeDispatch(t *testing.T) {
	backend := actionBackend(func(string, json.RawMessage, int) (*browserpolicy.Receipt, error) {
		t.Fatal("invalid arguments reached Sandbox Center")
		return nil, nil
	})
	bindings, err := Bindings(backend, "/workspace", &browserpolicy.Policy{
		AllowedDomains: []string{
			"example.com",
			"blocked.example.com",
		},
		BlockedDomains: []string{"blocked.example.com"},
		MaxTimeoutSec:  12,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, url := range []string{"file:///etc/hosts", "http://example.com/", "https://127.0.0.1/", "https://app.internal/", "https://example.com/?access_token=private", "https://blocked.example.com/", "https://other.example/"} {
		for name, args := range map[string]string{
			"browser_navigate": `{"url":"` + url + `"}`,
			"browser_tabs":     `{"command":"new","url":"` + url + `"}`,
		} {
			if _, err := bindings[name].Tool.InvokableRun(t.Context(), args); !isCorrectable(err) {
				t.Errorf("%s %s: expected correctable input error, got %v", name, args, err)
			}
		}
	}
	for _, tc := range []struct{ name, args string }{
		{name: "browser_navigate", args: `{}`},
		{name: "browser_snapshot", args: `null`},
		{name: "browser_snapshot", args: `{"timeout_seconds":-1}`},
		{name: "browser_snapshot", args: `{"timeout_seconds":13}`},
		{name: "browser_snapshot", args: `{"timeout_seconds":1.25}`},
		{name: "browser_snapshot", args: `{"script":"1+1"}`},
		{name: "browser_click", args: `{"ref":"e1"}`},
		{name: "browser_type", args: `{"ref":"e1","browser_session_id":"session"}`},
		{name: "browser_press_key", args: `{"ref":"e1","key":"Enter"}`},
		{name: "browser_select", args: `{"ref":"e1","browser_session_id":"session"}`},
		{name: "browser_scroll", args: `{"y":-10001}`},
		{name: "browser_tabs", args: `{"command":"reload"}`},
		{name: "browser_tabs", args: `{"command":"switch"}`},
		{name: "browser_tabs", args: `{"command":"close","index":-1}`},
		{name: "browser_tabs", args: `{"command":"list","url":"https://example.com/"}`},
		{name: "browser_screenshot", args: `{"path":"/workspace/screenshot.png"}`},
	} {
		if _, err := bindings[tc.name].Tool.InvokableRun(t.Context(), tc.args); !isCorrectable(err) {
			t.Errorf("%s %s: expected correctable input error, got %v", tc.name, tc.args, err)
		}
	}
}

func TestBrowserReceiptErrors(t *testing.T) {
	for _, tc := range []struct {
		name, fields    string
		wantCorrectable bool
	}{
		{name: "confirmed no side effect", fields: `"correctable":true,"sideEffect":false`, wantCorrectable: true},
		{name: "side effect", fields: `"correctable":true,"sideEffect":true`},
		{name: "side effect omitted", fields: `"correctable":true`},
		{name: "side effect null", fields: `"correctable":true,"sideEffect":null`},
		{name: "remote failure", fields: `"correctable":false,"sideEffect":false`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var receipt browserpolicy.Receipt
			if err := json.Unmarshal(
				[]byte(`{"browserSessionId":"session","error":"stale ref",`+tc.fields+`}`),
				&receipt,
			); err != nil {
				t.Fatal(err)
			}
			bindings, err := Bindings(
				actionBackend(func(string, json.RawMessage, int) (*browserpolicy.Receipt, error) {
					return &receipt, nil
				}),
				"/workspace",
				nil,
			)
			if err != nil {
				t.Fatal(err)
			}
			_, err = bindings[durable.BrowserClickToolName].Tool.InvokableRun(
				t.Context(),
				`{"ref":"e1","browser_session_id":"session"}`,
			)
			if err == nil || err.Error() != "stale ref" || isCorrectable(err) != tc.wantCorrectable {
				t.Fatalf("receipt error=%v correctable=%t", err, isCorrectable(err))
			}
		})
	}
}

func TestBrowserScreenshotDisplayFilenameMismatch(t *testing.T) {
	bindings, err := Bindings(
		actionBackend(func(string, json.RawMessage, int) (*browserpolicy.Receipt, error) {
			return &browserpolicy.Receipt{
				BrowserSessionID: "session",
				Result:           json.RawMessage(`{"captured":true}`),
				Artifact: &browserpolicy.Artifact{
					Path:         "/workspace/.browser-screenshots/screenshot-op.png",
					RelativePath: ".browser-screenshots/screenshot-op.png",
					DisplayPath:  "/workspace/sub/.browser-screenshots/screenshot-other.png",
					SizeBytes:    512,
					SHA256:       "abc",
				},
			}, nil
		}),
		"/workspace/sub",
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bindings[durable.BrowserScreenshotToolName].Tool.InvokableRun(t.Context(), `{}`); err == nil {
		t.Fatal("expected display filename mismatch to be rejected")
	}
}

// Package browser exposes the restricted Sandbox Center browser actions to the model.
package browser

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/browserpolicy"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"
	"github.com/eino-contrib/jsonschema"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

type Backend interface {
	BrowserAction(context.Context, string, json.RawMessage, int) (*browserpolicy.Receipt, error)
}

type definition struct {
	name        string
	description string
	policy      durable.Policy
	properties  string
	required    []string
}

const elementProperties = `"ref":{"type":"string","minLength":1,"description":"Reference from the latest snapshot"},` +
	`"browser_session_id":{"type":"string","minLength":1,"description":"Session ID from the snapshot"}`

var definitions = []definition{
	{
		name: durable.BrowserNavigateToolName, policy: durable.Unsafe,
		description: "Open a URL allowed by the browser policy in the current tab.",
		properties:  `"url":{"type":"string","minLength":1}`, required: []string{"url"},
	},
	{
		name:        durable.BrowserSnapshotToolName,
		policy:      durable.ReadOnly,
		description: "Read visible text and element references in the current tab. Use its session ID and refs to interact.",
	},
	{
		name: durable.BrowserClickToolName, policy: durable.Unsafe,
		description: "Click an element from the latest snapshot.",
		properties:  elementProperties, required: []string{"ref", "browser_session_id"},
	},
	{
		name:        durable.BrowserTypeToolName,
		policy:      durable.Unsafe,
		description: "Fill an editable element from the latest snapshot.",
		properties:  elementProperties + `,"text":{"type":"string"}`,
		required:    []string{"ref", "browser_session_id", "text"},
	},
	{
		name:        durable.BrowserPressKeyToolName,
		policy:      durable.Unsafe,
		description: "Press a key in the current tab or on a referenced element. Supply the snapshot session ID with a ref.",
		properties:  elementProperties + `,"key":{"type":"string","minLength":1}`,
		required:    []string{"key"},
	},
	{
		name:        durable.BrowserSelectToolName,
		policy:      durable.Unsafe,
		description: "Select an option by value on an element from the latest snapshot.",
		properties:  elementProperties + `,"value":{"type":"string"}`,
		required:    []string{"ref", "browser_session_id", "value"},
	},
	{
		name: durable.BrowserScrollToolName, policy: durable.Unsafe,
		description: "Scroll by horizontal or vertical deltas in the current tab.",
		properties: `"x":{"type":"number","minimum":-10000,"maximum":10000},` +
			`"y":{"type":"number","minimum":-10000,"maximum":10000}`,
	},
	{
		name:        durable.BrowserTabsToolName,
		policy:      durable.Unsafe,
		description: "List, open, switch or close tabs. Use a zero-based index for switch and close, or an optional URL for new.",
		properties: `"command":{"type":"string","enum":["list","new","switch","close"]},` +
			`"index":{"type":"integer","minimum":0},"url":{"type":"string"}`,
		required: []string{"command"},
	},
	{
		name: durable.BrowserScreenshotToolName, policy: durable.Unsafe,
		description: "Save a PNG screenshot of the current tab in the sandbox workspace.",
	},
}

type browserTool struct {
	info      *schema.ToolInfo
	validate  func(string) error
	backend   Backend
	action    string
	policy    browserpolicy.Policy
	workspace string
}

// Bindings constructs only browser tools using the current run's frozen policy.
func Bindings(backend Backend, workspace string, config *browserpolicy.Policy) (map[string]engine.Binding, error) {
	var policy browserpolicy.Policy
	if config != nil {
		policy = *config
	}
	if err := browserpolicy.ValidatePolicy(policy); err != nil {
		return nil, err
	}
	policy = policy.Normalized()
	bindings := make(map[string]engine.Binding, len(definitions))
	for _, def := range definitions {
		properties := `"timeout_seconds":{"type":"integer","minimum":0,"maximum":` +
			strconv.Itoa(policy.MaxTimeoutSec) + `,"description":"0 uses the browser policy default"}`
		if def.properties != "" {
			properties += "," + def.properties
		}
		var parameters jsonschema.Schema
		if err := json.Unmarshal([]byte(`{"type":"object","additionalProperties":false,"properties":{`+
			properties+`}}`), &parameters); err != nil {
			return nil, err
		}
		parameters.Required = def.required
		if def.name == durable.BrowserPressKeyToolName {
			parameters.DependentRequired = map[string][]string{"ref": {"browser_session_id"}}
		}
		info := &schema.ToolInfo{
			Name: def.name, Desc: def.description,
			ParamsOneOf: schema.NewParamsOneOfByJSONSchema(&parameters),
		}
		validate, err := engine.CompileArguments(info)
		if err != nil {
			return nil, fmt.Errorf("compile %s arguments: %w", def.name, err)
		}
		bindings[def.name] = engine.Binding{
			Policy: def.policy, Validate: validate,
			Tool: &browserTool{
				info:      info,
				validate:  validate,
				backend:   backend,
				action:    strings.TrimPrefix(def.name, durable.BrowserToolPrefix),
				policy:    policy,
				workspace: workspace,
			},
		}
	}
	return bindings, nil
}

func (t *browserTool) Info(context.Context) (*schema.ToolInfo, error) { return t.info, nil }

type inputError struct{ error }

func (inputError) Correctable() bool { return true }

type reviewError struct{ error }

func (reviewError) ReviewRequired() bool { return true }

func (t *browserTool) InvokableRun(ctx context.Context, input string, _ ...tool.Option) (string, error) {
	if err := t.validate(input); err != nil {
		return "", inputError{error: err}
	}
	var params map[string]json.RawMessage
	if err := json.Unmarshal([]byte(input), &params); err != nil {
		return "", inputError{error: err}
	}
	timeout := 0
	if raw := params["timeout_seconds"]; raw != nil {
		if err := json.Unmarshal(raw, &timeout); err != nil {
			return "", inputError{error: errors.New("timeout_seconds must be an integer")}
		}
		delete(params, "timeout_seconds")
	}
	if timeout == 0 {
		timeout = t.policy.MaxTimeoutSec
	}
	if sessionID, ok := params["browser_session_id"]; ok {
		params["browserSessionId"] = sessionID
		delete(params, "browser_session_id")
	}
	if err := t.validateAction(params); err != nil {
		return "", inputError{error: err}
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return "", inputError{error: err}
	}
	receipt, err := t.backend.BrowserAction(ctx, t.action, encoded, timeout)
	if err != nil {
		return "", err
	}
	if receipt.Error != "" {
		err := errors.New(receipt.Error)
		if !receipt.ConfirmedNoSideEffect() {
			return "", reviewError{error: err}
		}
		if receipt.Correctable {
			return "", inputError{error: err}
		}
		return "", err
	}
	output := make(map[string]json.RawMessage)
	if len(receipt.Result) > 0 {
		if err := json.Unmarshal(receipt.Result, &output); err != nil || output == nil {
			return "", errors.New("invalid browser result object")
		}
	}
	output["browser_session_id"], _ = json.Marshal(receipt.BrowserSessionID)
	if t.action == "screenshot" {
		artifact := receipt.Artifact
		if artifact == nil || artifact.Path == "" || artifact.SizeBytes <= 0 {
			return "", errors.New("browser screenshot receipt is missing file metadata")
		}
		filename := path.Clean(artifact.Path)
		const canonicalDir = "/workspace/.browser-screenshots"
		base := path.Base(filename)
		if filename != path.Join(canonicalDir, base) || base == "." || base == ".." ||
			strings.ContainsAny(artifact.Path, "\x00\\") {
			return "", errors.New("browser screenshot path is outside the protected screenshot directory")
		}
		if artifact.DisplayPath != "" {
			display := path.Clean(artifact.DisplayPath)
			displayDir := path.Join(t.workspace, ".browser-screenshots")
			displayBase := path.Base(display)
			if !path.IsAbs(displayDir) || display != path.Join(displayDir, displayBase) ||
				displayBase != base || displayBase == "." || displayBase == ".." ||
				strings.ContainsAny(artifact.DisplayPath, "\x00\\") {
				return "", errors.New("browser screenshot display path is outside the bound workspace")
			}
			output["display_path"], _ = json.Marshal(display)
		}
		engine.RecordFileArtifact(ctx, durable.FileArtifact{
			Path: filename, Name: base, MediaType: "image/png",
			SizeBytes: artifact.SizeBytes, Action: "written", Provider: "Sandbox",
		})
		output["path"], _ = json.Marshal(filename)
		output["relative_path"], _ = json.Marshal(artifact.RelativePath)
		output["size_bytes"], _ = json.Marshal(artifact.SizeBytes)
		output["sha256"], _ = json.Marshal(artifact.SHA256)
	}
	result, err := json.Marshal(output)
	return string(result), err
}

func (t *browserTool) validateAction(params map[string]json.RawMessage) error {
	if t.action == "tabs" {
		var command string
		_ = json.Unmarshal(params["command"], &command)
		if command != "new" && params["url"] != nil {
			return errors.New("url is only supported when opening a new tab")
		}
		if command == "switch" || command == "close" {
			var index int
			if err := json.Unmarshal(params["index"], &index); err != nil {
				return errors.New("switch and close require an integer tab index")
			}
		}
	}
	if raw := params["url"]; raw != nil {
		var url string
		_ = json.Unmarshal(raw, &url)
		if t.action == "tabs" && url == "" {
			delete(params, "url")
			return nil
		}
		_, err := browserpolicy.ValidateNavigationURL(url, t.policy)
		return err
	}
	return nil
}

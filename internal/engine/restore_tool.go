package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"
	"github.com/eino-contrib/jsonschema"
)

const (
	readStepResultTool = durable.ReadStepResultToolName
	defaultReadLimit   = 8192
	maxReadLimit       = 16384
)

type stepResultReader struct {
	execution *execution
}

func readStepResultBinding(s *execution) (Binding, error) {
	reader := &stepResultReader{execution: s}
	info, err := stepResultToolInfo()
	if err != nil {
		return Binding{}, err
	}
	params, err := info.ParamsOneOf.ToJSONSchema()
	if err != nil {
		return Binding{}, err
	}
	// The published schema tells the model the page ceiling. The handler
	// clamps oversized requests even when the model ignores that ceiling.
	limit, _ := params.Properties.Get("limit")
	limit.Maximum = ""
	validate, err := CompileArguments(info)
	return Binding{Policy: durable.ReadOnly, Tool: reader, Validate: validate}, err
}

func (*stepResultReader) Info(context.Context) (*schema.ToolInfo, error) {
	return stepResultToolInfo()
}

func stepResultToolInfo() (*schema.ToolInfo, error) {
	var parameters jsonschema.Schema
	if err := json.Unmarshal([]byte(`{
		"type":"object",
		"properties":{
			"run_id":{"type":"string","description":"For history, pass the directory runID and put its raw stepID in step_id. Omit for current step IDs or legacy <run_id>:<step_id> handles."},
			"step_id":{"type":"string","minLength":1},
			"offset":{"type":"integer","minimum":0,"default":0,"description":"Start at this byte offset."},
			"limit":{"type":"integer","default":8192,"maximum":16384,"description":"Omit or use 0 for 8192 bytes, or up to 9011 on the last page. Positive limits cap bytes, up to 16384."}
		},
		"required":["step_id"]
	}`), &parameters); err != nil {
		return nil, err
	}
	return &schema.ToolInfo{
		Name:        readStepResultTool,
		Desc:        "Read a completed step result. Continue with next_offset.",
		ParamsOneOf: schema.NewParamsOneOfByJSONSchema(&parameters),
	}, nil
}

func (t *stepResultReader) InvokableRun(ctx context.Context, raw string, _ ...tool.Option) (string, error) {
	var args struct {
		RunID  string `json:"run_id"`
		StepID string `json:"step_id"`
		Offset int64  `json:"offset"`
		Limit  int64  `json:"limit"`
	}
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		return toolInputFeedback(err), nil
	}
	if strings.TrimSpace(args.StepID) == "" || args.Offset < 0 {
		return toolInputFeedback(errors.New("step_id is required and offset must be non-negative")), nil
	}
	runID := strings.TrimSpace(args.RunID)
	full, err := t.execution.store.ReadStepResultByRun(ctx, t.execution.run.Lease(), runID, args.StepID)
	if errors.Is(err, durable.ErrNotFound) {
		return toolInputFeedback(
			errors.New(
				"no completed result is available for this step; use a current step ID or the history directory's run_id and step_id",
			),
		), nil
	}
	if err != nil {
		return "", err
	}
	offset := int(min(args.Offset, int64(len(full))))
	for offset < len(full) && !utf8.RuneStart(full[offset]) {
		offset++
	}
	remaining := len(full) - offset
	limit := int(max(1, min(args.Limit, maxReadLimit)))
	if args.Limit == 0 {
		limit = defaultReadLimit
		if remaining > defaultReadLimit && remaining <= defaultReadLimit+defaultReadLimit/10 &&
			remaining <= maxReadLimit {
			limit = remaining
		}
	}
	end := offset + min(limit, remaining)
	for end < len(full) && end > offset && !utf8.RuneStart(full[end]) {
		end--
	}
	if end == offset && offset < len(full) {
		return toolInputFeedback(errors.New("limit is too small for the next UTF-8 character")), nil
	}
	result, err := json.Marshal(struct {
		RunID     string `json:"run_id,omitempty"`
		StepID    string `json:"step_id"`
		Offset    int    `json:"offset"`
		Next      int    `json:"next_offset"`
		Total     int    `json:"total_bytes"`
		Truncated bool   `json:"truncated"`
		Content   string `json:"content"`
	}{RunID: runID, StepID: args.StepID, Offset: offset, Next: end, Total: len(full), Truncated: end < len(full), Content: full[offset:end]})
	return string(result), err
}

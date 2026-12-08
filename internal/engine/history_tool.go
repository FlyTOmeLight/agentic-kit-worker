package engine

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"
	"github.com/eino-contrib/jsonschema"
)

const listHistoryToolName = durable.ListHistoryMessagesToolName

func hasSessionHistory(snapshot *contextbuilder.Snapshot) bool {
	return snapshot != nil && (snapshot.Materials.BaseSummary != "" || len(snapshot.Materials.History) > 0)
}

type listHistoryTool struct {
	execution *execution
}

func listHistoryBinding(s *execution) (Binding, error) {
	tool := &listHistoryTool{execution: s}
	info, err := tool.Info(context.Background())
	if err != nil {
		return Binding{}, err
	}
	validate, err := CompileArguments(info)
	return Binding{Tool: tool, Policy: durable.ReadOnly, Validate: validate}, err
}

func (*listHistoryTool) Info(context.Context) (*schema.ToolInfo, error) {
	var params jsonschema.Schema
	if err := json.Unmarshal([]byte(`{
		"type":"object",
		"properties":{
			"before_seq":{"type":"integer","minimum":0,"default":0,"description":"Exclusive cursor. Omit or use 0 for the newest history. Continue with nextBeforeSeq."},
			"limit":{"type":"integer","minimum":1,"maximum":30,"default":20}
		},
		"additionalProperties":false
	}`), &params); err != nil {
		return nil, err
	}
	return &schema.ToolInfo{
		Name:        listHistoryToolName,
		Desc:        "List this session's messages and tool calls before this run. Tool entries omit arguments and results. Pass runID as run_id and stepID as step_id to read_step_result.",
		ParamsOneOf: schema.NewParamsOneOfByJSONSchema(&params),
	}, nil
}

func (t *listHistoryTool) InvokableRun(ctx context.Context, raw string, _ ...tool.Option) (string, error) {
	var args struct {
		BeforeSeq int64 `json:"before_seq"`
		Limit     *int  `json:"limit"`
	}
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		return toolInputFeedback(err), nil
	}
	limit := 20
	if args.Limit != nil {
		limit = *args.Limit
	}
	if args.BeforeSeq < 0 || limit < 1 || limit > 30 {
		return toolInputFeedback(
			errors.New("before_seq must be non-negative and limit must be between 1 and 30"),
		), nil
	}
	page, err := t.execution.store.ListSessionHistory(ctx, t.execution.run.Lease(), args.BeforeSeq, limit)
	if errors.Is(err, durable.ErrInvalid) {
		return toolInputFeedback(errors.New("invalid history cursor or page limit")), nil
	}
	if err != nil {
		return "", err
	}
	result, err := json.Marshal(page)
	return string(result), err
}

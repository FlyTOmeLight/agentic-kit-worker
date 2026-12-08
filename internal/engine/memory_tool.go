package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/memory"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	serrors "github.com/FlyTOmeLight/server-go/errors"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"
	"github.com/eino-contrib/jsonschema"
)

const proposeMemoryToolName = durable.ProposeMemoryToolName

type WorkerMemoryProposalInput struct {
	ScopeKind     memory.ScopeKind `json:"scope_kind"`
	Kind          memory.Kind      `json:"kind"`
	SubjectKey    string           `json:"subject_key"`
	Summary       string           `json:"summary"`
	Body          json.RawMessage  `json:"body"`
	TaskTags      []string         `json:"task_tags"`
	ToolNames     []string         `json:"tool_names"`
	TargetEntryID string           `json:"target_entry_id"`
	BaseRevision  int64            `json:"base_revision"`
	Rationale     string           `json:"rationale"`
}

type MemoryProposer interface {
	CreateWorkerMemoryProposal(
		context.Context, durable.Lease, string, WorkerMemoryProposalInput,
	) (*memory.WorkerProposalReceipt, error)
}

type HTTPMemoryProposer struct {
	Client sdk.WorkerMemoryProposalAPI
}

func (p HTTPMemoryProposer) CreateWorkerMemoryProposal(
	ctx context.Context, lease durable.Lease, stepID string, input WorkerMemoryProposalInput,
) (*memory.WorkerProposalReceipt, error) {
	receipt, err := p.Client.CreateWorkerMemoryProposal(ctx, &sdk.CreateWorkerMemoryProposalRequest{
		ID: lease.RunID, WorkerID: lease.WorkerID, Epoch: lease.Epoch, StepID: stepID,
		ScopeKind: input.ScopeKind,
		Document: memory.Document{
			Kind: input.Kind, SubjectKey: input.SubjectKey, Summary: input.Summary, Body: input.Body,
			Conditions: memory.Conditions{TaskTags: input.TaskTags, ToolNames: input.ToolNames},
		},
		TargetEntryID: input.TargetEntryID, BaseRevision: input.BaseRevision, Rationale: input.Rationale,
	})
	var apiErr *serrors.Error
	if !errors.As(err, &apiErr) {
		return receipt, err
	}
	switch apiErr.Status {
	case http.StatusBadRequest:
		return nil, memoryProposalRejected(
			"memory proposal is invalid or contains disallowed sensitive information",
		)
	case http.StatusForbidden:
		return nil, memoryProposalRejected("memory proposal is not allowed for this scope")
	case http.StatusConflict:
		if apiErr.Code == "LeaseLost" {
			return nil, durable.ErrLeaseLost
		}
		return nil, memoryProposalRejected(
			"memory proposal conflicts with existing state or the run's proposal limit",
		)
	default:
		return nil, fmt.Errorf("control plane memory proposal request failed (HTTP %d)", apiErr.Status)
	}
}

type memoryProposalRejected string

func (e memoryProposalRejected) Error() string { return string(e) }

func (memoryProposalRejected) Correctable() bool { return true }

type proposeMemoryTool struct {
	execution *execution
}

func proposeMemoryBinding(s *execution) (Binding, error) {
	tool := &proposeMemoryTool{execution: s}
	info, err := tool.Info(context.Background())
	if err != nil {
		return Binding{}, err
	}
	validate, err := CompileArguments(info)
	if err != nil {
		return Binding{}, err
	}
	return Binding{Tool: tool, Policy: durable.Idempotent, Validate: func(raw string) error {
		var args struct {
			Summary string `json:"summary"`
		}
		if err := json.Unmarshal([]byte(raw), &args); err != nil {
			return errors.New("invalid memory proposal arguments")
		}
		if len(args.Summary) > 200 {
			return errors.New("summary must be at most 200 UTF-8 bytes")
		}
		if err := validate(raw); err != nil {
			return errors.New("invalid memory proposal arguments")
		}
		return nil
	}}, nil
}

func (*proposeMemoryTool) Info(context.Context) (*schema.ToolInfo, error) {
	var params jsonschema.Schema
	if err := json.Unmarshal([]byte(`{
		"type":"object",
		"properties":{
			"scope_kind":{"type":"string","enum":["OwnerPrivate","ActorPrivate","ActorProject"]},
			"kind":{"type":"string","enum":["Fact","Preference","Procedure"]},
			"subject_key":{"type":"string"},
			"summary":{"type":"string","minLength":1,"maxLength":200,"description":"Maximum 200 UTF-8 bytes."},
			"body":{"type":"object"},
			"task_tags":{"type":"array","items":{"type":"string"}},
			"tool_names":{"type":"array","items":{"type":"string"}},
			"target_entry_id":{"type":"string"},
			"base_revision":{"type":"integer","minimum":1},
			"rationale":{"type":"string"}
		},
		"required":["scope_kind","kind","summary","body"],
		"additionalProperties":false
	}`), &params); err != nil {
		return nil, err
	}
	return &schema.ToolInfo{
		Name: proposeMemoryToolName,
		Desc: "Propose a preference, procedure, or fact that remains useful across sessions. Limit the summary to 200 UTF-8 bytes. Never submit sensitive information such as credentials, tokens, phone numbers, or national ID numbers. " +
			"If a recalled entry already covers the subject, supply its target_entry_id and base_revision to propose merging the change into that entry. " +
			"New proposals enter the PendingReview queue for human approval. Do not tell the user that submitting a proposal permanently saved the memory.",
		ParamsOneOf: schema.NewParamsOneOfByJSONSchema(&params),
	}, nil
}

func (t *proposeMemoryTool) InvokableRun(ctx context.Context, raw string, _ ...tool.Option) (string, error) {
	var input WorkerMemoryProposalInput
	if err := json.Unmarshal([]byte(raw), &input); err != nil {
		return toolInputFeedback(errors.New("invalid memory proposal arguments")), nil
	}
	stepID, _ := ctx.Value(stepIDKey{}).(string)
	if stepID == "" {
		return "", errors.New("memory proposal requires a durable step ID")
	}
	receipt, err := t.execution.memoryProposer.CreateWorkerMemoryProposal(
		ctx,
		t.execution.run.Lease(),
		stepID,
		input,
	)
	if err != nil {
		return "", err
	}
	if receipt == nil || receipt.ID == "" || receipt.Status == "" || receipt.ScopeKind == "" {
		return "", errors.New("control plane returned an incomplete memory proposal receipt")
	}
	result, err := json.Marshal(receipt)
	return string(result), err
}

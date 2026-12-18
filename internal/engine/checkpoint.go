package engine

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	executionpkg "github.com/FlyTOmeLight/agentic-kit-api/pkg/execution"
	"github.com/cloudwego/eino/adk"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
)

// State is a storage envelope. Agent messages and the ReAct loop belong to the
// opaque Eino checkpoint; these fields track only execution budgets, waiting
// state and the durable terminal-tool result.

// InflightModel records that a model or summary request has been dispatched
// but its usage has not been durably recorded. A replacement worker finding
// this marker must block the run instead of re-dispatching, because the
// original call may have consumed tokens whose cost is unknown.
type InflightModel = executionpkg.InflightModelDispatch

type UsageAnchor struct {
	Turn                 int   `json:"turn"`
	PromptTokens         int64 `json:"promptTokens"`
	EstimatedInputTokens int64 `json:"estimatedInputTokens"`
}

type SummaryProgress struct {
	InputDigest       string `json:"inputDigest"`
	Summary           string `json:"summary"`
	Consumed          int    `json:"consumed"`
	RemainingFragment string `json:"remainingFragment,omitempty"`
}

type compactedArtifactIndex struct {
	FirstKeptSeq int64                           `json:"firstKeptSeq"`
	Files        []contextbuilder.FileIndexEntry `json:"files,omitempty"`
}

// PendingCompaction is stored in the same transaction as a paid, validated summary.
// Recovery needs no model, current tool catalog, steering input or planner settings.
type PendingCompaction struct {
	SourceFirstKeptSeq int64                           `json:"sourceFirstKeptSeq"`
	TargetFirstKeptSeq int64                           `json:"targetFirstKeptSeq"`
	Summary            string                          `json:"summary"`
	Strategy           string                          `json:"strategy"`
	InteractionPins    []compactedPin                  `json:"interactionPins,omitempty"`
	SkillPin           *compactedSkillPin              `json:"skillPin,omitempty"`
	ArtifactFiles      []contextbuilder.FileIndexEntry `json:"artifactFiles,omitempty"`
}

type State struct {
	PendingCompaction        *PendingCompaction              `json:"pendingCompaction,omitempty"`
	SamePrefixDisabledForRun bool                            `json:"samePrefixDisabledForRun,omitempty"`
	CompactedArtifacts       []compactedArtifactIndex        `json:"compactedArtifacts,omitempty"`
	ArtifactFiles            []contextbuilder.FileIndexEntry `json:"artifactFiles,omitempty"`

	UsageAnchor                *UsageAnchor       `json:"usageAnchor,omitempty"`
	SummaryConsecutiveFailures int                `json:"summaryConsecutiveFailures,omitempty"`
	SummaryProgress            *SummaryProgress   `json:"summaryProgress,omitempty"`
	ModelRetryNotBefore        *time.Time         `json:"modelRetryNotBefore,omitempty"`
	CompactedInteractionPins   []compactedPin     `json:"compactedInteractionPins,omitempty"`
	CompactedSkillPin          *compactedSkillPin `json:"compactedSkillPin,omitempty"`
	Version                    int                `json:"version"`
	Checkpoint                 []byte             `json:"checkpoint,omitempty"`
	Turn                       int                `json:"turn"`
	SummaryCalls               int64              `json:"summaryCalls,omitempty"`
	InflightModel              *InflightModel     `json:"inflightModel,omitempty"`
	PendingModel               *schema.Message    `json:"pendingModel,omitempty"`
	PricingFailure             string             `json:"pricingFailure,omitempty"`
	ReturnDirectlyStep         string             `json:"returnDirectlyStep,omitempty"`
	Final                      *string            `json:"final,omitempty"`
	Steers                     []string           `json:"steers,omitempty"`
	StreamFallback             bool               `json:"streamFallback,omitempty"`
}

// SaveState may have succeeded just before CompactRun failed. Only the
// durable projection cursor can select which generation is visible.
func (state *State) activeCompactedIndex(firstKeptSeq int64) compactedArtifactIndex {
	var active compactedArtifactIndex
	for _, entry := range state.CompactedArtifacts {
		if entry.FirstKeptSeq <= firstKeptSeq && entry.FirstKeptSeq > active.FirstKeptSeq {
			active = entry
		}
	}
	return active
}

func (state *State) activeCompactedArtifacts(firstKeptSeq int64) []contextbuilder.FileIndexEntry {
	return state.activeCompactedIndex(firstKeptSeq).Files
}

func (state *State) stageCompactedArtifacts(cursor, firstKept int64, head []durable.SessionMessage) {
	state.stageCompactedArtifactsWithFiles(cursor, firstKept, compactedFiles(head))
}

func compactedFiles(head []durable.SessionMessage) []contextbuilder.FileIndexEntry {
	var files []contextbuilder.FileIndexEntry
	for _, row := range head {
		for _, artifact := range row.Artifacts {
			files = indexArtifact(files, artifact)
		}
	}
	return files
}

func (state *State) stageCompactedArtifactsWithFiles(cursor, firstKept int64, files []contextbuilder.FileIndexEntry) {
	active := state.activeCompactedIndex(cursor)
	next := compactedArtifactIndex{FirstKeptSeq: firstKept, Files: active.Files}
	// The pending list is already deduplicated and newest first.
	for i := len(files) - 1; i >= 0; i-- {
		next.Files = indexWorkspaceFile(next.Files, files[i])
	}
	state.CompactedArtifacts = nil
	if active.FirstKeptSeq > 0 {
		state.CompactedArtifacts = append(state.CompactedArtifacts, active)
	}
	state.CompactedArtifacts = append(state.CompactedArtifacts, next)
}

type execution struct {
	adk.BaseChatModelAgentMiddleware
	store                           *durable.Store
	run                             *durable.Run
	model                           model.BaseChatModel
	state                           State
	bindings                        map[string]Binding
	hasTools                        bool
	decision                        *durable.Message
	pending                         *durable.Boundary
	pendingSpawn                    *durable.ChildSpawnRequest
	retry                           bool
	retryDelay                      time.Duration
	modelRetry                      ModelRetryPolicy
	toolError                       error
	summarizer                      Summarizer
	skillReader                     SkillReader
	memoryProposer                  MemoryProposer
	attachmentAccessor              AttachmentAccessor
	attachmentsPolicy               AttachmentsPolicy
	pdfValidator                    PDFValidator
	publicPDFClient                 *http.Client
	attachments                     *attachmentCache
	redactor                        *SecretRedactor
	compactionMaxBytes              int
	compactionProactiveThresholdPct int
	compactionSamePrefixEnabled     bool
	compactionSamePrefixToolChoice  string
	preparedPrefix                  *dispatchedPrefix
	lastDispatched                  *dispatchedPrefix
	streamFirstChunkTimeout         time.Duration
	streamIdleTimeout               time.Duration
	newDeltaPublisher               func(context.Context) DeltaPublisher
	snapshot                        *contextbuilder.Snapshot
	lastEstimatedInputTokens        int64
	lastUsedUsageAnchor             bool
	lastReactiveAttempt             int
}

func (s *execution) encode() json.RawMessage {
	b, err := json.Marshal(s.state)
	if err != nil {
		panic(err)
	}
	return b
}

func (s *execution) fail(ctx context.Context, err error) error {
	return s.store.CommitBoundary(ctx, s.run.Lease(), durable.Boundary{
		Kind:   durable.BoundaryFail,
		State:  s.encode(),
		Detail: s.redactor.RedactError(err),
	})
}

// block parks the run when the worker cannot safely continue. The durable
// store releases the lease and blocks the associated goal so a human can
// inspect the unknown side effects before deciding to retry.
func (s *execution) block(ctx context.Context, detail string) error {
	return s.store.CommitBoundary(ctx, s.run.Lease(), durable.Boundary{
		Kind:   durable.BoundaryBlock,
		State:  s.encode(),
		Detail: s.redactor.RedactString(detail),
	})
}

func (s *execution) Get(_ context.Context, id string) ([]byte, bool, error) {
	if id != s.run.ID {
		return nil, false, errors.New("checkpoint run mismatch")
	}
	return s.state.Checkpoint, len(s.state.Checkpoint) > 0, nil
}

func (s *execution) Set(ctx context.Context, id string, checkpoint []byte) error {
	if id != s.run.ID {
		return errors.New("checkpoint run mismatch")
	}
	s.state.Checkpoint = checkpoint
	if s.decision != nil {
		decision := *s.decision
		pending := s.state.PendingModel
		s.state.PendingModel = nil
		if err := s.store.RecordDecision(ctx, s.run.Lease(), s.encode(), decision); err != nil {
			s.state.PendingModel = pending
			return err
		}
		s.decision = nil
		return nil
	}
	if s.pending == nil {
		return errors.New("unexpected Eino checkpoint without a decision or pause")
	}
	s.state.Final = nil
	if s.pendingSpawn != nil {
		_, err := s.store.SpawnChildAndAwait(ctx, s.run.Lease(), *s.pendingSpawn, s.encode(), s.pending.Detail)
		return err
	}
	pause := *s.pending
	pause.State = s.encode()
	return s.store.CommitBoundary(ctx, s.run.Lease(), pause)
}

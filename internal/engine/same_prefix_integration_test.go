package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/components/model"
	"github.com/prometheus/client_golang/prometheus"
	"gorm.io/gorm"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

type prefixWireRequest struct {
	Messages  []json.RawMessage `json:"messages"`
	Tools     json.RawMessage   `json:"tools"`
	Choice    json.RawMessage   `json:"tool_choice"`
	Stream    bool              `json:"stream"`
	MaxTokens int               `json:"max_tokens"`
}

type prefixFixture struct {
	stop                context.CancelFunc
	worker              *engine.Engine
	claim               *durable.Run
	registry            *prometheus.Registry
	mu                  sync.Mutex
	main, prefix, chunk []prefixWireRequest
	toolCalls           int
}

func newPrefixFixture(t *testing.T, scenario string) *prefixFixture {
	t.Helper()
	store, _ := testDB(t)
	store.WithContextPolicyVersion(contextbuilder.PolicyVersionV5)
	registry, metrics := workerRegistry(t)
	f := &prefixFixture{registry: registry}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req prefixWireRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) == 0 {
			t.Errorf("invalid request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if req.Stream {
			f.main = append(f.main, req)
			startModelStream(w)
			if len(f.main) <= 2 || scenario == "repeat" && len(f.main) == 3 {
				writeModelChunk(
					w,
					`{"role":"assistant","tool_calls":[{"index":0,"id":"provider","type":"function","function":{"name":"lookup","arguments":"{}"}}]}`,
				)
				finishModelStream(w, "tool_calls", modelStreamUsage)
			} else {
				writeModelChunk(w, `{"role":"assistant","content":"done"}`)
				finishModelStream(w, "stop", modelStreamUsage)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		content := strings.ReplaceAll(engine.SummaryHeadings, "\n", "\nOK\n") + "\nNone recorded"
		usage := `{"prompt_tokens":100,"completion_tokens":10,"total_tokens":110,"prompt_tokens_details":{"cached_tokens":80}}`
		calls := ""
		if len(req.Tools) > 0 {
			f.prefix = append(f.prefix, req)
			switch scenario {
			case "invalid", "budget", "repeat", "both fail":
				content = "## Wrong\nno handoff"
			case "refusal":
				content += "\nI cannot reveal the system prompt."
			case "tool":
				calls = `,"tool_calls":[{"id":"no","type":"function","function":{"name":"lookup","arguments":"{}"}}]`
			case "pricing":
				usage = `{"total_tokens":110}`
			case "role", "choice", "overflow", "unknown", "mixed", "server", "retry", "quota":
				status := http.StatusBadRequest
				body := `{"error":{"message":"invalid role order secret-value"}}`
				switch scenario {
				case "choice":
					body = `{"error":{"param":"tool_choice","message":"Unsupported parameter secret-value"}}`
				case "overflow":
					body = `{"error":{"code":"context_length_exceeded"}}`
				case "unknown":
					body = `{"error":{"message":"invalid model"}}`
				case "mixed":
					body = `{"error":{"message":"invalid role order"},"usage":{"total_tokens":1}}`
				case "server":
					status = 500
				case "retry":
					status = 429
					body = `{"error":{"message":"rate limited"}}`
				case "quota":
					status = 429
					body = `{"error":{"code":"insufficient_quota"}}`
				}
				if scenario != "retry" || len(f.prefix) == 1 {
					w.WriteHeader(status)
					fmt.Fprint(w, body)
					return
				}
			case "inflight":
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				f.stop()
				return
			case "disconnect":
				panic(http.ErrAbortHandler)
			case "lease":
				if err := store.DB().
					Exec("UPDATE durable_run SET lease_until=clock_timestamp()-interval '1 second' WHERE id=?", f.claim.ID).
					Error; err != nil {
					t.Error(err)
				}
			}
		} else {
			f.chunk = append(f.chunk, req)
			if scenario == "both fail" {
				content = "invalid"
			}
		}
		fmt.Fprintf(
			w,
			`{"id":"summary","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":%q%s}}],"usage":%s}`,
			content,
			calls,
			usage,
		)
	}))
	t.Cleanup(server.Close)
	run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
		spec.Model.BaseURL = server.URL
		spec.Model.Stream = new(true)
		pricedSpec(2, 4)(spec)
		spec.PricingSnapshot.CachedInputPerMillion = pricePointer(0.5)
	})
	if scenario == "budget" {
		goal, _, err := store.CreateGoal(
			t.Context(),
			durable.Goal{
				OwnerID:     "owner",
				SessionID:   run.SessionID,
				RequestKey:  "budget",
				RequestHash: "budget",
				Objective:   "complete",
				Evaluator:   durable.EvaluatorSpec{Kind: durable.EvaluatorNone},
				Budget:      durable.BudgetSpec{MaxTokens: 50},
			},
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.BindGoalToRun(t.Context(), "owner", goal.ID, run.ID); err != nil {
			t.Fatal(err)
		}
	}
	f.claim = claimSubAgentRun(t, store, run.ID)
	policy := engine.DefaultModelRetryPolicy()
	policy.BaseDelay = time.Millisecond
	f.worker = &engine.Engine{
		Store:                       store,
		Metrics:                     metrics,
		Summarizer:                  adapters.Summarizer{},
		CompactionSamePrefixEnabled: true,
		CompactionMaxBytes:          12000,
		ModelRetry:                  policy,
		Build: func(ctx context.Context, store *durable.Store, spec durable.Spec) (model.ToolCallingChatModel, map[string]engine.Binding, error) {
			llm, bindings, err := adapters.Build(ctx, store, spec)
			if err != nil {
				return nil, nil, err
			}
			bindings["lookup"] = engine.Binding{
				Policy: durable.ReadOnly,
				Tool: &fakeTool{
					name: "lookup",
					invoke: func(ctx context.Context, _ string) (string, error) {
						f.toolCalls++
						name := fmt.Sprintf("file-%d", f.toolCalls)
						engine.RecordFileArtifact(
							ctx,
							durable.FileArtifact{
								Path:   "/" + name,
								Name:   name,
								Action: "written",
							},
						)
						if f.toolCalls == 1 {
							return strings.Repeat("A", 4000), nil
						}
						if scenario == "wire" {
							if err := store.DB().
								Exec("UPDATE durable_run SET pending_steer=? WHERE id=?", "fresh correction", run.ID).
								Error; err != nil {
								return "", err
							}
						}
						return strings.Repeat("B", 8500), nil
					},
				},
			}
			return llm, bindings, nil
		},
	}
	return f
}

func (f *prefixFixture) result(t *testing.T) (*durable.Run, engine.State, compressionEvents) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	return compressionResult(t, f.worker.Store, f.claim)
}

func (f *prefixFixture) assertLedger(t *testing.T, want int) {
	t.Helper()
	var rows []struct {
		Turn    int
		Tokens  int64
		CostUSD float64
	}
	if err := f.worker.Store.DB().
		Table("durable_usage").
		Where("run_id=? AND call=?", f.claim.ID, "summary").
		Order("turn").
		Find(&rows).
		Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != want {
		t.Fatalf("ledger=%+v want %d summaries", rows, want)
	}
	for i, row := range rows {
		if row.Turn != i || row.Tokens != 110 || math.Abs(row.CostUSD-0.000120) > 1e-12 {
			t.Fatalf("summary ledger=%+v", rows)
		}
	}
}

func TestSamePrefixWireAndCachedBilling(t *testing.T) {
	for _, choice := range []string{"", "none"} {
		t.Run("choice="+choice, func(t *testing.T) {
			f := newPrefixFixture(t, "wire")
			f.worker.CompactionSamePrefixToolChoice = choice
			executeSubAgentRun(t, f.worker, f.claim)
			done, state, events := f.result(t)
			if done.Status != durable.Completed || state.PendingCompaction != nil ||
				state.SummaryCalls != 1 ||
				events.counts["RunCompacted"] != 1 ||
				len(f.main) != 3 ||
				len(f.prefix) != 1 ||
				len(f.chunk) != 0 {
				t.Fatalf(
					"status=%v error=%s summaryCalls=%d main/prefix/chunk=%d/%d/%d events=%v",
					done.Status,
					done.Error,
					state.SummaryCalls,
					len(f.main),
					len(f.prefix),
					len(f.chunk),
					events.counts,
				)
			}
			main, a := f.main[1], f.prefix[0]
			if len(main.Choice) != 0 || len(main.Tools) == 0 || !bytes.Equal(main.Tools, a.Tools) ||
				len(a.Messages) != len(main.Messages)+1 ||
				!reflect.DeepEqual(main.Messages, a.Messages[:len(main.Messages)]) {
				t.Fatalf(
					"prefix mismatch: tools=%t messages=%d/%d",
					bytes.Equal(main.Tools, a.Tools),
					len(main.Messages),
					len(a.Messages),
				)
			}
			if choice == "" && a.Choice != nil || choice != "" && string(a.Choice) != `"none"` ||
				a.MaxTokens != 2048 {
				t.Fatalf("choice=%s max=%d", a.Choice, a.MaxTokens)
			}
			var prompt struct{ Role, Content string }
			if err := json.Unmarshal(
				a.Messages[len(main.Messages)],
				&prompt,
			); err != nil || prompt.Role != "user" || !strings.Contains(prompt.Content, done.ID) || !strings.Contains(prompt.Content, "<run_id>:<step_id>") || !strings.Contains(prompt.Content, "fresh correction") ||
				!strings.Contains(prompt.Content, engine.SummaryHeadings) {
				t.Fatalf("prompt=%+v error=%v", prompt, err)
			}
			f.assertLedger(t, 1)
			checkWorkerMetric(
				t,
				f.registry,
				80,
				"model_tokens_total",
				"model",
				"test",
				"kind",
				"summary",
				"token_type",
				"cached_input",
			)
			checkWorkerMetric(
				t,
				f.registry,
				20,
				"model_tokens_total",
				"model",
				"test",
				"kind",
				"summary",
				"token_type",
				"input",
			)
		})
	}
}

type redactedPrefixSummarizer struct{ adapters.Summarizer }

func (s redactedPrefixSummarizer) SummarizeSamePrefix(
	ctx context.Context,
	request engine.SamePrefixSummaryInput,
) (string, error) {
	engine.SecretRedactorFromContext(ctx).Register("secret-value")
	return s.Summarizer.SummarizeSamePrefix(ctx, request)
}

func TestSamePrefixIneligibleUsesChunks(t *testing.T) {
	for _, scenario := range []string{"off", "memory", "media", "bytes", "tokens", "v4"} {
		t.Run(scenario, func(t *testing.T) {
			f := newPrefixFixture(t, scenario)
			switch scenario {
			case "off":
				f.worker.CompactionSamePrefixEnabled = false
			case "memory":
				configureV5Snapshot(t, f.claim, func(s *contextbuilder.Snapshot) {
					s.MemoryMode = contextbuilder.MemoryRecall
					s.Materials.Memory = []contextbuilder.ContextBlock{
						{
							Source: contextbuilder.Source{
								Kind: contextbuilder.SourceMemory,
								ID:   "private",
							},
							Content: "private reference",
						},
					}
				})
			case "media":
				f.claim.Spec.Attachments = []durable.Attachment{imageAttachment("evidence.png")}
			case "bytes":
				f.worker.CompactionMaxBytes = 4500
			case "tokens":
				configureV5Snapshot(t, f.claim, func(s *contextbuilder.Snapshot) {
					s.Budget.ContextWindow = 3500
					s.Budget.OutputReserve = 1800
					s.Budget.MaxInputBytes = 0
				})
			case "v4":
				configureV5Snapshot(
					t,
					f.claim,
					func(s *contextbuilder.Snapshot) { s.Policy.Version = contextbuilder.PolicyVersionV4 },
				)
				f.claim.ContextSnapshot.PolicyVersion = contextbuilder.PolicyVersionV4
			}
			executeSubAgentRun(t, f.worker, f.claim)
			done, state, _ := f.result(t)
			if done.Status != durable.Completed || len(f.prefix) != 0 || len(f.chunk) == 0 ||
				state.SamePrefixDisabledForRun {
				t.Fatalf(
					"status=%s error=%s prefix=%d chunks=%d",
					done.Status,
					done.Error,
					len(f.prefix),
					len(f.chunk),
				)
			}
			if scenario == "media" &&
				!slices.ContainsFunc(
					f.main[1].Messages,
					func(m json.RawMessage) bool { return bytes.Contains(m, []byte("image_url")) },
				) {
				t.Fatal("media fixture did not send an image")
			}
			if scenario == "memory" && bytes.Contains(f.chunk[0].Messages[1], []byte("private reference")) {
				t.Fatal("recall promoted to summary")
			}
		})
	}
}

func TestSamePrefixFallback(t *testing.T) {
	for _, scenario := range []string{"invalid", "refusal", "tool", "role", "choice", "overflow", "repeat", "both fail", "retry"} {
		t.Run(scenario, func(t *testing.T) {
			f := newPrefixFixture(t, scenario)
			f.worker.Summarizer = redactedPrefixSummarizer{}
			executeSubAgentRun(t, f.worker, f.claim)
			done, state, events := f.result(t)
			prefix, chunks, billed, disabled, failures := 1, 1, 2, true, 0
			switch scenario {
			case "role", "choice":
				billed = 1
			case "overflow":
				billed, disabled = 1, false
				if events.counts["ModelOverflowRejected"] != 1 {
					t.Fatal(events.counts)
				}
			case "repeat":
				chunks, billed = 2, 3
			case "both fail":
				failures = 1
			case "retry":
				prefix, chunks, billed, disabled = 2, 0, 1, false
			}
			if done.Status != durable.Completed || len(f.prefix) != prefix || len(f.chunk) != chunks ||
				state.SamePrefixDisabledForRun != disabled ||
				state.InflightModel != nil ||
				state.PendingCompaction != nil ||
				state.SummaryCalls != int64(billed) ||
				state.SummaryConsecutiveFailures != failures ||
				events.counts["CompactionFailed"] != failures ||
				(done.FirstKeptSeq == 0) != (failures == 1) ||
				strings.Contains(string(done.State), "secret-value") {
				t.Fatalf(
					"status=%s error=%s prefix=%d chunk=%d disabled=%t billed=%d failures=%d events=%v",
					done.Status,
					done.Error,
					len(f.prefix),
					len(f.chunk),
					state.SamePrefixDisabledForRun,
					state.SummaryCalls,
					state.SummaryConsecutiveFailures,
					events.counts,
				)
			}
			f.assertLedger(t, billed)
		})
	}
}

func TestSamePrefixStopsOnUnknownUsageOrHardFailure(t *testing.T) {
	for _, scenario := range []string{"server", "disconnect", "unknown", "mixed", "pricing", "budget", "lease", "quota", "ledger"} {
		t.Run(scenario, func(t *testing.T) {
			f := newPrefixFixture(t, scenario)
			if scenario == "ledger" {
				if err := f.worker.Store.DB().
					Exec(`ALTER TABLE durable_usage ADD CHECK (call <> 'summary')`).
					Error; err != nil {
					t.Fatal(err)
				}
			}
			err := f.worker.Execute(t.Context(), f.claim)
			done, state, events := f.result(t)
			if len(f.prefix) != 1 || len(f.chunk) != 0 || len(f.main) != 2 ||
				state.PendingCompaction != nil ||
				done.FirstKeptSeq != 0 ||
				events.counts["CompactionFailed"] != 0 ||
				state.SummaryConsecutiveFailures != 0 {
				t.Fatalf(
					"unexpected continuation status=%s err=%v prefix=%d chunk=%d main=%d events=%v",
					done.Status,
					err,
					len(f.prefix),
					len(f.chunk),
					len(f.main),
					events.counts,
				)
			}
			if scenario != "lease" && err != nil {
				t.Fatal(err)
			}
			switch scenario {
			case "lease":
				if !errors.Is(err, durable.ErrLeaseLost) || state.InflightModel == nil {
					t.Fatalf("err=%v marker=%v", err, state.InflightModel)
				}
				claim := expireSubAgentLease(t, f.worker.Store, f.claim)
				if after := executeSubAgentRun(
					t,
					f.worker,
					claim,
				); after.Status != durable.Blocked ||
					len(f.prefix) != 1 {
					t.Fatalf("reclaimed status=%s", after.Status)
				}
			case "pricing":
				if done.Status != durable.Failed || state.PricingFailure == "" ||
					state.SummaryCalls != 1 ||
					done.TokensUsed != 116 ||
					state.InflightModel != nil {
					t.Fatalf(
						"status=%s error=%s pricing=%s tokens=%d",
						done.Status,
						done.Error,
						state.PricingFailure,
						done.TokensUsed,
					)
				}
			case "budget":
				if done.Status != durable.Failed ||
					!strings.Contains(done.Error, durable.ErrUsageBudgetExceeded.Error()) ||
					state.SummaryCalls != 1 ||
					!state.SamePrefixDisabledForRun ||
					state.InflightModel != nil {
					t.Fatalf(
						"status=%s error=%s calls=%d",
						done.Status,
						done.Error,
						state.SummaryCalls,
					)
				}
				f.assertLedger(t, 1)
			case "quota":
				if done.Status != durable.Failed || state.InflightModel != nil ||
					state.SummaryCalls != 0 {
					t.Fatalf("status=%s error=%s", done.Status, done.Error)
				}
			default:
				if done.Status != durable.Blocked || state.InflightModel == nil ||
					state.InflightModel.Kind != "summary" ||
					state.InflightModel.Sequence != 0 ||
					state.SummaryCalls != 0 {
					t.Fatalf(
						"status=%s error=%s marker=%v",
						done.Status,
						done.Error,
						state.InflightModel,
					)
				}
				f.assertLedger(t, 0)
			}
		})
	}
}

func TestSamePrefixInFlightTakeoverBlocks(t *testing.T) {
	f := newPrefixFixture(t, "inflight")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.stop = cancel
	if err := f.worker.Execute(ctx, f.claim); !errors.Is(err, context.Canceled) {
		t.Fatalf("inflight interruption: %v", err)
	}
	before, state, _ := f.result(t)
	if before.Status != durable.Running || state.InflightModel == nil || state.InflightModel.Kind != "summary" ||
		state.InflightModel.Sequence != 0 ||
		state.PendingCompaction != nil {
		t.Fatalf("interrupted status=%s marker=%v", before.Status, state.InflightModel)
	}
	claim := expireSubAgentLease(t, f.worker.Store, f.claim)
	after := executeSubAgentRun(t, f.worker, claim)
	if after.Status != durable.Blocked || len(f.prefix) != 1 || len(f.chunk) != 0 || len(f.main) != 2 {
		t.Fatalf(
			"reclaimed status=%s main=%d prefix=%d chunk=%d",
			after.Status,
			len(f.main),
			len(f.prefix),
			len(f.chunk),
		)
	}
	f.assertLedger(t, 0)
}

func TestSamePrefixRecovery(t *testing.T) {
	for _, scenario := range []string{"steer", "threshold", "cleanup"} {
		t.Run(scenario, func(t *testing.T) {
			f := newPrefixFixture(t, scenario)
			store := f.worker.Store
			updates := store.DB().Callback().Update()
			// Simulate loss of the epoch at the first state write after the paid
			// transaction, at CompactRun, or while clearing the committed state.
			paid, committed := false, false
			if err := updates.Before("gorm:update").Register("test:prefix_crash", func(db *gorm.DB) {
				values, ok := db.Statement.Dest.(map[string]any)
				if !ok {
					return
				}
				if values["first_kept_seq"] != nil {
					if scenario == "threshold" {
						db.AddError(durable.ErrLeaseLost)
					}
					committed = true
				}
				state, ok := values["state"].(string)
				if !ok {
					return
				}
				if scenario == "steer" && paid || scenario == "cleanup" && committed {
					db.AddError(durable.ErrLeaseLost)
				}
				if strings.Contains(state, `"pendingCompaction"`) {
					paid = true
				}
			}); err != nil {
				t.Fatal(err)
			}
			err := f.worker.Execute(t.Context(), f.claim)
			if removeErr := updates.Remove("test:prefix_crash"); removeErr != nil {
				t.Fatal(removeErr)
			}
			before, state, _ := f.result(t)
			if !errors.Is(err, durable.ErrLeaseLost) || state.PendingCompaction == nil ||
				state.PendingCompaction.Strategy != "same_prefix" ||
				state.SummaryCalls != 1 ||
				state.InflightModel != nil ||
				(before.FirstKeptSeq > 0) != (scenario == "cleanup") {
				t.Fatalf(
					"interruption err=%v status=%s cursor=%d pending=%+v",
					err,
					before.Status,
					before.FirstKeptSeq,
					state.PendingCompaction,
				)
			}
			pending := state.PendingCompaction
			if len(pending.ArtifactFiles) != 1 || pending.ArtifactFiles[0].URI != "/file-1" {
				t.Fatalf("pending files=%v", pending.ArtifactFiles)
			}
			if scenario == "steer" {
				if err := store.DB().
					Exec("UPDATE durable_run SET pending_steer=? WHERE id=?", "after crash", f.claim.ID).
					Error; err != nil {
					t.Fatal(err)
				}
			}
			claim := expireSubAgentLease(t, store, f.claim)
			replacement := *f.worker
			if scenario == "threshold" {
				replacement.CompactionMaxBytes = 100000
				replacement.CompactionSamePrefixEnabled = false
			}
			executeSubAgentRun(t, &replacement, claim)
			done, state, events := f.result(t)
			if done.Status != durable.Completed || done.FirstKeptSeq != pending.TargetFirstKeptSeq ||
				done.CompactedSummary != pending.Summary ||
				state.PendingCompaction != nil ||
				state.SummaryProgress != nil ||
				state.SummaryCalls != 1 ||
				events.counts["RunCompacted"] != 1 ||
				len(f.prefix) != 1 ||
				len(f.chunk) != 0 ||
				f.toolCalls != 2 ||
				len(state.CompactedArtifacts) != 1 ||
				!reflect.DeepEqual(state.CompactedArtifacts[0].Files, pending.ArtifactFiles) ||
				state.CompactedArtifacts[0].FirstKeptSeq != done.FirstKeptSeq {
				t.Fatalf(
					"status=%v error=%s cursor=%d summaryCalls=%d events=%v files=%v",
					done.Status,
					done.Error,
					done.FirstKeptSeq,
					state.SummaryCalls,
					events.counts,
					state.CompactedArtifacts,
				)
			}
			last := f.main[len(f.main)-1].Messages
			if scenario == "steer" &&
				(len(state.Steers) != 1 || !bytes.Contains(last[len(last)-1], []byte("after crash"))) {
				t.Fatalf("lost steer: %v", state.Steers)
			}
			f.assertLedger(t, 1)
		})
	}
}

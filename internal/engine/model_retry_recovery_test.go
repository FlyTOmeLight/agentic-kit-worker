package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/schema"
	"gorm.io/gorm"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestModelRetryRequeuesWithoutRepeatingTool(t *testing.T) {
	for _, tc := range []struct {
		name       string
		maxRetries int
		rejected   int32
		header     string
		delay      time.Duration
		sleeps     int
	}{
		{name: "local retries exhausted", maxRetries: 1, rejected: 2, delay: 100 * time.Millisecond, sleeps: 1},
		{name: "Retry-After exceeds local max", maxRetries: 3, rejected: 1, header: "250", delay: 250 * time.Millisecond},
		{name: "zero local retries", maxRetries: 0, rejected: 1, delay: 100 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var models, tools atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/tool" {
					tools.Add(1)
					fmt.Fprint(w, `{"ok":true}`)
					return
				}
				modelCall := models.Add(1)
				switch {
				case modelCall == 1:
					writeToolModelStream(t, w, r)
				case modelCall <= 1+tc.rejected:
					w.Header().Set("Retry-After-Ms", tc.header)
					writeRateLimit(w, "rate_limit_exceeded")
				default:
					writeRetryModelSuccess(w, true, "saved tool reused")
				}
			}))
			defer upstream.Close()
			run := submit(t, store, "submit", durable.Idempotent, func(spec *durable.Spec) {
				spec.Model.BaseURL = upstream.URL
				spec.Tools[0].URL = upstream.URL + "/tool"
			})
			slept := 0
			policy := engine.DefaultModelRetryPolicy()
			policy.MaxRetries, policy.BaseDelay, policy.MaxDelay = tc.maxRetries, 10*time.Millisecond, 100*time.Millisecond
			policy.Sleep = func(context.Context, time.Duration) error {
				slept++
				return nil
			}
			executor := &engine.Engine{Store: store, Build: adapters.Build, ModelRetry: policy}
			claim := claimForCompression(t, store)
			started := retryDatabaseTime(t, store)
			if err := executor.Execute(ctx, claim); err != nil {
				t.Fatal(err)
			}
			ended := retryDatabaseTime(t, store)
			queued, state, events := compressionResult(t, store, run)
			if queued.Status != durable.Queued || state.InflightModel != nil || state.Turn != 1 ||
				len(state.Checkpoint) == 0 || events.counts["RunRetry"] != 1 || slept != tc.sleeps ||
				models.Load() != 1+tc.rejected || tools.Load() != 1 {
				t.Fatalf(
					"status=%s detail=%q state=%+v events=%v models=%d tools=%d sleeps=%d",
					queued.Status,
					queued.Error,
					state,
					events.counts,
					models.Load(),
					tools.Load(),
					slept,
				)
			}
			assertScheduledModelDelay(t, store, run.ID, started, ended, tc.delay)
			replacement := waitForRetryClaim(t, ctx, store)
			if replacement.Epoch <= claim.Epoch || replacement.ID != run.ID {
				t.Fatalf("unexpected retry claim: id=%s epoch=%d", replacement.ID, replacement.Epoch)
			}
			if err := executor.Execute(ctx, replacement); err != nil {
				t.Fatal(err)
			}
			done, state, events := compressionResult(t, store, run)
			if done.Status != durable.Completed || done.Output != "saved tool reused" || state.Turn != 2 ||
				events.counts["RunBlocked"] != 0 || done.TokensUsed != 6 || tools.Load() != 1 ||
				models.Load() != 2+tc.rejected {
				t.Fatalf("status=%s detail=%q state=%+v events=%v models=%d tools=%d",
					done.Status, done.Error, state, events.counts, models.Load(), tools.Load())
			}
			assertRetryUsageCount(t, store, run.ID, "model", 2)
		})
	}
}

func assertScheduledModelDelay(
	t *testing.T, store *durable.Store, runID string, started, ended time.Time, delay time.Duration,
) {
	t.Helper()
	var availableAt time.Time
	if err := store.DB().
		Raw("SELECT available_at FROM durable_run WHERE id = ?", runID).
		Scan(&availableAt).
		Error; err != nil {
		t.Fatal(err)
	}
	if availableAt.Before(started.Add(delay-50*time.Millisecond)) ||
		availableAt.After(ended.Add(delay+50*time.Millisecond)) {
		t.Fatalf("availableAt=%s, expected Execute window [%s, %s] plus %s", availableAt, started, ended, delay)
	}
}

func retryDatabaseTime(t *testing.T, store *durable.Store) time.Time {
	t.Helper()
	var now time.Time
	if err := store.DB().Raw("SELECT clock_timestamp()").Scan(&now).Error; err != nil {
		t.Fatal(err)
	}
	return now
}

func TestModelRetryBackoffStateFailures(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     durable.Status
		wantDetail string
	}{
		{name: "cancel in backoff", status: durable.Running},
		{name: "budget exhausted during backoff", status: durable.Failed, wantDetail: durable.ErrUsageBudgetExceeded.Error()},
		{name: "restore marker fails", status: durable.Queued, wantDetail: "injected model retry state failure"},
		{name: "clear marker fails", status: durable.Blocked, wantDetail: "injected model retry state failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var calls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				writeRateLimit(w, "rate_limit_exceeded")
			}))
			defer upstream.Close()
			run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
				spec.Model.BaseURL = upstream.URL
			})
			if tc.status == durable.Failed {
				goal, _, err := store.CreateGoal(ctx, durable.Goal{
					OwnerID:     run.OwnerID,
					SessionID:   run.SessionID,
					RequestKey:  "retry-budget",
					RequestHash: "retry-budget",
					Objective:   "exercise remaining budget",
					Evaluator: durable.EvaluatorSpec{
						Kind: durable.EvaluatorNone,
					},
					Budget: durable.BudgetSpec{MaxTokens: 1},
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := store.BindGoalToRun(ctx, run.OwnerID, goal.ID, run.ID); err != nil {
					t.Fatal(err)
				}
			}
			if tc.status == durable.Blocked {
				if err := injectRetryStateFailure(ctx, store, "clear"); err != nil {
					t.Fatal(err)
				}
			}
			claim := claimForCompression(t, store)
			slept := 0
			policy := engine.DefaultModelRetryPolicy()
			policy.Sleep = func(sleepCtx context.Context, _ time.Duration) error {
				slept++
				current, err := store.Get(sleepCtx, run.OwnerID, run.ID)
				if err != nil {
					return err
				}
				var state engine.State
				if err := json.Unmarshal(current.State, &state); err != nil {
					return err
				}
				if state.InflightModel != nil {
					return errors.New("retry slept with a persisted dispatch marker")
				}
				switch tc.status {
				case durable.Running:
					cancel()
					return sleepCtx.Err()
				case durable.Failed:
					return store.RecordUsage(
						sleepCtx,
						claim.Lease(),
						0,
						"external-test-usage",
						1,
						current.State,
					)
				case durable.Queued:
					return injectRetryStateFailure(sleepCtx, store, "restore")
				default:
					return errors.New("retry slept after marker clear failed")
				}
			}
			executor := &engine.Engine{Store: store, Build: adapters.Build, ModelRetry: policy}
			err := executor.Execute(ctx, claim)
			if tc.status == durable.Running {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("wanted cancellation, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			done, state, events := compressionResult(t, store, run)
			if calls.Load() != 1 || done.Status != tc.status ||
				!strings.Contains(done.Error, tc.wantDetail) ||
				(state.InflightModel != nil) != (tc.status == durable.Blocked) ||
				(slept == 1) != (tc.status != durable.Blocked) ||
				(events.counts["RunRetry"] == 1) != (tc.status == durable.Queued) {
				t.Fatalf("status=%s detail=%q state=%+v events=%v calls=%d sleeps=%d",
					done.Status, done.Error, state, events.counts, calls.Load(), slept)
			}
			assertRetryUsageCount(t, store, run.ID, "model", 0)
		})
	}
}

func injectRetryStateFailure(ctx context.Context, store *durable.Store, transition string) error {
	db := store.DB().WithContext(ctx)
	if err := db.Exec(`CREATE FUNCTION fail_model_retry_state() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NEW.status = OLD.status AND
			(OLD.state::jsonb ? 'inflightModel') = (TG_ARGV[0] = 'clear') AND
			(NEW.state::jsonb ? 'inflightModel') = (TG_ARGV[0] = 'restore') THEN
			RAISE EXCEPTION 'injected model retry state failure';
		END IF;
		RETURN NEW;
	END
	$$`).Error; err != nil {
		return err
	}
	return db.Exec(fmt.Sprintf(`CREATE TRIGGER fail_model_retry_state BEFORE UPDATE OF state ON durable_run
		FOR EACH ROW EXECUTE FUNCTION fail_model_retry_state('%s')`, transition)).Error
}

func TestSummaryModelRetry(t *testing.T) {
	for _, tc := range []struct {
		name        string
		rejections  int32
		quota       bool
		overflow500 bool
		billed429   bool
		disabled    bool
	}{
		{name: "retried within the claim", rejections: 1},
		{name: "local retries exhausted and reclaimed", rejections: 2},
		{name: "quota fails without tripping compaction circuit", quota: true},
		{name: "500 with SDK status loss", overflow500: true},
		{name: "500 with SDK status loss and retry disabled", overflow500: true, disabled: true},
		{name: "429 error envelope with usage", billed429: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var modelCalls, summaryCalls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					Stream   bool
					Messages []struct{ Content string }
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if len(request.Messages) > 0 &&
					strings.Contains(
						request.Messages[0].Content,
						"Summarize the supplied conversation",
					) {
					calls := summaryCalls.Add(1)
					switch {
					case tc.overflow500:
						writeOverflowStatusLoss(w)
					case tc.billed429:
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusTooManyRequests)
						fmt.Fprint(
							w,
							`{"error":{"message":"rate limited"},"usage":{"total_tokens":7}}`,
						)
					case tc.quota:
						writeRateLimit(w, "insufficient_quota")
					case calls <= tc.rejections:
						w.Header().Set("Retry-After-Ms", "25")
						writeRateLimit(w, "rate_limit_exceeded")
					default:
						writeRetryModelSuccess(
							w,
							false,
							"## Objective\nComplete lookup\n## Confirmed Facts\nPrior answer\n## Next Actions\nRespond",
						)
					}
					return
				}
				modelCalls.Add(1)
				writeRetryModelSuccess(w, request.Stream, "completed after compaction")
			}))
			defer upstream.Close()
			run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
				spec.Model.BaseURL = upstream.URL
				spec.History = []durable.Message{
					{Role: "user", Content: "prior question"},
					{Role: "assistant", Content: "prior answer"},
				}
			})
			var sleeps []time.Duration
			policy := engine.DefaultModelRetryPolicy()
			policy.Enabled = !tc.disabled
			policy.MaxRetries, policy.BaseDelay, policy.MaxDelay = 1, 10*time.Millisecond, 100*time.Millisecond
			policy.Sleep = func(pauseCtx context.Context, delay time.Duration) error {
				sleeps = append(sleeps, delay)
				return pauseCtx.Err()
			}
			executor := &engine.Engine{
				Store: store, Build: adapters.Build, Summarizer: adapters.Summarizer{},
				CompactionMaxBytes: 1, ModelRetry: policy,
			}
			claim := claimForCompression(t, store)
			started := retryDatabaseTime(t, store)
			if err := executor.Execute(ctx, claim); err != nil {
				t.Fatal(err)
			}
			ended := retryDatabaseTime(t, store)
			if tc.overflow500 || tc.billed429 {
				blocked, state, events := compressionResult(t, store, run)
				if blocked.Status != durable.Blocked || state.InflightModel == nil ||
					state.InflightModel.Kind != "summary" ||
					events.counts["ModelOverflowRejected"] != 0 ||
					events.counts["RunRetry"] != 0 ||
					len(sleeps) != 0 ||
					modelCalls.Load() != 0 ||
					summaryCalls.Load() != 1 {
					t.Fatalf(
						"summary rejection: status=%s detail=%q state=%+v events=%v model=%d summary=%d",
						blocked.Status,
						blocked.Error,
						state,
						events.counts,
						modelCalls.Load(),
						summaryCalls.Load(),
					)
				}
				return
			}
			if tc.quota {
				failed, state, events := compressionResult(t, store, run)
				if failed.Status != durable.Failed ||
					!strings.Contains(failed.Error, "insufficient_quota") ||
					state.InflightModel != nil ||
					state.SummaryCalls != 0 ||
					state.SummaryConsecutiveFailures != 0 ||
					events.counts["RunRetry"] != 0 ||
					events.counts["CompactionFailed"] != 0 ||
					len(sleeps) != 0 ||
					modelCalls.Load() != 0 ||
					summaryCalls.Load() != 1 {
					t.Fatalf(
						"summary quota: status=%s detail=%q state=%+v events=%v sleeps=%v model=%d summary=%d",
						failed.Status,
						failed.Error,
						state,
						events.counts,
						sleeps,
						modelCalls.Load(),
						summaryCalls.Load(),
					)
				}
				return
			}
			if tc.rejections == 2 {
				queued, state, events := compressionResult(t, store, run)
				if queued.Status != durable.Queued || state.SummaryCalls != 0 ||
					state.SummaryConsecutiveFailures != 0 ||
					state.InflightModel != nil ||
					events.counts["RunRetry"] != 1 ||
					events.counts["CompactionFailed"] != 0 ||
					modelCalls.Load() != 0 ||
					summaryCalls.Load() != 2 {
					t.Fatalf(
						"summary not safely queued: status=%s detail=%q state=%+v events=%v model=%d summary=%d",
						queued.Status,
						queued.Error,
						state,
						events.counts,
						modelCalls.Load(),
						summaryCalls.Load(),
					)
				}
				assertScheduledModelDelay(t, store, run.ID, started, ended, policy.MaxDelay)
				if err := executor.Execute(ctx, waitForRetryClaim(t, ctx, store)); err != nil {
					t.Fatal(err)
				}
			}
			done, state, events := compressionResult(t, store, run)
			if done.Status != durable.Completed || done.Output != "completed after compaction" ||
				state.SummaryCalls != 1 || state.SummaryConsecutiveFailures != 0 || done.TokensUsed != 6 ||
				state.InflightModel != nil || events.counts["RunBlocked"] != 0 || events.counts["CompactionFailed"] != 0 ||
				modelCalls.Load() != 1 || summaryCalls.Load() != tc.rejections+1 ||
				len(sleeps) != 1 || sleeps[0] != 25*time.Millisecond {
				t.Fatalf(
					"summary recovery: status=%s detail=%q state=%+v events=%v sleeps=%v model=%d summary=%d",
					done.Status,
					done.Error,
					state,
					events.counts,
					sleeps,
					modelCalls.Load(),
					summaryCalls.Load(),
				)
			}
			assertRetryUsageCount(t, store, run.ID, "summary", 1)
		})
	}
}

func TestSummaryRetryResumesCompletedChunks(t *testing.T) {
	for _, tc := range []struct {
		name, first, second string
		consumed            int
		fragment            bool
		interruptPublish    bool
	}{
		{name: "between messages", first: strings.Repeat("a", 1800), second: strings.Repeat("b", 1800), consumed: 1},
		{name: "within oversized message", first: strings.Repeat("a", 4200), second: "prior answer", fragment: true},
		{name: "after final charge before publish", first: strings.Repeat("a", 1800), second: strings.Repeat("b", 1800), consumed: 1, interruptPublish: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const partial = "## Objective\nComplete lookup\n## Confirmed Facts\nPart one\n## Next Actions\nContinue"
			const final = "## Objective\nComplete lookup\n## Confirmed Facts\nBoth parts\n## Next Actions\nRespond"
			var modelCalls atomic.Int32
			var mu sync.Mutex
			var summaryInputs []string
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					Stream   bool
					Messages []struct{ Content string }
				}
				if err := json.NewDecoder(r.Body).
					Decode(&request); err != nil ||
					len(request.Messages) == 0 {
					t.Errorf("cannot decode model request: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if !strings.Contains(
					request.Messages[0].Content,
					"Summarize the supplied conversation",
				) {
					modelCalls.Add(1)
					writeRetryModelSuccess(w, request.Stream, "completed from resumed summary")
					return
				}
				if len(request.Messages) != 2 {
					t.Errorf("unexpected summary prompt messages: %d", len(request.Messages))
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				mu.Lock()
				summaryInputs = append(summaryInputs, request.Messages[1].Content)
				call := len(summaryInputs)
				mu.Unlock()
				switch call {
				case 1:
					writeRetryModelSuccess(w, false, partial)
				case 2:
					if tc.interruptPublish {
						writeRetryModelSuccess(w, false, final)
						return
					}
					writeRateLimit(w, "rate_limit_exceeded")
				case 3:
					writeRateLimit(w, "rate_limit_exceeded")
				case 4:
					writeRetryModelSuccess(w, false, final)
				default:
					t.Error("unexpected extra summary dispatch")
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer upstream.Close()
			run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
				spec.Model.BaseURL = upstream.URL
				spec.History = []durable.Message{
					{Role: "user", Content: tc.first}, {Role: "assistant", Content: tc.second},
				}
			})
			snapshot := compressionSnapshot(t, contextbuilder.Budget{MaxInputBytes: 4096})
			claim := claimForCompression(t, store)
			claim.ContextSnapshot = snapshot
			var interrupted atomic.Bool
			if tc.interruptPublish {
				if err := store.DB().Callback().Update().Before("gorm:update").
					Register("test:interrupt_summary_publish", func(tx *gorm.DB) {
						fields, _ := tx.Statement.Dest.(map[string]any)
						if _, publishing := fields["compacted_summary"]; publishing &&
							!interrupted.Swap(true) {
							_ = tx.AddError(durable.ErrLeaseLost)
						}
					}); err != nil {
					t.Fatal(err)
				}
			}
			policy := engine.DefaultModelRetryPolicy()
			policy.MaxRetries, policy.BaseDelay, policy.MaxDelay = 1, 5*time.Millisecond, 40*time.Millisecond
			commits := 0
			summarizer := summaryFunc(
				func(callCtx context.Context, input engine.SummaryInput) (string, error) {
					record := input.RecordUsage
					input.RecordUsage = func(usageCtx context.Context, usage *schema.TokenUsage, tokens int64, validated string) error {
						if err := record(usageCtx, usage, tokens, validated); err != nil {
							return err
						}
						commits++
						stored, err := store.Get(usageCtx, run.OwnerID, run.ID)
						if err != nil {
							return err
						}
						var state engine.State
						if err := json.Unmarshal(stored.State, &state); err != nil {
							return err
						}
						wantSummary, wantConsumed := partial, tc.consumed
						wantFragment := tc.fragment
						if commits == 2 {
							wantSummary, wantConsumed, wantFragment = final, 2, false
						}
						progress := state.SummaryProgress
						if validated != wantSummary || stored.TokensUsed != int64(commits*3) ||
							state.SummaryCalls != int64(
								commits,
							) || state.InflightModel != nil ||
							progress == nil || progress.Summary != wantSummary || len(progress.InputDigest) != 64 ||
							progress.Consumed != wantConsumed || (progress.RemainingFragment != "") != wantFragment {
							return fmt.Errorf(
								"summary charge %d lacks its checkpoint: tokens=%d state=%+v",
								commits,
								stored.TokensUsed,
								state,
							)
						}
						return nil
					}
					return (adapters.Summarizer{}).Summarize(callCtx, input)
				},
			)
			executor := &engine.Engine{
				Store:              store,
				Build:              adapters.Build,
				Summarizer:         summarizer,
				CompactionMaxBytes: 1,
				ModelRetry:         policy,
			}
			executeErr := executor.Execute(ctx, claim)
			queued, state, events := compressionResult(t, store, run)
			progress := state.SummaryProgress
			wantStatus, wantCommits, wantRequests := durable.Queued, 1, 4
			wantSummary, wantConsumed, wantFragment := partial, tc.consumed, tc.fragment
			wantRetryEvents := 1
			if tc.interruptPublish {
				wantStatus, wantCommits, wantRequests = durable.Running, 2, 2
				wantSummary, wantConsumed, wantFragment = final, 2, false
				wantRetryEvents = 0
				if !interrupted.Load() || !errors.Is(executeErr, durable.ErrLeaseLost) {
					t.Fatalf("expected interruption at CompactRun, got %v", executeErr)
				}
				if err := store.DB().
					Exec("UPDATE durable_run SET lease_until = clock_timestamp() WHERE id = ?", run.ID).
					Error; err != nil {
					t.Fatal(err)
				}
			} else if executeErr != nil {
				t.Fatal(executeErr)
			}
			if queued.Status != wantStatus || queued.CompactedSummary != "" || modelCalls.Load() != 0 ||
				commits != wantCommits || queued.TokensUsed != int64(wantCommits*3) ||
				state.SummaryCalls != int64(wantCommits) || state.SummaryConsecutiveFailures != 0 ||
				state.InflightModel != nil || events.counts["RunRetry"] != wantRetryEvents ||
				events.counts["CompactionFailed"] != 0 || progress == nil || progress.Summary != wantSummary ||
				len(progress.InputDigest) != 64 || progress.Consumed != wantConsumed ||
				(progress.RemainingFragment != "") != wantFragment {
				t.Fatalf("summary checkpoint: status=%s detail=%q state=%+v events=%v",
					queued.Status, queued.Error, state, events.counts)
			}
			assertRetryUsageCount(t, store, run.ID, "summary", int64(wantCommits))
			replacement := waitForRetryClaim(t, ctx, store)
			replacement.ContextSnapshot = snapshot
			if err := executor.Execute(ctx, replacement); err != nil {
				t.Fatal(err)
			}
			done, state, events := compressionResult(t, store, run)
			mu.Lock()
			defer mu.Unlock()
			if done.Status != durable.Completed || done.Output != "completed from resumed summary" ||
				done.CompactedSummary != final || state.SummaryCalls != 2 || state.SummaryProgress != nil ||
				state.SummaryConsecutiveFailures != 0 || done.TokensUsed != 9 || modelCalls.Load() != 1 ||
				commits != 2 || events.counts["CompactionFailed"] != 0 || events.counts["RunBlocked"] != 0 ||
				events.counts["RunCompacted"] != 1 || len(summaryInputs) != wantRequests {
				t.Fatalf(
					"summary recovery: status=%s detail=%q state=%+v events=%v model=%d summary=%d",
					done.Status,
					done.Error,
					state,
					events.counts,
					modelCalls.Load(),
					len(summaryInputs),
				)
			}
			if summaryInputs[0] == summaryInputs[1] ||
				(!tc.interruptPublish && (summaryInputs[1] != summaryInputs[2] || summaryInputs[2] != summaryInputs[3])) {
				t.Fatal("replacement did not resume exactly the rejected summary chunk")
			}
			assertRetryUsageCount(t, store, run.ID, "summary", 2)
		})
	}
}

func TestModelRetryPersistsAndWaitsOnDatabaseClock(t *testing.T) {
	store, _ := testDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// Shift just the clock query used by retry. Lease timestamps remain real.
	start := time.Date(2035, 6, 1, 0, 0, 0, 0, time.UTC)
	const cooldown = 10 * time.Minute
	deadline := start.Add(cooldown)
	var databaseTime atomic.Int64
	databaseTime.Store(start.UnixNano())
	if err := store.DB().Callback().Row().Before("gorm:row").Register("test:retry_clock", func(query *gorm.DB) {
		_, inTransaction := query.Statement.ConnPool.(gorm.TxCommitter)
		if !inTransaction && query.Statement.SQL.String() == "SELECT clock_timestamp()" {
			query.Statement.SQL.Reset()
			query.Statement.SQL.WriteString("SELECT CAST($1 AS timestamptz)")
			query.Statement.Vars = []any{time.Unix(0, databaseTime.Load()).UTC()}
		}
	}); err != nil {
		t.Fatal(err)
	}
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if posts.Add(1) == 1 {
			w.Header().Set("Retry-After", "600")
			writeRateLimit(w, "rate_limit_exceeded")
			return
		}
		if databaseTime.Load() < deadline.UnixNano() {
			t.Error("replacement requested the model before the simulated PostgreSQL deadline")
		}
		writeRetryModelSuccess(w, true, "completed after database cooldown")
	}))
	defer server.Close()
	run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
		spec.Model.BaseURL = server.URL
	})
	policy := engine.DefaultModelRetryPolicy()
	policy.MaxDelay = cooldown
	attemptCtx, stop := context.WithCancel(ctx)
	defer stop()
	policy.Sleep = func(ctx context.Context, wait time.Duration) error {
		if wait != cooldown {
			t.Errorf("initial backoff = %s, want %s", wait, cooldown)
		}
		stop()
		return ctx.Err()
	}
	executor := &engine.Engine{Store: store, Build: adapters.Build, ModelRetry: policy}
	claim := claimForCompression(t, store)
	if err := executor.Execute(attemptCtx, claim); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interruption during backoff, got %v", err)
	}
	_, state, _ := compressionResult(t, store, run)
	if state.ModelRetryNotBefore == nil || !state.ModelRetryNotBefore.Equal(deadline) ||
		state.InflightModel != nil {
		t.Fatalf("cooldown checkpoint does not use PostgreSQL time: %+v", state)
	}
	if err := store.DB().
		Exec("UPDATE durable_run SET lease_until = clock_timestamp() WHERE id = ?", run.ID).
		Error; err != nil {
		t.Fatal(err)
	}
	var waits []time.Duration
	executor.ModelRetry.Sleep = func(_ context.Context, step time.Duration) error {
		waits = append(waits, step)
		advance := step
		if len(waits) == 1 {
			advance = 6 * time.Minute
		}
		databaseTime.Add(int64(advance))
		return nil
	}
	if err := executor.Execute(ctx, waitForRetryClaim(t, ctx, store)); err != nil {
		t.Fatal(err)
	}
	done, state, _ := compressionResult(t, store, run)
	if done.Status != durable.Completed || done.Output != "completed after database cooldown" ||
		state.ModelRetryNotBefore != nil || posts.Load() != 2 || !slices.Equal(waits, []time.Duration{cooldown, 4 * time.Minute}) {
		t.Fatalf("replacement status=%s detail=%q posts=%d waits=%v state=%+v",
			done.Status, done.Error, posts.Load(), waits, state)
	}
}

func TestProcessKillDuringModelRetryBackoff(t *testing.T) {
	store, dsn := testDB(t)
	binary := buildWorker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var models, tools atomic.Int32
	const cooldown = 2 * time.Second
	rejected := make(chan time.Time, 1)
	retried := make(chan time.Time, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tool" {
			tools.Add(1)
			fmt.Fprint(w, `{"ok":true}`)
			return
		}
		switch models.Add(1) {
		case 1:
			writeToolModelStream(t, w, r)
		case 2:
			w.Header().Set("Retry-After", "2")
			rejectedAt := time.Now()
			writeRateLimit(w, "rate_limit_exceeded")
			rejected <- rejectedAt
		case 3:
			retried <- time.Now()
			writeRetryModelSuccess(w, true, "worker replaced during backoff")
		default:
			t.Error("unexpected extra model dispatch")
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer upstream.Close()
	run := submit(t, store, "submit", durable.Idempotent, func(spec *durable.Spec) {
		spec.Model.BaseURL = upstream.URL
		spec.Tools[0].URL = upstream.URL + "/tool"
	})
	original := startWorker(t, binary, dsn, "127.0.0.1:0", "")
	var rejectedAt time.Time
	select {
	case rejectedAt = <-rejected:
	case <-original.done:
		t.Fatalf("original worker exited before model rejection: %v", original.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var epoch int64
	for epoch == 0 {
		current, state, _ := compressionResult(t, store, run)
		if current.Status == durable.Running && state.InflightModel == nil && state.Turn == 1 {
			if state.ModelRetryNotBefore == nil ||
				state.ModelRetryNotBefore.Before(rejectedAt.Add(cooldown-50*time.Millisecond)) {
				t.Fatalf("backoff did not persist the provider cooldown: %v", state.ModelRetryNotBefore)
			}
			epoch = current.Epoch
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf(
				"model did not reach backoff: status=%s error=%q state=%+v",
				current.Status,
				current.Error,
				state,
			)
		}
	}
	if models.Load() != 2 || tools.Load() != 1 {
		t.Fatalf("unexpected calls before process kill: model=%d tool=%d", models.Load(), tools.Load())
	}
	if err := original.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := original.wait(t, 5*time.Second); err == nil {
		t.Fatal("original worker exited without being killed")
	}
	replacement := startWorker(t, binary, dsn, "127.0.0.1:0", "")
	for {
		done, state, events := compressionResult(t, store, run)
		if done.Status == durable.Completed {
			if done.Epoch <= epoch || done.Output != "worker replaced during backoff" ||
				done.TokensUsed != 6 ||
				state.InflightModel != nil ||
				state.ModelRetryNotBefore != nil ||
				state.Turn != 2 ||
				models.Load() != 3 ||
				tools.Load() != 1 ||
				events.counts["RunBlocked"] != 0 ||
				events.counts["RunRetry"] != 0 {
				t.Fatalf("replacement outcome: epoch=%d state=%+v events=%v model=%d tool=%d",
					done.Epoch, state, events.counts, models.Load(), tools.Load())
			}
			retriedAt := <-retried
			if !retriedAt.After(rejectedAt.Add(cooldown - 50*time.Millisecond)) {
				t.Fatalf(
					"replacement dispatched after %s, before the %s cooldown",
					retriedAt.Sub(rejectedAt),
					cooldown,
				)
			}
			return
		}
		if done.Status == durable.Blocked || done.Status.Terminal() {
			t.Fatalf("replacement could not complete: status=%s error=%q", done.Status, done.Error)
		}
		select {
		case <-tick.C:
		case <-replacement.done:
			t.Fatalf("replacement worker exited: %v", replacement.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

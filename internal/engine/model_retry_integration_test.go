package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func writeRateLimit(w http.ResponseWriter, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTooManyRequests)
	fmt.Fprintf(w, `{"error":{"code":%q,"message":"rate limited"}}`, code)
}

func writeRetryModelSuccess(w http.ResponseWriter, stream bool, content string) {
	if stream {
		startModelStream(w)
		writeModelChunk(w, fmt.Sprintf(`{"role":"assistant","content":%q}`, content))
		finishModelStream(w, "stop", modelStreamUsage)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	message, _ := json.Marshal(content)
	fmt.Fprintf(
		w,
		`{"id":"retry-success","choices":[{"index":0,"message":{"role":"assistant","content":%s},"finish_reason":"stop"}],"usage":%s}`,
		message,
		modelStreamUsage,
	)
}

func TestModelRetryHTTP(t *testing.T) {
	for _, tc := range []struct {
		name          string
		streams       []bool
		responses     []string
		status        durable.Status
		disabled      bool
		wantReason    string
		sleeps        int
		wantFallback  bool
		wantOverflows int
		wantDeltas    int
	}{
		{name: "APIError", streams: []bool{false, false}, responses: []string{"429", "success"}, status: durable.Completed, sleeps: 1},
		{name: "non-JSON RequestError", streams: []bool{false, false}, responses: []string{"text429", "success"}, status: durable.Completed, sleeps: 1},
		{name: "429 with usage and choices", streams: []bool{false}, responses: []string{"billed429"}, status: durable.Blocked},
		{name: "429 error envelope with usage", streams: []bool{false}, responses: []string{"mixed429"}, status: durable.Blocked},
		{name: "429 SSE in plain text", streams: []bool{false}, responses: []string{"plainSSE429"}, status: durable.Blocked},
		{name: "429 SSE content type", streams: []bool{true}, responses: []string{"sseBody429"}, status: durable.Blocked},
		{name: "429 over inspection limit", streams: []bool{false}, responses: []string{"large429"}, status: durable.Blocked},
		{name: "429 quota with lost SDK status", streams: []bool{false}, responses: []string{"quotaParam429"}, status: durable.Failed, wantReason: "insufficient_quota"},
		{name: "stream rejected at HTTP headers", streams: []bool{true, true}, responses: []string{"429", "success"}, status: durable.Completed, sleeps: 1, wantDeltas: 1},
		{name: "HTTP 200 then empty EOF", streams: []bool{true}, responses: []string{"eof"}, status: durable.Blocked},
		{name: "HTTP 200 then truncated body before chunk", streams: []bool{true}, responses: []string{"truncated"}, status: durable.Blocked},
		{name: "HTTP 200 then SSE rate limit", streams: []bool{true}, responses: []string{"sse429"}, status: durable.Blocked},
		{name: "HTTP 200 then SSE stream options error", streams: []bool{true}, responses: []string{"sse options"}, status: durable.Blocked},
		{name: "HTTP 200 then SSE overflow", streams: []bool{true}, responses: []string{"sse overflow"}, status: durable.Blocked},
		{name: "quota", streams: []bool{false}, responses: []string{"quota"}, status: durable.Failed, wantReason: "insufficient_quota"},
		{name: "stream options fallback followed by 429", streams: []bool{true, false, false}, responses: []string{"options", "429", "success"}, status: durable.Completed, sleeps: 1, wantFallback: true},
		{name: "429 followed by reactive overflow", streams: []bool{false, false, false}, responses: []string{"429", "overflow", "success"}, status: durable.Completed, sleeps: 1, wantOverflows: 1},
		{name: "500 with SDK status loss", streams: []bool{false}, responses: []string{"overflow500"}, status: durable.Blocked},
		{name: "500 with SDK status loss and retry disabled", streams: []bool{true}, responses: []string{"overflow500"}, status: durable.Blocked, disabled: true},
		{name: "500 disguised as stream options rejection", streams: []bool{true}, responses: []string{"options500"}, status: durable.Blocked},
		{name: "disabled", streams: []bool{false}, responses: []string{"429"}, status: durable.Blocked, disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var mu sync.Mutex
			var streams []bool
			var requests []int
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					Stream   bool
					Messages json.RawMessage
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				mu.Lock()
				index := len(streams)
				streams = append(streams, request.Stream)
				requests = append(requests, len(request.Messages))
				mu.Unlock()
				if index >= len(tc.responses) {
					t.Errorf("unexpected model request %d", index+1)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				switch tc.responses[index] {
				case "429":
					w.Header().Set("Retry-After-Ms", "2000")
					writeRateLimit(w, "rate_limit_exceeded")
				case "text429":
					w.Header().Set("Retry-After", "2")
					http.Error(w, "too many requests", http.StatusTooManyRequests)
				case "quota":
					writeRateLimit(w, "insufficient_quota")
				case "billed429":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprint(
						w,
						`{"choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"total_tokens":7}}`,
					)
				case "mixed429":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprint(w, `{"error":{"message":"rate limited"},"usage":{"total_tokens":7}}`)
				case "plainSSE429", "sseBody429":
					contentType := "text/plain"
					if tc.responses[index] == "sseBody429" {
						contentType = "text/event-stream"
					}
					w.Header().Set("Content-Type", contentType)
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprint(w, "data: {\"usage\":{\"total_tokens\":7}}\n\n")
				case "large429":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprintf(
						w,
						`{"error":{"message":"rate limited"},"padding":"%s"}`,
						strings.Repeat("x", 64*1024),
					)
				case "quotaParam429":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprint(
						w,
						`{"error":{"message":"quota exhausted","code":"insufficient_quota","param":{}}}`,
					)
				case "options":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprint(
						w,
						`{"error":{"message":"unknown field stream_options","param":"stream_options"}}`,
					)
				case "overflow":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprint(
						w,
						`{"error":{"message":"maximum context length exceeded","code":"context_length_exceeded"}}`,
					)
				case "overflow500":
					writeOverflowStatusLoss(w)
				case "options500":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprint(
						w,
						`{"error":{"message":"bad request: unsupported stream_options","param":{}}}`,
					)
				case "eof":
					startModelStream(w)
					w.WriteHeader(http.StatusOK)
				case "truncated":
					startModelStream(w)
					w.Header().Set("Content-Length", "100")
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
				case "sse429", "sse options", "sse overflow":
					startModelStream(w)
					var data string
					switch tc.responses[index] {
					case "sse429":
						data = `{"error":{"code":"rate_limit_exceeded","message":"rate limit exceeded"}}`
					case "sse options":
						data = `{"error":{"message":"unknown field stream_options","param":"stream_options"}}`
					case "sse overflow":
						data = `{"error":{"message":"maximum context length exceeded","code":"context_length_exceeded"}}`
					}
					fmt.Fprintf(w, "data: %s\n\n", data)
				case "success":
					writeRetryModelSuccess(w, request.Stream, "retry completed")
				}
			}))
			defer upstream.Close()
			run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
				spec.Model.BaseURL = upstream.URL
				spec.Model.Stream = &tc.streams[0]
				if tc.wantOverflows > 0 {
					spec.History = []durable.Message{
						{Role: "user", Content: "prior question"},
						{
							Role:    "assistant",
							Content: strings.Repeat("previous evidence ", 1000),
						},
					}
				}
			})
			var sleeps []time.Duration
			policy := engine.DefaultModelRetryPolicy()
			policy.Enabled = !tc.disabled
			policy.Sleep = func(_ context.Context, delay time.Duration) error {
				sleeps = append(sleeps, delay)
				return nil
			}
			publisher := &capturedDeltas{}
			executor := &engine.Engine{
				Store: store, Build: adapters.Build, ModelRetry: policy,
				NewDeltaPublisher: func(context.Context) engine.DeltaPublisher { return publisher },
			}
			if err := executor.Execute(ctx, claimForCompression(t, store)); err != nil {
				t.Fatal(err)
			}
			done, state, events := compressionResult(t, store, run)
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(streams, tc.streams) || done.Status != tc.status ||
				state.StreamFallback != tc.wantFallback ||
				(state.InflightModel != nil) != (tc.status == durable.Blocked) ||
				len(sleeps) != tc.sleeps ||
				len(publisher.deltas) != tc.wantDeltas ||
				events.counts["RunRetry"] != 0 ||
				events.counts["ModelStarted"] != 1+tc.wantOverflows ||
				events.counts["ModelOverflowRejected"] != tc.wantOverflows {
				t.Fatalf(
					"streams=%v sleeps=%v status=%s detail=%q state=%+v events=%v deltas=%+v",
					streams,
					sleeps,
					done.Status,
					done.Error,
					state,
					events.counts,
					publisher.deltas,
				)
			}
			if tc.wantReason != "" && !strings.Contains(done.Error, tc.wantReason) {
				t.Fatalf("missing failure classification %q in %q", tc.wantReason, done.Error)
			}
			if len(sleeps) > 0 && sleeps[0] != 2*time.Second {
				t.Fatalf("local retry ignored Retry-After: %v", sleeps)
			}
			if tc.wantOverflows > 0 {
				if events.contexts[0].ReactiveAttempt != 0 || events.contexts[1].ReactiveAttempt != 1 ||
					requests[0] != requests[1] || requests[2] >= requests[1] {
					t.Fatalf(
						"unexpected overflow recovery: requests=%v contexts=%+v",
						requests,
						events.contexts,
					)
				}
				assertFirstOverflowAttempt(t, store, run)
			}
			if tc.status == durable.Completed {
				if done.Output != "retry completed" || done.TokensUsed != 3 || state.Turn != 1 {
					t.Fatalf(
						"unexpected completion: output=%q tokens=%d turn=%d",
						done.Output,
						done.TokensUsed,
						state.Turn,
					)
				}
				assertRetryUsageCount(t, store, run.ID, "model", 1)
			} else {
				assertRetryUsageCount(t, store, run.ID, "model", 0)
			}
			if tc.wantDeltas > 0 {
				delta := publisher.deltas[0]
				if delta.Delta != "retry completed" || delta.Offset != 0 || delta.Turn != 0 {
					t.Fatalf("unexpected retry stream delta: %+v", delta)
				}
			}
		})
	}
}

func writeOverflowStatusLoss(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusInternalServerError)
	fmt.Fprint(w, `{"error":{"message":"context_length_exceeded","param":{}}}`)
}

func TestMalformedHTTPModelResponseBlocks(t *testing.T) {
	for _, kind := range []string{"model", "summary"} {
		for _, enabled := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/retry=%t", kind, enabled), func(t *testing.T) {
				store, _ := testDB(t)
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				var posts atomic.Int32
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				server := &httptest.Server{
					Listener: listener,
					Config: &http.Server{
						Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							if r.Method != http.MethodPost {
								t.Errorf("unexpected HTTP method: %s", r.Method)
							}
							posts.Add(1)
							if _, err := io.Copy(io.Discard, r.Body); err != nil {
								t.Error(err)
								return
							}
							conn, buf, err := w.(http.Hijacker).Hijack()
							if err != nil {
								t.Error(err)
								return
							}
							defer conn.Close()
							if _, err := buf.WriteString(
								"context_length_exceeded\r\n",
							); err != nil {
								t.Error(err)
							}
							if err := buf.Flush(); err != nil {
								t.Error(err)
							}
						}),
					},
				}
				server.Start()
				defer server.Close()
				run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
					spec.Model.BaseURL = server.URL
					spec.History = []durable.Message{
						{Role: "user", Content: "previous question"},
						{
							Role:    "assistant",
							Content: strings.Repeat("previous evidence ", 1000),
						},
					}
				})
				policy := engine.DefaultModelRetryPolicy()
				policy.Enabled = enabled
				executor := &engine.Engine{Store: store, Build: adapters.Build, ModelRetry: policy}
				if kind == "summary" {
					executor.Summarizer, executor.CompactionMaxBytes = adapters.Summarizer{}, 1
				}
				if err := executor.Execute(ctx, claimForCompression(t, store)); err != nil {
					t.Fatal(err)
				}
				blocked, state, events := compressionResult(t, store, run)
				if blocked.Status != durable.Blocked ||
					!strings.Contains(blocked.Error, "malformed HTTP response") ||
					state.InflightModel == nil ||
					state.InflightModel.Kind != kind ||
					posts.Load() != 1 ||
					events.counts["ModelOverflowRejected"] != 0 ||
					events.counts["RunRetry"] != 0 {
					t.Fatalf("status=%s error=%q posts=%d state=%+v events=%v",
						blocked.Status, blocked.Error, posts.Load(), state, events.counts)
				}
			})
		}
	}
}

func TestModelRetryBlocksAfterRedirect(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var posts, gets atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/chat/completions":
					posts.Add(1)
					http.Redirect(w, r, "/result", http.StatusSeeOther)
				case r.Method == http.MethodGet && r.URL.Path == "/result":
					gets.Add(1)
					w.Header().Set("Retry-After", "20")
					writeRateLimit(w, "rate_limit_exceeded")
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer upstream.Close()
			run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
				spec.Model.BaseURL, spec.Model.Stream = upstream.URL, &stream
			})
			policy := engine.DefaultModelRetryPolicy()
			policy.Sleep = func(context.Context, time.Duration) error {
				t.Error("redirected model request entered local backoff")
				return nil
			}
			executor := &engine.Engine{Store: store, Build: adapters.Build, ModelRetry: policy}
			if err := executor.Execute(ctx, claimForCompression(t, store)); err != nil {
				t.Fatal(err)
			}
			done, state, events := compressionResult(t, store, run)
			if done.Status != durable.Blocked || state.InflightModel == nil ||
				events.counts["RunRetry"] != 0 ||
				posts.Load() != 1 ||
				gets.Load() != 1 {
				t.Fatalf("status=%s posts=%d gets=%d state=%+v events=%v",
					done.Status, posts.Load(), gets.Load(), state, events.counts)
			}
		})
	}
}

func assertFirstOverflowAttempt(t *testing.T, store *durable.Store, run *durable.Run) {
	t.Helper()
	events, err := store.Events(t.Context(), run.OwnerID, run.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, evt := range events {
		if evt.Kind == "ModelOverflowRejected" {
			var payload struct{ Attempt int }
			if err := json.Unmarshal(evt.Payload, &payload); err != nil || payload.Attempt != 1 {
				t.Fatalf("unexpected overflow payload: %s, %v", evt.Payload, err)
			}
			return
		}
	}
	t.Fatal("missing ModelOverflowRejected")
}

func assertRetryUsageCount(t *testing.T, store *durable.Store, runID, call string, want int64) {
	t.Helper()
	var count int64
	if err := store.DB().
		Table("durable_usage").
		Where("run_id = ? AND call = ?", runID, call).
		Count(&count).
		Error; err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("%s usage records=%d, want %d", call, count, want)
	}
}

func TestModelRetryNetwork(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		status       durable.Status
		localRetries int
	}{
		{name: "TCP connection refused", reason: "tcp_dial", status: durable.Queued, localRetries: 1},
		{name: "DNS NXDOMAIN", reason: "dns_not_found", status: durable.Failed},
		{name: "redirect writes before TCP connection refused", reason: "unknown consumption", status: durable.Blocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := testDB(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			url := "http://" + availableAddress(t)
			var forwarded atomic.Int32
			switch tc.status {
			case durable.Failed:
				url = "http://model-" + durable.NewID() + ".invalid"
			case durable.Blocked:
				var upstream *httptest.Server
				upstream = httptest.NewServer(
					http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						forwarded.Add(1)
						w.Header().Set("Connection", "close")
						http.Redirect(
							w,
							r,
							upstream.URL+"/closed-hop",
							http.StatusTemporaryRedirect,
						)
						if f, ok := w.(http.Flusher); ok {
							f.Flush()
						}
						_ = upstream.Listener.Close()
					}),
				)
				defer upstream.Close()
				url = upstream.URL
			}
			run := submit(t, store, "lookup", durable.ReadOnly, func(spec *durable.Spec) {
				spec.Model.BaseURL = url
				stream := false
				spec.Model.Stream = &stream
			})
			slept := 0
			policy := engine.DefaultModelRetryPolicy()
			policy.MaxRetries = 1
			policy.Sleep = func(context.Context, time.Duration) error {
				slept++
				return nil
			}
			executor := &engine.Engine{Store: store, Build: adapters.Build, ModelRetry: policy}
			if err := executor.Execute(ctx, claimForCompression(t, store)); err != nil {
				t.Fatal(err)
			}
			done, state, events := compressionResult(t, store, run)
			if done.Status != tc.status || !strings.Contains(done.Error, tc.reason) ||
				slept != tc.localRetries ||
				(state.InflightModel != nil) != (done.Status == durable.Blocked) ||
				done.TokensUsed != 0 ||
				(events.counts["RunRetry"] == 1) != (done.Status == durable.Queued) {
				t.Fatalf(
					"status=%s detail=%q slept=%d state=%+v events=%v",
					done.Status,
					done.Error,
					slept,
					state,
					events.counts,
				)
			}
			if done.Status == durable.Blocked &&
				(forwarded.Load() != 1 || !strings.Contains(done.Error, "connection refused")) {
				t.Fatalf(
					"response did not reach redirect dial failure: forwarded=%d error=%q",
					forwarded.Load(),
					done.Error,
				)
			}
		})
	}
}

func waitForRetryClaim(t *testing.T, ctx context.Context, store *durable.Store) *durable.Run {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		r, err := store.Claim(ctx, "retry-replacement", time.Minute)
		if err == nil {
			return r
		}
		if !errors.Is(err, durable.ErrNoWork) {
			t.Fatal(err)
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("no retry claim before deadline: %v", ctx.Err())
		}
	}
}

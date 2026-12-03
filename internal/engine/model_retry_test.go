package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http/httptrace"
	"net/url"
	"syscall"
	"testing"
	"time"

	einoOpenAI "github.com/cloudwego/eino-ext/components/model/openai"
	openai "github.com/meguminnnnnnnnn/go-openai"
)

func TestClassifyZeroConsumption(t *testing.T) {
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	dialer := net.Dialer{Deadline: time.Now().Add(-time.Second)}
	conn, timeoutErr := dialer.DialContext(ctx, "tcp", "127.0.0.1:1")
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(timeoutErr, context.DeadlineExceeded) {
		t.Fatalf("expected net.Dialer deadline error, got %v", timeoutErr)
	}
	rateLimit := &openai.APIError{HTTPStatusCode: 429, Code: "rate_limit_exceeded"}
	dial := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	dns := &net.DNSError{Err: "server misbehaving", Name: "model.invalid", IsTemporary: true}
	for _, tc := range []struct {
		name string
		err  error
		want zeroConsumption
	}{
		{name: "wrapped API 429", err: fmt.Errorf("model: %w", rateLimit), want: zeroHTTP429},
		{name: "request 429", err: &openai.RequestError{HTTPStatusCode: 429}, want: zeroHTTP429},
		{name: "request 429 with usage and choices", err: &openai.RequestError{HTTPStatusCode: 429, Body: []byte(`{"choices":[{"message":{"content":"hi"}}],"usage":{"total_tokens":7}}`)}},
		{name: "request 429 with empty usage object", err: &openai.RequestError{HTTPStatusCode: 429, Body: []byte(`{"usage":{}}`)}},
		{name: "request 429 with choices only", err: &openai.RequestError{HTTPStatusCode: 429, Body: []byte(`{"choices":[{}]}`)}},
		{name: "request 429 with output only", err: &openai.RequestError{HTTPStatusCode: 429, Body: []byte(`{"output":[{}]}`)}},
		{name: "request 429 with empty fields", err: &openai.RequestError{HTTPStatusCode: 429, Body: []byte(`{"usage":null,"choices":[ ],"output":[]}`)}, want: zeroHTTP429},
		{name: "request 429 with malformed quota param", err: &openai.RequestError{HTTPStatusCode: 429, Body: []byte(`{"error":{"message":"quota exhausted","code":"insufficient_quota","param":{}}}`)}, want: zeroQuota},
		{name: "request 429 with quota and usage", err: &openai.RequestError{HTTPStatusCode: 429, Body: []byte(`{"usage":{"total_tokens":7},"error":{"code":"insufficient_quota"}}`)}},
		{name: "Eino API 429", err: &einoOpenAI.APIError{HTTPStatusCode: 429}, want: zeroHTTP429},
		{name: "quota code", err: &openai.APIError{HTTPStatusCode: 429, Code: "INSUFFICIENT_QUOTA"}, want: zeroQuota},
		{name: "quota type", err: &openai.APIError{HTTPStatusCode: 429, Type: "INSUFFICIENT_QUOTA"}, want: zeroQuota},
		{name: "SSE status absent", err: &openai.APIError{Code: "rate_limit_exceeded", Message: "HTTP 429"}},
		{name: "Eino status absent", err: &einoOpenAI.APIError{Code: "rate_limit_exceeded", Message: "HTTP 429"}},
		{name: "structured request status wins over API status", err: &openai.RequestError{HTTPStatusCode: 500, Err: rateLimit}},
		{name: "request 429 wins over quota code", err: &openai.RequestError{HTTPStatusCode: 429, Err: &openai.APIError{HTTPStatusCode: 429, Code: "insufficient_quota"}}, want: zeroHTTP429},
		{name: "absent request status delegates to API status", err: &openai.RequestError{Err: rateLimit}, want: zeroHTTP429},
		{name: "text 429", err: errors.New("HTTP 429 too many requests")},
		{name: "TCP refused", err: &url.Error{Op: "Post", Err: dial}, want: zeroTCPDial},
		{name: "DNS temporary before dial", err: &net.OpError{Op: "dial", Err: dns}, want: zeroDNSError},
		{name: "DNS not found", err: &net.OpError{Op: "dial", Err: &net.DNSError{IsNotFound: true}}, want: zeroDNSNotFound},
		{name: "Dialer timeout", err: timeoutErr},
		{name: "DNS timeout", err: &net.OpError{Op: "dial", Err: &net.DNSError{IsTimeout: true}}},
		{name: "wrapped DNS timeout", err: &net.OpError{Op: "dial", Err: fmt.Errorf("resolve: %w", &net.DNSError{IsTimeout: true})}},
		{name: "proxy connect", err: &net.OpError{Op: "proxyconnect", Err: syscall.ECONNREFUSED}},
		{name: "reset", err: &net.OpError{Op: "read", Err: syscall.ECONNRESET}},
		{name: "broken pipe", err: &net.OpError{Op: "write", Err: syscall.EPIPE}},
		{name: "EOF", err: io.EOF},
		{name: "cancel", err: errors.Join(rateLimit, context.Canceled)},
		{name: "deadline", err: errors.Join(rateLimit, context.DeadlineExceeded)},
		{name: "stream idle deadline", err: errors.Join(rateLimit, errStreamIdleTimeout)},
		{name: "nil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := DefaultModelRetryPolicy()
			if got := policy.classify(
				ctx,
				tc.err,
				nil,
				false,
				false,
				false,
				&modelAttempt{},
			); got != tc.want {
				t.Fatalf("classify(%v)=%q, want %q", tc.err, got, tc.want)
			}
		})
	}
	policy := DefaultModelRetryPolicy()
	for _, status := range []int{400, 500, 502, 503, 504} {
		for _, err := range []error{&openai.APIError{HTTPStatusCode: status}, &openai.RequestError{HTTPStatusCode: status}} {
			if got := policy.classify(
				ctx,
				err,
				nil,
				false,
				false,
				false,
				&modelAttempt{},
			); got != ZeroConsumptionNone {
				t.Errorf("HTTP %d classified as %q for %T", status, got, err)
			}
		}
	}
	for _, tc := range []struct {
		name                           string
		ctx                            context.Context
		err, callCtxErr                error
		output, usage, stream, written bool
	}{
		{name: "cancelled parent", ctx: canceled, err: rateLimit},
		{name: "cancelled call", ctx: ctx, err: rateLimit, callCtxErr: context.Canceled},
		{name: "generated output", ctx: ctx, err: rateLimit, output: true},
		{name: "usage returned", ctx: ctx, err: rateLimit, usage: true},
		{name: "stream reader established", ctx: ctx, err: rateLimit, stream: true},
		{name: "bytes before dial failure", ctx: ctx, err: dial, written: true},
		{name: "bytes before DNS failure", ctx: ctx, err: dns, written: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observed := new(modelAttempt)
			observed.wroteBytes.Store(tc.written)
			if got := policy.classify(
				tc.ctx,
				tc.err,
				tc.callCtxErr,
				tc.output,
				tc.usage,
				tc.stream,
				observed,
			); got != ZeroConsumptionNone {
				t.Fatalf("got %q, want unknown consumption", got)
			}
		})
	}
	callCtx, observed := observeModelAttempt(ctx)
	httptrace.ContextClientTrace(callCtx).WroteHeaders()
	ObserveHTTPAttempt(callCtx)
	ObserveHTTPStatus(callCtx, 429)
	ObserveHTTP429Body(callCtx, nil, "", false)
	if got := policy.classify(ctx, rateLimit, nil, false, false, false, observed); got != zeroHTTP429 {
		t.Errorf("429 after sending request got %q", got)
	}
	if got := (ModelRetryPolicy{}).classify(
		ctx,
		rateLimit,
		nil,
		false,
		false,
		false,
		observed,
	); got != ZeroConsumptionNone {
		t.Errorf("disabled policy classified 429 as %q", got)
	}
}

func TestModelRejectionRequiresOneRequestAndMatchingStatus(t *testing.T) {
	rateLimit := &openai.APIError{HTTPStatusCode: 429}
	for _, tc := range []struct {
		name                        string
		roundTrips, headers, status int
		allow400                    bool
	}{
		{name: "redirect to 429", roundTrips: 2, headers: 1, status: 429},
		{name: "transport rewrites headers for 429", roundTrips: 1, headers: 2, status: 429},
		{name: "transport status overrides 429", roundTrips: 1, headers: 1, status: 500},
		{name: "redirect to 400", roundTrips: 2, headers: 1, status: 400},
		{name: "transport rewrites headers for 400", roundTrips: 1, headers: 2, status: 400},
		{name: "original 400", roundTrips: 1, headers: 1, status: 400, allow400: true},
		{name: "no response status after transport", roundTrips: 1, headers: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, observed := observeModelAttempt(t.Context())
			for i := range tc.roundTrips {
				if first := ObserveHTTPAttempt(ctx); first != (i == 0) {
					t.Fatalf("round trip %d first=%t", i+1, first)
				}
			}
			for range tc.headers {
				httptrace.ContextClientTrace(ctx).WroteHeaders()
			}
			ObserveHTTPStatus(ctx, tc.status)
			if got := DefaultModelRetryPolicy().classify(ctx, rateLimit, nil, false, false, false, observed); got != ZeroConsumptionNone {
				t.Fatalf("unconfirmed 429 classified as %s", got)
			}
			if got := observed.allowsHTTPRejection(400); got != tc.allow400 {
				t.Fatalf("400 rejection allowed=%t, want %t", got, tc.allow400)
			}
		})
	}
}

func TestObserved429BodyControlsClassification(t *testing.T) {
	for _, tc := range []struct {
		name, body, contentType string
		err                     error
		unsafe                  bool
		want                    zeroConsumption
	}{
		{name: "discarded usage", body: `{"error":{"message":"slow down"},"usage":{"total_tokens":7}}`, err: &einoOpenAI.APIError{HTTPStatusCode: 429}},
		{name: "duplicate usage field", body: `{"usage":{"total_tokens":7},"usage":null}`, err: &einoOpenAI.APIError{HTTPStatusCode: 429}},
		{name: "missing SDK status and quota in raw response", body: `{"error":{"message":"quota","code":"insufficient_quota","param":{}}}`, err: &einoOpenAI.APIError{}, want: zeroQuota},
		{name: "missing SDK status with ordinary rejection", body: `{"error":{"message":"rate limited","param":{}}}`, err: &einoOpenAI.APIError{}, want: zeroHTTP429},
		{name: "quota from typed error", body: "too many requests", err: &einoOpenAI.APIError{Code: "INSUFFICIENT_QUOTA"}, want: zeroQuota},
		{name: "SSE content type", body: "try again", contentType: "Text/Event-Stream; charset=utf-8", err: &openai.RequestError{HTTPStatusCode: 429}},
		{name: "SSE in plain text", body: `DATA: {"usage":{"total_tokens":7}}`, contentType: "text/plain", err: &openai.RequestError{HTTPStatusCode: 429}},
		{name: "malformed usage", body: `{"TOTAL_TOKENS": 7`, err: &openai.RequestError{HTTPStatusCode: 429}},
		{name: "binary body", body: "\x00\x01", err: &openai.RequestError{HTTPStatusCode: 429}},
		{name: "invalid UTF-8 body", body: "\xff", err: &openai.RequestError{HTTPStatusCode: 429}},
		{name: "partial body read", body: "too many requests", unsafe: true, err: &openai.RequestError{HTTPStatusCode: 429}},
		{name: "untyped error", body: "too many requests", err: errors.New("rate limit")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, observed := observeModelAttempt(t.Context())
			ObserveHTTPAttempt(ctx)
			ObserveHTTPStatus(ctx, 429)
			ObserveHTTP429Body(ctx, []byte(tc.body), tc.contentType, tc.unsafe)
			if got := DefaultModelRetryPolicy().classify(ctx, tc.err, nil, false, false, false, observed); got != tc.want {
				t.Fatalf("classify=%q, want %q", got, tc.want)
			}
		})
	}
}

func TestModelRetryWaitsForDatabaseDeadline(t *testing.T) {
	for _, maxDelay := range []time.Duration{10 * time.Minute, time.Minute} {
		t.Run(maxDelay.String(), func(t *testing.T) {
			policy := DefaultModelRetryPolicy()
			policy.MaxDelay = maxDelay
			dbTime := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
			deadline := dbTime.Add(10 * time.Minute)
			var totalWait time.Duration
			var sleeps, reads int
			policy.Sleep = func(_ context.Context, step time.Duration) error {
				if step <= 0 || step > policy.maxScheduledDelay() || step > deadline.Sub(dbTime) {
					t.Fatalf("invalid waiting step %s", step)
				}
				if sleeps == 0 {
					// Model an early wake. The next sleep must use the fresh DB time.
					step /= 2
				}
				sleeps++
				totalWait += step
				dbTime = dbTime.Add(step)
				return nil
			}
			if err := policy.waitUntil(t.Context(), deadline, func(context.Context) (time.Time, error) {
				reads++
				return dbTime, nil
			}); err != nil {
				t.Fatal(err)
			}
			if totalWait != 10*time.Minute || reads != sleeps+1 || sleeps < 2 {
				t.Fatalf("wait=%s sleeps=%d reads=%d", totalWait, sleeps, reads)
			}
		})
	}
	policy := DefaultModelRetryPolicy()
	policy.MaxDelay = 10 * time.Minute
	if delay, local := policy.delay(policy.MaxRetries, 11*time.Minute); delay != policy.MaxDelay || local {
		t.Fatalf("scheduled delay=%s, local=%t", delay, local)
	}
}

func TestModelAttemptObservesWritesAndRetryAfter(t *testing.T) {
	for _, write := range []func(*httptrace.ClientTrace){
		func(trace *httptrace.ClientTrace) { trace.WroteHeaderField("Host", []string{"example.org"}) },
		func(trace *httptrace.ClientTrace) { trace.WroteHeaders() },
		func(trace *httptrace.ClientTrace) { trace.WroteRequest(httptrace.WroteRequestInfo{Err: syscall.EPIPE}) },
	} {
		ctx, observed := observeModelAttempt(t.Context())
		write(httptrace.ContextClientTrace(ctx))
		ObserveRetryAfter(ctx, 2*time.Second)
		if !observed.wroteBytes.Load() || time.Duration(observed.retryAfter.Load()) != 2*time.Second {
			t.Fatal("attempt did not record request write and Retry-After")
		}
		_, next := observeModelAttempt(t.Context())
		if next.wroteBytes.Load() || next.retryAfter.Load() != 0 {
			t.Fatal("attempt observations leaked into the next request")
		}
	}
}

func TestModelRetryDelay(t *testing.T) {
	policy := DefaultModelRetryPolicy()
	for retry := range policy.MaxRetries {
		exp := policy.BaseDelay << retry
		for range 100 {
			got, local := policy.delay(retry, 0)
			if !local || got < exp/2 || got > exp {
				t.Fatalf("retry %d delay=%s local=%t, want [%s, %s]", retry, got, local, exp/2, exp)
			}
		}
	}
	policy.Jitter = func(d time.Duration) time.Duration { return d / 2 }
	for _, tc := range []struct {
		name       string
		retry      int
		retryAfter time.Duration
		want       time.Duration
		local      bool
	}{
		{name: "first", want: 500 * time.Millisecond, local: true},
		{name: "second", retry: 1, want: time.Second, local: true},
		{name: "retry-after floor", retryAfter: 2 * time.Second, want: 2 * time.Second, local: true},
		{name: "retry-after at max", retryAfter: 30 * time.Second, want: 30 * time.Second, local: true},
		{name: "retry-after above max", retryAfter: 31 * time.Second, want: 31 * time.Second},
		{name: "cap scheduled delay", retryAfter: 10 * time.Minute, want: 5 * time.Minute},
		{name: "exhausted", retry: 3, want: 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, local := policy.delay(tc.retry, tc.retryAfter); got != tc.want || local != tc.local {
				t.Fatalf("delay=%s local=%t, want %s %t", got, local, tc.want, tc.local)
			}
		})
	}
	policy.MaxRetries, policy.MaxDelay = math.MaxInt, time.Duration(math.MaxInt64)
	policy.Jitter = func(d time.Duration) time.Duration { return d }
	if got, local := policy.delay(10_000, 0); got != policy.MaxDelay || !local {
		t.Fatalf("exponential duration overflowed: %s, local=%t", got, local)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := policy.sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("sleep ignored cancellation: %v", err)
	}
}

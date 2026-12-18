package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	einoOpenAI "github.com/cloudwego/eino-ext/components/model/openai"
	openai "github.com/meguminnnnnnnnn/go-openai"
)

const maxScheduledRetryDelay = 5 * time.Minute

// ModelRetryPolicy controls retry of requests known to have consumed no tokens.
// Its zero value disables classification and retry.
type ModelRetryPolicy struct {
	Enabled    bool
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
	Sleep      func(context.Context, time.Duration) error
	Jitter     func(time.Duration) time.Duration
}

func DefaultModelRetryPolicy() ModelRetryPolicy {
	return ModelRetryPolicy{Enabled: true, MaxRetries: 3, BaseDelay: time.Second, MaxDelay: 30 * time.Second}
}

type zeroConsumption string

const (
	ZeroConsumptionNone zeroConsumption = ""
	zeroHTTP429         zeroConsumption = "http_429"
	zeroQuota           zeroConsumption = "insufficient_quota"
	zeroDNSNotFound     zeroConsumption = "dns_not_found"
	zeroDNSError        zeroConsumption = "dns_error"
	zeroTCPDial         zeroConsumption = "tcp_dial"
)

type modelAttemptKey struct{}

// ObserveHTTPAttempt records a transport invocation and reports whether it is the first.
func ObserveHTTPAttempt(ctx context.Context) bool {
	attempt, ok := ctx.Value(modelAttemptKey{}).(*modelAttempt)
	return ok && attempt.roundTrips.Add(1) == 1
}

// ObserveHTTPStatus records the status before the model client translates its error.
func ObserveHTTPStatus(ctx context.Context, status int) {
	if attempt, ok := ctx.Value(modelAttemptKey{}).(*modelAttempt); ok {
		attempt.statusCode.Store(int32(status))
	}
}

// ObserveRetryAfter reports a 429 response's Retry-After to the active model attempt.
func ObserveRetryAfter(ctx context.Context, delay time.Duration) {
	if attempt, ok := ctx.Value(modelAttemptKey{}).(*modelAttempt); ok {
		attempt.retryAfter.Store(int64(delay))
	}
}

type http429Body struct {
	body        []byte
	contentType string
	unsafe      bool
}

// ObserveHTTP429Body records the first 429 body before the SDK interprets it.
func ObserveHTTP429Body(ctx context.Context, body []byte, contentType string, unsafe bool) {
	if attempt, ok := ctx.Value(modelAttemptKey{}).(*modelAttempt); ok {
		attempt.http429.Store(&http429Body{body: body, contentType: contentType, unsafe: unsafe})
	}
}

type modelAttempt struct {
	wroteBytes        atomic.Bool
	wroteHeadersCount atomic.Int32
	roundTrips        atomic.Int32
	statusCode        atomic.Int32
	retryAfter        atomic.Int64
	http400           atomic.Int32
	http429           atomic.Pointer[http429Body]
}

func observeModelAttempt(ctx context.Context) (context.Context, *modelAttempt) {
	attempt := new(modelAttempt)
	ctx = context.WithValue(ctx, modelAttemptKey{}, attempt)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		WroteHeaderField: func(string, []string) { attempt.wroteBytes.Store(true) },
		WroteHeaders: func() {
			attempt.wroteBytes.Store(true)
			attempt.wroteHeadersCount.Add(1)
		},
		WroteRequest: func(httptrace.WroteRequestInfo) { attempt.wroteBytes.Store(true) },
	})
	return ctx, attempt
}

func (a *modelAttempt) singleRequest() bool {
	return a.roundTrips.Load() <= 1 && a.wroteHeadersCount.Load() <= 1
}

// allowsHTTPRejection requires a confirmed status after any transport activity.
func (a *modelAttempt) allowsHTTPRejection(expectedStatus int32) bool {
	if !a.singleRequest() {
		return false
	}
	status := a.statusCode.Load()
	if a.roundTrips.Load() > 0 || a.wroteBytes.Load() {
		return status == expectedStatus
	}
	return status == 0 || status == expectedStatus
}

func (p ModelRetryPolicy) classify(
	ctx context.Context, err, callCtxErr error,
	generated, hasUsage, streamEstablished bool, observed *modelAttempt,
) zeroConsumption {
	if !p.Enabled || err == nil || generated || hasUsage || streamEstablished ||
		ctx.Err() != nil || callCtxErr != nil || errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errStreamIdleTimeout) ||
		!observed.singleRequest() {
		return ZeroConsumptionNone
	}
	status := observed.statusCode.Load()
	if status == http.StatusTooManyRequests && observed.allowsHTTPRejection(http.StatusTooManyRequests) {
		body := observed.http429.Load()
		if body == nil || body.unsafe {
			return ZeroConsumptionNone
		}
		bodyClass := classify429Body(body.body, body.contentType)
		if bodyClass == ZeroConsumptionNone {
			return ZeroConsumptionNone
		}
		errClass, _ := classify429Error(err, true)
		if errClass == ZeroConsumptionNone {
			return ZeroConsumptionNone
		}
		if bodyClass == zeroQuota || errClass == zeroQuota {
			return zeroQuota
		}
		return zeroHTTP429
	}
	if status != 0 || observed.wroteBytes.Load() {
		return ZeroConsumptionNone
	}
	if observed.roundTrips.Load() == 0 && observed.allowsHTTPRejection(http.StatusTooManyRequests) {
		if reason, typed := classify429Error(err, false); typed {
			return reason
		}
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		if dns.Timeout() {
			return ZeroConsumptionNone
		}
		if dns.IsNotFound {
			return zeroDNSNotFound
		}
		return zeroDNSError
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" && !op.Timeout() {
		return zeroTCPDial
	}
	return ZeroConsumptionNone
}

func classify429Error(err error, confirmed bool) (zeroConsumption, bool) {
	var request *openai.RequestError
	hasRequestError := errors.As(err, &request)
	if hasRequestError {
		if request.HTTPStatusCode != 0 && request.HTTPStatusCode != http.StatusTooManyRequests {
			return ZeroConsumptionNone, true
		}
		if !confirmed && request.HTTPStatusCode == http.StatusTooManyRequests {
			return classify429Body(request.Body, ""), true
		}
	}
	var api *openai.APIError
	if errors.As(err, &api) {
		return classifyAPIRejection(api.HTTPStatusCode, api.Code, api.Type, confirmed), true
	}
	// Eino copies the SDK APIError into its own type.
	var einoAPI *einoOpenAI.APIError
	if errors.As(err, &einoAPI) {
		return classifyAPIRejection(einoAPI.HTTPStatusCode, einoAPI.Code, einoAPI.Type, confirmed), true
	}
	if confirmed && hasRequestError {
		return zeroHTTP429, true
	}
	return ZeroConsumptionNone, hasRequestError
}

func classify429Body(body []byte, contentType string) zeroConsumption {
	if strings.Contains(strings.ToLower(contentType), "text/event-stream") || !utf8.Valid(body) {
		return ZeroConsumptionNone
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 || body[0] != '{' || !json.Valid(body) {
		if bytes.IndexFunc(
			body,
			func(r rune) bool { return unicode.IsControl(r) && !unicode.IsSpace(r) },
		) >= 0 {
			return ZeroConsumptionNone
		}
		lower := bytes.ToLower(body)
		for _, marker := range []string{"usage", "total_tokens", "prompt_tokens", "completion_tokens", "choices", "output", "data:"} {
			if bytes.Contains(lower, []byte(marker)) {
				return ZeroConsumptionNone
			}
		}
		return zeroHTTP429
	}
	// Inspect every field so a duplicate empty field cannot hide usage or output.
	decoder := json.NewDecoder(bytes.NewReader(body))
	_, _ = decoder.Token() // The validated object starts with '{'.
	reason := zeroHTTP429
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return ZeroConsumptionNone
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return ZeroConsumptionNone
		}
		switch strings.ToLower(key) {
		case "usage":
			if !bytes.Equal(raw, []byte("null")) {
				return ZeroConsumptionNone
			}
		case "choices", "output":
			if hasResponseItems(raw) {
				return ZeroConsumptionNone
			}
		case "error":
			var detail struct {
				Code any
				Type string
			}
			if json.Unmarshal(raw, &detail) == nil &&
				classifyAPIRejection(
					http.StatusTooManyRequests,
					detail.Code,
					detail.Type,
					true,
				) == zeroQuota {
				reason = zeroQuota
			}
		}
	}
	return reason
}

func hasResponseItems(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var items []json.RawMessage
	if json.Unmarshal(raw, &items) == nil {
		return len(items) > 0
	}
	return !bytes.Equal(raw, []byte(`""`))
}

func classifyAPIRejection(status int, code any, typ string, confirmed bool) zeroConsumption {
	if status != http.StatusTooManyRequests && !(confirmed && status == 0) {
		return ZeroConsumptionNone
	}
	if strings.EqualFold(fmt.Sprint(code), string(zeroQuota)) || strings.EqualFold(typ, string(zeroQuota)) {
		return zeroQuota
	}
	return zeroHTTP429
}

func (p ModelRetryPolicy) delay(retry int, retryAfter time.Duration) (time.Duration, bool) {
	if retry >= p.MaxRetries || retryAfter > p.MaxDelay {
		return min(max(retryAfter, p.MaxDelay), p.maxScheduledDelay()), false
	}
	exp := min(p.BaseDelay, p.MaxDelay)
	for i := 0; i < retry && exp > 0 && exp < p.MaxDelay; i++ {
		if exp > p.MaxDelay/2 {
			exp = p.MaxDelay
			break
		}
		exp *= 2
	}
	var jittered time.Duration
	if p.Jitter != nil {
		jittered = p.Jitter(exp)
	} else {
		half := exp / 2
		jittered = half + time.Duration(rand.Int64N(int64(exp-half)+1))
	}
	return min(max(jittered, retryAfter), p.MaxDelay), true
}

func (p ModelRetryPolicy) maxScheduledDelay() time.Duration {
	return max(p.MaxDelay, maxScheduledRetryDelay)
}

func (p ModelRetryPolicy) sleep(ctx context.Context, delay time.Duration) error {
	if p.Sleep != nil {
		return p.Sleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

type zeroConsumptionError struct {
	kind   string
	reason zeroConsumption
	cause  error
}

func (e *zeroConsumptionError) Error() string {
	return fmt.Sprintf("%s request rejected with zero consumption (%s): %v", e.kind, e.reason, e.cause)
}

func (e *zeroConsumptionError) Unwrap() error { return e.cause }

// retryModel keeps the durable marker clear through backoff and the budget
// check. The next request may start only after the same marker is saved again.
func (s *execution) retryModel(
	ctx context.Context,
	retry int,
	reason zeroConsumption,
	retryAfter time.Duration,
	callErr error,
	beforeRestore ...func(context.Context) error,
) error {
	marker := s.state.InflightModel
	s.state.InflightModel = nil
	observation := observationFromContext(ctx)
	switch reason {
	case zeroQuota, zeroDNSNotFound:
		if observation != nil {
			observation.metrics.modelRetryTotal.WithLabelValues(marker.Kind, string(reason), "rejected_no_retry").
				Inc()
		}
		s.retry = false
		return &zeroConsumptionError{kind: marker.Kind, reason: reason, cause: callErr}
	}
	delay, local := s.modelRetry.delay(retry, retryAfter)
	if !local {
		if observation != nil {
			observation.requeueKind = marker.Kind
			observation.requeueReason = reason
		}
		s.retry = true
		s.retryDelay = delay
		return &zeroConsumptionError{kind: marker.Kind, reason: reason, cause: callErr}
	}
	now, err := s.dbNow(ctx)
	if err != nil {
		s.state.InflightModel = marker
		return err
	}
	notBefore := now.Add(delay)
	s.state.ModelRetryNotBefore = &notBefore
	if err := s.store.SaveState(ctx, s.run.Lease(), s.encode()); err != nil {
		s.state.InflightModel = marker
		s.state.ModelRetryNotBefore = nil
		return err
	}
	slog.WarnContext(
		ctx,
		"retrying model request with zero consumption",
		"runID",
		s.run.ID,
		"epoch",
		s.run.Epoch,
		"kind",
		marker.Kind,
		"sequence",
		marker.Sequence,
		"retry",
		retry+1,
		"maxRetries",
		s.modelRetry.MaxRetries,
		"reason",
		reason,
		"delay",
		delay,
		"err",
		s.redactor.RedactError(callErr),
	)
	sleepErr := s.modelRetry.sleep(ctx, delay)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if sleepErr != nil {
		return sleepErr
	}
	if err := s.store.CheckUsageBudget(ctx, s.run.Lease()); err != nil {
		return err
	}
	for _, fn := range beforeRestore {
		if fn != nil {
			if err := fn(ctx); err != nil {
				return err
			}
		}
	}
	s.state.InflightModel = marker
	s.state.ModelRetryNotBefore = nil
	if err := s.store.SaveState(ctx, s.run.Lease(), s.encode()); err != nil {
		s.state.InflightModel = nil
		s.retry = !errors.Is(err, durable.ErrLeaseLost)
		return err
	}
	if observation != nil {
		observation.metrics.modelRetryTotal.WithLabelValues(marker.Kind, string(reason), "local_retry").Inc()
	}
	return nil
}

func (s *execution) waitRetryNotBefore(ctx context.Context) error {
	if s.state.ModelRetryNotBefore == nil {
		return nil
	}
	if err := s.modelRetry.waitUntil(ctx, *s.state.ModelRetryNotBefore, s.dbNow); err != nil {
		return err
	}
	s.state.ModelRetryNotBefore = nil
	return nil
}

func (s *execution) dbNow(ctx context.Context) (time.Time, error) {
	if s.store == nil || s.store.DB() == nil {
		return time.Now().UTC(), nil
	}
	var now time.Time
	err := s.store.DB().WithContext(ctx).Raw("SELECT clock_timestamp()").Scan(&now).Error
	return now.UTC(), err
}

func (p ModelRetryPolicy) waitUntil(
	ctx context.Context, deadline time.Time, now func(context.Context) (time.Time, error),
) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, err := now(ctx)
		if err != nil {
			return err
		}
		remaining := deadline.Sub(current)
		if remaining <= 0 {
			return ctx.Err()
		}
		if err := p.sleep(ctx, min(remaining, p.maxScheduledDelay())); err != nil {
			return err
		}
	}
}

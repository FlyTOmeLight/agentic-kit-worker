package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"syscall"

	openai "github.com/meguminnnnnnnnn/go-openai"
)

const maxReactiveOverflowAttempts = 5

const (
	prefixOverflow int32 = iota + 1
	prefixUnsupported
)

// ObserveHTTP400Body classifies the original bounded body before redaction or
// SDK translation. Never retain provider text in the dispatch snapshot.
func ObserveHTTP400Body(ctx context.Context, body []byte, contentType string, unsafe bool) {
	attempt, ok := ctx.Value(modelAttemptKey{}).(*modelAttempt)
	if !ok || unsafe || classify429Body(body, contentType) != zeroHTTP429 || prefixConsumptionEvidence(body) {
		return
	}
	structured := extractStructuredErrorText(body)
	switch {
	case hasOverflowPhrase(structured):
		attempt.http400.Store(prefixOverflow)
	case hasSamePrefixRejectionPhrase(structured):
		attempt.http400.Store(prefixUnsupported)
	}
}

// Some gateways put token counters beside or inside the error object.
// Scan decoded tokens, including duplicate and escaped keys, before trusting
// any rejection phrase. Ambiguous bodies must keep the inflight marker.
func prefixConsumptionEvidence(body []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(body))
	for {
		token, err := decoder.Token()
		if err != nil {
			return err != io.EOF
		}
		key, ok := token.(string)
		if !ok {
			continue
		}
		switch strings.ToLower(key) {
		case "total_tokens",
			"prompt_tokens",
			"completion_tokens",
			"input_tokens",
			"output_tokens",
			"output_text",
			"tool_calls",
			"delta":
			return true
		case "usage", "choices", "output":
			var value json.RawMessage
			if decoder.Decode(&value) != nil || hasResponseItems(value) {
				return true
			}
		}
	}
}

func hasSamePrefixRejectionPhrase(text string) bool {
	text = strings.ToLower(text)
	for _, phrase := range []string{
		"same_prefix_unsupported", "unsupported_tool_choice", "invalid_tool_choice", "invalid_role_order",
		"roles must alternate", "roles must strictly alternate", "invalid role order", "invalid message role",
		"unsupported role", "invalid role sequence", "must follow a tool", "must be a response to a preceding message with 'tool_calls'",
	} {
		if strings.Contains(text, phrase) {
			return true
		}
	}
	if !prefixParameter.MatchString(text) {
		return false
	}
	for _, phrase := range []string{
		"unsupported", "not supported", "does not support", "not allowed", "must alternate",
		"must be followed by", "must be preceded by", "must follow", "invalid_value", "invalid parameter",
	} {
		if strings.Contains(text, phrase) {
			return true
		}
	}
	return false
}

func (s *execution) handlePrefixRejection(
	ctx context.Context,
	observed *modelAttempt,
	output string,
	err error,
) (string, bool, error) {
	rejection := observed.http400.Load()
	if output != "" || err == nil || !observed.allowsHTTPRejection(http.StatusBadRequest) || rejection == 0 {
		return "", false, errors.Join(ErrModelUsageUnavailable, err)
	}
	previous := s.state
	s.state.InflightModel = nil
	reason := "same_prefix_unsupported"
	var saveErr error
	if rejection == prefixOverflow {
		reason = "same-prefix context overflow (HTTP 400)"
		saveErr = s.store.RecordModelOverflow(ctx, s.run.Lease(), 1, reason, s.encode())
	} else {
		s.state.SamePrefixDisabledForRun = true
		saveErr = s.store.SaveState(ctx, s.run.Lease(), s.encode())
	}
	if saveErr != nil {
		s.state = previous
		return "", false, saveErr
	}
	return "", true, &summaryFailure{error: errors.New(reason)}
}

var ErrContextCompressionExhausted = errors.New("context compression exhausted")

var (
	prefixParameter = regexp.MustCompile(`\b(?:tool_choice|roles?)\b`)
	rejectedStatus  = regexp.MustCompile(
		`\b(?:status(?: code)?[:= ]+|http[/0-9. ]+|response code[:= ]+)([45][0-9][0-9])\b`,
	)
	bareFailureStatus = regexp.MustCompile(`(?:^|:\s)(429|50[0234])\b`)
	badRequestCode    = regexp.MustCompile(`\b400\b`)
)

func isContextOverflowError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return false
	}
	var network net.Error
	if errors.As(err, &network) && network.Timeout() {
		return false
	}
	var request *openai.RequestError
	if errors.As(err, &request) && request.HTTPStatusCode != 0 {
		return request.HTTPStatusCode == http.StatusBadRequest &&
			hasOverflowPhrase(string(request.Body)+" "+fmt.Sprint(request.Err))
	}
	var api *openai.APIError
	if errors.As(err, &api) {
		code := strings.ToLower(fmt.Sprint(api.Code))
		explicit := code == "context_length_exceeded" || code == "string_above_max_length"
		return (api.HTTPStatusCode == http.StatusBadRequest || (api.HTTPStatusCode == 0 && explicit)) &&
			(explicit || hasOverflowPhrase(api.Message))
	}
	detail := strings.ToLower(err.Error())
	if bareFailureStatus.MatchString(detail) || strings.Contains(detail, "connection reset") ||
		strings.Contains(detail, "timeout") || strings.Contains(detail, "unexpected eof") {
		return false
	}
	if status := rejectedStatus.FindStringSubmatch(detail); len(status) > 0 && status[1] != "400" {
		return false
	}
	if !strings.Contains(detail, "context_length_exceeded") &&
		!strings.Contains(detail, "string_above_max_length") &&
		(strings.Contains(detail, "invalid parameter") || strings.Contains(detail, "invalid json")) {
		return false
	}
	return hasOverflowPhrase(detail) && (badRequestCode.MatchString(detail) ||
		strings.Contains(detail, "bad request") || strings.Contains(detail, "context_length_exceeded"))
}

func hasOverflowPhrase(message string) bool {
	detail := strings.ToLower(message)
	for _, phrase := range []string{
		"context_length_exceeded", "string_above_max_length", "maximum context length", "context window",
		"too many tokens", "prompt is too long", "input is too long", "exceeds the context", "token limit", "reduce the length",
	} {
		if strings.Contains(detail, phrase) {
			return true
		}
	}
	return false
}

func isStreamOptionsUnsupportedError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return false
	}
	var network net.Error
	if errors.As(err, &network) && network.Timeout() {
		return false
	}
	var request *openai.RequestError
	if errors.As(err, &request) && request.HTTPStatusCode != 0 {
		return request.HTTPStatusCode == http.StatusBadRequest &&
			hasStreamOptionsPhrase(string(request.Body)+" "+fmt.Sprint(request.Err))
	}
	var api *openai.APIError
	if errors.As(err, &api) {
		if api.HTTPStatusCode != 0 && api.HTTPStatusCode != http.StatusBadRequest {
			return false
		}
		param := ""
		if api.Param != nil {
			param = *api.Param
		}
		return hasStreamOptionsPhrase(param + " " + fmt.Sprint(api.Code) + " " + api.Message)
	}
	detail := strings.ToLower(err.Error())
	if status := rejectedStatus.FindStringSubmatch(detail); len(status) > 0 && status[1] != "400" {
		return false
	}
	return hasStreamOptionsPhrase(detail) &&
		(badRequestCode.MatchString(detail) || strings.Contains(detail, "bad request"))
}

func hasStreamOptionsPhrase(message string) bool {
	detail := strings.ToLower(message)
	return strings.Contains(detail, "stream_options") || strings.Contains(detail, "include_usage")
}

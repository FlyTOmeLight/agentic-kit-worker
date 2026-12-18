package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"

	serrors "github.com/FlyTOmeLight/server-go/errors"
	einoOpenAI "github.com/cloudwego/eino-ext/components/model/openai"
	"github.com/cloudwego/eino/schema"
	openai "github.com/meguminnnnnnnnn/go-openai"
)

const (
	redactedPlaceholder        = "[REDACTED]"
	redactedDataURIPlaceholder = "[REDACTED_DATA_URI]"
	redactedBase64Placeholder  = "[REDACTED_BASE64]"
	maxPersistedErrorBytes     = 512
	minStreamingRedactorTail   = 192
	maxStreamingRedactorBuf    = 128 << 10

	// AttachmentSlotPrefix is the fixed prefix for per-dispatch attachment placeholders.
	AttachmentSlotPrefix = "__AGENTIC_ATTACHMENT_SLOT__:"
)

// OutboundMediaPart describes one sensitive media slot replaced only when
// marshaling the outbound HTTP request payload to the model API.
type OutboundMediaPart struct {
	MessageIndex int
	PartIndex    int
	Placeholder  string
	Kind         string // "image", "video", or "pdf"
	ArtifactURI  string // non-empty for artifact:// attachments (used for pre-redispatch refresh)
	URL          string // presigned HTTPS URL (when Kind is image/video and delivery=url)
	ExpiresAt    int64  // unix nano expiry for presigned URL slots (0 for inline/pdf)
	DataURI      string // data:<mime>;base64,... (when inline or pdf)
	EncodedBytes int64  // encoded byte count for inline/pdf slots
	Filename     string // safe filename for native PDF parts
}

// OutboundMedia carries sensitive media payloads out-of-band on context.Context
// so Eino messages, callbacks, checkpoints, and durable state never retain them.
// Release must be called after the model turn finishes to return process memory budget.
type OutboundMedia struct {
	Nonce    string
	Slots    []OutboundMediaPart
	reserved int64
	mu       sync.Mutex
}

// Release frees the process-wide byte budget reserved for this turn's outbound media.
func (m *OutboundMedia) Release() {
	if m == nil {
		return
	}
	m.mu.Lock()
	reserved := m.reserved
	m.reserved = 0
	m.mu.Unlock()
	if reserved > 0 {
		attachmentMediaBudget.Release(reserved)
	}
}

func (m *OutboundMedia) setReserved(n int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.reserved = n
	m.mu.Unlock()
}

type outboundMediaKey struct{}

type secretRedactorKey struct{}

// WithOutboundMedia attaches sensitive outbound media slots to ctx for one model dispatch.
func WithOutboundMedia(ctx context.Context, media *OutboundMedia) context.Context {
	if media == nil || len(media.Slots) == 0 {
		return ctx
	}
	return context.WithValue(ctx, outboundMediaKey{}, media)
}

// OutboundMediaFromContext retrieves sensitive outbound media slots attached to ctx.
func OutboundMediaFromContext(ctx context.Context) *OutboundMedia {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.Value(outboundMediaKey{}).(*OutboundMedia)
	return v
}

// HasSensitiveOutboundMedia reports whether ctx carries sensitive outbound media
// that must never follow HTTP redirects or be logged.
func HasSensitiveOutboundMedia(ctx context.Context) bool {
	m := OutboundMediaFromContext(ctx)
	return m != nil && len(m.Slots) > 0
}

// WithSecretRedactor attaches the run's SecretRedactor to ctx so adapters can
// scrub callbacks, streamed chunks, and HTTP error bodies before Eino sees them.
func WithSecretRedactor(ctx context.Context, r *SecretRedactor) context.Context {
	if r == nil {
		return ctx
	}
	return context.WithValue(ctx, secretRedactorKey{}, r)
}

// SecretRedactorFromContext returns the SecretRedactor attached to ctx, if any.
func SecretRedactorFromContext(ctx context.Context) *SecretRedactor {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.Value(secretRedactorKey{}).(*SecretRedactor)
	return v
}

var (
	dataURIPattern = regexp.MustCompile(
		`(?i)data:[a-z0-9.+/-]+;base64,[\r\n]*[A-Za-z0-9+/=_-]{4,}(?:[\r\n]+[A-Za-z0-9+/=_-]+)*`,
	)
	querySecretPat = regexp.MustCompile(
		`(?i)([?&;,\s"'(\[]?(?:x-amz-[a-z0-9-]+|x-goog-[a-z0-9-]+|x-oss-[a-z0-9-]+|q-sign-[a-z0-9-]+|q-signature|q-ak|googleaccessid|awsaccesskeyid|ossaccesskeyid|private_token|access_token|id_token|refresh_token|auth_token|security[-_]token|api[-_]?key|signature|sig|token|secret|password|passwd)=)([^\s"'&<>}\]\r\n]+)`,
	)
	bearerSecretPat = regexp.MustCompile(`(?i)(bearer\s+)([A-Za-z0-9._~+/=-]{12,})`)
	urlUserInfoPat  = regexp.MustCompile(`(?i)(https?://)([^\s/@"'<>]+@)`)
	sensitiveURLPat = regexp.MustCompile(
		`(?i)https?://[^\s"'<>]+\?[^\s"'<>]*(?:x-amz-|x-goog-|x-oss-|q-signature|signature=|sig=|token=|secret=|api[_-]?key=|sv=[^&\s]+&se=)[^\s"'<>]*`,
	)
)

// SecretRedactor tracks sensitive values issued during a run/epoch (such as
// presigned URLs, STS query tokens, and inline base64 fingerprints) and scrubs
// them from model outputs, streaming deltas, tool arguments, errors, and logs.
type SecretRedactor struct {
	mu          sync.RWMutex
	secrets     []string // sorted longest-first
	b64Prefixes []string // raw base64 prefixes (without data: URI prefix) for inline attachments
	maxLen      int
}

func NewSecretRedactor() *SecretRedactor {
	return &SecretRedactor{}
}

// HasSecrets reports whether any sensitive URL or inline media has been issued in this run.
func (r *SecretRedactor) HasSecrets() bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.secrets) > 0 || len(r.b64Prefixes) > 0
}

// RegisterURL records a presigned URL, its raw query, and high-entropy query values.
func (r *SecretRedactor) RegisterURL(raw string) {
	if r == nil || raw == "" {
		return
	}
	candidates := []string{raw}
	if u, err := url.Parse(raw); err == nil {
		if u.RawQuery != "" {
			candidates = append(candidates, u.RawQuery, "?"+u.RawQuery)
		}
		if values, qErr := url.ParseQuery(u.RawQuery); qErr == nil {
			for key, vals := range values {
				lk := strings.ToLower(strings.TrimSpace(key))
				for _, v := range vals {
					if len(v) >= 12 || strings.HasPrefix(lk, "x-amz-") ||
						strings.HasPrefix(lk, "x-goog-") || strings.Contains(lk, "sig") ||
						strings.Contains(lk, "token") || strings.Contains(lk, "cred") {
						if len(v) >= 8 {
							candidates = append(candidates, v)
							if esc := url.QueryEscape(v); esc != v {
								candidates = append(candidates, esc)
							}
						}
					}
				}
			}
		}
	}
	r.Register(candidates...)
}

// RegisterInlineBase64 records a compact cloned fingerprint of a raw base64
// payload (without the data:<mime>;base64, prefix) so both data URIs and raw or
// line-wrapped base64 echoes are scrubbed in full without retaining the backing array.
func (r *SecretRedactor) RegisterInlineBase64(b64 string) {
	if r == nil || len(b64) < 4 {
		return
	}
	n := min(len(b64), 32)
	fp := strings.Clone(b64[:n])
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Contains(r.b64Prefixes, fp) {
		r.b64Prefixes = append(r.b64Prefixes, fp)
		if len(fp) > r.maxLen {
			r.maxLen = len(fp)
		}
	}
}

// Register records arbitrary exact secret substrings to scrub.
func (r *SecretRedactor) Register(values ...string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	changed := false
	for _, v := range values {
		if len(v) < 8 {
			continue
		}
		if !slices.Contains(r.secrets, v) {
			r.secrets = append(r.secrets, v)
			if len(v) > r.maxLen {
				r.maxLen = len(v)
			}
			changed = true
		}
	}
	if changed {
		slices.SortFunc(r.secrets, func(a, b string) int {
			if len(a) != len(b) {
				return len(b) - len(a)
			}
			return strings.Compare(a, b)
		})
	}
}

func (r *SecretRedactor) maxSecretLen() int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.maxLen
}

// RedactString scrubs data URIs, registered inline base64 runs, registered
// exact secrets, and common credential/signed-URL patterns.
func (r *SecretRedactor) RedactString(s string) string {
	if s == "" {
		return s
	}
	// Scrub full data:<mime>;base64,... URIs FIRST so exact/prefix rules never
	// destroy the data: prefix and leave a raw base64 tail behind.
	out := dataURIPattern.ReplaceAllString(s, redactedDataURIPlaceholder)
	if r != nil {
		r.mu.RLock()
		secrets := slices.Clone(r.secrets)
		b64Prefixes := slices.Clone(r.b64Prefixes)
		r.mu.RUnlock()
		for _, fp := range b64Prefixes {
			out = redactContiguousBase64Prefix(out, fp)
		}
		for _, secret := range secrets {
			if strings.Contains(out, secret) {
				out = strings.ReplaceAll(out, secret, redactedPlaceholder)
			}
		}
	}
	out = sensitiveURLPat.ReplaceAllString(out, redactedPlaceholder)
	out = querySecretPat.ReplaceAllString(out, "${1}"+redactedPlaceholder)
	out = bearerSecretPat.ReplaceAllString(out, "${1}"+redactedPlaceholder)
	out = urlUserInfoPat.ReplaceAllString(out, "${1}"+redactedPlaceholder+"@")
	return out
}

func isBase64Char(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') ||
		(b >= '0' && b <= '9') || b == '+' || b == '/' || b == '=' || b == '_' || b == '-'
}

// redactContiguousBase64Prefix replaces every occurrence of prefix along with
// the entire contiguous or MIME line-wrapped base64 payload that follows it.
func redactContiguousBase64Prefix(s, prefix string) string {
	if prefix == "" || !strings.Contains(s, prefix) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for {
		idx := strings.Index(s, prefix)
		if idx < 0 {
			b.WriteString(s)
			return b.String()
		}
		b.WriteString(s[:idx])
		b.WriteString(redactedBase64Placeholder)
		end := idx + len(prefix)
		for end < len(s) {
			if isBase64Char(s[end]) {
				end++
				continue
			}
			// Consume MIME line-wrapped base64 (\r/\n followed by more base64 characters).
			if s[end] == '\r' || s[end] == '\n' {
				next := end
				for next < len(s) && (s[next] == '\r' || s[next] == '\n') {
					next++
				}
				if next < len(s) && isBase64Char(s[next]) {
					end = next
					continue
				}
			}
			break
		}
		s = s[end:]
	}
}

// RedactMessage returns a deep-cloned schema.Message with Content, ReasoningContent,
// Extra (including ACL's Extra["reasoning-content"]), ToolCalls arguments, and
// multi-content parts scrubbed of secrets.
func (r *SecretRedactor) RedactMessage(msg *schema.Message) *schema.Message {
	if msg == nil {
		return nil
	}
	cloned := *msg
	r.RedactMessageInPlace(&cloned)
	return &cloned
}

// RedactMessageInPlace scrubs all text, reasoning, tool arguments, Extra map
// entries, and multi-content fields on msg in place (cloning slice/map fields
// so shared callers are not mutated unexpectedly).
func (r *SecretRedactor) RedactMessageInPlace(msg *schema.Message) {
	if msg == nil {
		return
	}
	msg.Name = r.RedactString(msg.Name)
	msg.ToolCallID = r.RedactString(msg.ToolCallID)
	msg.Content = r.RedactString(msg.Content)
	msg.ReasoningContent = r.RedactString(msg.ReasoningContent)
	if len(msg.ToolCalls) > 0 {
		calls := make([]schema.ToolCall, len(msg.ToolCalls))
		for i, tc := range msg.ToolCalls {
			tc.ID = r.RedactString(tc.ID)
			tc.Function.Name = r.RedactString(tc.Function.Name)
			tc.Function.Arguments = r.RedactString(tc.Function.Arguments)
			calls[i] = tc
		}
		msg.ToolCalls = calls
	}
	if msg.ResponseMeta != nil {
		scrubbedReason := r.RedactString(msg.ResponseMeta.FinishReason)
		dropLogProbs := msg.ResponseMeta.LogProbs != nil && r.HasSecrets()
		if scrubbedReason != msg.ResponseMeta.FinishReason || dropLogProbs {
			metaCopy := *msg.ResponseMeta
			metaCopy.FinishReason = scrubbedReason
			if dropLogProbs {
				metaCopy.LogProbs = nil
			}
			msg.ResponseMeta = &metaCopy
		}
	}
	if len(msg.Extra) > 0 {
		msg.Extra = r.redactMap(msg.Extra)
	}
	if len(msg.UserInputMultiContent) > 0 {
		parts := make([]schema.MessageInputPart, len(msg.UserInputMultiContent))
		for i, p := range msg.UserInputMultiContent {
			p.Text = r.RedactString(p.Text)
			parts[i] = p
		}
		msg.UserInputMultiContent = parts
	}
	if len(msg.AssistantGenMultiContent) > 0 {
		parts := make([]schema.MessageOutputPart, len(msg.AssistantGenMultiContent))
		for i, p := range msg.AssistantGenMultiContent {
			p.Text = r.RedactString(p.Text)
			parts[i] = p
		}
		msg.AssistantGenMultiContent = parts
	}
	if len(msg.MultiContent) > 0 {
		parts := make([]schema.ChatMessagePart, len(msg.MultiContent))
		for i, p := range msg.MultiContent {
			p.Text = r.RedactString(p.Text)
			parts[i] = p
		}
		msg.MultiContent = parts
	}
}

func (r *SecretRedactor) redactMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = r.redactAny(v)
	}
	return out
}

func (r *SecretRedactor) redactAny(v any) any {
	switch val := v.(type) {
	case nil:
		return nil
	case string:
		return r.RedactString(val)
	case *string:
		if val == nil {
			return nil
		}
		s := r.RedactString(*val)
		return &s
	case []string:
		out := make([]string, len(val))
		for i, s := range val {
			out[i] = r.RedactString(s)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, elem := range val {
			out[i] = r.redactAny(elem)
		}
		return out
	case map[string]any:
		return r.redactMap(val)
	case map[string]string:
		out := make(map[string]string, len(val))
		for k, s := range val {
			out[k] = r.RedactString(s)
		}
		return out
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return val
	default:
		// Safely scrub unknown structured values via JSON round-trip.
		raw, err := json.Marshal(val)
		if err != nil {
			return redactedPlaceholder
		}
		scrubbed := r.RedactString(string(raw))
		if scrubbed == string(raw) {
			return val
		}
		var decoded any
		if json.Unmarshal([]byte(scrubbed), &decoded) == nil {
			return decoded
		}
		return scrubbed
	}
}

// RedactError produces a safe, allowlisted error description suitable for durable
// persistence, events, and logs. Typed HTTP/model errors never persist raw bodies
// or upstream diagnostic messages.
func (r *SecretRedactor) RedactError(err error) string {
	if err == nil {
		return ""
	}
	var attachErr *attachmentError
	if errors.As(err, &attachErr) {
		return attachErr.safeReason
	}
	var zce *zeroConsumptionError
	if errors.As(err, &zce) {
		return fmt.Sprintf("%s request rejected with zero consumption (%s)", zce.kind, zce.reason)
	}
	var apiErr *serrors.Error
	if errors.As(err, &apiErr) {
		return formatSafeAPIError(apiErr)
	}
	var reqErr *openai.RequestError
	if errors.As(err, &reqErr) {
		return formatSafeModelHTTPError(reqErr.HTTPStatusCode, err)
	}
	var oaErr *openai.APIError
	if errors.As(err, &oaErr) {
		return formatSafeModelHTTPError(oaErr.HTTPStatusCode, err)
	}
	var aclErr *einoOpenAI.APIError
	if errors.As(err, &aclErr) {
		return formatSafeModelHTTPError(aclErr.HTTPStatusCode, err)
	}
	return truncateSafeError(r.RedactString(err.Error()))
}

func formatSafeAPIError(apiErr *serrors.Error) string {
	code := apiErr.Code
	if code == "" {
		code = "HTTPError"
	}
	status := apiErr.Status
	if status == 0 {
		status = apiErr.StatusCode
	}
	if status > 0 {
		return http.StatusText(status) + " (" + code + ")"
	}
	return code
}

func formatSafeModelHTTPError(status int, err error) string {
	if status == http.StatusBadRequest {
		if isContextOverflowError(err) {
			return "model request rejected: context length exceeded (HTTP 400)"
		}
		if isStreamOptionsUnsupportedError(err) {
			return "model request rejected: stream_options unsupported (HTTP 400)"
		}
		return "model request rejected (HTTP 400 Bad Request)"
	}
	if status == http.StatusTooManyRequests {
		return "model request rate limited (HTTP 429)"
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return fmt.Sprintf("model request unauthorized (HTTP %d %s)", status, http.StatusText(status))
	}
	if status == http.StatusNotFound {
		return "model endpoint not found (HTTP 404)"
	}
	if status >= 500 {
		return fmt.Sprintf("model upstream error (HTTP %d %s)", status, http.StatusText(status))
	}
	if status > 0 {
		return fmt.Sprintf("model request failed (HTTP %d %s)", status, http.StatusText(status))
	}
	return "model request failed"
}

func truncateSafeError(s string) string {
	if len(s) <= maxPersistedErrorBytes {
		return s
	}
	cut := maxPersistedErrorBytes
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return s[:cut] + "...(truncated)"
}

// StreamingRedactor buffers raw lookahead only when sensitive media secrets were
// issued in this run, emitting only at complete token boundaries so partial URLs,
// query credentials, or data URIs split across SSE chunks never lose context.
type StreamingRedactor struct {
	redactor         *SecretRedactor
	buf              string
	swallowingSecret bool
}

func NewStreamingRedactor(r *SecretRedactor) *StreamingRedactor {
	return &StreamingRedactor{redactor: r}
}

func (sr *StreamingRedactor) tailBytes() int {
	tail := minStreamingRedactorTail
	if sr.redactor != nil {
		if m := sr.redactor.maxSecretLen(); m > tail {
			tail = m
		}
	}
	return tail
}

func isHardDelimiter(b byte) bool {
	switch b {
	case ' ', '\t', '"', '\'', '}', ']', '>', ')':
		return true
	default:
		return false
	}
}

// isSafeCutAt reports whether s can safely be split at byte offset i without
// severing a bearer token or a MIME line-wrapped base64 / data URI echo.
func isSafeCutAt(s string, i int) bool {
	if i <= 0 || i > len(s) {
		return false
	}
	prev := s[i-1]
	if isHardDelimiter(prev) {
		return !endsWithBearerPrefix(s[:i])
	}
	if prev == '\n' || prev == '\r' {
		j := i
		for j < len(s) && (s[j] == '\n' || s[j] == '\r') {
			j++
		}
		if j < len(s) && !isBase64Char(s[j]) {
			return true
		}
	}
	return false
}

func endsWithBearerPrefix(s string) bool {
	trimmed := strings.TrimRight(s, " \t")
	if len(trimmed) < 6 {
		return false
	}
	return strings.EqualFold(trimmed[len(trimmed)-6:], "bearer")
}

// Write appends one raw delta chunk and returns any safely redacted prefix.
// When no sensitive secrets were issued in this run, chunks pass through
// immediately with zero buffering latency.
func (sr *StreamingRedactor) Write(chunk string) string {
	if chunk == "" {
		return ""
	}
	if !sr.redactor.HasSecrets() {
		return sr.redactor.RedactString(chunk)
	}
	if sr.swallowingSecret {
		// Discard continuation characters of an already-redacted long secret blob
		// (including MIME line-wrapped base64 across \r/\n) until a hard delimiter.
		idx := -1
		for i := 0; i < len(chunk); i++ {
			if isHardDelimiter(chunk[i]) {
				idx = i
				break
			}
		}
		if idx < 0 {
			return ""
		}
		sr.swallowingSecret = false
		chunk = chunk[idx:]
	}

	sr.buf += chunk
	tail := sr.tailBytes()
	if len(sr.buf) <= tail {
		return ""
	}
	limit := len(sr.buf) - tail
	cut := -1
	for i := limit; i > 0; i-- {
		if isSafeCutAt(sr.buf, i) {
			cut = i
			break
		}
	}
	if cut > 0 {
		prefix := sr.buf[:cut]
		sr.buf = sr.buf[cut:]
		return sr.redactor.RedactString(prefix)
	}
	// No delimiter yet: bound memory if a model streams an uninterrupted giant blob.
	if len(sr.buf) >= maxStreamingRedactorBuf {
		scrubbed := sr.redactor.RedactString(sr.buf)
		if scrubbed != sr.buf {
			sr.swallowingSecret = true
			sr.buf = ""
			return scrubbed
		}
		// Keep an overlapping tail so a secret starting near the 128 KiB boundary
		// still matches when its suffix arrives in the next chunk.
		keep := min(tail, len(sr.buf))
		cut := len(sr.buf) - keep
		for cut > 0 && (sr.buf[cut]&0xc0) == 0x80 {
			cut--
		}
		if cut == 0 {
			return ""
		}
		emit := sr.buf[:cut]
		sr.buf = sr.buf[cut:]
		return emit
	}
	return ""
}

// SanitizedHTTPErrorBody returns a safe fixed JSON error payload for HTTP >= 400
// model responses on runs with sensitive secrets, preserving only the known
// machine-classifiable reasons (context overflow, stream_options, quota) using
// structured JSON error fields rather than raw substring scans.
func SanitizedHTTPErrorBody(status int, contentType string, rawBody []byte) []byte {
	if status == http.StatusBadRequest {
		if structured := extractStructuredErrorText(rawBody); structured != "" {
			if hasOverflowPhrase(structured) {
				return []byte(
					`{"error":{"message":"maximum context length exceeded","type":"invalid_request_error","code":"context_length_exceeded"}}`,
				)
			}
			if hasStreamOptionsPhrase(structured) {
				return []byte(
					`{"error":{"message":"stream_options is not supported","type":"invalid_request_error"}}`,
				)
			}
			if hasSamePrefixRejectionPhrase(structured) {
				return []byte(
					`{"error":{"message":"same_prefix_unsupported","type":"invalid_request_error","code":"same_prefix_unsupported"}}`,
				)
			}
		}
		return []byte(`{"error":{"message":"model request rejected","type":"invalid_request_error"}}`)
	}
	if status == http.StatusTooManyRequests {
		if classify429Body(rawBody, contentType) == zeroQuota {
			return []byte(
				`{"error":{"message":"insufficient_quota","type":"insufficient_quota","code":"insufficient_quota"}}`,
			)
		}
		return []byte(`{"error":{"message":"rate limit exceeded","type":"rate_limit_error"}}`)
	}
	return []byte(`{"error":{"message":"upstream request failed","type":"api_error"}}`)
}

func extractStructuredErrorText(rawBody []byte) string {
	body := bytes.TrimSpace(rawBody)
	if len(body) == 0 || body[0] != '{' {
		return ""
	}
	var envelope struct {
		Message string          `json:"message"`
		Error   json.RawMessage `json:"error"`
	}
	if json.Unmarshal(body, &envelope) != nil {
		return ""
	}
	parts := make([]string, 0, 5)
	if len(envelope.Error) > 0 {
		var errStr string
		if json.Unmarshal(envelope.Error, &errStr) == nil && errStr != "" {
			parts = append(parts, errStr)
		} else {
			var detail struct {
				Message string `json:"message"`
				Type    string `json:"type"`
				Code    any    `json:"code"`
				Param   string `json:"param"`
			}
			if json.Unmarshal(envelope.Error, &detail) == nil {
				if detail.Message != "" {
					parts = append(parts, detail.Message)
				}
				if detail.Type != "" {
					parts = append(parts, detail.Type)
				}
				if s, ok := detail.Code.(string); ok && s != "" {
					parts = append(parts, s)
				}
				if detail.Param != "" {
					parts = append(parts, detail.Param)
				}
			}
		}
	}
	if envelope.Message != "" {
		parts = append(parts, envelope.Message)
	}
	return strings.Join(parts, " ")
}

// Flush redacts and emits any remaining buffered tail at end of stream.
func (sr *StreamingRedactor) Flush() string {
	sr.swallowingSecret = false
	if sr.buf == "" {
		return ""
	}
	emit := sr.redactor.RedactString(sr.buf)
	sr.buf = ""
	return emit
}

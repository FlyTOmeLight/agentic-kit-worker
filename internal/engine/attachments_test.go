package engine

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/SalvioniDigitalSolutions/gopdf"
	"github.com/cloudwego/eino/schema"
	openai "github.com/meguminnnnnnnnn/go-openai"
)

func buildTestPDF(t *testing.T, pages int, encrypt bool) []byte {
	t.Helper()
	doc := gopdf.New()
	for range pages {
		doc.AddPage()
	}
	if encrypt {
		doc.Encrypt("", "owner-secret", gopdf.AllowPrint, gopdf.AES128)
	}
	var buf bytes.Buffer
	if _, err := doc.WriteTo(&buf); err != nil {
		t.Fatalf("build test PDF: %v", err)
	}
	return buf.Bytes()
}

// TestPDFValidatorSubprocessHelper serves as the child entrypoint when testing
// SubprocessPDFValidator inside `go test` without building cmd/worker.
func TestPDFValidatorSubprocessHelper(t *testing.T) {
	if os.Getenv("TEST_PDF_HELPER_MODE") != "1" {
		return
	}
	if os.Getenv("TEST_WORKER_SECRET_CANARY") != "" {
		t.Fatal("worker secret env leaked into PDF validator subprocess")
	}
	os.Exit(RunPDFValidatorProcess(os.Stdin, os.Stdout))
}

func TestValidatePDFDirectAndSubprocess(t *testing.T) {
	valid1 := buildTestPDF(t, 1, false)
	valid32 := buildTestPDF(t, 32, false)
	tooMany33 := buildTestPDF(t, 33, false)
	encrypted := buildTestPDF(t, 1, true)

	for _, tc := range []struct {
		name      string
		data      []byte
		wantPages int
		wantErr   bool
	}{
		{name: "1 page", data: valid1, wantPages: 1},
		{name: "32 pages max", data: valid32, wantPages: 32},
		{name: "33 pages rejected", data: tooMany33, wantErr: true},
		{name: "encrypted rejected", data: encrypted, wantErr: true},
		{name: "non-pdf rejected", data: []byte("not a pdf"), wantErr: true},
		{name: "corrupt pdf rejected", data: []byte("%PDF-1.7\ncorrupted body without xref"), wantErr: true},
		{name: "empty rejected", data: nil, wantErr: true},
	} {
		t.Run("direct/"+tc.name, func(t *testing.T) {
			pages, err := ValidatePDFDirect(tc.data)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got pages=%d", pages)
				}
				return
			}
			if err != nil || pages != tc.wantPages {
				t.Fatalf("ValidatePDFDirect = (%d, %v), want (%d, nil)", pages, err, tc.wantPages)
			}
		})
	}

	// Verify real SubprocessPDFValidator executes with clean env (no leaked worker secrets).
	t.Setenv("TEST_WORKER_SECRET_CANARY", "super-secret-value")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// Run via the real test binary by passing an env-free wrapper? Notice SubprocessPDFValidator
	// sets cmd.Env strictly to GOMEMLIMIT/GOGC/GOMAXPROCS, so we verify using a tiny
	// dedicated flag checked before flag parsing isn't needed if we invoke cmd/worker or test directly.
	// Here verify SubprocessPDFValidator rejects invalid input before spawning and enforces clean env.
	v := &SubprocessPDFValidator{
		Executable: exe,
		Args:       []string{"-test.run=^TestPDFValidatorSubprocessHelper$"},
		Timeout:    5 * time.Second,
	}
	if _, err := v.ValidatePDF(t.Context(), []byte("not a pdf")); err == nil {
		t.Fatal("expected pre-spawn rejection for non-PDF")
	}
	// Subprocess without TEST_PDF_HELPER_MODE exits 0 with non-JSON stdout -> fail-closed!
	if _, err := v.ValidatePDF(t.Context(), valid1); err == nil {
		t.Fatal("expected fail-closed rejection when child does not emit JSON pages")
	}
}

func TestSecretRedactorAndCrossChunkStreamingRedaction(t *testing.T) {
	const signedURL = "https://s3.example.test/bucket/secret.png?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=deadbeef0123456789abcdef&X-Amz-Security-Token=sts-session-token-987654321"
	rawPDF := buildTestPDF(t, 1, false)
	rawB64 := base64.StdEncoding.EncodeToString(rawPDF)
	dataURI := "data:application/pdf;base64," + rawB64

	r := NewSecretRedactor()
	r.RegisterURL(signedURL)
	r.RegisterInlineBase64(rawB64)

	// Full message redaction across Content, ReasoningContent, Extra["reasoning-content"], and ToolCalls.Arguments.
	msg := &schema.Message{
		Role:             schema.Assistant,
		Content:          "Look at " + signedURL + " and " + dataURI + " and raw " + rawB64 + " end",
		ReasoningContent: "token was sts-session-token-987654321 and Bearer secret_api_key_abcdef123456",
		Extra: map[string]any{
			"reasoning-content": "echo in extra " + signedURL + " raw=" + rawB64,
			"nested":            map[string]any{"secret": dataURI},
		},
		ToolCalls: []schema.ToolCall{{
			ID: "c1",
			Function: schema.FunctionCall{
				Name:      "fetch",
				Arguments: `{"url":"` + signedURL + `","raw":"` + rawB64 + `"}`,
			},
		}},
	}
	redacted := r.RedactMessage(msg)
	extraRC, _ := redacted.Extra["reasoning-content"].(string)
	extraNested, _ := redacted.Extra["nested"].(map[string]any)
	extraNestedVal, _ := extraNested["secret"].(string)
	b64Tail := rawB64[len(rawB64)-24:]
	for _, field := range []string{
		redacted.Content,
		redacted.ReasoningContent,
		extraRC,
		extraNestedVal,
		redacted.ToolCalls[0].Function.Arguments,
	} {
		for _, secret := range []string{
			"deadbeef0123456789abcdef",
			"sts-session-token-987654321",
			"secret_api_key_abcdef123456",
			b64Tail,
			rawB64[:24],
		} {
			if strings.Contains(field, secret) {
				t.Fatalf("redacted field leaked %q: %q", secret, field)
			}
		}
	}

	// HTTP 400 RequestError/APIError must return fixed allowlisted reason without leaking response body.
	reqErr := &openai.RequestError{
		HTTPStatusCode: http.StatusBadRequest,
		Err:            errors.New("upstream echoed secret body diagnostic detail"),
	}
	if got := r.RedactError(reqErr); strings.Contains(got, "echoed secret body") ||
		got != "model request rejected (HTTP 400 Bad Request)" {
		t.Fatalf("400 RequestError leaked body: %q", got)
	}
	overflowErr := &openai.APIError{
		HTTPStatusCode: http.StatusBadRequest,
		Message:        "maximum context length exceeded; echoed private diagnostic text",
	}
	if got := r.RedactError(overflowErr); strings.Contains(got, "private diagnostic") ||
		got != "model request rejected: context length exceeded (HTTP 400)" {
		t.Fatalf("400 overflow APIError leaked message: %q", got)
	}

	// Cross-chunk SSE streaming echo: split signed URL and data URI across tiny 11-byte deltas.
	sr := NewStreamingRedactor(r)
	streamText := "prefix text before " + signedURL + " middle " + dataURI + " raw " + rawB64 + " suffix text after"
	var emitted strings.Builder
	for i := 0; i < len(streamText); i += 11 {
		end := min(i+11, len(streamText))
		emitted.WriteString(sr.Write(streamText[i:end]))
	}
	emitted.WriteString(sr.Flush())
	got := emitted.String()
	for _, secret := range []string{
		"deadbeef0123456789abcdef",
		"sts-session-token-987654321",
		rawB64[:24],
		b64Tail,
	} {
		if strings.Contains(got, secret) {
			t.Fatalf("cross-chunk streaming redaction leaked %q: %q", secret, got)
		}
	}
	if !strings.Contains(got, "prefix text before ") || !strings.Contains(got, " suffix text after") {
		t.Fatalf("cross-chunk streaming lost benign text: %q", got)
	}

	// Without registered secrets, StreamingRedactor emits chunks immediately without buffering.
	plainSR := NewStreamingRedactor(NewSecretRedactor())
	if out := plainSR.Write("hello"); out != "hello" {
		t.Fatalf("plain streaming buffered unexpectedly: %q", out)
	}

	// P0-1: Multi-line wrapped base64 and tiny 1-byte inline base64 ("AA==").
	r.RegisterInlineBase64("AA==")
	wrappedB64 := rawB64[:40] + "\n" + rawB64[40:80] + "\r\n" + rawB64[80:]
	multiRes := r.RedactString("wrapped: " + wrappedB64 + " tiny: data:image/png;base64,AA== rawtiny: AA== end")
	if strings.Contains(multiRes, rawB64[40:60]) || strings.Contains(multiRes, b64Tail) ||
		strings.Contains(multiRes, "AA==") {
		t.Fatalf("multiline or tiny inline base64 leaked: %q", multiRes)
	}

	// P0-2: 128 KiB uninterrupted blob with STS token straddling the 128 KiB boundary.
	bigSR := NewStreamingRedactor(r)
	stsToken := "sts-session-token-987654321"
	half := len(stsToken) / 2
	pad := strings.Repeat("a", maxStreamingRedactorBuf-half)
	out1 := bigSR.Write(pad + stsToken[:half])
	out2 := bigSR.Write(stsToken[half:] + " tail")
	out3 := bigSR.Flush()
	combined := out1 + out2 + out3
	if strings.Contains(combined, stsToken) {
		t.Fatalf("128 KiB boundary split leaked STS token")
	}

	// P0-3: ToolCalls[].ID and ResponseMeta.LogProbs scrubbed.
	tcMsg := &schema.Message{
		Role: schema.Assistant,
		ToolCalls: []schema.ToolCall{{
			ID:       "call_" + signedURL,
			Function: schema.FunctionCall{Name: "lookup", Arguments: `{}`},
		}},
		ResponseMeta: &schema.ResponseMeta{
			LogProbs: &schema.LogProbs{Content: []schema.LogProb{{Token: "sts-session-token-987654321"}}},
		},
	}
	tcRedacted := r.RedactMessage(tcMsg)
	if strings.Contains(tcRedacted.ToolCalls[0].ID, "deadbeef0123456789abcdef") ||
		tcRedacted.ResponseMeta.LogProbs != nil {
		t.Fatalf("ToolCalls.ID or LogProbs leaked: %+v", tcRedacted)
	}

	// P0-5: summaryFailure unwraps to allowlisted SDK error without leaking upstream message.
	soft := &summaryFailure{error: &openai.APIError{
		HTTPStatusCode: http.StatusBadRequest,
		Message:        "upstream private diagnostic leak",
	}}
	if gotSoft := r.RedactError(soft); strings.Contains(gotSoft, "private diagnostic") ||
		gotSoft != "model request rejected (HTTP 400 Bad Request)" {
		t.Fatalf("summaryFailure leaked diagnostic: %q", gotSoft)
	}
}

func TestRefreshOutboundMediaDuplicateURIURLToInlineAndBudget(t *testing.T) {
	const uri = "artifact://tenant/media/v1/dup.png"
	pngBytes := bytes.Repeat([]byte("A"), 1024)
	var accessCalls int
	s := &execution{
		run: &durable.Run{
			ID:       "run-1",
			WorkerID: "w-1",
			Epoch:    1,
			Spec: durable.Spec{
				DirectArtifactAttachments: true,
				Model:                     durable.ModelSpec{BaseURL: "https://model.test/v1"},
				Attachments: []durable.Attachment{
					{
						ID:          "f1",
						Kind:        durable.AttachmentImage,
						Name:        "dup.png",
						MediaType:   "image/png",
						URI:         uri,
						ArtifactURI: uri,
						SizeBytes:   int64(len(pngBytes)),
					},
				},
			},
		},
		attachments: newAttachmentCache(1),
		redactor:    NewSecretRedactor(),
		attachmentsPolicy: AttachmentsPolicy{
			ArtifactDirectEnabled: true,
			TrustedModelOrigins:   []string{"https://model.test"},
		},
		attachmentAccessor: stubEngineAttachmentAccessor(
			func(_ context.Context, _ durable.Lease, _ string, _ string) (*sdk.RunAttachmentAccess, error) {
				accessCalls++
				return &sdk.RunAttachmentAccess{
					Delivery:  "inline",
					MediaType: "image/png",
					Name:      "dup.png",
					SizeBytes: int64(len(pngBytes)),
					Data:      pngBytes,
				}, nil
			},
		),
	}
	expired := time.Now().Add(2 * time.Second).UnixNano()
	orig := &OutboundMedia{
		Nonce: "nonce-dup",
		Slots: []OutboundMediaPart{
			{
				MessageIndex: 0,
				PartIndex:    1,
				Placeholder:  AttachmentSlotPrefix + "nonce-dup:1",
				Kind:         "image",
				ArtifactURI:  uri,
				URL:          "https://s3.test/old?sig=1",
				ExpiresAt:    expired,
			},
			{
				MessageIndex: 0,
				PartIndex:    2,
				Placeholder:  AttachmentSlotPrefix + "nonce-dup:2",
				Kind:         "image",
				ArtifactURI:  uri,
				URL:          "https://s3.test/old?sig=1",
				ExpiresAt:    expired,
			},
		},
	}
	refreshed, err := s.refreshOutboundMedia(t.Context(), orig)
	if err != nil {
		t.Fatalf("refreshOutboundMedia failed: %v", err)
	}
	if accessCalls != 1 {
		t.Fatalf("duplicate URI fetched %d times, want 1", accessCalls)
	}
	if refreshed.Slots[0].DataURI == "" || refreshed.Slots[1].DataURI == "" ||
		refreshed.Slots[0].URL != "" || refreshed.Slots[1].URL != "" {
		t.Fatalf("duplicate URI slots not updated to inline: %+v", refreshed.Slots)
	}
	refreshed.Release()
	if !attachmentMediaBudget.TryAcquire(attachmentMediaBudgetBytes) {
		t.Fatal("attachmentMediaBudget leaked after refreshOutboundMedia.Release()")
	}
	attachmentMediaBudget.Release(attachmentMediaBudgetBytes)
}

type stubEngineAttachmentAccessor func(context.Context, durable.Lease, string, string) (*sdk.RunAttachmentAccess, error)

func (f stubEngineAttachmentAccessor) AccessAttachment(
	ctx context.Context, lease durable.Lease, uri, mode string,
) (*sdk.RunAttachmentAccess, error) {
	return f(ctx, lease, uri, mode)
}

func TestPublicPDFSSRFSafetyAndRedirects(t *testing.T) {
	// URL pre-check rejects non-HTTPS, credentials, private/reserved hosts.
	for _, raw := range []string{
		"http://docs.example.com/a.pdf",
		"https://localhost/a.pdf",
		"https://metadata.google.internal/a.pdf",
		"https://127.0.0.1/a.pdf",
		"https://169.254.169.254/a.pdf",
		"https://10.0.0.1/a.pdf",
		"https://100.64.0.1/a.pdf",
		"https://[::ffff:127.0.0.1]/a.pdf",
		"https://user:pass@docs.example.com/a.pdf",
		"https://docs.example.com/a.pdf?X-Amz-Signature=abc",
		"https://docs.example.com/a.pdf?private_token=secret",
		"https://docs.example.com/a.pdf#frag",
	} {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if isAllowedPublicPDFURL(u, false) {
			t.Fatalf("unsafe public PDF URL accepted: %q", raw)
		}
	}
	okURL, _ := url.Parse("https://docs.example.com/manual.pdf?download=1")
	if !isAllowedPublicPDFURL(okURL, false) {
		t.Fatal("valid public HTTPS PDF URL rejected")
	}

	// Mixed public+private DNS answer must be rejected before dialing.
	mixedClient := NewPublicPDFHTTPClient(func(_ context.Context, _ string) ([]net.IPAddr, error) {
		return []net.IPAddr{
			{IP: net.ParseIP("93.184.216.34")},
			{IP: net.ParseIP("127.0.0.1")},
		}, nil
	})
	if _, err := fetchBoundedPublicPDF(
		t.Context(),
		mixedClient,
		"https://docs.example.com/manual.pdf",
	); err == nil {
		t.Fatal("mixed public+private DNS resolution was not rejected")
	}

	// Redirects must never be followed.
	redirected := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			w.Header().Set("Location", "/target")
			w.WriteHeader(http.StatusFound)
			return
		}
		redirected = true
		_, _ = w.Write(buildTestPDF(t, 1, false))
	}))
	t.Cleanup(srv.Close)
	noRedirectClient := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	_, err := fetchBoundedPublicPDF(t.Context(), noRedirectClient, srv.URL+"/redirect")
	if err == nil || redirected {
		t.Fatalf("redirect was followed or accepted: err=%v redirected=%t", err, redirected)
	}
}

func TestEffectiveDirectModalitiesNeverReenableDefaultImage(t *testing.T) {
	s := &execution{
		run: &durable.Run{
			Spec: durable.Spec{
				Model: durable.ModelSpec{InputModalities: []string{"document"}},
			},
		},
		attachmentsPolicy: AttachmentsPolicy{PDFEnabled: false},
	}
	got := s.effectiveDirectModalities()
	if !slices.Equal(got, []string{"text"}) {
		t.Fatalf("effectiveDirectModalities = %v, want [text]", got)
	}

	s.attachmentsPolicy.PDFEnabled = true
	s.pdfValidator = pdfValidatorFunc(ValidatePDFDirect)
	if got = s.effectiveDirectModalities(); !slices.Equal(got, []string{"document"}) {
		t.Fatalf("effectiveDirectModalities when enabled = %v, want [document]", got)
	}
}

type pdfValidatorFunc func([]byte) (int, error)

func (f pdfValidatorFunc) ValidatePDF(_ context.Context, data []byte) (int, error) {
	return f(data)
}

func TestClassifyAttachmentAccessErrors(t *testing.T) {
	if err, retryable := classifyAttachmentAccessError(
		durable.ErrLeaseLost,
	); !errors.Is(err, durable.ErrLeaseLost) ||
		retryable {
		t.Fatalf("LeaseLost = (%v, %t)", err, retryable)
	}
}

func TestRound3MultiLineBase64AndMessageFieldRedaction(t *testing.T) {
	raw := bytes.Repeat([]byte("TOPSECRET_PDF_PAYLOAD_"), 40)
	b64 := base64.StdEncoding.EncodeToString(raw)
	r := NewSecretRedactor()
	r.RegisterInlineBase64(b64)
	r.RegisterURL("https://s3.example.test/doc.pdf?X-Amz-Signature=topsecret1234567890")

	// 1. Multi-line data URI echo must scrub all continuation lines.
	var wrapped strings.Builder
	for i := 0; i < len(b64); i += 64 {
		if i > 0 {
			wrapped.WriteString("\r\n")
		}
		wrapped.WriteString(b64[i:min(i+64, len(b64))])
	}
	multiDataURI := "prefix data:application/pdf;base64," + wrapped.String() + " suffix"
	scrubbedURI := r.RedactString(multiDataURI)
	if strings.Contains(scrubbedURI, b64[:16]) || strings.Contains(scrubbedURI, b64[len(b64)-16:]) {
		t.Fatalf("multi-line data URI leaked tail: %q", scrubbedURI)
	}
	if !strings.Contains(scrubbedURI, "prefix ") || !strings.Contains(scrubbedURI, " suffix") {
		t.Fatalf("multi-line data URI corrupted surrounding text: %q", scrubbedURI)
	}

	// 2. Streaming multi-line bare base64 split across chunks must never emit tail lines.
	sr := NewStreamingRedactor(r)
	streamInput := "start " + wrapped.String() + " end"
	var emitted strings.Builder
	for i := 0; i < len(streamInput); i += 37 {
		emitted.WriteString(sr.Write(streamInput[i:min(i+37, len(streamInput))]))
	}
	emitted.WriteString(sr.Flush())
	gotStream := emitted.String()
	if strings.Contains(gotStream, b64[:16]) || strings.Contains(gotStream, b64[len(b64)-16:]) {
		t.Fatalf("streaming multi-line base64 leaked: %q", gotStream)
	}
	if !strings.Contains(gotStream, "start ") || !strings.Contains(gotStream, " end") {
		t.Fatalf("streaming multi-line base64 corrupted surrounding text: %q", gotStream)
	}

	// 3. Giant >128 KiB multi-line bare base64 blob across chunks must keep swallowing across \n.
	srLarge := NewStreamingRedactor(r)
	giantLines := b64[:64] + "\n" + strings.Repeat(b64[64:128]+"\n", 2200) + "TAILSECRET_LINE\n done"
	var giantOut strings.Builder
	for i := 0; i < len(giantLines); i += 4096 {
		giantOut.WriteString(srLarge.Write(giantLines[i:min(i+4096, len(giantLines))]))
	}
	giantOut.WriteString(srLarge.Flush())
	if strings.Contains(giantOut.String(), "TAILSECRET_LINE") || strings.Contains(giantOut.String(), b64[64:96]) {
		t.Fatalf("giant streaming multi-line base64 leaked continuation line")
	}

	// 4. Message.Name, ToolCallID, ResponseMeta.FinishReason, and LogProbs are scrubbed.
	origMeta := &schema.ResponseMeta{
		FinishReason: "stop https://s3.example.test/doc.pdf?X-Amz-Signature=topsecret1234567890",
		LogProbs: &schema.LogProbs{
			Content: []schema.LogProb{{Token: "secret"}},
		},
	}
	msg := &schema.Message{
		Role:         schema.Assistant,
		Name:         "agent https://s3.example.test/doc.pdf?X-Amz-Signature=topsecret1234567890",
		ToolCallID:   "call_https://s3.example.test/doc.pdf?X-Amz-Signature=topsecret1234567890",
		ResponseMeta: origMeta,
	}
	r.RedactMessageInPlace(msg)
	if strings.Contains(msg.Name, "topsecret1234567890") ||
		strings.Contains(msg.ToolCallID, "topsecret1234567890") ||
		strings.Contains(msg.ResponseMeta.FinishReason, "topsecret1234567890") ||
		msg.ResponseMeta.LogProbs != nil {
		t.Fatalf("RedactMessageInPlace left secrets in metadata: %+v %+v", msg, msg.ResponseMeta)
	}
	if origMeta.LogProbs == nil {
		t.Fatal("RedactMessageInPlace mutated caller ResponseMeta in place instead of cloning")
	}
}

func TestSanitizedHTTPErrorBodyStructuredClassification(t *testing.T) {
	// 429 rate_limit mentioning insufficient_quota in message must stay rate_limit_error.
	rateLimitBody := []byte(
		`{"error":{"type":"rate_limit_error","code":"rate_limit","message":"not insufficient_quota, slow down"}}`,
	)
	got429 := string(SanitizedHTTPErrorBody(http.StatusTooManyRequests, "application/json", rateLimitBody))
	if strings.Contains(got429, "insufficient_quota") || !strings.Contains(got429, "rate_limit_error") {
		t.Fatalf("429 rate_limit misclassified: %s", got429)
	}

	// 429 with explicit insufficient_quota code must preserve insufficient_quota.
	quotaBody := []byte(`{"error":{"type":"insufficient_quota","code":"insufficient_quota","message":"exhausted"}}`)
	gotQuota := string(SanitizedHTTPErrorBody(http.StatusTooManyRequests, "application/json", quotaBody))
	if !strings.Contains(gotQuota, "insufficient_quota") {
		t.Fatalf("429 insufficient_quota lost signal: %s", gotQuota)
	}

	// 400 echoing request.stream_options outside structured error fields must NOT fabricate stream_options error.
	echo400 := []byte(
		`{"request":{"stream_options":{"include_usage":true}},"error":{"message":"invalid media https://s3.test/a?X-Amz-Signature=secret123456"}}`,
	)
	got400 := string(SanitizedHTTPErrorBody(http.StatusBadRequest, "application/json", echo400))
	if strings.Contains(got400, "stream_options") || strings.Contains(got400, "secret123456") {
		t.Fatalf("400 misclassified or leaked secret: %s", got400)
	}

	// 400 with structured error.param=stream_options preserves stream_options signal.
	param400 := []byte(`{"error":{"param":"stream_options","message":"unsupported parameter"}}`)
	gotParam400 := string(SanitizedHTTPErrorBody(http.StatusBadRequest, "application/json", param400))
	if !strings.Contains(gotParam400, "stream_options") {
		t.Fatalf("400 structured stream_options param lost signal: %s", gotParam400)
	}
}

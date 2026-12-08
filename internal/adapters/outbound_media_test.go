package adapters

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/callbacks"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestUsageModelOutboundMediaBypassGenerateStreamAndWithTools(t *testing.T) {
	const signedImageURL = "https://s3.example.test/bucket/img.png?X-Amz-Signature=secret-sig"
	const inlineVideoDataURI = "data:video/mp4;base64,AAAAIGZ0eXBpc29t"
	const pdfDataURI = "data:application/pdf;base64,JVBERi0xLjQK"

	type wireRequest struct {
		Stream        bool `json:"stream"`
		StreamOptions *struct {
			IncludeUsage bool `json:"include_usage"`
		} `json:"stream_options"`
		Messages []struct {
			Role    string `json:"role"`
			Content []struct {
				Type     string `json:"type"`
				Text     string `json:"text,omitempty"`
				ImageURL *struct {
					URL string `json:"url"`
				} `json:"image_url,omitempty"`
				VideoURL *struct {
					URL string `json:"url"`
				} `json:"video_url,omitempty"`
				File *struct {
					Filename string `json:"filename"`
					FileData string `json:"file_data"`
				} `json:"file,omitempty"`
			} `json:"content"`
		} `json:"messages"`
		Tools []any `json:"tools"`
	}

	var lastReq wireRequest
	var returnMissingUsage bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/redirect-target" {
			t.Error("sensitive outbound request followed HTTP redirect")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if r.URL.Path == "/redirect/chat/completions" {
			w.Header().Set("Location", "/v1/redirect-target")
			w.WriteHeader(http.StatusFound)
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request: %v", err)
		}
		lastReq = wireRequest{}
		if err := json.Unmarshal(raw, &lastReq); err != nil {
			t.Errorf("unmarshal wire request: %v (raw=%s)", err, raw)
		}
		if lastReq.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(
				w,
				"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"}}]}\n\n",
			)
			_, _ = io.WriteString(
				w,
				"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}\n\n",
			)
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if returnMissingUsage {
			_, _ = io.WriteString(
				w,
				`{"id":"c1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`,
			)
			return
		}
		_, _ = io.WriteString(
			w,
			`{"id":"c1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}`,
		)
	}))
	t.Cleanup(server.Close)

	t.Setenv("TEST_MODEL_KEY", "test-key")
	builder := NewBuilder(BuilderOptions{})
	baseSpec := durable.ModelSpec{
		Name:      "gpt-test",
		BaseURL:   server.URL + "/v1",
		APIKeyEnv: "TEST_MODEL_KEY",
	}
	llm, err := builder.buildModel(t.Context(), baseSpec, CredentialPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	bound, err := llm.WithTools([]*schema.ToolInfo{{Name: "echo", Desc: "echo"}})
	if err != nil {
		t.Fatal(err)
	}

	makeInput := func() ([]*schema.Message, *engine.OutboundMedia) {
		nonce := "nonce-123"
		p1 := "__AGENTIC_ATTACHMENT_SLOT__:" + nonce + ":1"
		p2 := "__AGENTIC_ATTACHMENT_SLOT__:" + nonce + ":2"
		p3 := "__AGENTIC_ATTACHMENT_SLOT__:" + nonce + ":3"
		msgs := []*schema.Message{{
			Role: schema.User,
			UserInputMultiContent: []schema.MessageInputPart{
				{Type: schema.ChatMessagePartTypeText, Text: "Analyze all 3 attachments"},
				{Type: schema.ChatMessagePartTypeText, Text: p1},
				{Type: schema.ChatMessagePartTypeText, Text: p2},
				{Type: schema.ChatMessagePartTypeText, Text: p3},
			},
		}}
		outbound := &engine.OutboundMedia{
			Nonce: nonce,
			Slots: []engine.OutboundMediaPart{
				{MessageIndex: 0, PartIndex: 1, Placeholder: p1, Kind: "image", URL: signedImageURL},
				{
					MessageIndex: 0,
					PartIndex:    2,
					Placeholder:  p2,
					Kind:         "video",
					DataURI:      inlineVideoDataURI,
				},
				{
					MessageIndex: 0,
					PartIndex:    3,
					Placeholder:  p3,
					Kind:         "pdf",
					DataURI:      pdfDataURI,
					Filename:     "report.pdf",
				},
			},
		}
		return msgs, outbound
	}

	assertWire := func(t *testing.T, wantStream, wantTools bool) {
		t.Helper()
		if lastReq.Stream != wantStream {
			t.Fatalf("stream = %t, want %t", lastReq.Stream, wantStream)
		}
		if wantStream && (lastReq.StreamOptions == nil || !lastReq.StreamOptions.IncludeUsage) {
			t.Fatalf("stream request lost include_usage: %+v", lastReq.StreamOptions)
		}
		if wantTools && len(lastReq.Tools) != 1 {
			t.Fatalf("expected bound tools, got %d", len(lastReq.Tools))
		}
		if len(lastReq.Messages) != 1 || len(lastReq.Messages[0].Content) != 4 {
			t.Fatalf("unexpected wire messages: %+v", lastReq.Messages)
		}
		parts := lastReq.Messages[0].Content
		if parts[0].Type != "text" || parts[0].Text != "Analyze all 3 attachments" {
			t.Fatalf("part[0] = %+v", parts[0])
		}
		if parts[1].Type != "image_url" || parts[1].ImageURL == nil || parts[1].ImageURL.URL != signedImageURL {
			t.Fatalf("part[1] = %+v", parts[1])
		}
		if parts[2].Type != "video_url" || parts[2].VideoURL == nil ||
			parts[2].VideoURL.URL != inlineVideoDataURI {
			t.Fatalf("part[2] = %+v", parts[2])
		}
		if parts[3].Type != "file" || parts[3].File == nil ||
			parts[3].File.Filename != "report.pdf" || parts[3].File.FileData != pdfDataURI {
			t.Fatalf("part[3] = %+v", parts[3])
		}
	}

	t.Run("Generate preserves preserveUnknownUsage and injects media", func(t *testing.T) {
		returnMissingUsage = true
		defer func() { returnMissingUsage = false }()
		msgs, outbound := makeInput()
		out, err := bound.Generate(engine.WithOutboundMedia(t.Context(), outbound), msgs)
		if err != nil {
			t.Fatalf("Generate failed: %v", err)
		}
		assertWire(t, false, true)
		if out.ResponseMeta != nil && out.ResponseMeta.Usage != nil {
			t.Fatalf("preserveUnknownUsage was bypassed: %+v", out.ResponseMeta.Usage)
		}
	})

	t.Run("Stream preserves include_usage and injects media", func(t *testing.T) {
		msgs, outbound := makeInput()
		reader, err := bound.Stream(engine.WithOutboundMedia(t.Context(), outbound), msgs)
		if err != nil {
			t.Fatalf("Stream failed: %v", err)
		}
		defer reader.Close()
		for {
			_, recvErr := reader.Recv()
			if recvErr == io.EOF {
				break
			}
			if recvErr != nil {
				t.Fatalf("Stream Recv: %v", recvErr)
			}
		}
		assertWire(t, true, true)
	})

	t.Run("placeholder mismatch and empty or mismatched nonce fail closed", func(t *testing.T) {
		msgs, outbound := makeInput()
		outbound.Slots[0].Placeholder = "wrong-placeholder"
		_, err := llm.Generate(engine.WithOutboundMedia(t.Context(), outbound), msgs)
		if err == nil || !strings.Contains(err.Error(), "nonce") {
			t.Fatalf("expected nonce mismatch error, got %v", err)
		}
		msgs2, outbound2 := makeInput()
		outbound2.Nonce = ""
		_, err = llm.Generate(engine.WithOutboundMedia(t.Context(), outbound2), msgs2)
		if err == nil || !strings.Contains(err.Error(), "missing dispatch nonce") {
			t.Fatalf("expected missing nonce error, got %v", err)
		}
	})

	t.Run("callbacks receive redacted Generate, Stream, and HTTP Error outputs", func(t *testing.T) {
		const cbSecretURL = "https://s3.example.test/b/k?X-Amz-Signature=cbsecret1234567890abcdef"
		cbServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			if r.URL.Path == "/sse-err/chat/completions" {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(
					w,
					`data: {"error":{"message":"stream failed `+cbSecretURL+`","type":"server_error"}}`+"\n\n",
				)
				return
			}
			if r.URL.Path == "/err/chat/completions" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"message":"private diagnostic `+cbSecretURL+`"}}`)
				return
			}
			if strings.Contains(string(raw), `"stream":true`) {
				mid := len(cbSecretURL) / 2
				p1, _ := json.Marshal("part1 " + cbSecretURL[:mid])
				p2, _ := json.Marshal(cbSecretURL[mid:] + " end")
				idJSON, _ := json.Marshal("sse_" + cbSecretURL)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(
					w,
					`data: {"id":`+string(
						idJSON,
					)+`,"object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":`+string(
						p1,
					)+`,"reasoning_content":`+string(
						p1,
					)+`}}]}`+"\n\n",
				)
				_, _ = io.WriteString(
					w,
					`data: {"id":`+string(
						idJSON,
					)+`,"object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":`+string(
						p2,
					)+`,"reasoning_content":`+string(
						p2,
					)+`}}]}`+"\n\n",
				)
				_, _ = io.WriteString(
					w,
					`data: {"id":"s1","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":5,"total_tokens":10}}`+"\n\n",
				)
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				return
			}
			w.Header().Set("Content-Type", "application/json")
			respJSON, _ := json.Marshal(map[string]any{
				"id":     "g1",
				"object": "chat.completion",
				"choices": []map[string]any{{
					"index": 0,
					"message": map[string]any{
						"role":              "assistant",
						"content":           "saw " + cbSecretURL,
						"reasoning_content": "thought " + cbSecretURL,
					},
					"finish_reason": "stop",
				}},
				"usage": map[string]int{"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
			})
			_, _ = w.Write(respJSON)
		}))
		t.Cleanup(cbServer.Close)

		redactor := engine.NewSecretRedactor()
		redactor.RegisterURL(cbSecretURL)
		var cbLeaks []string
		handler := callbacks.NewHandlerBuilder().
			OnEndFn(func(ctx context.Context, _ *callbacks.RunInfo, output callbacks.CallbackOutput) context.Context {
				if out := model.ConvCallbackOutput(output); out != nil && out.Message != nil {
					if raw, err := json.Marshal(
						out.Message,
					); err == nil &&
						strings.Contains(string(raw), "cbsecret1234567890abcdef") {
						cbLeaks = append(cbLeaks, "OnEnd:"+string(raw))
					}
				}
				return ctx
			}).
			OnEndWithStreamOutputFn(func(ctx context.Context, _ *callbacks.RunInfo, output *schema.StreamReader[callbacks.CallbackOutput]) context.Context {
				defer output.Close()
				for {
					chunk, err := output.Recv()
					if err == io.EOF {
						break
					}
					if err != nil {
						break
					}
					if out := model.ConvCallbackOutput(chunk); out != nil && out.Message != nil {
						if raw, err := json.Marshal(
							out.Message,
						); err == nil &&
							strings.Contains(string(raw), "cbsecret1234567890abcdef") {
							cbLeaks = append(cbLeaks, "OnEndStream:"+string(raw))
						}
					}
				}
				return ctx
			}).
			OnErrorFn(func(ctx context.Context, _ *callbacks.RunInfo, err error) context.Context {
				if err != nil &&
					(strings.Contains(err.Error(), "cbsecret1234567890abcdef") ||
						strings.Contains(err.Error(), "private diagnostic")) {
					cbLeaks = append(cbLeaks, "OnError:"+err.Error())
				}
				return ctx
			}).
			Build()

		cbSpec := baseSpec
		cbSpec.BaseURL = cbServer.URL + "/v1"
		cbModel, err := builder.buildModel(t.Context(), cbSpec, CredentialPolicy{})
		if err != nil {
			t.Fatal(err)
		}
		cbCtx := callbacks.InitCallbacks(
			engine.WithSecretRedactor(t.Context(), redactor),
			&callbacks.RunInfo{Name: "test"},
			handler,
		)
		if _, err := cbModel.Generate(cbCtx, []*schema.Message{schema.UserMessage("hi")}); err != nil {
			t.Fatalf("cb Generate: %v", err)
		}
		sr, err := cbModel.Stream(cbCtx, []*schema.Message{schema.UserMessage("hi")})
		if err != nil {
			t.Fatalf("cb Stream: %v", err)
		}
		for {
			_, rErr := sr.Recv()
			if rErr == io.EOF {
				break
			}
			if rErr != nil {
				t.Fatalf("cb Stream Recv: %v", rErr)
			}
		}
		sr.Close()

		errSpec := baseSpec
		errSpec.BaseURL = cbServer.URL + "/err"
		errModel, err := builder.buildModel(t.Context(), errSpec, CredentialPolicy{})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = errModel.Generate(cbCtx, []*schema.Message{schema.UserMessage("hi")})

		sseErrSpec := baseSpec
		sseErrSpec.BaseURL = cbServer.URL + "/sse-err"
		sseErrModel, err := builder.buildModel(t.Context(), sseErrSpec, CredentialPolicy{})
		if err != nil {
			t.Fatal(err)
		}
		if sseSR, sErr := sseErrModel.Stream(cbCtx, []*schema.Message{schema.UserMessage("hi")}); sErr == nil {
			for {
				_, rErr := sseSR.Recv()
				if rErr != nil {
					if strings.Contains(rErr.Error(), "cbsecret1234567890abcdef") {
						cbLeaks = append(cbLeaks, "SSERecv:"+rErr.Error())
					}
					break
				}
			}
			sseSR.Close()
		}
		if len(cbLeaks) > 0 {
			t.Fatalf("Eino callbacks leaked secrets: %v", cbLeaks)
		}
	})

	t.Run("summarizer blocks cross-origin redirect", func(t *testing.T) {
		targetHit := false
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHit = true
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(target.Close)
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", target.URL+"/steal")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}))
		t.Cleanup(origin.Close)
		req, _ := http.NewRequestWithContext(
			t.Context(),
			http.MethodPost,
			origin.URL+"/v1/chat/completions",
			strings.NewReader("{}"),
		)
		resp, err := summaryHTTPClient.Do(req)
		if err != nil {
			t.Fatalf("summaryHTTPClient returned err: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusTemporaryRedirect || targetHit {
			t.Fatalf(
				"summaryHTTPClient followed cross-origin redirect: status=%d targetHit=%t",
				resp.StatusCode,
				targetHit,
			)
		}
	})

	t.Run("redirect blocked for sensitive outbound media", func(t *testing.T) {
		redirectSpec := baseSpec
		redirectSpec.BaseURL = server.URL + "/redirect"
		redirectModel, err := builder.buildModel(t.Context(), redirectSpec, CredentialPolicy{})
		if err != nil {
			t.Fatal(err)
		}
		msgs, outbound := makeInput()
		_, err = redirectModel.Generate(engine.WithOutboundMedia(context.Background(), outbound), msgs)
		if err == nil {
			t.Fatal("expected error when model endpoint returned 302 for sensitive outbound request")
		}
	})
}

func TestRound3StreamChunkAndHTTP200NoEventStreamAndSameCanonicalOrigin(t *testing.T) {
	const secretURL = "https://s3.example.test/private/file.png?X-Amz-Signature=r3secret1234567890abcdef"
	const secretSig = "r3secret1234567890abcdef"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/tool-logprobs/"):
			idJSON, _ := json.Marshal("call_" + secretURL)
			nameJSON, _ := json.Marshal("fn_" + secretURL)
			tokJSON, _ := json.Marshal(secretURL)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(
				w,
				`data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":`+string(
					idJSON,
				)+`,"type":"function","function":{"name":`+string(
					nameJSON,
				)+`,"arguments":"{}"}}]},"logprobs":{"content":[{"token":`+string(
					tokJSON,
				)+`,"logprob":-0.1}]}}]}`+"\n\n",
			)
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
		case strings.HasPrefix(r.URL.Path, "/no-sse-header/"):
			// HTTP 200 without Content-Type: text/event-stream returning an error frame with empty choices.
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(
				w,
				`data: {"error":{"message":"boom `+secretURL+`","type":"api_error"},"choices":[]}`+"\n\n",
			)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	builder := NewBuilder(BuilderOptions{})
	redactor := engine.NewSecretRedactor()
	redactor.RegisterURL(secretURL)

	var leaks []string
	handler := callbacks.NewHandlerBuilder().
		OnEndWithStreamOutputFn(func(ctx context.Context, _ *callbacks.RunInfo, output *schema.StreamReader[callbacks.CallbackOutput]) context.Context {
			defer output.Close()
			for {
				chunk, err := output.Recv()
				if err == io.EOF || err != nil {
					break
				}
				if out := model.ConvCallbackOutput(chunk); out != nil && out.Message != nil {
					if raw, mErr := json.Marshal(out.Message); mErr == nil &&
						strings.Contains(string(raw), secretSig) {
						leaks = append(leaks, "OnEndStream:"+string(raw))
					}
				}
			}
			return ctx
		}).
		OnErrorFn(func(ctx context.Context, _ *callbacks.RunInfo, err error) context.Context {
			if err != nil && strings.Contains(err.Error(), secretSig) {
				leaks = append(leaks, "OnError:"+err.Error())
			}
			return ctx
		}).
		Build()

	ctx := callbacks.InitCallbacks(
		engine.WithSecretRedactor(t.Context(), redactor),
		&callbacks.RunInfo{Name: "r3-test"},
		handler,
	)

	// 1. Stream chunk tc.ID, Function.Name, and LogProbs must be scrubbed before callbacks.
	m1, err := builder.buildModel(t.Context(), durable.ModelSpec{
		Name: "gpt-test", BaseURL: srv.URL + "/tool-logprobs",
	}, CredentialPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	sr1, err := m1.Stream(ctx, []*schema.Message{schema.UserMessage("hi")})
	if err != nil {
		t.Fatalf("m1.Stream: %v", err)
	}
	for {
		msg, rErr := sr1.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			t.Fatalf("m1.Recv: %v", rErr)
		}
		if msg != nil {
			if raw, _ := json.Marshal(msg); strings.Contains(string(raw), secretSig) {
				leaks = append(leaks, "Recv:"+string(raw))
			}
		}
	}
	sr1.Close()

	// 2. HTTP 200 stream without text/event-stream + {"error":...,"choices":[]} must be scrubbed.
	m2, err := builder.buildModel(t.Context(), durable.ModelSpec{
		Name: "gpt-test", BaseURL: srv.URL + "/no-sse-header",
	}, CredentialPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	if sr2, sErr := m2.Stream(ctx, []*schema.Message{schema.UserMessage("hi")}); sErr == nil {
		for {
			_, rErr := sr2.Recv()
			if rErr != nil {
				if strings.Contains(rErr.Error(), secretSig) {
					leaks = append(leaks, "NoSSEHeaderRecv:"+rErr.Error())
				}
				break
			}
		}
		sr2.Close()
	}

	if len(leaks) > 0 {
		t.Fatalf("Round-3 stream scrubbing leaked secrets: %v", leaks)
	}

	// 3. sameCanonicalOrigin normalizes default ports and Builder blocks cross-port loopback redirects.
	u1, _ := url.Parse("https://api.example.com/v1/chat")
	u2, _ := url.Parse("https://api.example.com:443/v2/chat")
	u3, _ := url.Parse("https://api.example.com:8443/v2/chat")
	if !sameCanonicalOrigin(u1, u2) {
		t.Fatal("expected https default port 443 to match omitted port")
	}
	if sameCanonicalOrigin(u1, u3) {
		t.Fatal("expected different port 8443 not to match 443")
	}

	targetHit := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHit = true
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", target.URL+"/steal")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(origin.Close)

	req, _ := http.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		origin.URL+"/v1/chat",
		strings.NewReader("{}"),
	)
	resp, err := builder.nonStreamingClient.Do(req)
	if err != nil {
		t.Fatalf("builder client returned err: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect || targetHit {
		t.Fatalf(
			"Builder followed cross-port loopback redirect: status=%d targetHit=%t",
			resp.StatusCode,
			targetHit,
		)
	}
}

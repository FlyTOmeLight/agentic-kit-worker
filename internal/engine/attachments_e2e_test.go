package engine_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	serrors "github.com/FlyTOmeLight/server-go/errors"
	"github.com/SalvioniDigitalSolutions/gopdf"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

type stubAttachmentAccessor struct {
	fn func(ctx context.Context, lease durable.Lease, uri, mode string) (*sdk.RunAttachmentAccess, error)
}

func (s stubAttachmentAccessor) AccessAttachment(
	ctx context.Context, lease durable.Lease, uri, mode string,
) (*sdk.RunAttachmentAccess, error) {
	return s.fn(ctx, lease, uri, mode)
}

type stubPDFValidator struct{}

func (stubPDFValidator) ValidatePDF(_ context.Context, data []byte) (int, error) {
	return engine.ValidatePDFDirect(data)
}

type captureDeltaPublisher struct {
	mu     sync.Mutex
	deltas []durable.StreamDelta
}

func (p *captureDeltaPublisher) Publish(d durable.StreamDelta) {
	p.mu.Lock()
	p.deltas = append(p.deltas, d)
	p.mu.Unlock()
}

func (*captureDeltaPublisher) Flush(context.Context) {}

func (p *captureDeltaPublisher) combinedContent() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var b strings.Builder
	for _, d := range p.deltas {
		if d.Kind == durable.EventModelContentDelta {
			b.WriteString(d.Delta)
		}
	}
	return b.String()
}

func makePDFBytes(t *testing.T, pages int, encrypt bool) []byte {
	t.Helper()
	doc := gopdf.New()
	for range pages {
		doc.AddPage()
	}
	if encrypt {
		doc.Encrypt("", "owner", gopdf.AllowPrint, gopdf.AES128)
	}
	var buf bytes.Buffer
	if _, err := doc.WriteTo(&buf); err != nil {
		t.Fatalf("makePDFBytes: %v", err)
	}
	return buf.Bytes()
}

func acceptAndClaimAttachmentRun(
	t *testing.T,
	store *durable.Store,
	modelURL string,
	streaming bool,
	directArtifact bool,
	modalities []string,
	attachments []durable.Attachment,
) *durable.Run {
	t.Helper()
	ctx := t.Context()
	cfg := durable.AgentConfig{
		Model: durable.ModelSpec{
			Name:            "gpt-test",
			BaseURL:         modelURL,
			APIKeyEnv:       "TEST_ATTACHMENT_MODEL_KEY",
			Stream:          &streaming,
			InputModalities: modalities,
		},
		MaxTurns: 3,
	}
	_, run := submitChatFixture(
		t, store, "owner-1", "attachment-agent", cfg, "inspect these files", time.Minute, 3,
		pricedSpec(1, 1),
		func(spec *durable.Spec) {
			spec.DirectArtifactAttachments = directArtifact
			spec.Attachments = attachments
		},
	)
	claimed, err := store.Claim(ctx, "worker-test", time.Minute)
	if err != nil || claimed == nil || claimed.ID != run.ID {
		t.Fatalf("Claim = (%+v, %v)", claimed, err)
	}
	return claimed
}

func TestAttachmentE2EStreamRedactionAndWireFormat(t *testing.T) {
	store, _ := testDB(t)
	t.Setenv("TEST_ATTACHMENT_MODEL_KEY", "test-model-key")

	pdfBytes := makePDFBytes(t, 2, false)
	pdfB64 := base64.StdEncoding.EncodeToString(pdfBytes)
	const imgURI = "artifact://tenant/media/v1/photo.png"
	const pdfURI = "artifact://tenant/docs/v1/spec.pdf"
	const signedURL = "https://s3.example.test/bucket/photo.png?X-Amz-Signature=deadbeef998877665544332211&X-Amz-Security-Token=sts-secret-token-123456"

	var sawImageURL, sawPDFFile, sawIncludeUsage atomic.Bool
	modelServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var wire struct {
			StreamOptions *struct {
				IncludeUsage bool `json:"include_usage"`
			} `json:"stream_options"`
			Messages []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"messages"`
		}
		if err := json.Unmarshal(raw, &wire); err == nil {
			if wire.StreamOptions != nil && wire.StreamOptions.IncludeUsage {
				sawIncludeUsage.Store(true)
			}
			for _, m := range wire.Messages {
				if m.Role != "user" {
					continue
				}
				var parts []struct {
					Type     string `json:"type"`
					ImageURL *struct {
						URL string `json:"url"`
					} `json:"image_url"`
					File *struct {
						Filename string `json:"filename"`
						FileData string `json:"file_data"`
					} `json:"file"`
				}
				if json.Unmarshal(m.Content, &parts) != nil {
					continue
				}
				for _, p := range parts {
					if p.Type == "image_url" && p.ImageURL != nil && p.ImageURL.URL == signedURL {
						sawImageURL.Store(true)
					}
					if p.Type == "file" && p.File != nil &&
						p.File.Filename == "spec.pdf" &&
						p.File.FileData == "data:application/pdf;base64,"+pdfB64 {
						sawPDFFile.Store(true)
					}
				}
			}
		}
		// Deliberately echo the presigned URL split across two SSE chunks!
		mid := len(signedURL) / 2
		chunk1 := "Saw attachment at " + signedURL[:mid]
		chunk2 := signedURL[mid:] + " done."
		c1, _ := json.Marshal(chunk1)
		c2, _ := json.Marshal(chunk2)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(
			w,
			`data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":`+string(
				c1,
			)+`}}]}`+"\n\n",
		)
		_, _ = io.WriteString(
			w,
			`data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":`+string(
				c2,
			)+`}}]}`+"\n\n",
		)
		_, _ = io.WriteString(
			w,
			`data: {"id":"c1","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":20,"completion_tokens":10,"total_tokens":30}}`+"\n\n",
		)
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(modelServer.Close)

	claimed := acceptAndClaimAttachmentRun(
		t, store, modelServer.URL+"/v1", true, true, []string{"image", "document"},
		[]durable.Attachment{
			{
				ID:          "f1",
				Kind:        durable.AttachmentImage,
				Name:        "photo.png",
				MediaType:   "image/png",
				URI:         imgURI,
				ArtifactURI: imgURI,
				SizeBytes:   128,
			},
			{
				ID:          "f2",
				Kind:        durable.AttachmentDocument,
				Name:        "spec.pdf",
				MediaType:   "application/pdf",
				URI:         pdfURI,
				ArtifactURI: pdfURI,
				SizeBytes:   int64(len(pdfBytes)),
			},
		},
	)

	pub := &captureDeltaPublisher{}
	builder := adapters.NewBuilder(adapters.BuilderOptions{})
	eng := &engine.Engine{
		Store:             store,
		Build:             builder.Build,
		NewDeltaPublisher: func(context.Context) engine.DeltaPublisher { return pub },
		PDFValidator:      stubPDFValidator{},
		Attachments: engine.AttachmentsPolicy{
			ArtifactDirectEnabled: true,
			PDFEnabled:            true,
			TrustedModelOrigins:   []string{modelServer.URL},
			AllowInsecureTestHTTP: true,
		},
		AttachmentAccessor: stubAttachmentAccessor{
			fn: func(_ context.Context, _ durable.Lease, uri, mode string) (*sdk.RunAttachmentAccess, error) {
				if uri == imgURI {
					return &sdk.RunAttachmentAccess{
						Delivery:  "url",
						URL:       signedURL,
						ExpiresAt: time.Now().Add(time.Minute),
						MediaType: "image/png",
						Name:      "photo.png",
						SizeBytes: 128,
					}, nil
				}
				if uri == pdfURI && mode == "inline" {
					return &sdk.RunAttachmentAccess{
						Delivery:  "inline",
						MediaType: "application/pdf",
						Name:      "spec.pdf",
						SizeBytes: int64(len(pdfBytes)),
						Data:      pdfBytes,
					}, nil
				}
				return nil, errors.New("unexpected attachment request")
			},
		},
	}

	if err := eng.Execute(t.Context(), claimed); err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if !sawImageURL.Load() || !sawPDFFile.Load() || !sawIncludeUsage.Load() {
		t.Fatalf("wire assertions failed: image=%t pdf=%t include_usage=%t",
			sawImageURL.Load(), sawPDFFile.Load(), sawIncludeUsage.Load())
	}

	// Verify cross-chunk streamed deltas never leaked presigned secrets.
	streamed := pub.combinedContent()
	for _, secret := range []string{"deadbeef998877665544332211", "sts-secret-token-123456", pdfB64} {
		if strings.Contains(streamed, secret) {
			t.Fatalf("streamed delta leaked secret %q: %q", secret, streamed)
		}
	}

	// Verify persisted Run Output and State never contain presigned secrets or PDF base64.
	got, err := store.Get(t.Context(), "owner-1", claimed.ID)
	if err != nil || got.Status != durable.Completed {
		t.Fatalf("final run = (%+v, %v)", got, err)
	}
	for _, secret := range []string{"deadbeef998877665544332211", "sts-secret-token-123456", pdfB64} {
		if strings.Contains(got.Output, secret) || strings.Contains(string(got.State), secret) {
			t.Fatalf("persisted run leaked secret %q: output=%q state=%s", secret, got.Output, got.State)
		}
	}
}

func TestAttachmentStreamOptionsFallbackRefreshesAndPreInflightBoundaries(t *testing.T) {
	store, _ := testDB(t)
	t.Setenv("TEST_ATTACHMENT_MODEL_KEY", "test-model-key")

	t.Run("stream_options 400 fallback refreshes expiring presigned URL", func(t *testing.T) {
		const imgURI = "artifact://tenant/media/v1/photo.png"
		const url1 = "https://s3.example.test/bucket/photo.png?X-Amz-Signature=firstsig11111111"
		const url2 = "https://s3.example.test/bucket/photo.png?X-Amz-Signature=secondsig22222222"

		var accessCalls atomic.Int32
		var modelCalls atomic.Int32
		var sawURL1, sawURL2 atomic.Bool
		modelServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			n := modelCalls.Add(1)
			if n == 1 {
				if strings.Contains(string(raw), url1) {
					sawURL1.Store(true)
				}
				// Let url1 age below the 10s safety threshold AFTER attempt 1 has been sent.
				time.Sleep(350 * time.Millisecond)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(
					w,
					`{"error":{"message":"stream_options is not supported","type":"invalid_request_error"}}`,
				)
				return
			}
			if strings.Contains(string(raw), url2) {
				sawURL2.Store(true)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(
				w,
				`{"id":"c2","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}`,
			)
		}))
		t.Cleanup(modelServer.Close)

		claimed := acceptAndClaimAttachmentRun(
			t, store, modelServer.URL+"/v1", true, true, []string{"image"},
			[]durable.Attachment{{
				ID: "f1", Kind: durable.AttachmentImage, Name: "photo.png", MediaType: "image/png",
				URI: imgURI, ArtifactURI: imgURI, SizeBytes: 64,
			}},
		)
		builder := adapters.NewBuilder(adapters.BuilderOptions{})
		eng := &engine.Engine{
			Store: store,
			Build: builder.Build,
			Attachments: engine.AttachmentsPolicy{
				ArtifactDirectEnabled: true,
				TrustedModelOrigins:   []string{modelServer.URL},
				AllowInsecureTestHTTP: true,
			},
			AttachmentAccessor: stubAttachmentAccessor{
				fn: func(_ context.Context, _ durable.Lease, _ string, _ string) (*sdk.RunAttachmentAccess, error) {
					if accessCalls.Add(1) == 1 {
						// Valid during initial dispatch (>10s), guaranteed to drop below 10s during attempt 1's 350ms sleep.
						return &sdk.RunAttachmentAccess{
							Delivery: "url",
							URL:      url1,
							ExpiresAt: time.Now().
								Add(10*time.Second + 250*time.Millisecond),
							MediaType: "image/png",
							Name:      "photo.png",
							SizeBytes: 64,
						}, nil
					}
					return &sdk.RunAttachmentAccess{
						Delivery:  "url",
						URL:       url2,
						ExpiresAt: time.Now().Add(time.Minute),
						MediaType: "image/png",
						Name:      "photo.png",
						SizeBytes: 64,
					}, nil
				},
			},
		}
		if err := eng.Execute(t.Context(), claimed); err != nil {
			t.Fatalf("Execute failed: %v", err)
		}
		if modelCalls.Load() != 2 {
			t.Fatalf("modelCalls = %d, want 2", modelCalls.Load())
		}
		if !sawURL1.Load() || accessCalls.Load() != 2 || !sawURL2.Load() {
			t.Fatalf(
				"expected URL1 then forced refresh to URL2 on fallback: sawURL1=%t accessCalls=%d sawURL2=%t",
				sawURL1.Load(),
				accessCalls.Load(),
				sawURL2.Load(),
			)
		}
	})

	t.Run("pre-InflightModel LeaseLost, encrypted PDF Fail, and 503 Retry never Block", func(t *testing.T) {
		var modelHits atomic.Int32
		modelServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			modelHits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(modelServer.Close)
		builder := adapters.NewBuilder(adapters.BuilderOptions{})

		// 1. LeaseLost -> returns ErrLeaseLost, run NOT failed/blocked.
		const uri = "artifact://tenant/docs/v1/a.pdf"
		encPDF := makePDFBytes(t, 1, true)
		leaseRun := acceptAndClaimAttachmentRun(
			t, store, modelServer.URL+"/v1", false, true, []string{"document"},
			[]durable.Attachment{{
				ID: "f1", Kind: durable.AttachmentDocument, Name: "a.pdf", MediaType: "application/pdf",
				URI: uri, ArtifactURI: uri, SizeBytes: int64(len(encPDF)),
			}},
		)
		engLease := &engine.Engine{
			Store:        store,
			Build:        builder.Build,
			PDFValidator: stubPDFValidator{},
			Attachments: engine.AttachmentsPolicy{
				ArtifactDirectEnabled: true,
				PDFEnabled:            true,
				TrustedModelOrigins:   []string{modelServer.URL},
				AllowInsecureTestHTTP: true,
			},
			AttachmentAccessor: stubAttachmentAccessor{
				fn: func(context.Context, durable.Lease, string, string) (*sdk.RunAttachmentAccess, error) {
					return nil, durable.ErrLeaseLost
				},
			},
		}
		if err := engLease.Execute(t.Context(), leaseRun); !errors.Is(err, durable.ErrLeaseLost) {
			t.Fatalf("LeaseLost err = %v, want ErrLeaseLost", err)
		}

		// 2. Encrypted PDF -> Failed (NOT Blocked!), zero model calls.
		encRun := acceptAndClaimAttachmentRun(
			t, store, modelServer.URL+"/v1", false, true, []string{"document"},
			[]durable.Attachment{
				{
					ID:          "f2",
					Kind:        durable.AttachmentDocument,
					Name:        "enc.pdf",
					MediaType:   "application/pdf",
					URI:         uri,
					ArtifactURI: uri,
					SizeBytes:   int64(len(encPDF)),
				},
			},
		)
		engEnc := *engLease
		engEnc.AttachmentAccessor = stubAttachmentAccessor{
			fn: func(context.Context, durable.Lease, string, string) (*sdk.RunAttachmentAccess, error) {
				return &sdk.RunAttachmentAccess{
					Delivery: "inline", MediaType: "application/pdf", Name: "enc.pdf",
					SizeBytes: int64(len(encPDF)), Data: encPDF,
				}, nil
			},
		}
		if err := engEnc.Execute(t.Context(), encRun); err != nil {
			t.Fatalf("encrypted PDF Execute err = %v", err)
		}
		gotEnc, err := store.Get(t.Context(), "owner-1", encRun.ID)
		if err != nil || gotEnc.Status != durable.Failed {
			t.Fatalf(
				"encrypted PDF run status = %v (err=%v), want Failed (never Blocked)",
				gotEnc.Status,
				err,
			)
		}

		// 3. 503 transient error -> requeued (Queued), NOT Blocked, zero model calls.
		retryRun := acceptAndClaimAttachmentRun(
			t, store, modelServer.URL+"/v1", false, true, []string{"document"},
			[]durable.Attachment{{
				ID: "f3", Kind: durable.AttachmentDocument, Name: "a.pdf", MediaType: "application/pdf",
				URI: uri, ArtifactURI: uri, SizeBytes: int64(len(encPDF)),
			}},
		)
		eng503 := *engLease
		eng503.AttachmentAccessor = stubAttachmentAccessor{
			fn: func(context.Context, durable.Lease, string, string) (*sdk.RunAttachmentAccess, error) {
				return nil, &serrors.Error{
					Status:  http.StatusServiceUnavailable,
					Code:    "DependencyUnavailable",
					Message: "down",
				}
			},
		}
		if err := eng503.Execute(t.Context(), retryRun); err != nil {
			t.Fatalf("503 Execute err = %v", err)
		}
		gotRetry, err := store.Get(t.Context(), "owner-1", retryRun.ID)
		if err != nil || gotRetry.Status != durable.Queued {
			t.Fatalf(
				"503 run status = %v (err=%v), want Queued (requeued before InflightModel)",
				gotRetry.Status,
				err,
			)
		}
		if modelHits.Load() != 0 {
			t.Fatalf("pre-InflightModel failures dispatched %d model requests", modelHits.Load())
		}
	})
}

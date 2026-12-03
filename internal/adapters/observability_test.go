package adapters

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"go.opentelemetry.io/otel/propagation"
)

func TestOutboundTransportTraceParentPreservesHeaders(t *testing.T) {
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx := (propagation.TraceContext{}).Extract(t.Context(), propagation.MapCarrier{
		"traceparent": parent, "tracestate": "vendor=private",
	})
	received := make(chan http.Header, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header.Clone()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(upstream.Close)
	for _, test := range []struct {
		name, authorization string
		transport           http.RoundTripper
	}{
		{name: "model and summary", authorization: "Bearer initial", transport: retryAfterTransport{base: http.DefaultTransport}},
		{name: "HTTP tool", authorization: "Bearer initial", transport: traceTransport{base: http.DefaultTransport}},
		{name: "AIO tool", authorization: "Bearer initial", transport: executionTransport{scope: &durable.Scope{TenantID: "tenant"}}},
		{name: "MCP", authorization: "Bearer mcp", transport: mcpTransport{token: "mcp"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, upstream.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer initial")
			req.Header.Set("X-Custom", "retained")
			response, err := test.transport.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			header := <-received
			if header.Get("traceparent") != parent || header.Get("tracestate") != "" ||
				header.Get(
					"Authorization",
				) != test.authorization || header.Get("X-Custom") != "retained" {
				t.Fatalf("unexpected outbound headers %v", header)
			}
			if req.Header.Get("traceparent") != "" || req.Header.Get("Authorization") != "Bearer initial" {
				t.Fatalf("original request headers were changed %v", req.Header)
			}
		})
	}
}

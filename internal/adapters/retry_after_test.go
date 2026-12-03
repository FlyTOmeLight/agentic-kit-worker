package adapters

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, ms, retryAfter, dateHeader string
		want                             time.Duration
	}{
		{name: "seconds", retryAfter: " 12 ", want: 12 * time.Second},
		{name: "zero seconds", retryAfter: "0"},
		{name: "date", retryAfter: now.Add(27 * time.Second).Format(http.TimeFormat), want: 27 * time.Second},
		{
			name:       "date uses upstream Date header over skewed local clock",
			dateHeader: now.Add(-5 * time.Minute).Format(http.TimeFormat),
			retryAfter: now.Add(5 * time.Minute).Format(http.TimeFormat),
			want:       10 * time.Minute,
		},
		{name: "past date", retryAfter: now.Add(-time.Second).Format(http.TimeFormat)},
		{name: "overflow date", retryAfter: now.AddDate(400, 0, 0).Format(http.TimeFormat)},
		{name: "invalid", retryAfter: "tomorrow"},
		{name: "negative", retryAfter: "-1"},
		{name: "overflow seconds", retryAfter: "9223372037"},
		{name: "milliseconds take precedence", ms: "500", retryAfter: "3", want: 500 * time.Millisecond},
		{name: "zero milliseconds use seconds", ms: "0", retryAfter: "3", want: 3 * time.Second},
		{name: "negative milliseconds use seconds", ms: "-1", retryAfter: "3", want: 3 * time.Second},
		{name: "overflow milliseconds use seconds", ms: "9223372036855", retryAfter: "3", want: 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := make(http.Header)
			header.Set("Retry-After-Ms", tc.ms)
			header.Set("Retry-After", tc.retryAfter)
			if tc.dateHeader != "" {
				header.Set("Date", tc.dateHeader)
			}
			if got := parseRetryAfter(header, now); got != tc.want {
				t.Fatalf("retry-after=%s, want %s", got, tc.want)
			}
		})
	}
}

type retryAfterTestTransport struct {
	resp   *http.Response
	err    error
	closed bool
}

func (t *retryAfterTestTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return t.resp, t.err
}

func (t *retryAfterTestTransport) CloseIdleConnections() {
	t.closed = true
}

type unreadRetryAfterBody struct {
	t *testing.T
}

func TestInspect429BodyKeepsSDKStream(t *testing.T) {
	readErr := errors.New("provider read failed")
	for _, tc := range []struct {
		name, body string
		err        error
		unsafe     bool
	}{
		{name: "complete", body: strings.Repeat("a", maxInspected429Body)},
		{name: "over limit", body: strings.Repeat("b", maxInspected429Body+7), unsafe: true},
		{name: "read error", body: "partial response", err: readErr, unsafe: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var source io.Reader = strings.NewReader(tc.body)
			if tc.err != nil {
				source = io.MultiReader(source, &replayedBodyError{err: tc.err})
			}
			original := &trackedResponseBody{Reader: source}
			resp := &http.Response{StatusCode: 429, Body: original}
			inspected, unsafe := inspect429Body(resp)
			if len(inspected) != min(len(tc.body), maxInspected429Body+1) || unsafe != tc.unsafe {
				t.Fatalf("inspection read %d bytes, unsafe=%t", len(inspected), unsafe)
			}
			replayed, err := io.ReadAll(resp.Body)
			if string(replayed) != tc.body || err != tc.err {
				t.Fatalf("replayed %d bytes with error %v", len(replayed), err)
			}
			if original.closed {
				t.Fatal("inspection closed body before the SDK received it")
			}
			if err := resp.Body.Close(); err != nil || !original.closed {
				t.Fatalf("SDK close did not reach original body: %v", err)
			}
		})
	}
}

type trackedResponseBody struct {
	io.Reader
	closed bool
}

func (b *trackedResponseBody) Close() error {
	b.closed = true
	return nil
}

func (b unreadRetryAfterBody) Read([]byte) (int, error) {
	b.t.Fatal("retry-after transport read the response body")
	return 0, nil
}

func (b unreadRetryAfterBody) Close() error {
	b.t.Fatal("retry-after transport closed the response body")
	return nil
}

func TestRetryAfterTransportPreservesResponseAndError(t *testing.T) {
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://example.org", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp := &http.Response{StatusCode: 429, Body: unreadRetryAfterBody{t: t}}
	base := &retryAfterTestTransport{resp: resp}
	transport := retryAfterTransport{base: base}
	if got, err := transport.RoundTrip(req); got != resp || err != nil {
		t.Fatalf("response changed: %p, %v", got, err)
	}
	base.resp, base.err = nil, errors.New("transport failure")
	if got, err := transport.RoundTrip(req); got != nil || err != base.err {
		t.Fatalf("transport error changed: %p, %v", got, err)
	}
	transport.CloseIdleConnections()
	if !base.closed {
		t.Fatal("closing idle connections did not reach base transport")
	}
}

package engine

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	einoOpenAI "github.com/cloudwego/eino-ext/components/model/openai"
	openai "github.com/meguminnnnnnnnn/go-openai"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestSpanErrorCode(t *testing.T) {
	testCases := []struct {
		err  error
		want string
	}{
		{err: context.Canceled, want: "context_canceled"},
		{err: context.DeadlineExceeded, want: "deadline_exceeded"},
		{err: durable.ErrLeaseLost, want: "lease_lost"},
		{err: durable.ErrUsageBudgetExceeded, want: "usage_budget_exceeded"},
		{err: ErrModelUsageUnavailable, want: "model_usage_unavailable"},
		{err: ErrModelPricingUnavailable, want: "model_pricing_unavailable"},
		{err: ErrContextCompressionExhausted, want: "context_compression_exhausted"},
		{err: errStreamIdleTimeout, want: "stream_idle_timeout"},
		{err: &openai.APIError{HTTPStatusCode: 429, Code: "insufficient_quota"}, want: "insufficient_quota"},
		{
			err:  &einoOpenAI.APIError{HTTPStatusCode: 429, Type: "insufficient_quota"},
			want: "insufficient_quota",
		},
		{err: &einoOpenAI.APIError{HTTPStatusCode: 429, Type: "private-provider-type"}, want: "http_429"},
		{
			err:  &openai.RequestError{HTTPStatusCode: 503, Body: []byte("secret-response")},
			want: "http_status_503",
		},
		{
			err:  errors.Join(ErrModelUsageUnavailable, &openai.APIError{HTTPStatusCode: 500}),
			want: "http_status_500",
		},
		{err: &net.DNSError{IsNotFound: true}, want: "dns_not_found"},
		{err: &net.DNSError{IsTemporary: true}, want: "dns_error"},
		{err: &net.OpError{Op: "dial", Err: errors.New("secret-host")}, want: "tcp_dial"},
		{err: &openai.APIError{HTTPStatusCode: -1, Message: "secret"}, want: "execution_error"},
		{err: errors.New("arbitrary private content"), want: "execution_error"},
	}
	for _, tc := range testCases {
		t.Run(tc.want, func(t *testing.T) {
			if got := spanErrorCode(fmt.Errorf("private context: %w", tc.err)); got != tc.want {
				t.Errorf("error.type = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDeferredOutcomeOnEventReadFailure(t *testing.T) {
	// Use a closed database pool to fail Store.Events without connecting to PostgreSQL.
	db, err := gorm.Open(postgres.Open("host=localhost dbname=worker"), &gorm.Config{DisableAutomaticPing: true})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := durable.New(db)
	if err != nil {
		t.Fatal(err)
	}
	worker := Engine{Store: store}
	for _, tc := range []struct {
		want     string
		deadline time.Time
	}{
		{want: outcomeRequeued, deadline: time.Now().Add(time.Hour)},
		{want: outcomeFailed, deadline: time.Now().Add(-time.Hour)},
	} {
		t.Run(tc.want, func(t *testing.T) {
			run := &durable.Run{ID: "run", OwnerID: "owner", Deadline: tc.deadline}
			if _, err := store.Events(t.Context(), run.OwnerID, run.ID, 0); err == nil {
				t.Fatal("expected event lookup to fail")
			}
			if got := worker.deferredOutcome(t.Context(), run); got != tc.want {
				t.Fatalf("committed deferral outcome = %s, want %s", got, tc.want)
			}
		})
	}
}

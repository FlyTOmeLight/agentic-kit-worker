package service

import (
	"context"
	"errors"
	"net/http"
	"os"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/FlyTOmeLight/server-go/app"
	"github.com/FlyTOmeLight/server-go/db"
	"github.com/gin-gonic/gin"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters"
	sandboxAdapter "github.com/FlyTOmeLight/agentic-kit-worker/internal/adapters/sandbox"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/config"
	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func Build(ctx context.Context, runtime *app.Runtime, cfg *config.Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	gin.SetMode(cfg.RunMode)
	database := &db.Module{Config: &cfg.DB}
	if err := runtime.Initialize(ctx, database); err != nil {
		return err
	}
	store, err := durable.New(database.DB)
	if err != nil {
		return err
	}
	executionEngine, err := newEngine(cfg, store.WithBrowserEnabled(cfg.Browser.Enabled))
	if err != nil {
		return err
	}
	if len(cfg.Redis.Addrs) > 0 {
		liveStream := &liveStreamRedis{config: cfg.Redis, warn: runtime.Log.Warnf}
		if err := runtime.Initialize(ctx, liveStream); err != nil {
			return err
		}
		executionEngine.NewDeltaPublisher = liveStream.newPublisher
	}
	worker := &engine.Worker{
		Engine:      executionEngine,
		Log:         runtime.Log,
		ID:          durable.NewID(),
		Concurrency: cfg.Worker.Concurrency,
		Lease:       cfg.Worker.Lease,
		Poll:        cfg.Worker.Poll,
	}
	var closers []func() error
	if cfg.ControlPlane.BaseURL != "" {
		token := os.Getenv(cfg.ControlPlane.TokenEnv)
		if token == "" {
			return errors.New("control-plane credential is not configured")
		}
		cpClient, clientErr := sdk.NewClient(
			cfg.ControlPlane.BaseURL,
			token,
			&http.Client{Timeout: 30 * time.Second},
		)
		if clientErr != nil {
			return clientErr
		}
		executionEngine.SkillReader = engine.HTTPSkillReader{Client: cpClient.Executions}
		closers = append(closers, cpClient.Close)
	}
	if cfg.Evaluator.BaseURL != "" {
		token := os.Getenv(cfg.Evaluator.TokenEnv)
		if token == "" {
			return errors.New("sandbox-center credential is not configured")
		}
		client, clientErr := sdk.NewClient(
			cfg.Evaluator.BaseURL,
			token,
			&http.Client{Timeout: 65 * time.Second},
		)
		if clientErr != nil {
			return clientErr
		}
		closers = append(closers, client.Close)
		worker.Evaluator = engine.SandboxEvaluator{
			Runner: engine.HTTPSandboxRunner{Client: client.Sandboxes},
			Store:  store,
		}
		worker.ResumeEvaluationEnvironment = func(ctx context.Context, run *durable.Run) (engine.EvaluationEnvironment, error) {
			return sandboxAdapter.ResumeEvaluation(ctx, store, client.Sandboxes, run)
		}
	}
	if err := worker.Validate(); err != nil {
		return err
	}
	svc := New(worker)
	svc.closers = closers
	return runtime.AddService(svc)
}

func newEngine(cfg *config.Config, store *durable.Store) (*engine.Engine, error) {
	if err := cfg.Pricing.Validate(); err != nil {
		return nil, err
	}
	modelRetry, err := cfg.ModelRetry.Policy()
	if err != nil {
		return nil, err
	}
	var denied []string
	if cfg.Evaluator.TokenEnv != "" {
		denied = append(denied, cfg.Evaluator.TokenEnv)
	}
	if cfg.ControlPlane.TokenEnv != "" {
		denied = append(denied, cfg.ControlPlane.TokenEnv)
	}
	credentials := adapters.CredentialPolicy{
		AllowedEnvPrefixes: cfg.Credentials.AllowedEnvPrefixes,
		AllowedEnvVars:     cfg.Credentials.AllowedEnvVars,
		DeniedEnvVars:      denied,
	}
	builder := adapters.NewBuilder(adapters.BuilderOptions{
		Credentials:             credentials,
		BrowserEnabled:          cfg.Browser.Enabled,
		StreamFirstChunkTimeout: cfg.Worker.StreamFirstChunkTimeout,
		StreamIdleTimeout:       cfg.Worker.StreamIdleTimeout,
	})
	return &engine.Engine{
		Store:                   store,
		Build:                   builder.Build,
		Summarizer:              adapters.Summarizer{Credentials: credentials},
		ModelRetry:              modelRetry,
		CompactionMaxBytes:      cfg.Compaction.MaxInputBytes,
		StreamFirstChunkTimeout: cfg.Worker.StreamFirstChunkTimeout,
		StreamIdleTimeout:       cfg.Worker.StreamIdleTimeout,
	}, nil
}

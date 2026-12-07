// Package sandbox adapts the agentic-kit-api sandbox center to Eino
// filesystem tools. Unlike the AIO adapter it owns the whole environment
// lifecycle: the durable intent is recorded before any network call, every
// command is dispatched under an idempotent operation key, and a lost
// response is resolved by replaying the same key rather than a blind retry.
package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	serrors "github.com/FlyTOmeLight/server-go/errors"
	"github.com/cloudwego/eino/adk/filesystem"
)

const (
	defaultProfile   = "coding"
	leaseTTLSeconds  = 300
	maxRenewInterval = 10 * time.Second
	defaultMaxOutput = 24000
)

// OutcomeUnknown means the operation may or may not have executed; the
// durable receipt is the only source of truth. The engine must surface this
// instead of retrying with a new key.
type OutcomeUnknown struct {
	OperationID string
	Err         error
}

func (e *OutcomeUnknown) Error() string {
	if e.OperationID == "" {
		return "sandbox operation outcome unknown"
	}
	return "sandbox operation outcome unknown; query operation " + e.OperationID
}

func (e *OutcomeUnknown) Unwrap() error { return e.Err }

func (*OutcomeUnknown) OutcomeUnknown() bool { return true }

// InputError means the request was rejected before any mutation.
type InputError struct{ Message string }

func (e *InputError) Error() string { return e.Message }

func (e *InputError) Correctable() bool { return true }

func invalid(message string) error { return &InputError{Message: message} }

type operationKey struct{}

// WithOperationID binds the durable runID:callID operation identity to the
// context so command execution stays idempotent across worker attempts.
func WithOperationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, operationKey{}, id)
}

func operationID(ctx context.Context) string {
	v, _ := ctx.Value(operationKey{}).(string)
	return v
}

// Config carries the trusted filesystem binding resolved for one run.
type Config struct {
	BrowserEnabled       bool
	Endpoint             string
	Token                string
	Workspace            string
	ProfileID            string
	TenantID             string
	OwnerID              string
	ProjectID            string
	SessionID            string
	IdleTTLSeconds       int64
	AcquireKey           string
	RunID                string
	WorkerID             string
	Epoch                int64
	RequiredSave         bool
	RestoreFromSandboxID string
}

// Backend owns one sandbox environment for the lifetime of a run attempt.
type Backend struct {
	cfg    Config
	store  *durable.Store
	client sdk.SandboxAPI

	mu             sync.Mutex
	envID          string
	sandboxID      string
	leaseID        string
	generation     int64
	reusable       bool
	closing        bool
	revision       int64
	released       bool
	detached       bool
	expiresAt      time.Time
	stopRenew      context.CancelFunc
	renewDone      chan struct{}
	evaluationOnly bool
}

// New prepares the environment under the current claim. The durable intent is
// written first; a crash after the sandbox-center acquire is reconciled
// through the persisted request key on the next attempt.
func New(ctx context.Context, store *durable.Store, cfg Config) (*Backend, error) {
	if store == nil || cfg.Endpoint == "" || cfg.Token == "" || !path.IsAbs(cfg.Workspace) ||
		cfg.AcquireKey == "" || cfg.RunID == "" || cfg.WorkerID == "" {
		return nil, errors.New(
			"sandbox backend requires store, endpoint, token, workspace, acquire key and run claim",
		)
	}
	if cfg.ProfileID == "" {
		cfg.ProfileID = defaultProfile
	}
	if cfg.RestoreFromSandboxID != "" && !cfg.RequiredSave {
		return nil, errors.New("sandbox restore requires a persistent workspace")
	}
	if cfg.RequiredSave {
		workspace := path.Clean(cfg.Workspace)
		if workspace != "/workspace" && !strings.HasPrefix(workspace, "/workspace/") {
			return nil, errors.New("persistent sandbox workspace must be within /workspace")
		}
	}
	client, err := sdk.NewClient(cfg.Endpoint, cfg.Token, nil)
	if err != nil {
		return nil, err
	}
	lease := durable.Lease{RunID: cfg.RunID, WorkerID: cfg.WorkerID, Epoch: cfg.Epoch}
	env, err := store.PrepareEnvironment(ctx, lease, cfg.AcquireKey, cfg.ProfileID, 0)
	if err != nil {
		return nil, fmt.Errorf("record environment intent: %w", err)
	}
	b := &Backend{cfg: cfg, store: store, client: client.Sandboxes}
	if err = b.acquire(ctx, env); err != nil {
		if env.Status == durable.EnvironmentPreparing && env.SandboxID == "" {
			abandonCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			if abandonErr := store.AbandonPreparingEnvironment(
				abandonCtx,
				lease,
				env.RequestKey,
			); abandonErr != nil {
				err = errors.Join(err, fmt.Errorf("abandon environment intent: %w", abandonErr))
			}
		}
		return nil, err
	}
	b.startRenewal()
	return b, nil
}

func ResumeEvaluation(
	ctx context.Context,
	store *durable.Store,
	client sdk.SandboxAPI,
	run *durable.Run,
) (*Backend, error) {
	if store == nil || client == nil || run == nil || run.ID == "" || run.Status != durable.Completed {
		return nil, errors.New("sandbox evaluation requires store, client and a completed run")
	}
	env, err := store.ActiveEnvironment(ctx, run.ID)
	if err != nil {
		return nil, fmt.Errorf("load evaluation environment: %w", err)
	}
	if env.Status != durable.EnvironmentActive || env.RunEpoch != run.Epoch ||
		env.RequestKey == "" || env.SandboxID == "" || env.LeaseID == "" {
		return nil, errors.New("evaluation environment is not active under the completed run epoch")
	}
	view, err := client.Get(ctx, env.SandboxID)
	if err != nil {
		return nil, fmt.Errorf("get evaluation sandbox: %w", err)
	}
	if view == nil || view.Sandbox == nil || view.Lease == nil {
		return nil, errors.New("evaluation sandbox has no active binding")
	}
	sandbox, lease := view.Sandbox, view.Lease
	if sandbox.Status != sdk.SandboxStatusActive || sandbox.ID != env.SandboxID ||
		sandbox.LeaseID != env.LeaseID || sandbox.Generation != env.Generation ||
		lease.Status != "Active" || lease.ID != env.LeaseID || lease.SandboxID != env.SandboxID ||
		lease.SandboxGeneration != env.Generation || lease.HolderRunID != run.ID ||
		lease.HolderRunEpoch != run.Epoch || lease.WorkerID == "" ||
		lease.WorkerID != run.EvaluationWorkerID || lease.Revision < 1 ||
		!lease.HardExpiresAt.After(time.Now()) {
		return nil, errors.New("evaluation sandbox binding is mismatched or expired")
	}
	var idleTTL int64
	if run.Spec.Filesystem != nil {
		idleTTL = run.Spec.Filesystem.IdleTTLSeconds
	}
	backend := &Backend{
		cfg: Config{
			AcquireKey:     env.RequestKey,
			RunID:          run.ID,
			Epoch:          run.Epoch,
			WorkerID:       lease.WorkerID,
			RequiredSave:   sandbox.RequiredSave,
			IdleTTLSeconds: idleTTL,
		},
		store:          store,
		client:         client,
		envID:          env.ID,
		sandboxID:      sandbox.ID,
		leaseID:        lease.ID,
		generation:     sandbox.Generation,
		reusable:       sandbox.Reusable,
		revision:       lease.Revision,
		expiresAt:      lease.HardExpiresAt,
		evaluationOnly: true,
	}
	backend.startRenewal()
	return backend, nil
}

func (b *Backend) startRenewal() {
	renewCtx, stopRenew := context.WithCancel(context.Background())
	b.stopRenew = stopRenew
	b.renewDone = make(chan struct{})
	go b.renewLoop(renewCtx)
}

type ReleaseMode string

const (
	ReleaseDetach  ReleaseMode = "detach"
	ReleaseDestroy ReleaseMode = "destroy"
	ReleaseIdle    ReleaseMode = "idle"
)

type releaseEvaluationClaimKey struct{}

// WithReleaseEvaluationClaim attaches the current evaluation claim to a release.
func WithReleaseEvaluationClaim(ctx context.Context, run *durable.Run) context.Context {
	return context.WithValue(ctx, releaseEvaluationClaimKey{}, run)
}

// Close stops renewal and submits the requested release to the center.
func (b *Backend) Close(ctx context.Context, mode ReleaseMode) (err error) {
	if mode == ReleaseDetach {
		b.Detach()
		return nil
	}
	b.mu.Lock()
	if b.released {
		b.mu.Unlock()
		return nil
	}
	if b.closing {
		b.mu.Unlock()
		return errors.New("sandbox release already in progress")
	}
	b.closing = true
	req := sdk.ReleaseSandboxRequest{
		ID: b.sandboxID, LeaseID: b.leaseID, Generation: b.generation,
		RunID: b.cfg.RunID, RunEpoch: b.cfg.Epoch, WorkerID: b.cfg.WorkerID,
	}
	envID, reusable := b.envID, b.reusable
	b.mu.Unlock()

	if mode == ReleaseIdle && reusable && b.cfg.IdleTTLSeconds > 0 {
		req.IdleTTLSeconds = b.cfg.IdleTTLSeconds
	} else {
		mode = ReleaseDestroy
		req.ForceDestroy = true
	}
	if claim, ok := ctx.Value(releaseEvaluationClaimKey{}).(*durable.Run); ok {
		req.EvaluationWorkerID = claim.EvaluationClaimWorkerID
		req.EvaluationEpoch = claim.EvaluationEpoch
	}
	defer func() {
		b.mu.Lock()
		b.closing = false
		b.released = err == nil
		b.mu.Unlock()
		if err != nil {
			slog.WarnContext(ctx, "sandbox release failed", "runID", req.RunID, "sandboxID", req.ID,
				"leaseID", req.LeaseID, "generation", req.Generation, "mode", mode, "err", err)
		}
	}()

	b.Detach()
	if req.ID == "" {
		return nil
	}
	var sandbox *sdk.Sandbox
	if reusable || req.LeaseID != "" {
		sandbox, err = b.client.ReleaseWithOptions(ctx, &req)
	} else {
		sandbox, err = b.client.Release(ctx, req.ID)
	}
	if err != nil {
		return fmt.Errorf("release sandbox: %w", err)
	}
	if sandbox == nil || sandbox.ID != req.ID {
		return errors.New("release sandbox returned no matching sandbox")
	}
	switch sandbox.Status {
	case sdk.SandboxStatusIdle:
		if mode != ReleaseIdle {
			return errors.New("forced sandbox release returned an idle sandbox")
		}
		// The center projects Idle for the matching environment atomically.
		return nil
	case sdk.SandboxStatusSaveBlocked, sdk.SandboxStatusReleasing:
		return nil
	case sdk.SandboxStatusDestroyed:
		if sandbox.RequiredSave || b.cfg.RequiredSave || envID == "" {
			return nil
		}
	default:
		return fmt.Errorf("unexpected sandbox status after release: %q", sandbox.Status)
	}
	if err := b.store.MarkEnvironmentReleased(ctx, envID); err != nil {
		env, readErr := b.store.GetEnvironment(ctx, b.cfg.RunID, b.cfg.AcquireKey)
		if readErr == nil && env.ID == envID && env.Status == durable.EnvironmentReleased {
			return nil
		}
		return fmt.Errorf("mark environment released: %w", err)
	}
	return nil
}

func (b *Backend) Detach() {
	b.mu.Lock()
	b.detached = true
	b.mu.Unlock()
	if b.stopRenew != nil {
		b.stopRenew()
		<-b.renewDone
	}
}

// Released reports whether the center accepted the release.
func (b *Backend) Released() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.released
}

func (b *Backend) acquire(ctx context.Context, env *durable.RunEnvironment) error {
	// The environment request key doubles as the sandbox request key, so a
	// replayed acquire returns the same sandbox instead of leaking a new one.
	view, err := b.client.Acquire(ctx, &sdk.AcquireSandboxRequest{
		BrowserEnabled:       b.cfg.BrowserEnabled,
		TenantID:             b.cfg.TenantID,
		OwnerID:              b.cfg.OwnerID,
		ProjectID:            b.cfg.ProjectID,
		SessionID:            b.cfg.SessionID,
		ReuseSession:         b.cfg.IdleTTLSeconds > 0,
		IdleTTLSeconds:       b.cfg.IdleTTLSeconds,
		RequestKey:           env.RequestKey,
		ProfileID:            b.cfg.ProfileID,
		WorkerID:             b.cfg.WorkerID,
		RunID:                b.cfg.RunID,
		RunEpoch:             b.cfg.Epoch,
		TTLSeconds:           leaseTTLSeconds,
		RequiredSave:         b.cfg.RequiredSave,
		RestoreFromSandboxID: b.cfg.RestoreFromSandboxID,
	})
	if err != nil {
		return sandboxAcquireError(err)
	}
	if view == nil || view.Sandbox == nil || view.Sandbox.Status != sdk.SandboxStatusActive || view.Lease == nil ||
		!view.Lease.HardExpiresAt.After(time.Now()) {
		return errors.New("sandbox not active after acquire")
	}
	if !b.matchesWorkspace(view) {
		return errors.New("sandbox workspace persistence binding does not match the request")
	}
	lease := durable.Lease{RunID: b.cfg.RunID, WorkerID: b.cfg.WorkerID, Epoch: b.cfg.Epoch}
	activated, err := b.store.ActivateEnvironment(
		ctx, lease, env.RequestKey, view.Sandbox.ID, view.Lease.ID, view.Sandbox.Generation,
	)
	if err != nil {
		return fmt.Errorf("persist environment binding: %w", err)
	}
	b.mu.Lock()
	b.sandboxID = view.Sandbox.ID
	b.leaseID = view.Lease.ID
	b.generation = view.Sandbox.Generation
	b.reusable = view.Sandbox.Reusable
	b.revision = view.Lease.Revision
	b.expiresAt = view.Lease.HardExpiresAt
	b.envID = activated.ID
	b.mu.Unlock()
	return nil
}

func (b *Backend) matchesWorkspace(view *sdk.SandboxView) bool {
	sandbox := view.Sandbox
	if sandbox.RequiredSave != b.cfg.RequiredSave {
		return false
	}
	if view.Reused {
		return sandbox.Reusable
	}
	if b.cfg.RestoreFromSandboxID != "" {
		return sandbox.RestoreFromSandboxID == b.cfg.RestoreFromSandboxID && sandbox.ResumeCheckpoint != ""
	}
	if view.ResolvedRestoreSandboxID != "" {
		return sandbox.ResumeCheckpoint != ""
	}
	return sandbox.RestoreFromSandboxID == ""
}

type acquirePendingError struct{ cause error }

func (e *acquirePendingError) Error() string { return e.cause.Error() }

func (e *acquirePendingError) Unwrap() error { return e.cause }

func (e *acquirePendingError) Deferrable() bool { return true }

func sandboxAcquireError(err error) error {
	wrapped := fmt.Errorf("acquire sandbox: %w", err)
	var apiErr *serrors.Error
	if errors.As(err, &apiErr) &&
		(apiErr.Status == http.StatusConflict || apiErr.Status == http.StatusServiceUnavailable) &&
		(apiErr.Code == "SaveBlocked" || apiErr.Code == "NotReady") {
		return &acquirePendingError{cause: wrapped}
	}
	return wrapped
}

func (b *Backend) renewLoop(ctx context.Context) {
	defer close(b.renewDone)
	for {
		b.mu.Lock()
		expiresAt := b.expiresAt
		b.mu.Unlock()
		remaining := time.Until(expiresAt)
		if remaining <= 0 {
			return
		}
		timer := time.NewTimer(min(remaining/3, maxRenewInterval))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		b.mu.Lock()
		if b.released || b.detached || b.sandboxID == "" {
			b.mu.Unlock()
			return
		}
		sandboxID, leaseID, generation := b.sandboxID, b.leaseID, b.generation
		revision := b.revision + 1
		acquireKey := b.cfg.AcquireKey
		b.mu.Unlock()

		renewCtx, cancel := context.WithDeadline(ctx, expiresAt)
		lease, err := b.client.Renew(renewCtx, &sdk.RenewSandboxRequest{
			ID:         sandboxID,
			LeaseID:    leaseID,
			Generation: generation,
			Revision:   revision,
			RequestKey: fmt.Sprintf("%s:renew:%d", acquireKey, revision),
			TTLSeconds: leaseTTLSeconds,
		})
		cancel()
		if err != nil || lease == nil || !lease.HardExpiresAt.After(time.Now()) {
			// The center clamps the lease at its own hard deadline; a failed
			// renew stops renewal and the sandbox closes itself at expiry.
			return
		}
		b.mu.Lock()
		b.revision = lease.Revision
		b.expiresAt = lease.HardExpiresAt
		b.mu.Unlock()
	}
}

func (b *Backend) resolve(raw string) (string, error) {
	if raw == "" {
		raw = "."
	}
	p := path.Clean(raw)
	if !path.IsAbs(p) {
		p = path.Join(b.cfg.Workspace, p)
	}
	if p != b.cfg.Workspace && !strings.HasPrefix(p, b.cfg.Workspace+"/") {
		return "", invalid("path escapes the workspace: " + raw)
	}
	return p, nil
}

// executeScript runs one shell script through the center with an idempotent
// operation key. Replaying the same key returns the stored receipt.
func (b *Backend) executeScript(ctx context.Context, kind, script string) (*sdk.SandboxOperation, error) {
	b.mu.Lock()
	if b.evaluationOnly {
		b.mu.Unlock()
		return nil, errors.New("evaluation attachment cannot dispatch tools")
	}
	if b.released || b.closing || b.detached {
		b.mu.Unlock()
		return nil, errors.New("sandbox environment is no longer attached")
	}
	sandboxID, leaseID, generation := b.sandboxID, b.leaseID, b.generation
	b.mu.Unlock()

	key := operationID(ctx)
	if key == "" {
		return nil, errors.New("sandbox operation requires a durable operation id")
	}
	op, err := b.client.Exec(ctx, &sdk.ExecSandboxRequest{
		ID:         sandboxID,
		LeaseID:    leaseID,
		Generation: generation,
		RequestKey: kind + ":" + key,
		Script:     script,
	})
	if err != nil {
		if op != nil && op.ID != "" {
			return nil, &OutcomeUnknown{OperationID: op.ID, Err: err}
		}
		return nil, err
	}
	if op == nil {
		return nil, errors.New("sandbox-center returned no operation receipt")
	}
	switch op.Status {
	case sdk.SandboxOpSucceeded, sdk.SandboxOpFailed:
		if op.ExitCode == nil || *op.ExitCode < 0 {
			return nil, fmt.Errorf("sandbox command has no exit verdict: %s", op.Error)
		}
		if op.Status == sdk.SandboxOpFailed && *op.ExitCode == 0 {
			return nil, fmt.Errorf("sandbox command failed without a non-zero exit code: %s", op.Error)
		}
		return op, nil
	default:
		return nil, &OutcomeUnknown{OperationID: op.ID}
	}
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// parseExecOutput reduces execd's event stream (init/ping/stdout/
// execution_complete frames) to plain output and an exit code.
func parseExecOutput(raw string) (string, int) {
	var stdout strings.Builder
	exitCode := 0
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "data:") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		}
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var frame struct {
			Type       string `json:"type"`
			Text       string `json:"text"`
			ExitCode   *int   `json:"exitCode"`
			ExitCodeV2 *int   `json:"exit_code"`
			EName      string `json:"ename"`
			EValue     string `json:"evalue"`
			Error      *struct {
				EName      string `json:"ename"`
				EValue     string `json:"evalue"`
				ExitCode   *int   `json:"exitCode"`
				ExitCodeV2 *int   `json:"exit_code"`
			} `json:"error"`
			Status string `json:"status"`
		}
		if json.Unmarshal([]byte(line), &frame) != nil {
			continue
		}
		switch frame.Type {
		case "stdout":
			stdout.WriteString(frame.Text)
		case "execution_complete":
			if frame.ExitCode != nil {
				exitCode = *frame.ExitCode
			} else if frame.ExitCodeV2 != nil {
				exitCode = *frame.ExitCodeV2
			}
		case "error":
			ename, evalue := frame.EName, frame.EValue
			errCode := frame.ExitCode
			if errCode == nil {
				errCode = frame.ExitCodeV2
			}
			if frame.Error != nil {
				ename, evalue = frame.Error.EName, frame.Error.EValue
				if frame.Error.ExitCode != nil {
					errCode = frame.Error.ExitCode
				} else if frame.Error.ExitCodeV2 != nil {
					errCode = frame.Error.ExitCodeV2
				}
			}
			if errCode != nil {
				exitCode = *errCode
			} else if ename == "CommandExecError" {
				if parsed, err := strconv.Atoi(strings.TrimSpace(evalue)); err == nil {
					exitCode = parsed
				}
			}
		}
	}
	return stdout.String(), exitCode
}

func (b *Backend) Execute(ctx context.Context, r *filesystem.ExecuteRequest) (*filesystem.ExecuteResponse, error) {
	if r.RunInBackendGround {
		return nil, invalid("unmanaged background execution is disabled")
	}
	if strings.TrimSpace(r.Command) == "" {
		return nil, invalid("command is required")
	}
	op, err := b.executeScript(ctx, "command", r.Command)
	if err != nil {
		return nil, err
	}
	stdout, exitCode := parseExecOutput(op.Output)
	if op.ExitCode != nil {
		exitCode = *op.ExitCode
	}
	truncated := false
	if len(stdout) > defaultMaxOutput {
		stdout = stdout[:defaultMaxOutput]
		truncated = true
	}
	return &filesystem.ExecuteResponse{Output: stdout, ExitCode: &exitCode, Truncated: truncated}, nil
}

func (b *Backend) Read(ctx context.Context, r *filesystem.ReadRequest) (*filesystem.FileContent, error) {
	p, err := b.resolve(r.FilePath)
	if err != nil {
		return nil, err
	}
	script := "cat " + shellQuote(p)
	if r.Limit > 0 {
		start := r.Offset
		if start < 1 {
			start = 1
		}
		script = fmt.Sprintf(
			"sed -n %s %s",
			shellQuote(fmt.Sprintf("%d,%dp", start, start+r.Limit-1)),
			shellQuote(p),
		)
	}
	op, err := b.executeScript(ctx, "read", script)
	if err != nil {
		return nil, err
	}
	stdout, exitCode := parseExecOutput(op.Output)
	if op.ExitCode != nil {
		exitCode = *op.ExitCode
	}
	if op.Status == sdk.SandboxOpFailed || exitCode != 0 {
		return nil, fmt.Errorf("read %s failed with exit code %d: %s", p, exitCode, stdout)
	}
	return &filesystem.FileContent{Content: stdout}, nil
}

func (b *Backend) Write(ctx context.Context, r *filesystem.WriteRequest) error {
	p, err := b.resolve(r.FilePath)
	if err != nil {
		return err
	}
	if r.FilePath == "" {
		return invalid("file path is required")
	}
	script := "mkdir -p " + shellQuote(path.Dir(p)) + " && cat > " + shellQuote(p) +
		" <<'AGENTIC_SANDBOX_EOF'\n" + r.Content + "\nAGENTIC_SANDBOX_EOF"
	op, err := b.executeScript(ctx, "write", script)
	if err != nil {
		return err
	}
	stdout, exitCode := parseExecOutput(op.Output)
	if op.ExitCode != nil {
		exitCode = *op.ExitCode
	}
	if op.Status == sdk.SandboxOpFailed || exitCode != 0 {
		return fmt.Errorf("write %s failed with exit code %d: %s", p, exitCode, stdout)
	}
	return nil
}

// Edit is intentionally not implemented in the first profile: partial edits
// over a shell channel cannot be made idempotent without a file API, and the
// engine must not pretend they are.
func (b *Backend) Edit(ctx context.Context, r *filesystem.EditRequest) error {
	return invalid("sandbox edit is not supported; write the full file content")
}

func (b *Backend) LsInfo(ctx context.Context, r *filesystem.LsInfoRequest) ([]filesystem.FileInfo, error) {
	p, err := b.resolve(r.Path)
	if err != nil {
		return nil, err
	}
	script := "cd " + shellQuote(p) + " && for f in * .*; do [ \"$f\" = \".\" ] || [ \"$f\" = \"..\" ] || " +
		"{ [ -d \"$f\" ] && d=d || d=f; printf '%s\\t%s\\n' \"$d\" \"$f\"; }; done"
	op, err := b.executeScript(ctx, "ls", script)
	if err != nil {
		return nil, err
	}
	stdout, exitCode := parseExecOutput(op.Output)
	if op.ExitCode != nil {
		exitCode = *op.ExitCode
	}
	if op.Status == sdk.SandboxOpFailed || exitCode != 0 {
		return nil, fmt.Errorf("ls %s failed with exit code %d: %s", p, exitCode, stdout)
	}
	var out []filesystem.FileInfo
	for _, line := range strings.Split(stdout, "\n") {
		kind, name, ok := strings.Cut(line, "\t")
		if !ok || name == "" {
			continue
		}
		out = append(out, filesystem.FileInfo{Path: path.Join(p, name), IsDir: kind == "d"})
	}
	return out, nil
}

func (b *Backend) GlobInfo(ctx context.Context, r *filesystem.GlobInfoRequest) ([]filesystem.FileInfo, error) {
	if r == nil || !validSearchGlob(r.Pattern) {
		return nil, invalid("glob requires a valid relative pattern without '..' segments")
	}
	return search[filesystem.FileInfo](ctx, b, "glob", searchRequest{Path: r.Path, Glob: r.Pattern})
}

func (b *Backend) GrepRaw(ctx context.Context, r *filesystem.GrepRequest) ([]filesystem.GrepMatch, error) {
	if r == nil || r.Pattern == "" || strings.ContainsRune(r.Pattern, 0) {
		return nil, invalid("grep requires a non-empty pattern without NUL bytes")
	}
	if r.Glob != "" && (!validSearchGlob(r.Glob) || strings.HasPrefix(r.Glob, "!")) {
		return nil, invalid("grep requires a valid relative glob without negation or '..' segments")
	}
	fileType := strings.TrimPrefix(r.FileType, ".")
	if r.FileType != "" && !searchFileType.MatchString(fileType) {
		return nil, invalid("invalid grep file type")
	}
	return search[filesystem.GrepMatch](ctx, b, "grep", searchRequest{
		Path:       r.Path,
		Pattern:    r.Pattern,
		Glob:       r.Glob,
		Suffix:     searchSuffix(fileType),
		IgnoreCase: r.CaseInsensitive,
		Multiline:  r.EnableMultiline,
		Before:     max(0, r.BeforeLines),
		After:      max(0, r.AfterLines),
	})
}

// Ready reports whether the acquired sandbox is still active.
func (b *Backend) Ready(ctx context.Context) error {
	b.mu.Lock()
	sandboxID := b.sandboxID
	released := b.released || b.detached
	b.mu.Unlock()
	if released || sandboxID == "" {
		return errors.New("sandbox environment is not active")
	}
	view, err := b.client.Get(ctx, sandboxID)
	if err != nil {
		return err
	}
	if view.Sandbox == nil || view.Sandbox.Status != sdk.SandboxStatusActive {
		return fmt.Errorf("sandbox %s is not active", sandboxID)
	}
	return nil
}

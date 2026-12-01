package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path"
	"strings"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/browserpolicy"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	serrors "github.com/FlyTOmeLight/server-go/errors"
)

// BrowserAction dispatches a browser operation fenced by the current lease.
func (b *Backend) BrowserAction(
	ctx context.Context, action string, params json.RawMessage, timeoutSeconds int,
) (*browserpolicy.Receipt, error) {
	b.mu.Lock()
	if b.evaluationOnly || !b.cfg.BrowserEnabled {
		b.mu.Unlock()
		return nil, errors.New("sandbox environment cannot dispatch browser tools")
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
	request := &sdk.BrowserActionRequest{
		ID:             sandboxID,
		LeaseID:        leaseID,
		Generation:     generation,
		RequestKey:     "browser:" + action + ":" + key,
		Action:         action,
		Params:         params,
		TimeoutSeconds: timeoutSeconds,
	}
	res, dispatchErr := b.client.BrowserAction(ctx, request)
	var opID string
	var op *sdk.SandboxOperation
	var receipt *browserpolicy.Receipt
	var reconcile bool
	if res != nil {
		op, receipt = res.Operation, &res.Receipt
		opID = res.OperationID
		if opID == "" && op != nil {
			opID = op.ID
		}
		reconcile = (dispatchErr != nil && opID != "") || res.Status == sdk.SandboxOpUnknown ||
			(op != nil && op.Status == sdk.SandboxOpUnknown)
	}
	if reconcile {
		if opID == "" {
			return nil, &OutcomeUnknown{Err: dispatchErr}
		}
		recovered, err := b.client.GetOperation(
			ctx,
			&sdk.GetSandboxOperationRequest{ID: sandboxID, OperationID: opID},
		)
		if err != nil {
			return nil, &OutcomeUnknown{OperationID: opID, Err: errors.Join(dispatchErr, err)}
		}
		op, receipt = recovered, nil
	} else if dispatchErr != nil {
		var responseErr *serrors.Error
		if errors.As(dispatchErr, &responseErr) && responseErr.Status >= http.StatusBadRequest &&
			responseErr.Status < http.StatusInternalServerError {
			return nil, dispatchErr
		}
		// A transport failure can hide both the receipt and operation ID.
		return nil, &OutcomeUnknown{OperationID: opID, Err: dispatchErr}
	}
	receipt, err := verifyBrowserOperation(op, receipt, opID, request)
	if err != nil {
		return nil, &OutcomeUnknown{OperationID: opID, Err: errors.Join(dispatchErr, err)}
	}
	return receipt, nil
}

func verifyBrowserOperation(
	op *sdk.SandboxOperation,
	receipt *browserpolicy.Receipt,
	expectedOpID string,
	request *sdk.BrowserActionRequest,
) (*browserpolicy.Receipt, error) {
	if op == nil || op.ID == "" || (expectedOpID != "" && op.ID != expectedOpID) ||
		op.SandboxID != request.ID || request.LeaseID == "" || op.LeaseID != request.LeaseID ||
		op.RequestKey != request.RequestKey || op.Kind != "browser:"+request.Action {
		return nil, errors.New("invalid sandbox browser operation identity")
	}
	// Recovery reads the persisted receipt from the operation output.
	if receipt == nil {
		receipt = new(browserpolicy.Receipt)
		if err := json.Unmarshal([]byte(op.Output), receipt); err != nil {
			return nil, err
		}
	}
	if receipt.BrowserSessionID != "" {
		switch op.Status {
		case sdk.SandboxOpSucceeded:
			if receipt.Error == "" &&
				(request.Action != "screenshot" || validScreenshotArtifact(op.ID, receipt.Artifact)) {
				return receipt, nil
			}
		case sdk.SandboxOpFailed:
			if receipt.Error != "" {
				return receipt, nil
			}
		}
	}
	return nil, errors.New("invalid sandbox browser operation status or receipt")
}

func validScreenshotArtifact(operationID string, artifact *browserpolicy.Artifact) bool {
	if artifact == nil || artifact.SizeBytes <= 0 || operationID == "" ||
		strings.ContainsAny(operationID, "/\\\x00") {
		return false
	}
	wantName := "screenshot-" + operationID + ".png"
	if artifact.Path != "/workspace/.browser-screenshots/"+wantName {
		return false
	}
	if artifact.RelativePath != "" && artifact.RelativePath != ".browser-screenshots/"+wantName {
		return false
	}
	if artifact.DisplayPath != "" {
		if strings.ContainsAny(artifact.DisplayPath, "\x00\\") ||
			path.Clean(artifact.DisplayPath) != artifact.DisplayPath ||
			path.Base(artifact.DisplayPath) != wantName {
			return false
		}
	}
	return true
}

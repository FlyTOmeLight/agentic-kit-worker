package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"time"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/SalvioniDigitalSolutions/gopdf"
	"golang.org/x/sync/semaphore"
)

const (
	pdfNativePageLimit       = 32
	pdfValidateTimeout       = 10 * time.Second
	pdfValidateMaxHeapBytes  = 96 << 20
	pdfValidateMaxSysBytes   = 192 << 20
	pdfValidateMaxStdoutSize = 4 << 10
	pdfValidateConcurrency   = 2

	// InternalValidatePDFFlag instructs cmd/worker to run as a disposable
	// memory- and time-bounded PDF validation helper and exit immediately.
	InternalValidatePDFFlag = "--internal-validate-pdf"
)

var pdfValidateSem = semaphore.NewWeighted(pdfValidateConcurrency)

// PDFValidator validates PDF structure, encryption, repair state, and page count
// within enforceable resource limits.
type PDFValidator interface {
	ValidatePDF(ctx context.Context, data []byte) (int, error)
}

type pdfValidationOutput struct {
	Pages int    `json:"pages,omitempty"`
	Error string `json:"error,omitempty"`
}

// ValidatePDFDirect performs strict gopdf validation on already-bounded PDF bytes.
// Production callers should invoke it via SubprocessPDFValidator so memory and
// CPU limits are enforced at the OS process boundary.
func ValidatePDFDirect(data []byte) (int, error) {
	if len(data) == 0 || int64(len(data)) > contextbuilder.MaxDirectPDFBytes {
		return 0, newInvalidAttachmentError("PDF attachment exceeds size limit")
	}
	if !bytes.HasPrefix(data, []byte("%PDF-")) {
		return 0, newInvalidAttachmentError("attachment is not a valid PDF document")
	}
	reader, err := gopdf.NewReader(data)
	if errors.Is(err, gopdf.ErrPasswordRequired) || (err == nil && reader.IsEncrypted()) {
		return 0, newInvalidAttachmentError("encrypted PDF attachments are not supported")
	}
	if err != nil || reader.Repaired() {
		return 0, newInvalidAttachmentError("PDF attachment is malformed or requires repair")
	}
	pages := reader.NumPages()
	if pages < 1 || pages > pdfNativePageLimit {
		return 0, newInvalidAttachmentError(
			fmt.Sprintf("PDF attachment page count must be between 1 and %d", pdfNativePageLimit),
		)
	}
	return pages, nil
}

// RunPDFValidatorProcess executes the isolated child helper entrypoint.
// It enforces a hard heap/sys memory watchdog inside the child process and reads
// at most MaxDirectPDFBytes+1 bytes from stdin before validating with gopdf.
func RunPDFValidatorProcess(stdin io.Reader, stdout io.Writer) int {
	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-stopWatchdog:
				return
			case <-ticker.C:
				runtime.ReadMemStats(&ms)
				if ms.HeapAlloc > pdfValidateMaxHeapBytes || ms.Sys > pdfValidateMaxSysBytes {
					os.Exit(137)
				}
			}
		}
	}()

	data, err := io.ReadAll(io.LimitReader(stdin, contextbuilder.MaxDirectPDFBytes+1))
	if err != nil {
		_ = json.NewEncoder(stdout).Encode(pdfValidationOutput{Error: "failed to read PDF input"})
		return 2
	}
	pages, err := ValidatePDFDirect(data)
	if err != nil {
		_ = json.NewEncoder(stdout).Encode(pdfValidationOutput{Error: err.Error()})
		return 2
	}
	_ = json.NewEncoder(stdout).Encode(pdfValidationOutput{Pages: pages})
	return 0
}

// SubprocessPDFValidator isolates gopdf parsing inside a clean-env child process
// with bounded concurrency, wall-clock SIGKILL timeout, GOMEMLIMIT, and a hard
// child heap watchdog.
type SubprocessPDFValidator struct {
	Executable string
	Args       []string
	Timeout    time.Duration
}

func NewSubprocessPDFValidator() *SubprocessPDFValidator {
	return &SubprocessPDFValidator{
		Args:    []string{InternalValidatePDFFlag},
		Timeout: pdfValidateTimeout,
	}
}

func (v *SubprocessPDFValidator) ValidatePDF(ctx context.Context, data []byte) (int, error) {
	if len(data) == 0 || int64(len(data)) > contextbuilder.MaxDirectPDFBytes {
		return 0, newInvalidAttachmentError("PDF attachment exceeds size limit")
	}
	if !bytes.HasPrefix(data, []byte("%PDF-")) {
		return 0, newInvalidAttachmentError("attachment is not a valid PDF document")
	}
	if err := pdfValidateSem.Acquire(ctx, 1); err != nil {
		return 0, err
	}
	defer pdfValidateSem.Release(1)

	exe := v.Executable
	if exe == "" {
		var err error
		exe, err = os.Executable()
		if err != nil || exe == "" {
			return 0, newUnavailableAttachmentError("PDF validator executable unavailable")
		}
	}
	timeout := v.Timeout
	if timeout <= 0 {
		timeout = pdfValidateTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, exe, v.Args...)
	// Never inherit worker secrets (DB DSN, ControlPlane token, model API keys).
	cmd.Env = []string{
		"GOMEMLIMIT=96MiB",
		"GOGC=25",
		"GOMAXPROCS=1",
	}
	cmd.Stdin = bytes.NewReader(data)
	cmd.WaitDelay = 500 * time.Millisecond
	var out bytes.Buffer
	cmd.Stdout = &limitedWriter{w: &out, remaining: pdfValidateMaxStdoutSize}
	cmd.Stderr = io.Discard

	err := cmd.Run()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err != nil {
		if runCtx.Err() != nil {
			return 0, newInvalidAttachmentError("PDF validation exceeded resource or time limit")
		}
		var parsed pdfValidationOutput
		if json.Unmarshal(out.Bytes(), &parsed) == nil && parsed.Error != "" {
			return 0, newInvalidAttachmentError(parsed.Error)
		}
		return 0, newInvalidAttachmentError("PDF attachment failed validation or exceeded memory limit")
	}
	var parsed pdfValidationOutput
	if err := json.Unmarshal(
		out.Bytes(),
		&parsed,
	); err != nil || parsed.Pages < 1 ||
		parsed.Pages > pdfNativePageLimit {
		return 0, newInvalidAttachmentError("PDF validation returned invalid page count")
	}
	return parsed.Pages, nil
}

type limitedWriter struct {
	w         io.Writer
	remaining int64
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if l.remaining <= 0 {
		return len(p), nil
	}
	n := int64(len(p))
	if n > l.remaining {
		p = p[:l.remaining]
	}
	written, err := l.w.Write(p)
	l.remaining -= int64(written)
	if err != nil {
		return written, err
	}
	return int(n), nil
}

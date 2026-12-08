package main

import (
	"bytes"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/SalvioniDigitalSolutions/gopdf"

	"github.com/FlyTOmeLight/agentic-kit-worker/internal/engine"
)

func TestInternalValidatePDFSubprocess(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "worker-test-bin")
	build := exec.CommandContext(t.Context(), "go", "build", "-tags=nomsgpack", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build worker binary: %v\n%s", err, out)
	}

	makePDF := func(pages int, encrypt bool) []byte {
		doc := gopdf.New()
		for range pages {
			doc.AddPage()
		}
		if encrypt {
			doc.Encrypt("", "owner", gopdf.AllowPrint, gopdf.AES128)
		}
		var buf bytes.Buffer
		if _, err := doc.WriteTo(&buf); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}

	validator := &engine.SubprocessPDFValidator{
		Executable: bin,
		Args:       []string{engine.InternalValidatePDFFlag},
		Timeout:    10 * time.Second,
	}

	pages, err := validator.ValidatePDF(t.Context(), makePDF(3, false))
	if err != nil || pages != 3 {
		t.Fatalf("valid 3-page PDF = (%d, %v), want (3, nil)", pages, err)
	}
	if _, err := validator.ValidatePDF(t.Context(), makePDF(33, false)); err == nil {
		t.Fatal("expected 33-page PDF to be rejected")
	}
	if _, err := validator.ValidatePDF(t.Context(), makePDF(1, true)); err == nil {
		t.Fatal("expected encrypted PDF to be rejected")
	}
}

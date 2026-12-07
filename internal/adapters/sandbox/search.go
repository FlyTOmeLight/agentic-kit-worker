package sandbox

import (
	"bytes"
	"compress/zlib"
	"context"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/bmatcuk/doublestar/v4"
)

//go:embed search.py
var searchRunner string

// Compress the static runner once to leave room for paths and patterns in the
// Guard envelope. The source stays readable and Python needs only its stdlib.
var searchLauncher = sync.OnceValues(func() (string, error) {
	var packed bytes.Buffer
	writer := zlib.NewWriter(&packed)
	if _, err := writer.Write([]byte(searchRunner)); err != nil {
		return "", err
	}
	if err := writer.Close(); err != nil {
		return "", err
	}
	return `import base64,zlib;exec(zlib.decompress(base64.b64decode("` +
		base64.StdEncoding.EncodeToString(packed.Bytes()) + `")))`, nil
})

var searchFileType = regexp.MustCompile(`^[a-zA-Z0-9_+#.-]+$`)

type searchRequest struct {
	Workspace  string
	Path       string
	Pattern    string `json:",omitempty"`
	Glob       string `json:",omitempty"`
	Suffix     string `json:",omitempty"`
	IgnoreCase bool   `json:",omitempty"`
	Multiline  bool   `json:",omitempty"`
	Before     int    `json:",omitempty"`
	After      int    `json:",omitempty"`
}

func searchSuffix(fileType string) string {
	if fileType == "" {
		return ""
	}
	extension := strings.ToLower(fileType)
	aliases := map[string]string{
		"rust": "rs", "python": "py", "javascript": "js", "typescript": "ts",
		"markdown": "md", "kotlin": "kt", "ruby": "rb", "csharp": "cs",
	}
	if alias, ok := aliases[extension]; ok {
		extension = alias
	}
	return "." + extension
}

func validSearchGlob(pattern string) bool {
	return pattern != "" && !strings.HasPrefix(pattern, "/") && !strings.ContainsRune(pattern, 0) &&
		!slices.Contains(strings.Split(pattern, "/"), "..") && doublestar.ValidatePattern(pattern)
}

func search[T any](ctx context.Context, b *Backend, kind string, req searchRequest) ([]T, error) {
	if strings.ContainsRune(req.Path, 0) {
		return nil, invalid("search path must not contain NUL bytes")
	}
	resolved, err := b.resolve(req.Path)
	if err != nil {
		return nil, err
	}
	req.Workspace, req.Path = b.cfg.Workspace, resolved
	script, err := searchScript(req)
	if err != nil {
		return nil, err
	}
	op, err := b.executeScript(ctx, kind, script)
	if err != nil {
		return nil, err
	}
	stdout, _ := parseExecOutput(op.Output)
	switch code := *op.ExitCode; code {
	case 0:
		var result []T
		if err := json.Unmarshal([]byte(stdout), &result); err != nil {
			return nil, fmt.Errorf("decode sandbox %s results: %w", kind, err)
		}
		if result == nil {
			return nil, fmt.Errorf("sandbox %s results must be a JSON array", kind)
		}
		return result, nil
	case 2:
		message, _, _ := strings.Cut(strings.TrimSpace(stdout), "\n")
		if message == "" {
			message = "invalid sandbox search request"
		}
		return nil, invalid(message)
	default:
		return nil, fmt.Errorf("sandbox %s search failed with exit code %d", kind, code)
	}
}

func searchScript(req searchRequest) (string, error) {
	payload, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	launcher, err := searchLauncher()
	if err != nil {
		return "", err
	}
	script := "exec python3 -I -c " + shellQuote(launcher) + " " +
		shellQuote(base64.StdEncoding.EncodeToString(payload))
	// The Guard limits the full command JSON to 16 KiB. Leave room for
	// the lease, generation and operation ID after counting JSON escapes.
	encoded, err := json.Marshal(script)
	if err != nil {
		return "", err
	}
	if len(encoded) >= 14*1024 {
		return "", invalid("search request is too large. Shorten the pattern or path.")
	}
	return script, nil
}

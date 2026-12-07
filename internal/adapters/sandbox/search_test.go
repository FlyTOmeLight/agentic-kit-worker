package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	"github.com/cloudwego/eino/adk/filesystem"
)

type searchExecFunc func(context.Context, *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error)

type searchClient struct {
	sdk.SandboxAPI
	run searchExecFunc
}

func (c searchClient) Exec(ctx context.Context, req *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
	return c.run(ctx, req)
}

func searchBackend(workspace string, run searchExecFunc) *Backend {
	return &Backend{
		cfg: Config{Workspace: workspace}, sandboxID: "sandbox", leaseID: "lease", generation: 7,
		client: searchClient{run: run},
	}
}

func searchReceipt(out string, code int) *sdk.SandboxOperation {
	status := sdk.SandboxOpSucceeded
	if code != 0 {
		status = sdk.SandboxOpFailed
	}
	return &sdk.SandboxOperation{ID: "op", Status: status, Output: execdStream(out, code), ExitCode: &code}
}

func assertSearchInput(t *testing.T, err error, want string) {
	t.Helper()
	var input *InputError
	if !errors.As(err, &input) || !input.Correctable() || !strings.Contains(input.Error(), want) {
		t.Fatalf("error = %v, want correctable input error containing %q", err, want)
	}
}

func runSearchShell(t *testing.T, ctx context.Context, script string, env ...string) (*sdk.SandboxOperation, error) {
	t.Helper()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", script)
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.Output()
	if err == nil {
		return searchReceipt(string(out), 0), nil
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return nil, err
	}
	if len(exit.Stderr) != 0 {
		t.Logf("search stderr: %s", exit.Stderr)
	}
	return searchReceipt(string(out), exit.ExitCode()), nil
}

func TestSearchEngines(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	rg, err := exec.LookPath("rg")
	rgLookupErr := err
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for p, content := range map[string]string{
		".hidden.txt": "needle\n", ".gitignore": "ignored.txt\n", ".ignore": "ignored-by-ignore.txt\n",
		"ignored.txt": "needle\n", "ignored-by-ignore.txt": "needle\n",
		"with 'space\nline.txt": "needle\n", "top.txt": "before\nNeedle\nmiddle\nneedle\nafter\n",
		"dir/direct.txt": "needle\n", "dir/nest/deep.txt": "start\nend\n",
		"dir/nest/upper.TXT": "needle\n", "dir/nest/file.py": "needle\n",
		"dir/nest/file.RS": "needle\n", "dir/nest/only.js": "needle\n",
		"dir/nest/binary.txt": "needle\n\x00\nneedle\n", "dir/big.log": strings.Repeat("needle", 80000),
		"dense.log":               strings.Repeat("a", 8192) + "\n",
		"many-matches.log":        strings.Repeat("a", 80000),
		"context.log":             "needle\n" + strings.Repeat("x", 384*1024) + "\n",
		"late-nul/binary":         "before\nsecond\nneedle\n" + strings.Repeat("x", 9001-len("before\nsecond\nneedle\n")) + "\x00\n",
		"multi/split.txt":         "before\r\nstart\r\nend\nadjacent\nseparator\nstart\nend",
		"multi/imports.txt":       strings.Repeat("import foo; import bar\n", 9),
		"dialect/input.txt":       "1\na\n[[:digit:]]\n",
		"intersection/search.go":  "needle\n",
		"intersection/skipped.py": "needle\n",
	} {
		writeSearchFile(t, workspace, p, content)
	}
	if err := os.WriteFile(
		filepath.Join(workspace, "bad-\xff.txt"),
		[]byte("needle\n"),
		0o600,
	); err != nil &&
		!errors.Is(err, syscall.EILSEQ) {
		t.Fatal(err)
	}
	oversize, err := os.Create(filepath.Join(workspace, "dir/nest/oversize.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = oversize.WriteString("needle\n"); err != nil {
		t.Fatal(err)
	}
	if err = oversize.Truncate(50*1024*1024 + 1); err != nil {
		t.Fatal(err)
	}
	if err = oversize.Close(); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	writeSearchFile(t, outside, "secret.txt", "needle\n")
	writeSearchFile(t, outside, "sub/secret.txt", "needle\n")
	for _, name := range []string{"search.go", "skipped.py"} {
		unreadable := filepath.Join(workspace, "intersection", name)
		if err := os.Chmod(unreadable, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(unreadable, 0o600) })
	}
	for name, target := range map[string]string{
		"link": outside, "link.txt": filepath.Join(outside, "secret.txt"),
		"internal":     filepath.Join(workspace, "dir"),
		"internal.txt": filepath.Join(workspace, "top.txt"),
	} {
		if err := os.Symlink(target, filepath.Join(workspace, name)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 201 {
		content := "needle\n"
		if i >= 129 {
			content += "batch tail\n"
		}
		writeSearchFile(t, workspace, fmt.Sprintf("limit/%03d.txt", i), content)
	}

	for _, engine := range []string{"ripgrep", "python"} {
		t.Run(engine, func(t *testing.T) {
			bin := t.TempDir()
			binaries := map[string]string{"python3": python}
			if engine == "ripgrep" {
				if rgLookupErr != nil {
					t.Skipf("ripgrep unavailable: %v", rgLookupErr)
				}
				binaries["rg"] = rg
			}
			for name, executable := range binaries {
				if err := os.Symlink(executable, filepath.Join(bin, name)); err != nil {
					t.Fatal(err)
				}
			}
			run := func(ctx context.Context, req *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
				if req.ID != "sandbox" || req.LeaseID != "lease" || req.Generation != 7 ||
					(req.RequestKey != "glob:run:search" && req.RequestKey != "grep:run:search") {
					t.Errorf(
						"wrong sandbox request identity: %s %s %d %s",
						req.ID,
						req.LeaseID,
						req.Generation,
						req.RequestKey,
					)
				}
				return runSearchShell(t, ctx, req.Script, "PATH="+bin)
			}
			b := searchBackend(workspace, run)
			ctx := WithOperationID(t.Context(), "run:search")
			fileBinding := searchBackend(filepath.Join(workspace, "top.txt"), run)
			_, err := fileBinding.GrepRaw(ctx, &filesystem.GrepRequest{Pattern: "needle"})
			assertSearchInput(t, err, "invalid search workspace")
			for _, binding := range []string{"link", "link/sub"} {
				t.Run("workspace via symlink/"+binding, func(t *testing.T) {
					linked := searchBackend(filepath.Join(workspace, binding), run)
					_, err := linked.GlobInfo(ctx, &filesystem.GlobInfoRequest{Pattern: "*.txt"})
					assertSearchInput(t, err, "must not use symbolic links")
					_, err = linked.GrepRaw(
						ctx,
						&filesystem.GrepRequest{Pattern: "needle", Path: "secret.txt"},
					)
					assertSearchInput(t, err, "must not use symbolic links")
				})
			}
			for _, tc := range []struct {
				pattern string
				path    string
				want    []string
				count   int
			}{
				{pattern: "*.txt", want: []string{".hidden.txt", "ignored-by-ignore.txt", "ignored.txt", "top.txt", "with 'space\nline.txt"}},
				{pattern: "**.txt", want: []string{".hidden.txt", "ignored-by-ignore.txt", "ignored.txt", "top.txt", "with 'space\nline.txt"}},
				{pattern: "dir/**/*.txt", want: []string{"dir/direct.txt", "dir/nest/binary.txt", "dir/nest/deep.txt", "dir/nest/oversize.txt"}},
				{path: "dir", pattern: "**/d[ei][er]?.txt", want: []string{"nest/deep.txt"}},
				{pattern: "{top,ignored}.txt", want: []string{"ignored.txt", "top.txt"}},
				{pattern: "*.missing", want: []string{}},
				{path: "limit", pattern: "*.txt", count: 200},
			} {
				t.Run("glob/"+tc.path+"/"+tc.pattern, func(t *testing.T) {
					got, err := b.GlobInfo(
						ctx,
						&filesystem.GlobInfoRequest{Path: tc.path, Pattern: tc.pattern},
					)
					if err != nil || got == nil {
						t.Fatalf("glob = %v, %v", got, err)
					}
					paths := make([]string, 0, len(got))
					for _, info := range got {
						relative, err := filepath.Rel(
							filepath.Join(workspace, tc.path),
							info.Path,
						)
						if err != nil || info.IsDir ||
							!strings.HasPrefix(info.Path, workspace+"/") {
							t.Fatalf("unexpected glob info %+v, %v", info, err)
						}
						paths = append(paths, relative)
					}
					if tc.count != 0 {
						if len(paths) != tc.count || paths[0] != "000.txt" ||
							paths[tc.count-1] != "199.txt" ||
							!slices.IsSorted(paths) {
							t.Fatalf("glob limit/order: %v", paths)
						}
					} else if !slices.Equal(paths, tc.want) {
						t.Fatalf("glob paths = %q, want %q", paths, tc.want)
					}
				})
			}

			grepCases := []struct {
				name string
				req  filesystem.GrepRequest
				want []filesystem.GrepMatch
			}{
				{name: "context overlaps", req: filesystem.GrepRequest{
					Pattern:         "needle",
					Path:            "top.txt",
					CaseInsensitive: true,
					BeforeLines:     1,
					AfterLines:      1,
				}, want: []filesystem.GrepMatch{
					{Line: 2, Content: "before\nNeedle\nmiddle"},
					{Line: 4, Content: "middle\nneedle\nafter"},
				}},
				{name: "multiline", req: filesystem.GrepRequest{
					Pattern:         "^START.*end$",
					Path:            "dir",
					EnableMultiline: true,
					CaseInsensitive: true,
				}, want: []filesystem.GrepMatch{
					{Path: "nest/deep.txt", Line: 1, Content: "start"},
					{Path: "nest/deep.txt", Line: 2, Content: "end"},
				}},
				{name: "multiline paths offsets and context", req: filesystem.GrepRequest{
					Pattern:         "start\\r?\\nend|adjacent",
					Path:            "multi",
					EnableMultiline: true,
					BeforeLines:     1,
				}, want: []filesystem.GrepMatch{
					{Path: "split.txt", Line: 2, Content: "before\nstart"},
					{Path: "split.txt", Line: 3, Content: "start\nend"},
					{Path: "split.txt", Line: 4, Content: "end\nadjacent"},
					{Path: "split.txt", Line: 6, Content: "separator\nstart"},
					{Path: "split.txt", Line: 7, Content: "start\nend"},
				}},
				{name: "nul after 8192 in directory", req: filesystem.GrepRequest{
					Pattern: "needle", Path: "late-nul",
				}, want: []filesystem.GrepMatch{}},
				{name: "nul after 8192 on stdin", req: filesystem.GrepRequest{
					Pattern: "needle", Path: "late-nul/binary",
				}, want: []filesystem.GrepMatch{}},
				{name: "glob excludes unreadable suffix match", req: filesystem.GrepRequest{
					Pattern: "needle", Path: "intersection", Glob: "search.go", FileType: "py",
				}, want: []filesystem.GrepMatch{}},
				{name: "suffix excludes unreadable glob match", req: filesystem.GrepRequest{
					Pattern: "needle", Path: "intersection", Glob: "skipped.py", FileType: "go",
				}, want: []filesystem.GrepMatch{}},
				{name: "newline in grep path", req: filesystem.GrepRequest{
					Pattern: "needle", Glob: "with *",
				}, want: []filesystem.GrepMatch{{Path: "with 'space\nline.txt", Line: 1, Content: "needle"}}},
				{name: "escaped POSIX syntax stays literal", req: filesystem.GrepRequest{
					Pattern: `\[\[:digit:\]\]`, Path: "dialect/input.txt",
				}, want: []filesystem.GrepMatch{{Line: 3, Content: "[[:digit:]]"}}},
				{name: "recursive basename glob", req: filesystem.GrepRequest{
					Pattern: "needle", Path: "dir", Glob: "*.{txt,js}",
				}, want: []filesystem.GrepMatch{
					{Path: "direct.txt", Line: 1, Content: "needle"},
					{Path: "nest/only.js", Line: 1, Content: "needle"},
				}},
				{name: "anchored glob and suffix intersection", req: filesystem.GrepRequest{
					Pattern: "needle", Glob: "dir/**/*.txt", FileType: ".txt",
				}, want: []filesystem.GrepMatch{{Path: "dir/direct.txt", Line: 1, Content: "needle"}}},
				{
					name: "case-insensitive extension and unrelated oversized output",
					req: filesystem.GrepRequest{
						Pattern: "needle", Path: "dir", FileType: ".txt", Glob: "*",
					},
					want: []filesystem.GrepMatch{
						{Path: "direct.txt", Line: 1, Content: "needle"},
						{Path: "nest/upper.TXT", Line: 1, Content: "needle"},
					},
				},
				{name: "rust alias", req: filesystem.GrepRequest{
					Pattern: "needle", Path: "dir", FileType: "rust",
				}, want: []filesystem.GrepMatch{{Path: "nest/file.RS", Line: 1, Content: "needle"}}},
				{name: "py extension", req: filesystem.GrepRequest{
					Pattern: "needle", Path: "dir", FileType: "py",
				}, want: []filesystem.GrepMatch{{Path: "nest/file.py", Line: 1, Content: "needle"}}},
				{name: "explicit match", req: filesystem.GrepRequest{
					Pattern:     "needle",
					Path:        "top.txt",
					Glob:        "*.txt",
					FileType:    "txt",
					BeforeLines: -1,
					AfterLines:  -1,
				}, want: []filesystem.GrepMatch{{Path: "", Line: 4, Content: "needle"}}},
				{
					name: "explicit glob excludes",
					req:  filesystem.GrepRequest{Pattern: "needle", Path: "top.txt", Glob: "*.go"},
					want: []filesystem.GrepMatch{},
				},
				{
					name: "explicit suffix excludes",
					req: filesystem.GrepRequest{
						Pattern:  "needle",
						Path:     "top.txt",
						FileType: "go",
					},
					want: []filesystem.GrepMatch{},
				},
				{
					name: "no matches",
					req:  filesystem.GrepRequest{Pattern: "unmatched", Path: "top.txt"},
					want: []filesystem.GrepMatch{},
				},
				{
					name: "symlinks are skipped",
					req:  filesystem.GrepRequest{Pattern: "needle", Glob: "link*"},
					want: []filesystem.GrepMatch{},
				},
				{name: "dense match in directory", req: filesystem.GrepRequest{
					Pattern: "a", Glob: "dense.log",
				}, want: []filesystem.GrepMatch{{Path: "dense.log", Line: 1, Content: strings.Repeat("a", 8192)}}},
				{name: "long dense line on stdin", req: filesystem.GrepRequest{
					Pattern: "a", Path: "many-matches.log",
				}, want: []filesystem.GrepMatch{{Line: 1, Content: strings.Repeat("a", 80000)}}},
			}
			for _, tc := range []struct {
				pattern string
				line    int
				content string
			}{
				{pattern: `[[:digit:]]`, line: 1, content: "1"},
				{pattern: `[a[:digit:]]`, line: 1, content: "1"},
				{pattern: `\p{L}`, line: 2, content: "a"},
			} {
				t.Run("regex dialect/"+tc.pattern, func(t *testing.T) {
					got, err := b.GrepRaw(
						ctx,
						&filesystem.GrepRequest{Path: "dialect/input.txt", Pattern: tc.pattern},
					)
					if engine == "python" {
						assertSearchInput(
							t,
							err,
							"grep pattern uses regex syntax that requires ripgrep in the sandbox image",
						)
					} else if err != nil || len(got) == 0 || got[0].Line != tc.line || got[0].Content != tc.content {
						t.Fatalf("ripgrep results = %v, %v", got, err)
					}
				})
			}
			for _, tc := range grepCases {
				t.Run("grep/"+tc.name, func(t *testing.T) {
					got, err := b.GrepRaw(ctx, &tc.req)
					want := slices.Clone(tc.want)
					for i := range want {
						want[i].Path = filepath.Join(workspace, tc.req.Path, want[i].Path)
					}
					if err != nil || !reflect.DeepEqual(got, want) {
						t.Fatalf("grep = %+v, %v, want %+v", got, err, want)
					}
				})
			}
			for _, pattern := range []string{"^import", "import"} {
				matches, err := b.GrepRaw(
					ctx,
					&filesystem.GrepRequest{
						Path:            "multi/imports.txt",
						Pattern:         pattern,
						EnableMultiline: true,
					},
				)
				if err != nil || len(matches) != 9 {
					t.Fatalf(
						"multiline %q returned %d physical lines, want 9: %v",
						pattern,
						len(matches),
						err,
					)
				}
				for i, match := range matches {
					if match.Line != i+1 || match.Content != "import foo; import bar" {
						t.Fatalf("multiline %q match %d = %+v", pattern, i, match)
					}
				}
			}
			tail, err := b.GrepRaw(
				ctx,
				&filesystem.GrepRequest{
					Path:     "limit",
					Pattern:  "batch tail",
					Glob:     "*.txt",
					FileType: "txt",
				},
			)
			if err != nil || len(tail) != 72 || !strings.HasSuffix(tail[0].Path, "/129.txt") ||
				!strings.HasSuffix(tail[71].Path, "/200.txt") {
				t.Fatalf("intersection across batches: %d matches, %v", len(tail), err)
			}
			matches, err := b.GrepRaw(ctx, &filesystem.GrepRequest{Path: "limit", Pattern: "needle"})
			if err != nil || len(matches) != 100 || !strings.HasSuffix(matches[0].Path, "/000.txt") ||
				!strings.HasSuffix(matches[99].Path, "/099.txt") {
				t.Fatalf("grep limit/order: %d matches, %v", len(matches), err)
			}
			_, err = b.GrepRaw(
				ctx,
				&filesystem.GrepRequest{Path: "context.log", Pattern: "needle", AfterLines: 1},
			)
			assertSearchInput(t, err, "output exceeds 384 KiB")
			for _, tc := range []struct {
				path, pattern, glob, fileType, want string
			}{
				{path: outside, pattern: ".", glob: "", fileType: "", want: "escapes the workspace"},
				{path: "link/secret.txt", pattern: ".", glob: "", fileType: "", want: "must not use symbolic links"},
				{path: "link.txt", pattern: ".", glob: "", fileType: "", want: "must not use symbolic links"},
				{path: "internal", pattern: ".", glob: "", fileType: "", want: "must not use symbolic links"},
				{path: "internal.txt", pattern: ".", glob: "", fileType: "", want: "must not use symbolic links"},
				{path: "missing", pattern: ".", glob: "", fileType: "", want: "existing file or directory"},
				{path: "dir/nest/oversize.txt", pattern: "needle", glob: "", fileType: "", want: "file exceeds 50 MiB"},
				{path: "dir/big.log", pattern: "needle", glob: "", fileType: "", want: "output exceeds 384 KiB"},
				{path: "top.txt", pattern: "[", glob: "*.go", fileType: "", want: "invalid grep regular expression"},
				{path: "top.txt", pattern: "[", glob: "", fileType: "go", want: "invalid grep regular expression"},
				{path: "dir", pattern: "[", glob: "", fileType: "", want: "invalid grep regular expression"},
				{path: "intersection", pattern: "[", glob: "skipped.py", fileType: "go", want: "invalid grep regular expression"},
			} {
				t.Run("grep input/"+tc.path+"/"+tc.want+"/"+tc.glob+tc.fileType, func(t *testing.T) {
					_, err := b.GrepRaw(ctx, &filesystem.GrepRequest{
						Path:     tc.path,
						Pattern:  tc.pattern,
						Glob:     tc.glob,
						FileType: tc.fileType,
					})
					assertSearchInput(t, err, tc.want)
				})
			}
			for p, want := range map[string]string{
				outside: "escapes the workspace", "link": "must not use symbolic links",
				"link.txt": "must not use symbolic links", "internal/nest": "must not use symbolic links",
				"top.txt": "existing directory", "missing": "existing directory",
			} {
				_, err := b.GlobInfo(ctx, &filesystem.GlobInfoRequest{Path: p, Pattern: "*"})
				assertSearchInput(t, err, want)
			}
		})
	}
}

func TestSearchKeepsOpenedDescriptors(t *testing.T) {
	rg, err := exec.LookPath("rg")
	if err != nil {
		t.Skipf("ripgrep unavailable: %v", err)
	}
	for _, tc := range []struct {
		name, path, replace string
		delayReplacement    bool
		want                int
	}{
		{name: "explicit file", path: "sub/notes.txt", replace: "sub/notes.txt", want: 1},
		{name: "search directory", path: "sub", replace: "sub", want: 1},
		{name: "descendant replaced before results are read", replace: "sub", delayReplacement: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			workspace := filepath.Join(root, "workspace")
			writeSearchFile(t, workspace, "sub/notes.txt", "needle original\n")
			writeSearchFile(t, root, "outside/notes.txt", "needle replacement\n")
			bin := t.TempDir()
			const swap = `mv "$SEARCH_TARGET" "$SEARCH_TARGET.saved" && ln -s "$SEARCH_REPLACEMENT" "$SEARCH_TARGET" || exit 70` + "\n"
			wrapper := "#!/bin/sh\n" + swap + `exec "$SEARCH_REAL_RG" "$@"`
			if tc.delayReplacement {
				wrapper = "#!/bin/sh\n" + `"$SEARCH_REAL_RG" "$@" > "$SEARCH_CAPTURE" || exit $?` + "\n" +
					swap + `exec cat "$SEARCH_CAPTURE"`
			}
			if err := os.WriteFile(filepath.Join(bin, "rg"), []byte(wrapper), 0o700); err != nil {
				t.Fatal(err)
			}
			replacement := filepath.Join(root, "outside")
			if tc.replace == "sub/notes.txt" {
				replacement = filepath.Join(replacement, "notes.txt")
			}
			b := searchBackend(
				workspace,
				func(ctx context.Context, req *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
					return runSearchShell(
						t,
						ctx,
						req.Script,
						"PATH="+bin+string(
							os.PathListSeparator,
						)+os.Getenv(
							"PATH",
						),
						"SEARCH_REAL_RG="+rg,
						"SEARCH_TARGET="+filepath.Join(
							workspace,
							tc.replace,
						),
						"SEARCH_REPLACEMENT="+replacement,
						"SEARCH_CAPTURE="+filepath.Join(root, "rg-output"),
					)
				},
			)
			ctx := WithOperationID(t.Context(), "run:search")
			got, err := b.GrepRaw(ctx, &filesystem.GrepRequest{Path: tc.path, Pattern: "needle"})
			if err != nil || len(got) != tc.want || (tc.want > 0 && got[0].Content != "needle original") {
				t.Fatalf("search after path replacement = %v, %v", got, err)
			}
			if st, err := os.Lstat(
				filepath.Join(workspace, tc.replace),
			); err != nil ||
				st.Mode()&os.ModeSymlink == 0 {
				t.Fatalf("test did not replace the path with a symlink: %v, %v", st, err)
			}
		})
	}
}

func TestSearchRipgrepUsesBoundedSnapshot(t *testing.T) {
	rg, err := exec.LookPath("rg")
	if err != nil {
		t.Skipf("ripgrep unavailable: %v", err)
	}
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writeSearchFile(t, workspace, "snapshot.txt", "needle original\n")
	bin := t.TempDir()
	const launcher = `#!/bin/sh
python3 -c 'import os; from pathlib import Path; p = Path(os.environ["SEARCH_FILE"]); f = p.open("r+b"); f.seek(50 * 1024 * 1024); f.write(b"\nneedle appended\n"); f.close()' || exit 70
exec "$SEARCH_REAL_RG" "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "rg"), []byte(launcher), 0o700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(workspace, "snapshot.txt")
	b := searchBackend(
		workspace,
		func(ctx context.Context, req *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
			return runSearchShell(
				t,
				ctx,
				req.Script,
				"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"SEARCH_FILE="+target,
				"SEARCH_REAL_RG="+rg,
			)
		},
	)
	ctx, cancel := context.WithTimeout(WithOperationID(t.Context(), "run:search"), 10*time.Second)
	defer cancel()
	matches, err := b.GrepRaw(ctx, &filesystem.GrepRequest{Path: "snapshot.txt", Pattern: "needle"})
	if err != nil ||
		!reflect.DeepEqual(
			matches,
			[]filesystem.GrepMatch{{Path: target, Line: 1, Content: "needle original"}},
		) {
		t.Fatalf("live file growth changed the snapshot matches: %v, %v", matches, err)
	}
	info, err := os.Stat(target)
	if err != nil || info.Size() <= 50*1024*1024 {
		t.Fatalf("fixture did not grow beyond 50 MiB: %v, %v", info, err)
	}

	// More than a pipe buffer of matching lines force the reader to stop before
	// the writer has sent the rest of the snapshot.
	writeSearchFile(
		t,
		workspace,
		"limit.txt",
		strings.Repeat("needle\n", 20_000)+strings.Repeat("padding\n", 1_000_000),
	)
	limit := searchBackend(
		workspace,
		func(ctx context.Context, req *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
			return runSearchShell(t, ctx, req.Script)
		},
	)
	matches, err = limit.GrepRaw(ctx, &filesystem.GrepRequest{Path: "limit.txt", Pattern: "needle"})
	if err != nil || len(matches) != 100 || matches[99].Line != 100 {
		t.Fatalf("early cutoff returned %d matches, %v", len(matches), err)
	}
}

func TestSearchPythonFileAndDirectoryBounds(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.Symlink(python, filepath.Join(bin, "python3")); err != nil {
		t.Fatal(err)
	}
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := searchBackend(
		workspace,
		func(ctx context.Context, req *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
			return runSearchShell(t, ctx, "ulimit -n 24 && "+req.Script, "PATH="+bin)
		},
	)
	ctx := WithOperationID(t.Context(), "run:search")

	t.Run("large UTF-8 file", func(t *testing.T) {
		file, err := os.Create(filepath.Join(workspace, "large.txt"))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if _, err := file.WriteString("before\n😀\nneedle\nend\n"); err != nil {
			t.Fatal(err)
		}
		megabyte := strings.Repeat(strings.Repeat("x", 8191)+"\n", 128)
		for range 48 {
			if _, err := file.WriteString(megabyte); err != nil {
				t.Fatal(err)
			}
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		name := file.Name()
		path := filepath.Base(name)
		for _, tc := range []struct {
			req  filesystem.GrepRequest
			want []filesystem.GrepMatch
		}{
			{
				req:  filesystem.GrepRequest{Path: path, Pattern: "^needle$", BeforeLines: 1, AfterLines: 1},
				want: []filesystem.GrepMatch{{Path: name, Line: 3, Content: "😀\nneedle\nend"}},
			},
			{
				req:  filesystem.GrepRequest{Path: path, Pattern: `^needle\nend$`, EnableMultiline: true},
				want: []filesystem.GrepMatch{{Path: name, Line: 3, Content: "needle"}, {Path: name, Line: 4, Content: "end"}},
			},
		} {
			got, err := b.GrepRaw(ctx, &tc.req)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("large file grep %q = %+v, %v, want %+v", tc.req.Pattern, got, err, tc.want)
			}
		}
		_, err = b.GrepRaw(ctx, &filesystem.GrepRequest{Path: path, Pattern: "😀", EnableMultiline: true})
		assertSearchInput(
			t,
			err,
			"multiline Unicode regex on large files requires ripgrep in the sandbox image",
		)
	})

	t.Run("depth exceeds descriptor limit", func(t *testing.T) {
		leaf := "deep/" + strings.Repeat("d/", 120) + "end.txt"
		writeSearchFile(t, workspace, leaf, "deep needle\n")
		path := filepath.Join(workspace, leaf)
		files, err := b.GlobInfo(ctx, &filesystem.GlobInfoRequest{Path: "deep", Pattern: "**/end.txt"})
		if err != nil || len(files) != 1 || files[0].Path != path {
			t.Fatalf("deep glob = %v, %v", files, err)
		}
		matches, err := b.GrepRaw(ctx, &filesystem.GrepRequest{Path: "deep", Pattern: "needle"})
		if err != nil ||
			!reflect.DeepEqual(
				matches,
				[]filesystem.GrepMatch{{Path: path, Line: 1, Content: "deep needle"}},
			) {
			t.Fatalf("deep grep = %v, %v", matches, err)
		}
	})
}

func writeSearchFile(t *testing.T, root, name, content string) {
	t.Helper()
	p := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestSearchPreflight(t *testing.T) {
	b := searchBackend("/workspace", func(context.Context, *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
		t.Fatal("input error reached sandbox")
		return nil, nil
	})
	for _, req := range []*filesystem.GlobInfoRequest{
		nil,
		{},
		{Pattern: "/absolute"},
		{Pattern: "dir/../*.txt"},
		{Pattern: "a\x00"},
		{Pattern: "["},
		{Pattern: "*", Path: "x\x00"},
		{Pattern: "*", Path: "../outside"},
	} {
		_, err := b.GlobInfo(t.Context(), req)
		assertSearchInput(t, err, "")
	}
	for _, req := range []*filesystem.GrepRequest{
		nil,
		{},
		{Pattern: "a\x00"},
		{Pattern: "a", Glob: "/absolute"},
		{Pattern: "a", Glob: "!*.go"},
		{Pattern: "a", Glob: "x/../*"},
		{Pattern: "a", Glob: "["},
		{Pattern: "a", Glob: "x\x00"},
		{Pattern: "a", FileType: "ä"},
		{Pattern: "a", FileType: "go\x00"},
		{Pattern: "a", FileType: "x/y"},
		{Pattern: "a", Path: "x\x00"},
		{Pattern: "a", Path: "../outside"},
		{Pattern: strings.Repeat("a", 16000)},
	} {
		_, err := b.GrepRaw(t.Context(), req)
		assertSearchInput(t, err, "")
	}
}

func TestSearchReceiptClassification(t *testing.T) {
	transport := errors.New("transport failure")
	for _, tc := range []struct {
		name    string
		receipt *sdk.SandboxOperation
		execErr error
		want    string
		input   bool
		unknown bool
	}{
		{name: "correctable stdout", receipt: searchReceipt("fix the pattern\nextra\n", 2), want: "fix the pattern", input: true},
		{name: "unexpected exit", receipt: searchReceipt("irrelevant", 1), want: "exit code 1"},
		{name: "python missing", receipt: searchReceipt("", 127), want: "exit code 127"},
		{name: "signal", receipt: searchReceipt("", -9), want: "no exit verdict"},
		{name: "malformed JSON", receipt: searchReceipt("[", 0), want: "decode sandbox glob results"},
		{name: "null JSON", receipt: searchReceipt("null", 0), want: "must be a JSON array"},
		{name: "unknown receipt", receipt: &sdk.SandboxOperation{ID: "op"}, want: "outcome unknown", unknown: true},
		{name: "unknown transport", receipt: &sdk.SandboxOperation{ID: "op"}, execErr: transport, want: "outcome unknown", unknown: true},
		{name: "transport", execErr: transport, want: "transport failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := WithOperationID(t.Context(), "run:search")
			b := searchBackend(
				"/workspace",
				func(context.Context, *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
					return tc.receipt, tc.execErr
				},
			)
			got, err := b.GlobInfo(ctx, &filesystem.GlobInfoRequest{Pattern: "*"})
			var input *InputError
			var unknown *OutcomeUnknown
			if err == nil || got != nil || !strings.Contains(err.Error(), tc.want) ||
				errors.As(err, &input) != tc.input || errors.As(err, &unknown) != tc.unknown ||
				(tc.execErr != nil && !errors.Is(err, tc.execErr)) {
				t.Fatalf(
					"glob = %v, %v; want containing %q, input=%t unknown=%t",
					got,
					err,
					tc.want,
					tc.input,
					tc.unknown,
				)
			}
			if tc.input && (err.Error() != tc.want || !input.Correctable()) {
				t.Fatalf("correctable feedback = %q", err)
			}
			if tc.unknown && unknown.OperationID != "op" {
				t.Fatalf("outcome unknown operation ID = %q", unknown.OperationID)
			}
		})
	}
}

func TestSearchCommandBudget(t *testing.T) {
	for _, req := range []searchRequest{
		{Workspace: "/workspace", Path: "/workspace/src/components", Glob: "dir/**/*.txt"},
		{
			Workspace: "/workspace", Path: "/workspace/src/components", Pattern: "function\\s+\\w+|my 'pattern'",
			Glob: "*.{ts,tsx}", Suffix: ".ts", IgnoreCase: true, Multiline: true, Before: 2, After: 3,
		},
	} {
		script, err := searchScript(req)
		if err != nil {
			t.Fatal(err)
		}
		for _, body := range []any{
			sdk.ExecSandboxRequest{
				LeaseID: strings.Repeat("l", 36), Generation: 123, RequestKey: "grep:" + strings.Repeat("x", 128), Script: script,
			},
			map[string]any{
				"leaseId": strings.Repeat("l", 36), "generation": 123, "operationId": strings.Repeat("o", 64), "script": script,
			},
		} {
			data, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			if len(data) >= 14*1024 {
				t.Fatalf("search command JSON is %d bytes (must be under 14 KiB)", len(data))
			}
			t.Logf("%T search request: %d bytes", body, len(data))
		}
	}
}

func TestSearchRound3Regressions(t *testing.T) {
	rg, err := exec.LookPath("rg")
	if err != nil {
		t.Skip("rg is not installed in PATH")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	fallbackBin := t.TempDir()
	if err := os.Symlink(python, filepath.Join(fallbackBin, "python3")); err != nil {
		t.Fatal(err)
	}
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithOperationID(t.Context(), "run:search")

	t.Run("intersection candidate growing past 50 MiB is skipped by directory rg", func(t *testing.T) {
		target := filepath.Join(workspace, "grow.py")
		writeSearchFile(t, workspace, "grow.py", "needle\n")
		writeSearchFile(t, workspace, "keep.py", "needle\n")
		wrapperBin := t.TempDir()
		wrapper := filepath.Join(wrapperBin, "rg")
		// Grow grow.py past 50 MiB right after the --files listing invocation finishes.
		script := `#!/bin/sh
case " $* " in
  *" --files "*)
    "$SEARCH_REAL_RG" "$@"
    code=$?
    "$SEARCH_PYTHON" -c 'import os,sys; f=open(sys.argv[1],"ab"); f.truncate(50*1024*1024+16); f.close()' "$SEARCH_GROW_TARGET"
    exit $code
    ;;
  *)
    exec "$SEARCH_REAL_RG" "$@"
    ;;
esac
`
		if err := os.WriteFile(wrapper, []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
		b := searchBackend(
			workspace,
			func(ctx context.Context, req *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
				return runSearchShell(
					t,
					ctx,
					req.Script,
					"PATH="+wrapperBin+string(os.PathListSeparator)+os.Getenv("PATH"),
					"SEARCH_REAL_RG="+rg,
					"SEARCH_PYTHON="+python,
					"SEARCH_GROW_TARGET="+target,
				)
			},
		)
		got, err := b.GrepRaw(ctx, &filesystem.GrepRequest{Pattern: "needle", Glob: "*.py", FileType: "py"})
		if err != nil {
			t.Fatalf("intersection grep with growing candidate failed: %v", err)
		}
		want := []filesystem.GrepMatch{{Path: filepath.Join(workspace, "keep.py"), Line: 1, Content: "needle"}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("intersection grep = %+v, want %+v", got, want)
		}
	})

	t.Run("fallback preserves Unicode regex semantics and skips unmatched overlong lines", func(t *testing.T) {
		writeSearchFile(t, workspace, "unicode.txt", "中文\n")
		writeSearchFile(
			t,
			workspace,
			"overlong.txt",
			strings.Repeat("x", 400*1024)+"\nneedle\n",
		)
		for _, tc := range []struct {
			name string
			env  []string
		}{
			{name: "ripgrep"},
			{name: "python-fallback", env: []string{"PATH=" + fallbackBin}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				b := searchBackend(
					workspace,
					func(ctx context.Context, req *sdk.ExecSandboxRequest) (*sdk.SandboxOperation, error) {
						return runSearchShell(t, ctx, req.Script, tc.env...)
					},
				)
				got, err := b.GrepRaw(ctx, &filesystem.GrepRequest{
					Path: "unicode.txt", Pattern: `^\w+$`, EnableMultiline: true,
				})
				wantUnicode := []filesystem.GrepMatch{{
					Path: filepath.Join(workspace, "unicode.txt"), Line: 1, Content: "中文",
				}}
				if err != nil || !reflect.DeepEqual(got, wantUnicode) {
					t.Fatalf("unicode \\w multiline = %+v, %v; want %+v", got, err, wantUnicode)
				}
				if tc.name == "python-fallback" {
					got, err = b.GrepRaw(ctx, &filesystem.GrepRequest{
						Path: "unicode.txt", Pattern: `\u4e2d`, EnableMultiline: true,
					})
					if err != nil || !reflect.DeepEqual(got, wantUnicode) {
						t.Fatalf(
							"unicode \\u4e2d multiline = %+v, %v; want %+v",
							got,
							err,
							wantUnicode,
						)
					}
				}
				got, err = b.GrepRaw(ctx, &filesystem.GrepRequest{
					Path: "overlong.txt", Pattern: "needle",
				})
				wantNeedle := []filesystem.GrepMatch{{
					Path: filepath.Join(workspace, "overlong.txt"), Line: 2, Content: "needle",
				}}
				if err != nil || !reflect.DeepEqual(got, wantNeedle) {
					t.Fatalf("unmatched overlong line = %+v, %v; want %+v", got, err, wantNeedle)
				}
				_, err = b.GrepRaw(ctx, &filesystem.GrepRequest{
					Path: "overlong.txt", Pattern: "needle", BeforeLines: 1,
				})
				assertSearchInput(t, err, "384 KiB")
			})
		}
	})
}

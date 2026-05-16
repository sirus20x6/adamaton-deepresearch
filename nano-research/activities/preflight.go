package activities

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// PreflightDeps owns the post-CODING syntax check. The activity shells out
// to `python3 -m py_compile` AND `python3 -c "import ast; ast.parse(...)"`
// for each generated file; failures land per-file so the workflow's debug
// loop can target the first broken one.
//
// No external state — Pi-side python3 is the only runtime dependency. We
// don't import torch / numpy here because preflight is a syntax check,
// not an import check; that would route most Pi runs straight to halt
// (the Pi worker doesn't have GPU libs installed). Runtime import errors
// surface later in EXECUTION on the Blackwell, where the debug loop also
// applies.
type PreflightDeps struct{}

// PreflightInput is the activity payload. Files are workspace-relative
// (e.g. "04_coding/repo/train.py"). CodeMdRelPath is optional: when set,
// the activity first extracts fenced ```python ``` blocks (with leading
// "# path: <relpath>" header lines) from the named markdown file, writes
// each to {Workspace}/04_coding/repo/{relpath}, and appends those paths
// to the Files list before checking. This keeps Phase L self-contained:
// stage_coding.go can hand its produced `code.md` directly to Preflight
// without a separate extraction activity (and a separate INTEGRATION_L
// constant) just to stage source-on-disk.
type PreflightInput struct {
	Workspace     string
	Files         []string
	CodeMdRelPath string
}

// PreflightFileResult is the per-file outcome.
type PreflightFileResult struct {
	Path  string
	OK    bool
	Error string
}

// PreflightOutput is the activity return. OK is true iff every file in
// PerFile reports OK. ExtractedFiles lists what was materialised out of
// CodeMdRelPath, if any, so the workflow can persist that fact.
type PreflightOutput struct {
	OK             bool
	PerFile        []PreflightFileResult
	ExtractedFiles []string
}

// fencedPython matches Markdown fenced blocks tagged ```python. The
// expected shape is the prompt-template contract from coding.tmpl:
// the first non-blank line of each block is "# path: <relpath>".
var fencedPython = regexp.MustCompile("(?s)```python\\s*\\n(.*?)\\n```")

// pathHeader matches the leading "# path: <relpath>" header inside a
// fenced python block. Tolerant of leading whitespace + trailing CRs.
var pathHeader = regexp.MustCompile(`^\s*#\s*path:\s*(\S+)\s*$`)

// Preflight syntax-checks every requested file. Returns OK=true overall
// iff all files pass; otherwise PerFile records the per-file stderr so
// the workflow can pick the first failure for the debug loop.
func (d *PreflightDeps) Preflight(ctx context.Context, in PreflightInput) (PreflightOutput, error) {
	if in.Workspace == "" {
		return PreflightOutput{}, errors.New("Preflight: Workspace required")
	}

	files := append([]string{}, in.Files...)
	var extracted []string
	if in.CodeMdRelPath != "" {
		ex, err := extractCodeFiles(in.Workspace, in.CodeMdRelPath)
		if err != nil {
			// Extraction failure is itself a preflight failure: the workflow
			// gets one PerFile entry pointing at code.md with the error, which
			// the debug loop will pick up. This avoids silently producing zero
			// files and reporting OK=true.
			return PreflightOutput{
				OK: false,
				PerFile: []PreflightFileResult{{
					Path:  in.CodeMdRelPath,
					OK:    false,
					Error: fmt.Sprintf("extract code blocks: %v", err),
				}},
			}, nil
		}
		extracted = ex
		files = append(files, ex...)
	}

	if len(files) == 0 {
		// Empty input → vacuously OK; the workflow won't enter the debug
		// loop. (Stage_coding's extraction path always produces ≥1 file
		// when CodeMdRelPath is set; this branch covers explicit callers
		// passing no files.)
		return PreflightOutput{OK: true, ExtractedFiles: extracted}, nil
	}

	results := make([]PreflightFileResult, 0, len(files))
	allOK := true
	for _, rel := range files {
		full := filepath.Join(in.Workspace, rel)
		res := PreflightFileResult{Path: rel, OK: true}

		// 1. py_compile: catches syntax errors via the bytecode compiler.
		if out, err := runPython(ctx, "-m", "py_compile", full); err != nil {
			res.OK = false
			res.Error = strings.TrimSpace(out + "\n" + err.Error())
		} else {
			// 2. ast.parse: belt + suspenders. py_compile and ast.parse share
			// the same parser today, but ast.parse runs without writing a
			// .pyc and gives a slightly different error-message shape that
			// some debug-loop heuristics key on. Cheap to run.
			astSrc := fmt.Sprintf("import ast,sys;ast.parse(open(%q).read())", full)
			if out, err := runPython(ctx, "-c", astSrc); err != nil {
				res.OK = false
				res.Error = strings.TrimSpace(out + "\n" + err.Error())
			}
		}

		if !res.OK {
			allOK = false
		}
		results = append(results, res)
	}

	return PreflightOutput{OK: allOK, PerFile: results, ExtractedFiles: extracted}, nil
}

// runPython invokes python3 with the given args, capturing combined
// stdout+stderr. The error return is *exec.ExitError on non-zero exit;
// the string return carries the captured bytes regardless.
func runPython(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "python3", args...)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

// extractCodeFiles parses fenced ```python blocks out of the given
// markdown file (workspace-relative) and writes each block to
// {workspace}/04_coding/repo/{header_path}. Blocks without a "# path:"
// header are skipped — the prompt template asks for it explicitly, and
// silently writing to "untitled.py" would mask LLM contract drift.
//
// Returns the workspace-relative paths written, sorted, so the caller's
// preflight pass is deterministic across retries.
func extractCodeFiles(workspace, codeMdRel string) ([]string, error) {
	fullMd := filepath.Join(workspace, codeMdRel)
	body, err := os.ReadFile(fullMd)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", fullMd, err)
	}

	matches := fencedPython.FindAllStringSubmatch(string(body), -1)
	if len(matches) == 0 {
		return nil, fmt.Errorf("no fenced ```python blocks in %s", codeMdRel)
	}

	repoRoot := filepath.Join(workspace, "04_coding", "repo")
	if err := os.MkdirAll(repoRoot, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir repo root: %w", err)
	}

	seen := map[string]bool{}
	var rels []string
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		inner := m[1]
		lines := strings.SplitN(inner, "\n", 2)
		hdr := pathHeader.FindStringSubmatch(strings.TrimRight(lines[0], "\r"))
		if hdr == nil {
			continue
		}
		rel := hdr[1]
		// Reject absolute paths + parent traversal — refuse to write outside
		// the repo root.
		if filepath.IsAbs(rel) || strings.Contains(rel, "..") {
			continue
		}
		rest := ""
		if len(lines) == 2 {
			rest = lines[1]
		}
		full := filepath.Join(repoRoot, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return nil, fmt.Errorf("mkdir %s: %w", filepath.Dir(full), err)
		}
		if err := os.WriteFile(full, []byte(rest), 0o644); err != nil {
			return nil, fmt.Errorf("write %s: %w", full, err)
		}
		relWS := filepath.Join("04_coding", "repo", rel)
		if !seen[relWS] {
			seen[relWS] = true
			rels = append(rels, relWS)
		}
	}
	if len(rels) == 0 {
		return nil, fmt.Errorf("no fenced python blocks with `# path:` header in %s", codeMdRel)
	}
	sort.Strings(rels)
	return rels, nil
}

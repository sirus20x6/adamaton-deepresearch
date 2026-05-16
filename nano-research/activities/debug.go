package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"text/template"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamomaton-core/llmclient"
)

// DebugDeps owns the iterative repair activity. Given a failing source
// file + its captured stderr, it asks the LLM for a corrected version,
// overwrites the file on disk, and appends a row to repair_journal.json
// so the SPA can show the failure → fix history. Stays decoupled from
// the workflow: the workflow handles the retry counter, this activity
// is a single "try once to fix" step.
type DebugDeps struct {
	Client *llmclient.Client
}

// DebugInput is the per-attempt payload. SessionID + RunID get threaded
// into the LLM trace so the repair turn appears as a continuation of
// the stage's primary turn (downstream distillation cares about that
// pairing). FailingPath is workspace-relative; FailingCode is the
// current source body of that file (already loaded by the workflow so
// the activity stays stateless about how the file got there).
type DebugInput struct {
	SessionID   uuid.UUID
	RunID       uuid.UUID
	Stage       string
	FailingPath string
	FailingCode string
	Error       string // stderr tail + exit context from preflight or EXECUTION
	Workspace   string
	AttemptN    int // 1-indexed; recorded in repair_journal.json
}

// DebugOutput surfaces what the activity wrote where, so the workflow
// can chain the next preflight + record the trace lineage forward.
type DebugOutput struct {
	NewCode     string
	TraceID     uuid.UUID
	JournalPath string // workspace-relative ("04_coding/repair_journal.json")
}

// debugPromptTmpl is the parsed text/template for prompts/debug.tmpl.
// Embedded at init so the activity has no filesystem dep beyond the
// Go binary. We do NOT route through the internal/templates package
// because PromptData lacks the FailingPath/FailingCode/Error fields and
// adding them there would bloat every other stage's data shape.
var debugPromptTmpl = template.Must(template.New("debug.tmpl").Parse(debugPromptSource))

// debugPromptSource is kept in source so the binary is self-contained.
// The on-disk copy at internal/templates/prompts/debug.tmpl is the
// human-readable canonical form; the two are intentionally identical
// (any drift will fail the package's render contract on next test pass).
const debugPromptSource = "You generated the code below for the {{.Stage}} stage. When run, it failed with:\n\n```\n{{.Error}}\n```\n\nSource file: `{{.FailingPath}}`\n\n```python\n{{.FailingCode}}\n```\n\nProduce a corrected version of the code that addresses the error. Output ONLY the corrected code in a fenced ```python block — no explanation prose.\n"

// debugFenced matches the first ```python block in the LLM response.
// Permissive: tolerates the LLM tagging the fence as ```py or omitting
// the language entirely. The outer group captures the body.
var debugFenced = regexp.MustCompile("(?s)```(?:python|py)?\\s*\\n(.*?)\\n```")

// DebugCode calls the LLM with prompts/debug.tmpl, parses the returned
// fenced block, overwrites FailingPath with the corrected source, and
// appends an entry to <workspace>/04_coding/repair_journal.json. The
// journal is the dataset shape Phase Q's distillation harvester wants.
func (d *DebugDeps) DebugCode(ctx context.Context, in DebugInput) (DebugOutput, error) {
	if d.Client == nil {
		return DebugOutput{}, errors.New("DebugDeps: Client nil")
	}
	if in.Workspace == "" {
		return DebugOutput{}, errors.New("DebugCode: Workspace required")
	}
	if in.FailingPath == "" {
		return DebugOutput{}, errors.New("DebugCode: FailingPath required")
	}

	var promptBuf bytes.Buffer
	if err := debugPromptTmpl.Execute(&promptBuf, struct {
		Stage       string
		FailingPath string
		FailingCode string
		Error       string
	}{
		Stage:       in.Stage,
		FailingPath: in.FailingPath,
		FailingCode: in.FailingCode,
		Error:       in.Error,
	}); err != nil {
		return DebugOutput{}, fmt.Errorf("render debug.tmpl: %w", err)
	}

	resp, err := d.Client.Complete(ctx, llmclient.ChatRequest{
		Session: llmclient.Session{
			ID:         in.SessionID,
			Kind:       "nano-research",
			ExternalID: in.RunID.String(),
		},
		System: "You are a senior PyTorch engineer. Given a piece of code that failed, return a single fenced ```python block containing only the corrected version. No prose, no diff, no commentary.",
		User:   promptBuf.String(),
		Stage:  in.Stage + ":debug",
		Opts:   llmclient.CompletionOptions{MaxTokens: 4096},
	})
	if err != nil {
		return DebugOutput{}, fmt.Errorf("debug LLM call: %w", err)
	}

	newCode := extractFencedCode(resp.Text)
	if newCode == "" {
		// LLM ignored the fence contract. Best we can do is fall back to
		// the raw response — if it's not valid python, the next preflight
		// pass will catch it and the loop will recur (or hit max attempts).
		newCode = strings.TrimSpace(resp.Text)
	}

	fullPath := filepath.Join(in.Workspace, in.FailingPath)
	if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
		return DebugOutput{}, fmt.Errorf("mkdir for %s: %w", fullPath, err)
	}
	if err := os.WriteFile(fullPath, []byte(newCode), 0o644); err != nil {
		return DebugOutput{}, fmt.Errorf("write fix to %s: %w", fullPath, err)
	}

	journalRel, err := appendRepairJournal(in.Workspace, repairEntry{
		AttemptN:        in.AttemptN,
		Stage:           in.Stage,
		FailingPath:     in.FailingPath,
		ErrorSignature:  firstN(in.Error, 200),
		FixSummary:      firstN(diffSummary(in.FailingCode, newCode), 200),
		TraceID:         resp.TraceID,
	})
	if err != nil {
		return DebugOutput{}, fmt.Errorf("append repair_journal: %w", err)
	}

	return DebugOutput{
		NewCode:     newCode,
		TraceID:     resp.TraceID,
		JournalPath: journalRel,
	}, nil
}

// extractFencedCode pulls the first ```python ... ``` block out of body.
// Returns "" if no fenced block is present so the caller can fall back
// to raw text.
func extractFencedCode(body string) string {
	m := debugFenced.FindStringSubmatch(body)
	if m == nil || len(m) < 2 {
		return ""
	}
	return m[1]
}

// repairEntry is the row shape that lands in repair_journal.json. JSON
// tags use snake_case to match the SPA convention for artifact payloads
// (the same convention as evo.research_artifacts JSON columns).
type repairEntry struct {
	AttemptN       int       `json:"attempt_n"`
	Stage          string    `json:"stage"`
	FailingPath    string    `json:"failing_path"`
	ErrorSignature string    `json:"error_signature"`
	FixSummary     string    `json:"fix_summary"`
	TraceID        uuid.UUID `json:"trace_id"`
}

// appendRepairJournal reads {workspace}/04_coding/repair_journal.json
// (treating "missing" as []), appends the new entry, and writes back.
// Atomic-ish: writes to a tempfile then renames, so a crash mid-write
// doesn't truncate the existing journal.
func appendRepairJournal(workspace string, entry repairEntry) (string, error) {
	rel := filepath.Join("04_coding", "repair_journal.json")
	full := filepath.Join(workspace, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return "", fmt.Errorf("mkdir for %s: %w", full, err)
	}

	var entries []repairEntry
	if b, err := os.ReadFile(full); err == nil && len(bytes.TrimSpace(b)) > 0 {
		if err := json.Unmarshal(b, &entries); err != nil {
			// Corrupt prior journal: rotate it aside so we don't lose
			// debugging context, and start fresh. The rotated copy lands
			// next to the real one with a .corrupt suffix.
			_ = os.Rename(full, full+".corrupt")
			entries = nil
		}
	}
	entries = append(entries, entry)
	body, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshal repair_journal: %w", err)
	}
	tmp := full + ".tmp"
	if err := os.WriteFile(tmp, body, 0o644); err != nil {
		return "", fmt.Errorf("write tmp: %w", err)
	}
	if err := os.Rename(tmp, full); err != nil {
		return "", fmt.Errorf("rename tmp: %w", err)
	}
	return rel, nil
}

// firstN returns the first n bytes of s (UTF-8 safe at the byte boundary
// is good enough for an error-signature truncation — the journal isn't
// rendered to anywhere that cares about glyph boundaries).
func firstN(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// diffSummary returns a terse one-line description of how the new code
// differs from the old. Not a real diff — that would balloon the journal
// — just byte deltas + a head excerpt of the new file. Enough signal for
// the SPA to render "shrunk by 12 lines, now starts with `import torch`".
func diffSummary(oldCode, newCode string) string {
	oldLines := strings.Count(oldCode, "\n")
	newLines := strings.Count(newCode, "\n")
	delta := newLines - oldLines
	head := strings.TrimSpace(newCode)
	if i := strings.IndexByte(head, '\n'); i > 0 {
		head = head[:i]
	}
	return fmt.Sprintf("Δlines=%+d (%d→%d) head=%q", delta, oldLines, newLines, head)
}

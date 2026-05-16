// Package templates owns the per-stage prompt templates and the
// per-stage system messages. Templates ship embedded via Go's embed
// directive so the binary has zero filesystem dependencies; the LaTeX
// templates (in latex/) load the same way for Phase D's WRITING stage.
//
// Naming convention: prompts/<stage_snake>.tmpl is the user-facing
// prompt for stage <STAGE_UPPER>. SystemFor returns a stable per-stage
// system message; the assembled prompt has SkillContext + MemoryContext
// inserted by core/llmclient before the user prompt.
package templates

import (
	"bytes"
	"embed"
	"fmt"
	"text/template"
)

//go:embed prompts/*.tmpl
var promptFS embed.FS

//go:embed latex/*.tmpl
var latexFS embed.FS

// PromptData is the data shape every prompt template receives. Fields
// are populated by the stage workflow from the StageInput + any artifact
// bodies it loaded from disk.
type PromptData struct {
	Topic          string
	Profile        string
	Workspace      string
	Ideas          string // 01_ideation/ideas.md body
	Literature     string // 01_ideation/literature.json marshalled summary
	Plan           string // 02_planning/plan.md body
	Experiments    string // 02_planning/experiments.json marshalled summary
	RepoSpec       string // 03_setup/repo_spec.json marshalled summary
	Code           string // 04_coding/repo/*.py concatenated (head-truncated for budget)
	Metrics        string // 05_execution/metrics.json marshalled summary
	Analysis       string // 06_analysis/analysis.md body
	Figures        string // 07_figures/manifest.json marshalled summary
	Paper          string // 08_writing/paper.tex body
	Reviews        string // 09_review/reviewer_*.md concatenated + meta_review.md
	Reviewer       string // "Methodologist" | "Domain expert" | "Reproducibility/engineering"
	CitationIssues string // Phase M citation_check.json marshalled summary
	CurrentWords   int    // current word count of .Paper for condense.tmpl
	TargetWords    int    // target word count for condense.tmpl
}

// Render fetches prompts/<file> and renders it against data.
func Render(file string, data PromptData) (string, error) {
	raw, err := promptFS.ReadFile("prompts/" + file)
	if err != nil {
		return "", fmt.Errorf("templates: read %s: %w", file, err)
	}
	tmpl, err := template.New(file).Parse(string(raw))
	if err != nil {
		return "", fmt.Errorf("templates: parse %s: %w", file, err)
	}
	var b bytes.Buffer
	if err := tmpl.Execute(&b, data); err != nil {
		return "", fmt.Errorf("templates: exec %s: %w", file, err)
	}
	return b.String(), nil
}

// PaperData drives the main.tmpl LaTeX render — one filled section per
// PromptData.Paper section ID. We do not use PromptData here because the
// PaperData fields are pre-extracted LaTeX bodies, not prompt source.
type PaperData struct {
	Title      string
	Abstract   string
	Intro      string
	Method     string
	Results    string
	Discussion string
	Conclusion string
}

// RenderLatex renders the embedded latex/<file> template against data.
func RenderLatex(file string, data PaperData) (string, error) {
	raw, err := latexFS.ReadFile("latex/" + file)
	if err != nil {
		return "", fmt.Errorf("templates: read latex/%s: %w", file, err)
	}
	tmpl, err := template.New(file).Delims("{{", "}}").Parse(string(raw))
	if err != nil {
		return "", fmt.Errorf("templates: parse latex/%s: %w", file, err)
	}
	var b bytes.Buffer
	if err := tmpl.Execute(&b, data); err != nil {
		return "", fmt.Errorf("templates: exec latex/%s: %w", file, err)
	}
	return b.String(), nil
}

// SystemFor returns the per-stage system message. Stays inline (rather
// than a separate .tmpl) because it's a single-line, parameter-free
// string for each stage — a template would be overkill.
func SystemFor(stage string) string {
	switch stage {
	case "IDEATION":
		return "You are a senior research scientist. Generate concrete, falsifiable hypotheses with brief rationales. Output should be terse, technical, and grounded in the cited literature when provided."
	case "PLANNING":
		return "You are an experimental physicist + ML engineer. Design experiments that test the proposed hypotheses with the minimum compute. Output is a numbered plan plus a JSON block describing each experiment's variables, expected metrics, and success criteria."
	case "SETUP":
		return "You are a meticulous environment engineer. Produce a minimal, reproducible Python environment spec and a small repo skeleton sufficient to run the planned experiments. Prefer the smallest set of dependencies that work."
	case "CODING":
		return "You are a senior PyTorch engineer. Generate complete, runnable training scripts for the planned experiments. Code must be self-contained, deterministic (seed everything), and emit JSONL metric lines to stdout."
	case "ANALYSIS":
		return "You are a careful data analyst. Parse the training logs + metrics and summarise what the experiment showed. Be precise about what is supported by the data and what is speculation. Emit a FigureSpec JSON block describing the plots that would best convey the finding."
	case "FIGURE_GEN":
		return "DETERMINISTIC: this stage runs gnuplot from the FigureSpec; no LLM call."
	case "WRITING":
		return "You are an experienced academic writer. Produce LaTeX for the requested paper section. Match the prior-section voice; cite figures and tables by label; do not invent numbers — every quantitative claim must trace to the metrics or analysis."
	case "REVIEW":
		return "You are a top-tier conference reviewer in the role of {{.Reviewer}}. Critique the paper from your perspective. Be specific and tough but fair. Output scores (1-5) for soundness, novelty, clarity, and overall, then a paragraph of justification per dimension."
	default:
		return "You are a careful research assistant."
	}
}

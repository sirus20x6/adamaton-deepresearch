package templates

import (
	"strings"
	"testing"
)

// TestAllPromptTemplatesRender ensures every shipped prompt template
// parses + executes against a populated PromptData. Templates that miss
// a field reference here will fail at runtime; tests catch them at
// build time.
func TestAllPromptTemplatesRender(t *testing.T) {
	data := PromptData{
		Topic:       "compare ReLU vs GELU on MNIST",
		Profile:     "local_quick",
		Workspace:   "/tmp/nano-test",
		Ideas:       "## Hypothesis 1: GELU stabilises early training",
		Literature:  "- Hendrycks 2016 (uncertain)",
		Plan:        "1. exp_001 — toggle activation",
		Experiments: `[{"id":"exp_001","ind_var":"activation","values":["relu","gelu"]}]`,
		RepoSpec:    `{"files":[{"path":"train.py"}],"shared_seed":0}`,
		Code:        "# path: train.py\nprint('hi')",
		Metrics:     `{"exp_001":{"test_acc":0.984}}`,
		Analysis:    "GELU shows +0.3% test acc",
		Figures:     `[{"id":"fig_acc","kind":"line"}]`,
		Paper:          `\section{Results}`,
		Reviews:        "## Reviewer 1: solid baseline",
		Reviewer:       "Methodologist",
		CitationIssues: `{"missing":["smith2024"]}`,
		CurrentWords:   4500,
		TargetWords:    4000,
	}
	files := []string{"ideation.tmpl", "planning.tmpl", "setup.tmpl", "coding.tmpl", "edit.tmpl", "condense.tmpl", "quick_review.tmpl"}
	for _, f := range files {
		t.Run(f, func(t *testing.T) {
			out, err := Render(f, data)
			if err != nil {
				t.Fatalf("render %s: %v", f, err)
			}
			if !strings.Contains(out, "MNIST") && !strings.Contains(out, data.Topic) {
				t.Errorf("%s: expected topic to appear in rendered output, got:\n%s", f, out)
			}
			if len(out) < 100 {
				t.Errorf("%s: rendered output suspiciously short (%d bytes):\n%s", f, len(out), out)
			}
		})
	}
}

func TestSystemForReturnsNonEmptyForAllStages(t *testing.T) {
	stages := []string{"IDEATION", "PLANNING", "SETUP", "CODING", "ANALYSIS", "FIGURE_GEN", "WRITING", "REVIEW"}
	for _, s := range stages {
		got := SystemFor(s)
		if got == "" {
			t.Errorf("SystemFor(%s) returned empty", s)
		}
	}
}

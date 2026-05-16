package activities

import (
	"context"
	"os"
	"path/filepath"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/internal/templates"
)

type PromptDeps struct{}

type RenderPromptInput struct {
	Workspace  string
	Topic      string
	Profile    string
	Stage      string
	TemplateFile string // e.g. "ideation.tmpl"
	// LoadPriorFiles is a map of PromptData field name → workspace-relative
	// file path. The activity reads each file and stuffs its body into the
	// corresponding PromptData field before rendering. Missing files are
	// tolerated (the field stays empty).
	LoadPriorFiles map[string]string
	// Reviewer is the perspective label for REVIEW stage prompts.
	Reviewer string
}

type RenderPromptOutput struct {
	Text string
}

// RenderPrompt loads any requested prior-stage files and renders the
// requested template. Field names in LoadPriorFiles map to PromptData
// fields: Ideas, Literature, Plan, Experiments, RepoSpec, Code, Metrics,
// Analysis, Figures, Paper, Reviews. Unknown field names are ignored.
func (d *PromptDeps) RenderPrompt(ctx context.Context, in RenderPromptInput) (RenderPromptOutput, error) {
	data := templates.PromptData{
		Topic:     in.Topic,
		Profile:   in.Profile,
		Workspace: in.Workspace,
		Reviewer:  in.Reviewer,
	}
	for field, relPath := range in.LoadPriorFiles {
		body, err := readWorkspaceFile(in.Workspace, relPath)
		if err != nil {
			// Missing prior file is OK — emit empty for the field.
			continue
		}
		setField(&data, field, body)
	}
	text, err := templates.Render(in.TemplateFile, data)
	if err != nil {
		return RenderPromptOutput{}, err
	}
	return RenderPromptOutput{Text: text}, nil
}

func readWorkspaceFile(workspace, rel string) (string, error) {
	full := filepath.Join(workspace, rel)
	b, err := os.ReadFile(full)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func setField(d *templates.PromptData, field, body string) {
	switch field {
	case "Ideas":
		d.Ideas = body
	case "Literature":
		d.Literature = body
	case "Plan":
		d.Plan = body
	case "Experiments":
		d.Experiments = body
	case "RepoSpec":
		d.RepoSpec = body
	case "Code":
		d.Code = body
	case "Metrics":
		d.Metrics = body
	case "Analysis":
		d.Analysis = body
	case "Figures":
		d.Figures = body
	case "Paper":
		d.Paper = body
	case "Reviews":
		d.Reviews = body
	case "CitationIssues":
		d.CitationIssues = body
	}
}

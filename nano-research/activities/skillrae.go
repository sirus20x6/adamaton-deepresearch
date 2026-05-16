package activities

import (
	"context"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/internal/skillrae"
)

type SkillRAEDeps struct {
	Client *skillrae.Client
}

type CompileSkillContextInput struct {
	Query        string
	TaskID       string
	TopK         int
	BudgetTokens int
}

type CompileSkillContextOutput struct {
	Context        string
	SelectedNames  []string
	SelectedIDs    []string
	SkillsRAEUsed  bool
}

// CompileSkillContext posts to skills-rae:7376/v1/rae/compile and
// returns the markdown context block + a flat summary of the selected
// skills (for trace metadata). If the client is unconfigured, returns
// an empty block with SkillsRAEUsed=false so the stage continues
// without skill injection.
func (d *SkillRAEDeps) CompileSkillContext(ctx context.Context, in CompileSkillContextInput) (CompileSkillContextOutput, error) {
	if !d.Client.Enabled() {
		return CompileSkillContextOutput{}, nil
	}
	resp, err := d.Client.Compile(ctx, skillrae.CompileRequest{
		Query:        in.Query,
		TaskID:       in.TaskID,
		TopK:         in.TopK,
		BudgetTokens: in.BudgetTokens,
	})
	if err != nil {
		// Soft failure: skills-rae may be down. Continue without context.
		return CompileSkillContextOutput{}, nil
	}
	out := CompileSkillContextOutput{
		Context:       resp.Context,
		SkillsRAEUsed: true,
	}
	for _, s := range resp.SelectedSkills {
		out.SelectedNames = append(out.SelectedNames, s.Name)
		out.SelectedIDs = append(out.SelectedIDs, s.SkillID)
	}
	return out, nil
}

package workflows

import (
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// ActCheckCitations is the activity registration name for the Phase M
// citation checker. The canonical home for activity constants is
// workflows/types.go; we declare it here to keep this file compilable
// while INTEGRATION_M.md awaits human-applied moves to types.go +
// worker main.go.
const ActCheckCitations = "CheckCitations"

// reviewers are the three perspectives the paper's "multi-perspective
// peer review" generates plus the final aggregating meta reviewer.
var reviewers = []string{
	"Methodologist",
	"Domain expert",
	"Reproducibility/engineering",
}

// StageReviewWorkflow runs three reviewer perspectives in parallel via
// workflow.Go, then a single Area-chair meta review that aggregates the
// scores. Each reviewer + meta produces its own artifact.
func StageReviewWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    60 * time.Second,
			MaximumAttempts:    0,
			NonRetryableErrorTypes: []string{"BadRequestError", "NotFoundError", "AuthError"},
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	// Load paper.tex (or writing.md fallback) to feed reviewers.
	var paperBody activities.LoadFileOutput
	if err := workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
		Workspace: in.Workspace, RelPath: "08_writing/paper.tex",
	}).Get(ctx, &paperBody); err != nil {
		// Fallback to the LLM's writing.md draft.
		_ = workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
			Workspace: in.Workspace, RelPath: "08_writing/writing.md",
		}).Get(ctx, &paperBody)
	}

	// Phase M: validate refs.bib against OpenAlex / Semantic Scholar
	// before reviewers consume the paper. Soft-fail: if the activity
	// errors we still run the reviewers without citation context.
	_ = workflow.ExecuteActivity(ctx, ActCheckCitations, activities.CheckCitationsInput{
		RunID: in.RunID, Workspace: in.Workspace,
	}).Get(ctx, nil)
	// Best-effort load of the citation_check.json body so we can pass it
	// to the reviewers and the meta render.
	var citationBody activities.LoadFileOutput
	_ = workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
		Workspace: in.Workspace, RelPath: "09_review/citation_check.json",
	}).Get(ctx, &citationBody)

	// Run three reviewer LLM calls in parallel.
	type reviewerResult struct {
		Name    string
		Body    string
		TraceID uuid.UUID
		Err     error
	}
	results := make([]reviewerResult, len(reviewers))
	futures := make([]workflow.Future, len(reviewers))
	for i, reviewer := range reviewers {
		i, reviewer := i, reviewer
		f, settable := workflow.NewFuture(ctx)
		futures[i] = f
		workflow.Go(ctx, func(c workflow.Context) {
			out, err := runReviewerCall(c, in, reviewer, citationBody.Body)
			results[i] = reviewerResult{Name: reviewer, Body: out.Text, TraceID: out.TraceID, Err: err}
			settable.Set(nil, err)
		})
	}
	for _, f := range futures {
		_ = f.Get(ctx, nil)
	}

	// Persist each reviewer's output.
	stageOut := StageOutput{}
	combinedReviews := ""
	for i, r := range results {
		if r.Err != nil {
			continue
		}
		name := "reviewer_" + numeral(i+1) + ".md"
		var persisted activities.PersistArtifactOutput
		if err := workflow.ExecuteActivity(ctx, ActPersistArtifact, activities.PersistArtifactInput{
			RunID: in.RunID, Stage: StageReview, Kind: "markdown", Name: name,
			Workspace: in.Workspace, Body: "# " + r.Name + "\n\n" + r.Body, TraceID: ptrTrace(r.TraceID),
		}).Get(ctx, &persisted); err == nil {
			stageOut.Artifacts = append(stageOut.Artifacts, StageArtifactRef{
				Stage: StageReview, Kind: "markdown", Name: name, Path: persisted.RelativePath, TraceID: ptrTrace(r.TraceID),
			})
		}
		combinedReviews += "\n\n## " + r.Name + "\n\n" + r.Body
	}

	// Single Area-chair meta review.
	if combinedReviews != "" {
		meta := runMetaReview(ctx, in, combinedReviews, citationBody.Body)
		var persisted activities.PersistArtifactOutput
		if err := workflow.ExecuteActivity(ctx, ActPersistArtifact, activities.PersistArtifactInput{
			RunID: in.RunID, Stage: StageReview, Kind: "markdown", Name: "meta_review.md",
			Workspace: in.Workspace, Body: "# Area Chair Meta-Review\n\n" + meta.Text,
			TraceID: ptrTrace(meta.TraceID),
		}).Get(ctx, &persisted); err == nil {
			stageOut.Artifacts = append(stageOut.Artifacts, StageArtifactRef{
				Stage: StageReview, Kind: "markdown", Name: "meta_review.md", Path: persisted.RelativePath, TraceID: ptrTrace(meta.TraceID),
			})
			stageOut.LastTrace = meta.TraceID
		}
	}
	return stageOut, nil
}

func runReviewerCall(ctx workflow.Context, in StageInput, reviewer string, citationIssues string) (activities.CallLLMOutput, error) {
	var prompt activities.RenderPromptOutput
	if err := workflow.ExecuteActivity(ctx, ActRenderPrompt, activities.RenderPromptInput{
		Workspace: in.Workspace, Topic: in.Topic, Profile: in.Profile, Stage: StageReview,
		TemplateFile: "review.tmpl",
		LoadPriorFiles: map[string]string{
			"Paper":          "08_writing/paper.tex",
			"Analysis":       "06_analysis/analysis.md",
			"CitationIssues": "09_review/citation_check.json",
		},
		Reviewer: reviewer,
	}).Get(ctx, &prompt); err != nil {
		return activities.CallLLMOutput{}, err
	}
	_ = citationIssues // currently sourced via LoadPriorFiles; kept on the signature so the workflow surfaces the dependency.
	var llm activities.CallLLMOutput
	err := workflow.ExecuteActivity(ctx, ActCallLLM, activities.CallLLMInput{
		SessionID:    in.SessionID,
		SessionKind:  "nano-research",
		SessionExtID: in.RunID.String(),
		Stage:        StageReview,
		System:       systemPromptFor(StageReview),
		User:         prompt.Text,
		MaxTokens:    2048,
	}).Get(ctx, &llm)
	return llm, err
}

func runMetaReview(ctx workflow.Context, in StageInput, combined string, citationIssues string) activities.CallLLMOutput {
	user := "Reviewer outputs:\n" + combined
	if citationIssues != "" {
		user += "\n\nAutomatic citation check (refs.bib vs OpenAlex / Semantic Scholar):\n```json\n" + citationIssues + "\n```\n"
	}
	var llm activities.CallLLMOutput
	_ = workflow.ExecuteActivity(ctx, ActCallLLM, activities.CallLLMInput{
		SessionID:    in.SessionID,
		SessionKind:  "nano-research",
		SessionExtID: in.RunID.String(),
		Stage:        StageReview,
		System:       "You are the area chair. Synthesize the three reviewer perspectives into a single final recommendation, aggregating scores and flagging any reviewer disagreement that should change the decision. If the automatic citation check flagged any not_found entries, surface those in the meta-review as required revisions.",
		User:         user,
		MaxTokens:    1024,
	}).Get(ctx, &llm)
	return llm
}

func ptrTrace(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

func numeral(n int) string {
	switch n {
	case 1:
		return "1"
	case 2:
		return "2"
	case 3:
		return "3"
	default:
		return "n"
	}
}

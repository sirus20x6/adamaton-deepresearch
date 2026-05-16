package workflows

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// Defaults for the refine loop. Override via env (read once via
// workflow.SideEffect so the workflow stays deterministic on replay).
const (
	defaultRefineMaxAttempts    = 3
	defaultRefineWordTarget     = 4000
	defaultRefineScoreThreshold = 4
)

// refineConfig is the per-run-frozen configuration read once at workflow
// start. Pulled out of envs via workflow.SideEffect; ALL knobs live here
// so they're captured in workflow history.
type refineConfig struct {
	MaxAttempts    int
	WordTarget     int
	ScoreThreshold int
}

// refineRoundScore is what we write into 10_refine/final_scores.json.
type refineRoundScore struct {
	Round     int `json:"round"`
	Score     int `json:"score"`
	WordCount int `json:"word_count"`
}

// quickScore is the JSON shape we try to parse out of the quick_review.tmpl
// response. Fields all optional; missing fields stay zero and Overall is
// what the loop tests against the threshold.
type quickScore struct {
	Soundness int `json:"soundness"`
	Novelty   int `json:"novelty"`
	Clarity   int `json:"clarity"`
	Overall   int `json:"overall"`
}

// regexes are package-level so they compile once and are safe to use
// from a workflow.
var (
	scoreLineRegex  = regexp.MustCompile(`(?i)overall[:\s]+(\d)`)
	scoreJSONRegex  = regexp.MustCompile("(?s)```json\\s*(\\{.*?\\})\\s*```")
	whitespaceSplit = regexp.MustCompile(`\s+`)
)

// StageRefineWorkflow iterates the paper through up to N rounds of
// editor → (optional) condenser → quick reviewer feedback, bailing
// early when the quick reviewer's overall score crosses the threshold.
//
// Inputs:
//   - 08_writing/paper.tex (from WRITING)
//   - 09_review/reviewer_1.md, reviewer_2.md, reviewer_3.md, meta_review.md (from REVIEW)
//   - 09_review/citation_check.json (from Phase M, optional)
//
// Outputs:
//   - 10_refine/snapshots/paper_v<n>.tex per round (pre-edit snapshot)
//   - 10_refine/final_scores.json — array of {round, score, word_count}
//   - 08_writing/paper.tex overwritten with the final revised version
//   - 08_writing/paper.pdf re-compiled via AssemblePaper (tectonic inside)
//
// Failure mode: placeholder + continue. If any individual round fails
// we log a warning, leave the prior snapshot in place, and move on so
// the run still completes.
func StageRefineWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 15 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    60 * time.Second,
			MaximumAttempts:    0,
			NonRetryableErrorTypes: []string{"BadRequestError", "NotFoundError", "AuthError"},
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)
	logger := workflow.GetLogger(ctx)

	cfg := loadRefineConfig(ctx)
	logger.Info("refine stage start",
		"max_attempts", cfg.MaxAttempts,
		"word_target", cfg.WordTarget,
		"score_threshold", cfg.ScoreThreshold,
	)

	// Bail out if the upstream WRITING stage never produced paper.tex.
	// Soft failure: empty StageOutput, run still completes.
	if err := workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
		Workspace: in.Workspace, RelPath: "08_writing/paper.tex",
	}).Get(ctx, &activities.LoadFileOutput{}); err != nil {
		logger.Warn("refine: no paper.tex from WRITING; skipping refine stage", "err", err)
		return StageOutput{Skipped: true, Notes: "no paper.tex from WRITING"}, nil
	}

	stageOut := StageOutput{}
	roundScores := []refineRoundScore{}
	var lastRefinedBody string // last editor/condenser raw output (fenced sections)

	// Reviewer bundle is fixed across rounds.
	reviewsBody := loadReviewsBundle(ctx, in.Workspace)
	citationIssues := loadCitationIssues(ctx, in.Workspace)

	for round := 1; round <= cfg.MaxAttempts; round++ {
		logger.Info("refine round start", "round", round)

		// 1. Snapshot the current paper.tex into 10_refine/snapshots/.
		var currentPaper activities.LoadFileOutput
		if err := workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
			Workspace: in.Workspace, RelPath: "08_writing/paper.tex",
		}).Get(ctx, &currentPaper); err != nil {
			logger.Warn("refine: failed to load paper.tex for snapshot; skipping round", "round", round, "err", err)
			break
		}
		snapName := fmt.Sprintf("snapshots/paper_v%d.tex", round)
		var snapPersisted activities.PersistArtifactOutput
		if err := workflow.ExecuteActivity(ctx, ActPersistArtifact, activities.PersistArtifactInput{
			RunID:     in.RunID,
			Stage:     StageRefine,
			Kind:      "tex",
			Name:      snapName,
			Workspace: in.Workspace,
			Body:      currentPaper.Body,
		}).Get(ctx, &snapPersisted); err != nil {
			logger.Warn("refine: snapshot persist failed; continuing", "round", round, "err", err)
		} else {
			stageOut.Artifacts = append(stageOut.Artifacts, StageArtifactRef{
				Stage: StageRefine, Kind: "tex", Name: snapName, Path: snapPersisted.RelativePath,
			})
		}

		// 2. Editor pass.
		editedBody, err := runRefineEdit(ctx, in, reviewsBody, citationIssues)
		if err != nil {
			logger.Warn("refine: editor pass failed; keeping prior paper", "round", round, "err", err)
			break
		}
		if strings.TrimSpace(editedBody) == "" {
			logger.Warn("refine: editor returned empty body; keeping prior paper", "round", round)
			break
		}
		// Re-assemble paper.tex + recompile.
		if err := reassemblePaper(ctx, in, editedBody); err != nil {
			logger.Warn("refine: re-assemble after edit failed; keeping prior paper", "round", round, "err", err)
			break
		}
		lastRefinedBody = editedBody

		// 3. Condense if over the word target. We measure the fenced
		// section bodies — that's the actual prose budget. Preamble +
		// bibliography macros are reattached by main.tmpl and aren't
		// "paper words" for the target.
		wc := wordCount(editedBody)
		logger.Info("refine: post-edit word count", "round", round, "words", wc, "target", cfg.WordTarget)
		if wc > cfg.WordTarget {
			condensedBody, err := runRefineCondense(ctx, in, wc, cfg.WordTarget)
			if err != nil {
				logger.Warn("refine: condense pass failed; keeping post-edit paper", "round", round, "err", err)
			} else if strings.TrimSpace(condensedBody) == "" {
				logger.Warn("refine: condense returned empty body; keeping post-edit paper", "round", round)
			} else if err := reassemblePaper(ctx, in, condensedBody); err != nil {
				logger.Warn("refine: re-assemble after condense failed; keeping post-edit paper", "round", round, "err", err)
			} else {
				editedBody = condensedBody
				lastRefinedBody = editedBody
				wc = wordCount(editedBody)
				logger.Info("refine: post-condense word count", "round", round, "words", wc)
			}
		}

		// 4. Quick re-review reads the on-disk paper.tex via the template
		// activity. Returns the parsed overall score (0 if unparseable).
		score, err := runQuickReview(ctx, in)
		if err != nil {
			logger.Warn("refine: quick review failed; recording score=0 and continuing", "round", round, "err", err)
			score = 0
		}
		roundScores = append(roundScores, refineRoundScore{
			Round:     round,
			Score:     score,
			WordCount: wc,
		})
		logger.Info("refine round complete", "round", round, "score", score, "word_count", wc)

		if score >= cfg.ScoreThreshold {
			logger.Info("refine: score threshold met; stopping early", "round", round, "score", score)
			break
		}
	}

	// Write final_scores.json. Marshalling cannot fail for this shape; we
	// guard the persist itself.
	scoresJSON, _ := json.MarshalIndent(roundScores, "", "  ")
	var scoresPersisted activities.PersistArtifactOutput
	if err := workflow.ExecuteActivity(ctx, ActPersistArtifact, activities.PersistArtifactInput{
		RunID:     in.RunID,
		Stage:     StageRefine,
		Kind:      "json",
		Name:      "final_scores.json",
		Workspace: in.Workspace,
		Body:      string(scoresJSON),
	}).Get(ctx, &scoresPersisted); err != nil {
		logger.Warn("refine: failed to persist final_scores.json", "err", err)
	} else {
		stageOut.Artifacts = append(stageOut.Artifacts, StageArtifactRef{
			Stage: StageRefine, Kind: "json", Name: "final_scores.json", Path: scoresPersisted.RelativePath,
		})
	}

	// Final recompile pass for safety. If at least one round produced a
	// refined body, the on-disk paper.tex is already from a reassemble;
	// this is mostly idempotent but keeps the pdf in sync with whatever
	// AssemblePaper last wrote.
	if lastRefinedBody != "" {
		// reassemblePaper appends paper.tex + paper.pdf refs internally
		// via AssemblePaper's artifact insert. We surface them on
		// stageOut so the SPA can hyperlink them. Path strings match
		// AssemblePaper's filepath.Rel(workspace, ...) output.
		stageOut.Artifacts = append(stageOut.Artifacts, StageArtifactRef{
			Stage: StageRefine, Kind: "tex", Name: "paper.tex", Path: "08_writing/paper.tex",
		})
		stageOut.Artifacts = append(stageOut.Artifacts, StageArtifactRef{
			Stage: StageRefine, Kind: "pdf", Name: "paper.pdf", Path: "08_writing/paper.pdf",
		})
	}
	return stageOut, nil
}

// loadRefineConfig reads the three env knobs once via SideEffect so the
// workflow stays deterministic across replays even if the worker env
// changes between attempts.
func loadRefineConfig(ctx workflow.Context) refineConfig {
	var cfg refineConfig
	_ = workflow.SideEffect(ctx, func(workflow.Context) any {
		return refineConfig{
			MaxAttempts:    envInt("NANO_REFINE_MAX_ATTEMPTS", defaultRefineMaxAttempts),
			WordTarget:     envInt("NANO_REFINE_WORD_TARGET", defaultRefineWordTarget),
			ScoreThreshold: envInt("NANO_REFINE_SCORE_THRESHOLD", defaultRefineScoreThreshold),
		}
	}).Get(&cfg)
	return cfg
}

func envInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

// loadReviewsBundle concatenates reviewer_1/2/3.md and meta_review.md
// into one blob for the edit prompt. Missing files are tolerated.
func loadReviewsBundle(ctx workflow.Context, workspace string) string {
	parts := []string{}
	for _, name := range []string{"reviewer_1.md", "reviewer_2.md", "reviewer_3.md", "meta_review.md"} {
		var out activities.LoadFileOutput
		if err := workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
			Workspace: workspace, RelPath: "09_review/" + name,
		}).Get(ctx, &out); err != nil {
			continue
		}
		parts = append(parts, "## "+name+"\n\n"+out.Body)
	}
	return strings.Join(parts, "\n\n---\n\n")
}

// loadCitationIssues reads the Phase M citation check JSON. If absent,
// returns an empty-but-non-nil placeholder so the template doesn't
// render a literal "<nil>".
func loadCitationIssues(ctx workflow.Context, workspace string) string {
	var out activities.LoadFileOutput
	if err := workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
		Workspace: workspace, RelPath: "09_review/citation_check.json",
	}).Get(ctx, &out); err != nil {
		return "(no citation check results available)"
	}
	return out.Body
}

// runRefineEdit calls edit.tmpl + the LLM. Returns the raw LLM output —
// the fenced-section blob that AssemblePaper knows how to extract.
//
// The Reviews + CitationIssues PromptData fields are populated by
// appending a "full bundle" addendum to the prompt rather than via the
// RenderPrompt LoadPriorFiles path, because the bundle aggregates 4
// separate files (3 reviewers + meta) and LoadPriorFiles only maps one
// field to one file.
func runRefineEdit(ctx workflow.Context, in StageInput, reviews, citations string) (string, error) {
	var prompt activities.RenderPromptOutput
	if err := workflow.ExecuteActivity(ctx, ActRenderPrompt, activities.RenderPromptInput{
		Workspace:    in.Workspace,
		Topic:        in.Topic,
		Profile:      in.Profile,
		Stage:        StageRefine,
		TemplateFile: "edit.tmpl",
		LoadPriorFiles: map[string]string{
			"Paper":          "08_writing/paper.tex",
			"CitationIssues": "09_review/citation_check.json",
		},
	}).Get(ctx, &prompt); err != nil {
		return "", err
	}
	// Append the full reviewer bundle (RenderPrompt's LoadPriorFiles can't
	// concatenate multiple files into one field).
	user := prompt.Text + "\n\n## Full reviewer bundle\n" + reviews +
		"\n\n## Citation issues (authoritative)\n" + citations
	var llm activities.CallLLMOutput
	if err := workflow.ExecuteActivity(ctx, ActCallLLM, activities.CallLLMInput{
		SessionID:    in.SessionID,
		SessionKind:  "nano-research",
		SessionExtID: in.RunID.String(),
		Stage:        StageRefine,
		System:       refineEditSystem,
		User:         user,
		MaxTokens:    6144,
	}).Get(ctx, &llm); err != nil {
		return "", err
	}
	return llm.Text, nil
}

// runRefineCondense calls condense.tmpl + the LLM. The template references
// .CurrentWords and .TargetWords; we surface them via an appended
// "authoritative word counts" sentence rather than expanding the
// RenderPrompt activity surface to accept ints. The template still
// works because the appended sentence is what the model relies on for
// the actual numbers.
func runRefineCondense(ctx workflow.Context, in StageInput, current, target int) (string, error) {
	var prompt activities.RenderPromptOutput
	if err := workflow.ExecuteActivity(ctx, ActRenderPrompt, activities.RenderPromptInput{
		Workspace:    in.Workspace,
		Topic:        in.Topic,
		Profile:      in.Profile,
		Stage:        StageRefine,
		TemplateFile: "condense.tmpl",
		LoadPriorFiles: map[string]string{
			"Paper": "08_writing/paper.tex",
		},
	}).Get(ctx, &prompt); err != nil {
		return "", err
	}
	user := prompt.Text + fmt.Sprintf("\n\n(Authoritative word counts: current=%d, target=%d.)\n", current, target)
	var llm activities.CallLLMOutput
	if err := workflow.ExecuteActivity(ctx, ActCallLLM, activities.CallLLMInput{
		SessionID:    in.SessionID,
		SessionKind:  "nano-research",
		SessionExtID: in.RunID.String(),
		Stage:        StageRefine,
		System:       refineCondenseSystem,
		User:         user,
		MaxTokens:    6144,
	}).Get(ctx, &llm); err != nil {
		return "", err
	}
	return llm.Text, nil
}

// runQuickReview calls quick_review.tmpl + the LLM, then parses the
// overall score. Returns 0 if parsing fails.
func runQuickReview(ctx workflow.Context, in StageInput) (int, error) {
	var prompt activities.RenderPromptOutput
	if err := workflow.ExecuteActivity(ctx, ActRenderPrompt, activities.RenderPromptInput{
		Workspace:    in.Workspace,
		Topic:        in.Topic,
		Profile:      in.Profile,
		Stage:        StageRefine,
		TemplateFile: "quick_review.tmpl",
		LoadPriorFiles: map[string]string{
			"Paper": "08_writing/paper.tex",
		},
	}).Get(ctx, &prompt); err != nil {
		return 0, err
	}
	var llm activities.CallLLMOutput
	if err := workflow.ExecuteActivity(ctx, ActCallLLM, activities.CallLLMInput{
		SessionID:    in.SessionID,
		SessionKind:  "nano-research",
		SessionExtID: in.RunID.String(),
		Stage:        StageRefine,
		System:       refineQuickReviewSystem,
		User:         prompt.Text,
		MaxTokens:    1024,
	}).Get(ctx, &llm); err != nil {
		return 0, err
	}
	return parseQuickScore(llm.Text), nil
}

// reassemblePaper re-runs AssemblePaper with the refined fenced-section
// body. AssemblePaper extracts the sections via its sectionBlock regex,
// fills main.tmpl, writes paper.tex, and (if tectonic is on PATH)
// re-compiles paper.pdf — exactly what we want for the per-round
// recompile. We re-load analysis.md so the refs.bib block is preserved.
func reassemblePaper(ctx workflow.Context, in StageInput, writingBody string) error {
	var analysisBody activities.LoadFileOutput
	_ = workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
		Workspace: in.Workspace, RelPath: "06_analysis/analysis.md",
	}).Get(ctx, &analysisBody)

	var out activities.AssemblePaperOutput
	return workflow.ExecuteActivity(ctx, ActAssemblePaper, activities.AssemblePaperInput{
		RunID:        in.RunID,
		Workspace:    in.Workspace,
		Topic:        in.Topic,
		WritingBody:  writingBody,
		AnalysisBody: analysisBody.Body,
	}).Get(ctx, &out)
}

// parseQuickScore extracts an integer 1-5 from the quick-review LLM
// response. Tries fenced-JSON first, falls back to regex on "overall: N".
// Returns 0 if neither yields a parseable score in [1,5].
func parseQuickScore(text string) int {
	// Try the fenced JSON block first.
	if m := scoreJSONRegex.FindStringSubmatch(text); len(m) >= 2 {
		var q quickScore
		if err := json.Unmarshal([]byte(m[1]), &q); err == nil {
			if q.Overall >= 1 && q.Overall <= 5 {
				return q.Overall
			}
		}
	}
	// Fall back to regex.
	if m := scoreLineRegex.FindStringSubmatch(text); len(m) >= 2 {
		if n, err := strconv.Atoi(m[1]); err == nil && n >= 1 && n <= 5 {
			return n
		}
	}
	return 0
}

// wordCount splits on any run of whitespace and counts non-empty tokens.
// Good enough for a "compress to N words" heuristic; not a real tokenizer.
func wordCount(s string) int {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	tokens := whitespaceSplit.Split(s, -1)
	n := 0
	for _, t := range tokens {
		if t != "" {
			n++
		}
	}
	return n
}

// System messages for the three refine LLM passes. Inline to keep the
// templates package free of stage-specific knowledge it doesn't need.
const (
	refineEditSystem        = "You are a senior research scientist revising your own paper in response to peer review. Address every substantive critique. Preserve quantitative results verbatim. Output six fenced LaTeX blocks tagged with `% section: <name>` — same format as the original writing stage."
	refineCondenseSystem    = "You are a senior editor cutting a paper to a strict word budget. Never drop quantitative results or citations. Trim padding, repetition, and over-long related work. Output six fenced LaTeX blocks tagged with `% section: <name>`."
	refineQuickReviewSystem = "You are a top-tier conference reviewer doing a fast second-pass review on a revised paper. Be terse. Output a fenced JSON block with soundness/novelty/clarity/overall scores 1-5, then 2-3 sentences of justification."
)

package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/internal/bibtex"
	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/internal/pluginhost"
	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/store"
)

// CitationsDeps owns the citation-checking activity. It validates each
// BibTeX entry produced by the writing stage against the OpenAlex and
// Semantic Scholar catalogs via the plugin-host's /platform/search/query
// endpoint.
type CitationsDeps struct {
	Pool          *pgxpool.Pool
	PluginHostURL string
}

type CheckCitationsInput struct {
	RunID     uuid.UUID
	Workspace string
}

// CitationCheck is one row of the citation_check.json artifact.
type CitationCheck struct {
	Key        string  `json:"key"`
	Title      string  `json:"title"`
	Status     string  `json:"status"` // verified | not_found | not_checked
	OpenAlexID string  `json:"openalex_id,omitempty"`
	SemSchID   string  `json:"semantic_scholar_id,omitempty"`
	Similarity float64 `json:"similarity,omitempty"`
}

type CheckCitationsOutput struct {
	ArtifactPath string
	Total        int
	Verified     int
	NotFound     int
	NotChecked   int
}

// CheckCitations parses <workspace>/08_writing/refs.bib and validates
// each entry against OpenAlex (then Semantic Scholar as a fallback). The
// result is written to <workspace>/09_review/citation_check.json and an
// evo.research_artifacts row is inserted. Plugin-host errors soft-fail
// the individual entry to status="not_checked" rather than killing the
// whole stage.
func (d *CitationsDeps) CheckCitations(ctx context.Context, in CheckCitationsInput) (CheckCitationsOutput, error) {
	if in.Workspace == "" {
		return CheckCitationsOutput{}, fmt.Errorf("CheckCitations: Workspace required")
	}
	bibPath := filepath.Join(in.Workspace, "08_writing", "refs.bib")
	body, err := os.ReadFile(bibPath)
	if err != nil {
		// No refs.bib means no citations to check — write an empty
		// artifact so the reviewer prompt has a stable file to read.
		return d.writeArtifact(ctx, in, nil)
	}
	entries, err := bibtex.Parse(string(body))
	if err != nil {
		// Parse error → empty artifact, log nothing fancy. The pipeline
		// continues; reviewers see no citation issues.
		return d.writeArtifact(ctx, in, nil)
	}
	checks := make([]CitationCheck, 0, len(entries))
	for _, e := range entries {
		title := e.Title()
		check := CitationCheck{
			Key:    e.Key,
			Title:  title,
			Status: "not_found",
		}
		if title == "" {
			check.Status = "not_checked"
			checks = append(checks, check)
			continue
		}
		// OpenAlex first.
		if hit, sim, ok := d.lookup(ctx, "search_openalex", title); ok {
			check.Status = "verified"
			check.OpenAlexID = hit.ExternalID
			check.Similarity = sim
			checks = append(checks, check)
			continue
		} else if hit == nil && sim < 0 {
			// Soft-fail signal from lookup: plugin-host unreachable.
			check.Status = "not_checked"
			checks = append(checks, check)
			continue
		}
		// Semantic Scholar fallback.
		if hit, sim, ok := d.lookup(ctx, "search_semantic_scholar", title); ok {
			check.Status = "verified"
			check.SemSchID = hit.ExternalID
			check.Similarity = sim
			checks = append(checks, check)
			continue
		} else if hit == nil && sim < 0 {
			check.Status = "not_checked"
			checks = append(checks, check)
			continue
		}
		checks = append(checks, check)
	}
	return d.writeArtifact(ctx, in, checks)
}

// lookup queries plugin-host and returns the top hit + its similarity
// score iff that similarity meets the 0.8 threshold. The third return
// distinguishes three states:
//   - (hit, sim, true)  → match accepted
//   - (top, sim, false) → top hit found, similarity below threshold
//   - (nil, -1, false)  → plugin-host error / timeout (soft fail)
//   - (nil, 0, false)   → no results at all
func (d *CitationsDeps) lookup(ctx context.Context, source, title string) (*pluginhost.SearchResult, float64, bool) {
	if d.PluginHostURL == "" {
		return nil, -1, false
	}
	results, err := pluginhost.Search(ctx, d.PluginHostURL, source, title, 3)
	if err != nil {
		return nil, -1, false
	}
	if len(results) == 0 {
		return nil, 0, false
	}
	top := results[0]
	sim := jaccardSimilarity(title, top.Title)
	if sim >= 0.8 {
		return &top, sim, true
	}
	return &top, sim, false
}

func (d *CitationsDeps) writeArtifact(ctx context.Context, in CheckCitationsInput, checks []CitationCheck) (CheckCitationsOutput, error) {
	out := CheckCitationsOutput{Total: len(checks)}
	for _, c := range checks {
		switch c.Status {
		case "verified":
			out.Verified++
		case "not_found":
			out.NotFound++
		case "not_checked":
			out.NotChecked++
		}
	}
	if checks == nil {
		checks = []CitationCheck{}
	}
	body, err := json.MarshalIndent(checks, "", "  ")
	if err != nil {
		return out, fmt.Errorf("marshal citation_check: %w", err)
	}
	dir := filepath.Join(in.Workspace, "09_review")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return out, fmt.Errorf("mkdir %s: %w", dir, err)
	}
	full := filepath.Join(dir, "citation_check.json")
	if err := os.WriteFile(full, body, 0o644); err != nil {
		return out, fmt.Errorf("write %s: %w", full, err)
	}
	rel := filepath.Join("09_review", "citation_check.json")
	if d.Pool != nil {
		if _, err := store.InsertArtifact(ctx, d.Pool, store.Artifact{
			RunID: in.RunID,
			Stage: "REVIEW",
			Kind:  "json",
			Name:  "citation_check.json",
			Path:  rel,
			Bytes: int64(len(body)),
		}); err != nil {
			return out, fmt.Errorf("insert artifact: %w", err)
		}
	}
	out.ArtifactPath = rel
	return out, nil
}

// jaccardSimilarity returns the Jaccard token-similarity (intersection
// over union) of two strings after lowercase normalisation and
// punctuation-aware splitting. It's a cheap proxy for "is this the
// same paper title?" — works well for the LLM-clean inputs we produce.
func jaccardSimilarity(a, b string) float64 {
	ta := tokenSet(a)
	tb := tokenSet(b)
	if len(ta) == 0 || len(tb) == 0 {
		return 0
	}
	inter := 0
	for tok := range ta {
		if _, ok := tb[tok]; ok {
			inter++
		}
	}
	union := len(ta) + len(tb) - inter
	if union == 0 {
		return 0
	}
	return float64(inter) / float64(union)
}

func tokenSet(s string) map[string]struct{} {
	out := map[string]struct{}{}
	cur := strings.Builder{}
	flush := func() {
		if cur.Len() == 0 {
			return
		}
		tok := cur.String()
		cur.Reset()
		if len(tok) < 2 {
			return
		}
		out[tok] = struct{}{}
	}
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return out
}

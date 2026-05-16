package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/internal/figures"
	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/store"
)

type FigureDeps struct {
	Pool *pgxpool.Pool
}

type RenderFiguresInput struct {
	RunID     uuid.UUID
	Workspace string
	// AnalysisBody is the ANALYSIS stage's analysis.md, which contains
	// a fenced ```json block that this activity extracts into []Spec.
	AnalysisBody string
}

type RenderFiguresOutput struct {
	Rendered []string // figure ids successfully rendered (with .pdf + .svg on disk)
	Failed   []string // figure ids that failed
	Errs     []string // per-failed-id error message
}

// fencedJSON matches the first ```json ... ``` block in a markdown body
// and captures the inner text.
var fencedJSON = regexp.MustCompile("(?s)```json\\s*(.*?)\\s*```")

// RenderFigures parses the figures.json fenced block out of analysis.md,
// renders each spec to PDF+SVG via gnuplot, and registers each pair as
// an artifact in evo.research_artifacts.
func (d *FigureDeps) RenderFigures(ctx context.Context, in RenderFiguresInput) (RenderFiguresOutput, error) {
	out := RenderFiguresOutput{}
	matches := fencedJSON.FindAllStringSubmatch(in.AnalysisBody, -1)
	var specs []figures.Spec
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		body := strings.TrimSpace(m[1])
		// Prefer a JSON array body; tolerate either array or single-object form.
		var arr []figures.Spec
		if err := json.Unmarshal([]byte(body), &arr); err == nil && len(arr) > 0 {
			specs = append(specs, arr...)
			continue
		}
		var single figures.Spec
		if err := json.Unmarshal([]byte(body), &single); err == nil && single.ID != "" {
			specs = append(specs, single)
		}
	}
	if len(specs) == 0 {
		return out, nil // no figures requested; not an error
	}
	outdir := filepath.Join(in.Workspace, "07_figures")
	results := figures.RenderAll(specs, outdir)
	for _, r := range results {
		if r.Err != nil {
			out.Failed = append(out.Failed, r.ID)
			out.Errs = append(out.Errs, r.Err.Error())
			_ = os.WriteFile(filepath.Join(outdir, r.ID+".error.txt"), []byte(r.Err.Error()), 0o644)
			continue
		}
		out.Rendered = append(out.Rendered, r.ID)
		// Register both PDF + SVG as artifacts.
		for _, p := range []struct {
			path, kind string
		}{
			{r.PDFPath, "pdf"},
			{r.SVGPath, "figure"},
		} {
			fi, _ := os.Stat(p.path)
			rel, _ := filepath.Rel(in.Workspace, p.path)
			bytes := int64(0)
			if fi != nil {
				bytes = fi.Size()
			}
			if _, err := store.InsertArtifact(ctx, d.Pool, store.Artifact{
				RunID: in.RunID, Stage: "FIGURE_GEN", Kind: p.kind, Name: filepath.Base(p.path), Path: rel, Bytes: bytes,
			}); err != nil {
				return out, fmt.Errorf("insert figure artifact: %w", err)
			}
		}
	}
	// Write manifest.json so the WRITING stage can reference figures by id.
	manifest := map[string]any{"rendered": out.Rendered, "failed": out.Failed}
	mb, _ := json.MarshalIndent(manifest, "", "  ")
	mfPath := filepath.Join(outdir, "manifest.json")
	_ = os.WriteFile(mfPath, mb, 0o644)
	rel, _ := filepath.Rel(in.Workspace, mfPath)
	_, _ = store.InsertArtifact(ctx, d.Pool, store.Artifact{
		RunID: in.RunID, Stage: "FIGURE_GEN", Kind: "json", Name: "manifest.json", Path: rel, Bytes: int64(len(mb)),
	})
	return out, nil
}

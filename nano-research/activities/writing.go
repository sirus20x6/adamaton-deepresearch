package activities

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/internal/tectonic"
	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/internal/templates"
	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/store"
)

type WritingDeps struct {
	Pool *pgxpool.Pool
}

type AssemblePaperInput struct {
	RunID         uuid.UUID
	Workspace     string
	Topic         string
	WritingBody   string // LLM output containing 6 fenced LaTeX sections
	// AnalysisBody contains the refs.bib fenced block (refs.bib emitted
	// alongside the analysis JSON). Empty acceptable; resulting paper
	// will compile without bibliography.
	AnalysisBody string
}

type AssemblePaperOutput struct {
	TexPath  string // workspace-relative
	PDFPath  string // workspace-relative; empty if tectonic skipped/failed
	Note     string
}

// sectionBlock matches `% section: <name>\n... body ...\n```` blocks in the
// WRITING LLM output. The language tag on the opening fence is optional.
var sectionBlock = regexp.MustCompile("(?s)```[a-zA-Z]*\\s*% section: (\\w+)\\s*\\n(.*?)\\n```")

// bibtexBlock pulls the refs.bib fenced block out of analysis.md.
var bibtexBlock = regexp.MustCompile("(?s)```(?:bib(?:tex)?)?\\s*((?:@\\w+\\{|%).*?)\\n```")

// AssemblePaper extracts the 6 sections from WritingBody, fills the
// main.tmpl LaTeX template, writes paper.tex + refs.bib to 08_writing/,
// and (if tectonic is available) compiles to paper.pdf.
func (d *WritingDeps) AssemblePaper(ctx context.Context, in AssemblePaperInput) (AssemblePaperOutput, error) {
	dir := filepath.Join(in.Workspace, "08_writing")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return AssemblePaperOutput{}, err
	}

	// Symlink figures/ → ../07_figures so \includegraphics{figures/<id>}
	// resolves without copying.
	figLink := filepath.Join(dir, "figures")
	_ = os.Remove(figLink)
	if err := os.Symlink(filepath.Join("..", "07_figures"), figLink); err != nil {
		// Non-fatal: WRITING can still produce a PDF with [figure unavailable] placeholders.
	}

	sections := map[string]string{}
	for _, m := range sectionBlock.FindAllStringSubmatch(in.WritingBody, -1) {
		name := strings.TrimSpace(m[1])
		body := strings.TrimSpace(m[2])
		sections[name] = body
	}

	paper := templates.PaperData{
		Title:      in.Topic,
		Abstract:   sections["abstract"],
		Intro:      sections["intro"],
		Method:     sections["method"],
		Results:    sections["results"],
		Discussion: sections["discussion"],
		Conclusion: sections["conclusion"],
	}
	tex, err := templates.RenderLatex("main.tmpl", paper)
	if err != nil {
		return AssemblePaperOutput{}, fmt.Errorf("render main.tmpl: %w", err)
	}
	texPath := filepath.Join(dir, "paper.tex")
	if err := os.WriteFile(texPath, []byte(tex), 0o644); err != nil {
		return AssemblePaperOutput{}, err
	}
	relTex, _ := filepath.Rel(in.Workspace, texPath)
	_, _ = store.InsertArtifact(ctx, d.Pool, store.Artifact{
		RunID: in.RunID, Stage: "WRITING", Kind: "tex", Name: "paper.tex", Path: relTex, Bytes: int64(len(tex)),
	})

	// Extract refs.bib if present in ANALYSIS body.
	if m := bibtexBlock.FindStringSubmatch(in.AnalysisBody); len(m) >= 2 {
		bib := strings.TrimSpace(m[1])
		bibPath := filepath.Join(dir, "refs.bib")
		_ = os.WriteFile(bibPath, []byte(bib), 0o644)
	}

	out := AssemblePaperOutput{TexPath: relTex}

	pdf, log, err := tectonic.Compile(texPath)
	if err != nil {
		if errors.Is(err, tectonic.ErrNotInstalled) {
			out.Note = "tectonic not installed; paper.tex written but no PDF compiled"
			return out, nil
		}
		out.Note = "tectonic failed: " + log
		return out, nil
	}
	relPDF, _ := filepath.Rel(in.Workspace, pdf)
	fi, _ := os.Stat(pdf)
	pdfBytes := int64(0)
	if fi != nil {
		pdfBytes = fi.Size()
	}
	_, _ = store.InsertArtifact(ctx, d.Pool, store.Artifact{
		RunID: in.RunID, Stage: "WRITING", Kind: "pdf", Name: "paper.pdf", Path: relPDF, Bytes: pdfBytes,
	})
	out.PDFPath = relPDF
	return out, nil
}

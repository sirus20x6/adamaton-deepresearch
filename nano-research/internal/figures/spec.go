// Package figures owns the FigureSpec → renderer path. A spec describes one
// plot the WRITING stage will embed; the FIGURE_GEN stage renders each spec
// to PDF (publication) + SVG (web preview).
//
// Two renderer backends live in this package:
//
//   - gnuplot subprocess (this file) — always available, no extra deps.
//   - matplotlib sidecar (client.go) — higher quality, more kinds, but needs
//     the figure-renderer service to be running.
//
// RenderAll (in client.go) dispatches between the two based on the
// FIGURE_RENDERER_URL environment variable.
package figures

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Spec is the FigureSpec the ANALYSIS stage emits. Kind discriminates
// the rendering style; shared fields cover the simple case. Bad specs
// don't crash the pipeline — RenderAll returns a per-spec error and the
// WRITING stage substitutes a "[figure unavailable]" note.
//
// Kinds:
//   - line | bar | scatter | errorbar — use Series.
//   - heatmap                          — use Matrix + Row/ColLabels.
//   - box                              — use Groups.
//   - subplot_grid                     — use Rows/Cols/Panels (recursive).
//
// Only the matplotlib sidecar handles heatmap / box / subplot_grid; the
// gnuplot fallback returns an error for those.
type Spec struct {
	ID      string   `json:"id"`
	Kind    string   `json:"kind"`
	Title   string   `json:"title"`
	XLabel  string   `json:"xlabel"`
	YLabel  string   `json:"ylabel"`
	Series  []Series `json:"series"`
	Caption string   `json:"caption"`

	// heatmap
	Matrix    [][]float64 `json:"matrix,omitempty"`
	RowLabels []string    `json:"row_labels,omitempty"`
	ColLabels []string    `json:"col_labels,omitempty"`

	// box
	Groups []BoxGroup `json:"groups,omitempty"`

	// subplot_grid
	Rows   int    `json:"rows,omitempty"`
	Cols   int    `json:"cols,omitempty"`
	Panels []Spec `json:"panels,omitempty"`
}

type Series struct {
	Name string    `json:"name"`
	Xs   []float64 `json:"xs"`
	Ys   []float64 `json:"ys"`
	Errs []float64 `json:"errs,omitempty"` // optional, errorbar Kind only
}

type BoxGroup struct {
	Name   string    `json:"name"`
	Values []float64 `json:"values"`
}

// RenderResult records what was rendered (or why it failed).
type RenderResult struct {
	ID      string
	PDFPath string
	SVGPath string
	Err     error
}

// renderViaGnuplot writes one .pdf and one .svg per spec into outdir using
// the gnuplot subprocess path. This is the fallback when FIGURE_RENDERER_URL
// is unset. Returns one RenderResult per input.
func renderViaGnuplot(specs []Spec, outdir string) []RenderResult {
	if err := os.MkdirAll(outdir, 0o755); err != nil {
		return errResults(specs, fmt.Errorf("mkdir %s: %w", outdir, err))
	}
	out := make([]RenderResult, 0, len(specs))
	for _, sp := range specs {
		out = append(out, renderOneGnuplot(sp, outdir))
	}
	return out
}

func renderOneGnuplot(sp Spec, outdir string) RenderResult {
	res := RenderResult{ID: sp.ID}
	if sp.ID == "" {
		res.Err = fmt.Errorf("spec missing id")
		return res
	}
	switch sp.Kind {
	case "heatmap", "box", "subplot_grid":
		res.Err = fmt.Errorf("spec %s: kind %q only supported by matplotlib sidecar (set FIGURE_RENDERER_URL)", sp.ID, sp.Kind)
		return res
	}
	if len(sp.Series) == 0 {
		res.Err = fmt.Errorf("spec %s: no series", sp.ID)
		return res
	}
	for _, term := range []struct {
		ext, terminal string
	}{
		{"pdf", "pdfcairo size 5,3.5 enhanced font 'Helvetica,10'"},
		{"svg", "svg size 720,500 dynamic"},
	} {
		outPath := filepath.Join(outdir, sp.ID+"."+term.ext)
		gpScript := buildGnuplot(sp, term.terminal, outPath)
		scriptPath := filepath.Join(outdir, sp.ID+"."+term.ext+".gp")
		if err := os.WriteFile(scriptPath, []byte(gpScript), 0o644); err != nil {
			res.Err = fmt.Errorf("write gp script: %w", err)
			return res
		}
		cmd := exec.Command("gnuplot", scriptPath)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			res.Err = fmt.Errorf("gnuplot %s: %w (%s)", sp.ID, err, strings.TrimSpace(stderr.String()))
			return res
		}
		if term.ext == "pdf" {
			res.PDFPath = outPath
		} else {
			res.SVGPath = outPath
		}
	}
	return res
}

func buildGnuplot(sp Spec, terminal, outPath string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "set terminal %s\n", terminal)
	fmt.Fprintf(&b, "set output %q\n", outPath)
	if sp.Title != "" {
		fmt.Fprintf(&b, "set title %q\n", sp.Title)
	}
	if sp.XLabel != "" {
		fmt.Fprintf(&b, "set xlabel %q\n", sp.XLabel)
	}
	if sp.YLabel != "" {
		fmt.Fprintf(&b, "set ylabel %q\n", sp.YLabel)
	}
	b.WriteString("set key outside\nset grid\n")

	// All Kind variants use inline `'-'` data blocks per series. This
	// keeps the .gp file self-contained — no separate .dat files.
	plotCmd := "plot "
	plotParts := []string{}
	using := "1:2"
	style := "with linespoints lw 2"
	switch sp.Kind {
	case "bar":
		style = "with boxes fill solid 0.5"
	case "scatter":
		style = "with points pt 7 ps 1"
	case "errorbar":
		using = "1:2:3"
		style = "with yerrorbars"
	}
	for _, ser := range sp.Series {
		plotParts = append(plotParts, fmt.Sprintf("'-' using %s title %q %s", using, ser.Name, style))
	}
	b.WriteString(plotCmd + strings.Join(plotParts, ", ") + "\n")
	for _, ser := range sp.Series {
		for i := range ser.Xs {
			x := ser.Xs[i]
			y := 0.0
			if i < len(ser.Ys) {
				y = ser.Ys[i]
			}
			if sp.Kind == "errorbar" && i < len(ser.Errs) {
				fmt.Fprintf(&b, "%g %g %g\n", x, y, ser.Errs[i])
			} else {
				fmt.Fprintf(&b, "%g %g\n", x, y)
			}
		}
		b.WriteString("e\n")
	}
	return b.String()
}

func errResults(specs []Spec, err error) []RenderResult {
	out := make([]RenderResult, 0, len(specs))
	for _, sp := range specs {
		out = append(out, RenderResult{ID: sp.ID, Err: err})
	}
	return out
}

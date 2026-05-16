// Renderer dispatch: pick the matplotlib sidecar when FIGURE_RENDERER_URL is
// set, fall back to the gnuplot subprocess otherwise. The sidecar handles
// the richer Kinds (heatmap / box / subplot_grid); gnuplot handles only the
// line / bar / scatter / errorbar quartet.
//
// If the sidecar is reachable but a single spec fails (HTTP error, bad
// payload, timeout), that spec falls back to gnuplot. Other specs in the
// batch are unaffected. If the sidecar URL itself can't be parsed, every
// spec falls through to gnuplot.

package figures

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// RenderAll writes one .pdf and one .svg per spec into outdir. Returns one
// RenderResult per input. When FIGURE_RENDERER_URL is set in the environment,
// each spec is rendered via the matplotlib sidecar; failures fall back to
// gnuplot on a per-spec basis. When the env var is empty, behaviour is
// identical to the pre-sidecar code path.
func RenderAll(specs []Spec, outdir string) []RenderResult {
	if err := os.MkdirAll(outdir, 0o755); err != nil {
		return errResults(specs, fmt.Errorf("mkdir %s: %w", outdir, err))
	}
	sidecarURL := os.Getenv("FIGURE_RENDERER_URL")
	if sidecarURL == "" {
		return renderViaGnuplot(specs, outdir)
	}
	if _, err := url.Parse(sidecarURL); err != nil {
		// Bad URL → degrade to gnuplot entirely.
		return renderViaGnuplot(specs, outdir)
	}
	out := make([]RenderResult, 0, len(specs))
	client := &http.Client{Timeout: 30 * time.Second}
	for _, sp := range specs {
		r := renderOneSidecar(client, sidecarURL, sp, outdir)
		if r.Err != nil {
			// Per-spec fallback: try gnuplot for this one. Heatmap / box /
			// subplot_grid will still fail there, but the error message
			// will at least make that obvious.
			fallback := renderOneGnuplot(sp, outdir)
			if fallback.Err == nil {
				out = append(out, fallback)
				continue
			}
			// Preserve the sidecar error since it's the more informative one.
		}
		out = append(out, r)
	}
	return out
}

// renderOneSidecar POSTs the spec to {url}/render and writes the returned
// pdf + svg parts to outdir/<id>.pdf and outdir/<id>.svg.
func renderOneSidecar(client *http.Client, sidecarURL string, sp Spec, outdir string) RenderResult {
	res := RenderResult{ID: sp.ID}
	if sp.ID == "" {
		res.Err = fmt.Errorf("spec missing id")
		return res
	}

	endpoint, err := url.JoinPath(sidecarURL, "render")
	if err != nil {
		res.Err = fmt.Errorf("build sidecar url: %w", err)
		return res
	}

	body, err := json.Marshal(map[string]any{"spec": sp})
	if err != nil {
		res.Err = fmt.Errorf("marshal spec %s: %w", sp.ID, err)
		return res
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		res.Err = fmt.Errorf("build request: %w", err)
		return res
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		res.Err = fmt.Errorf("sidecar POST %s: %w", sp.ID, err)
		return res
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		res.Err = fmt.Errorf("sidecar %s: HTTP %d: %s", sp.ID, resp.StatusCode, string(b))
		return res
	}

	pdfBytes, svgBytes, err := parseMultipartResponse(resp)
	if err != nil {
		res.Err = fmt.Errorf("parse sidecar response %s: %w", sp.ID, err)
		return res
	}
	if len(pdfBytes) == 0 || len(svgBytes) == 0 {
		res.Err = fmt.Errorf("sidecar %s: empty pdf or svg part", sp.ID)
		return res
	}

	pdfPath := filepath.Join(outdir, sp.ID+".pdf")
	svgPath := filepath.Join(outdir, sp.ID+".svg")
	if err := os.WriteFile(pdfPath, pdfBytes, 0o644); err != nil {
		res.Err = fmt.Errorf("write pdf %s: %w", pdfPath, err)
		return res
	}
	if err := os.WriteFile(svgPath, svgBytes, 0o644); err != nil {
		res.Err = fmt.Errorf("write svg %s: %w", svgPath, err)
		return res
	}
	res.PDFPath = pdfPath
	res.SVGPath = svgPath
	return res
}

// parseMultipartResponse reads the multipart body and pulls out the parts
// named "pdf" and "svg" (Content-Disposition form-data name attribute).
func parseMultipartResponse(resp *http.Response) (pdfBytes, svgBytes []byte, err error) {
	contentType := resp.Header.Get("Content-Type")
	mediaType, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return nil, nil, fmt.Errorf("parse content-type: %w", err)
	}
	if mediaType != "multipart/form-data" && mediaType != "multipart/mixed" {
		return nil, nil, fmt.Errorf("unexpected media type %q", mediaType)
	}
	boundary, ok := params["boundary"]
	if !ok {
		return nil, nil, fmt.Errorf("missing multipart boundary")
	}
	mr := multipart.NewReader(resp.Body, boundary)
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, nil, fmt.Errorf("read part: %w", err)
		}
		name := part.FormName()
		if name == "" {
			// Fall back to Content-Type when Content-Disposition is absent.
			ct := part.Header.Get("Content-Type")
			switch ct {
			case "application/pdf":
				name = "pdf"
			case "image/svg+xml":
				name = "svg"
			}
		}
		buf, err := io.ReadAll(part)
		_ = part.Close()
		if err != nil {
			return nil, nil, fmt.Errorf("read part body: %w", err)
		}
		switch name {
		case "pdf":
			pdfBytes = buf
		case "svg":
			svgBytes = buf
		}
	}
	if pdfBytes == nil {
		return nil, nil, fmt.Errorf("multipart response missing pdf part")
	}
	if svgBytes == nil {
		return nil, nil, fmt.Errorf("multipart response missing svg part")
	}
	return pdfBytes, svgBytes, nil
}

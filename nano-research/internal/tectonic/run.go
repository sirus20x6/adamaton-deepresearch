// Package tectonic wraps the tectonic LaTeX compiler so the WRITING
// stage can produce paper.pdf without dragging in TeXLive. tectonic
// ships a single statically-linked arm64 binary; the runtime image
// installs it via apk.
package tectonic

import (
	"bytes"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
)

// ErrNotInstalled is returned when the tectonic binary is missing from
// PATH. Callers should treat this as a soft failure and skip PDF
// compilation rather than failing the run.
var ErrNotInstalled = errors.New("tectonic: binary not on PATH; install via apk add tectonic")

// Compile runs `tectonic --outdir <dir> --chatter minimal --keep-logs <root>.tex`.
// Returns the path to the produced PDF + tectonic's stdout/stderr tail
// for error reporting. The .tex file MUST already be at sourcePath; we
// don't copy it.
func Compile(sourcePath string) (pdfPath string, log string, err error) {
	if _, err := exec.LookPath("tectonic"); err != nil {
		return "", "", ErrNotInstalled
	}
	dir := filepath.Dir(sourcePath)
	root := strings.TrimSuffix(filepath.Base(sourcePath), filepath.Ext(sourcePath))
	cmd := exec.Command("tectonic",
		"--outdir", dir,
		"--chatter", "minimal",
		"--keep-logs",
		sourcePath,
	)
	var stderr, stdout bytes.Buffer
	cmd.Stderr = &stderr
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		return "", tail(stdout.String()+"\n"+stderr.String(), 2048),
			fmt.Errorf("tectonic: %w", err)
	}
	return filepath.Join(dir, root+".pdf"), tail(stdout.String(), 1024), nil
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "…" + s[len(s)-n:]
}

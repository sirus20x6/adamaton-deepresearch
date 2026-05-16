package activities

import (
	"context"
	"os"
	"path/filepath"
)

type LoadFileDeps struct{}

type LoadFileInput struct {
	Workspace string
	RelPath   string
}

type LoadFileOutput struct {
	Body string
}

// LoadFile reads a workspace-relative file into a string. Errors when
// the file is missing — soft handling belongs in the workflow.
func (d *LoadFileDeps) LoadFile(ctx context.Context, in LoadFileInput) (LoadFileOutput, error) {
	full := filepath.Join(in.Workspace, in.RelPath)
	b, err := os.ReadFile(full)
	if err != nil {
		return LoadFileOutput{}, err
	}
	return LoadFileOutput{Body: string(b)}, nil
}

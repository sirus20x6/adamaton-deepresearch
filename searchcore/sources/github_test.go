package sources

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// writeFakeGh writes an executable shell script that impersonates the
// `gh` CLI. It dispatches on the API path passed as an argument and emits
// canned JSON on stdout. Returns the absolute path to the script so the
// GitHub adapter's exec.LookPath(GhBinary) resolves it directly.
//
// The script greps its own argv for the distinguishing path fragment
// rather than relying on positional args, because the adapter calls gh as
//
//	gh api -X GET search/repositories -f q=<query>
//	gh api -X GET search/code         -f q=<query>
//	gh api repos/<owner>/<repo>/readme
func writeFakeGh(t *testing.T, readmeB64 string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake gh shell-out test is POSIX-only")
	}
	dir := t.TempDir()
	script := `#!/bin/sh
args="$*"
case "$args" in
  *search/repositories*)
    cat <<'JSON'
{"items":[{"html_url":"https://github.com/owner/repo","full_name":"owner/repo","description":"a useful repo"}]}
JSON
    ;;
  *search/code*)
    cat <<'JSON'
{"items":[{"html_url":"https://github.com/owner/repo/blob/main/main.go","name":"main.go","path":"main.go","repository":{"full_name":"owner/repo"}}]}
JSON
    ;;
  *readme*)
    cat <<JSON
{"name":"README.md","encoding":"base64","content":"` + readmeB64 + `"}
JSON
    ;;
  *)
    echo "unexpected gh invocation: $args" >&2
    exit 3
    ;;
esac
`
	path := filepath.Join(dir, "gh")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake gh: %v", err)
	}
	return path
}

func TestGitHubSearch(t *testing.T) {
	gh := writeFakeGh(t, "")
	g := &GitHub{GhBinary: gh}
	if g.ID() != "github" {
		t.Errorf("ID = %q, want github", g.ID())
	}
	if g.Trust() != 0.6 {
		t.Errorf("Trust = %v, want 0.6", g.Trust())
	}

	hits, err := g.Search(context.Background(), "temporal workflow", 10)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	// Repo result comes first, then the code match.
	if len(hits) != 2 {
		t.Fatalf("hits = %d, want 2", len(hits))
	}
	if hits[0].URL != "https://github.com/owner/repo" || hits[0].Title != "owner/repo" {
		t.Errorf("hit[0] (repo) = %+v, unexpected", hits[0])
	}
	if hits[0].Snippet != "a useful repo" {
		t.Errorf("hit[0].Snippet = %q, want repo description", hits[0].Snippet)
	}
	// Code hit title is "<full_name>:<path>".
	if hits[1].Title != "owner/repo:main.go" {
		t.Errorf("hit[1].Title = %q, want owner/repo:main.go", hits[1].Title)
	}
	if hits[1].Trust != 0.6 {
		t.Errorf("hit[1].Trust = %v, want 0.6", hits[1].Trust)
	}
}

func TestGitHubSearchNCap(t *testing.T) {
	gh := writeFakeGh(t, "")
	g := &GitHub{GhBinary: gh}
	// n = 1 means only the repo result survives; the code branch is skipped
	// once out is already full.
	hits, err := g.Search(context.Background(), "q", 1)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(hits) != 1 {
		t.Fatalf("hits = %d, want 1 (n cap)", len(hits))
	}
	if hits[0].URL != "https://github.com/owner/repo" {
		t.Errorf("hit[0].URL = %q, want repo URL", hits[0].URL)
	}
}

func TestGitHubFetchReadme(t *testing.T) {
	readme := "# owner/repo\n\nThis is the README body."
	b64 := base64.StdEncoding.EncodeToString([]byte(readme))
	gh := writeFakeGh(t, b64)
	g := &GitHub{GhBinary: gh}

	// Point the workspace at a temp dir so the README stash is sandboxed.
	ws := t.TempDir()
	t.Setenv("NANO_RESEARCH_WORKSPACE", ws)

	content, err := g.Fetch(context.Background(), "https://github.com/owner/repo/blob/main/main.go")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if content.Title != "owner/repo" {
		t.Errorf("Title = %q, want owner/repo", content.Title)
	}
	if !strings.Contains(content.Snippet, "README body") {
		t.Errorf("Snippet = %q, want README body excerpt", content.Snippet)
	}
	// Artifact path is under the workspace and holds the decoded README.
	wantPath := filepath.Join(ws, "github", "owner_repo_README.md")
	if content.ArtifactPath != wantPath {
		t.Errorf("ArtifactPath = %q, want %q", content.ArtifactPath, wantPath)
	}
	body, err := os.ReadFile(content.ArtifactPath)
	if err != nil {
		t.Fatalf("read stashed README: %v", err)
	}
	if string(body) != readme {
		t.Errorf("stashed README = %q, want decoded original", string(body))
	}
}

func TestGitHubFetchBadURL(t *testing.T) {
	gh := writeFakeGh(t, "")
	g := &GitHub{GhBinary: gh}
	_, err := g.Fetch(context.Background(), "https://example.com/not-github")
	if err == nil {
		t.Fatal("expected error parsing owner/repo from non-github URL")
	}
	if !strings.Contains(err.Error(), "cannot parse owner/repo") {
		t.Errorf("err = %v, want owner/repo parse error", err)
	}
}

func TestGitHubMissingBinary(t *testing.T) {
	// A GhBinary that isn't on PATH (and not an absolute existing file)
	// surfaces errGhMissing from both Search and Fetch.
	g := &GitHub{GhBinary: "definitely-not-a-real-gh-binary-xyz"}
	if _, err := g.Search(context.Background(), "q", 5); !errors.Is(err, errGhMissing) {
		t.Errorf("Search err = %v, want errGhMissing", err)
	}
	if _, err := g.Fetch(context.Background(), "https://github.com/owner/repo"); !errors.Is(err, errGhMissing) {
		t.Errorf("Fetch err = %v, want errGhMissing", err)
	}
}

func TestSplitGitHubURL(t *testing.T) {
	cases := []struct {
		in          string
		owner, repo string
		ok          bool
	}{
		{"https://github.com/owner/repo", "owner", "repo", true},
		{"https://github.com/owner/repo/blob/main/file.go", "owner", "repo", true},
		{"http://github.com/a/b/tree/main", "a", "b", true},
		{"github.com/x/y", "x", "y", true},
		{"https://example.com/not-github", "", "", false},
		{"https://github.com/onlyowner", "", "", false},
	}
	for _, c := range cases {
		owner, repo, ok := splitGitHubURL(c.in)
		if ok != c.ok || owner != c.owner || repo != c.repo {
			t.Errorf("splitGitHubURL(%q) = (%q,%q,%v), want (%q,%q,%v)",
				c.in, owner, repo, ok, c.owner, c.repo, c.ok)
		}
	}
}

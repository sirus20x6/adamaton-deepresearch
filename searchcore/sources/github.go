package sources

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// GitHub is the code/repo adapter. Trust = 0.6 (popular repos with stars
// and active maintenance are reasonably authoritative for engineering
// questions; bias is down-tuned by the strategy if e.g. star count is low).
//
// Wraps the `gh` CLI via os/exec to ride GitHub's auth-token cache rather
// than the project hosting an additional secret. This matches the existing
// convention in plugin-host and other Adamaton components that shell out
// to gh rather than depending on github.com/google/go-github.
//
// Workspace artifacts (README dumps) land under ${NANO_RESEARCH_WORKSPACE}/github
// when that env var is set; otherwise os.TempDir() is used as a fallback so
// the adapter still works during unit tests / local CLI invocations.
type GitHub struct {
	// GhBinary is the executable name/path. Defaults to "gh". Override
	// for tests that want to point at a stub.
	GhBinary string
}

func NewGitHub() *GitHub {
	return &GitHub{GhBinary: "gh"}
}

func (g *GitHub) ID() string     { return "github" }
func (g *GitHub) Trust() float64 { return 0.6 }

// errGhMissing is returned by Search/Fetch when `gh` is not on PATH.
var errGhMissing = errors.New("github: gh CLI not found on PATH (install gh and run `gh auth login`)")

type ghCodeHit struct {
	HTMLURL string `json:"html_url"`
	Name    string `json:"name"`
	Path    string `json:"path"`
	Repo    struct {
		FullName string `json:"full_name"`
	} `json:"repository"`
}

type ghCodeResp struct {
	Items []ghCodeHit `json:"items"`
}

type ghRepoHit struct {
	HTMLURL     string `json:"html_url"`
	FullName    string `json:"full_name"`
	Description string `json:"description"`
}

type ghRepoResp struct {
	Items []ghRepoHit `json:"items"`
}

// Search runs both `search/repositories` and `search/code` against the
// GitHub API, then merges the results — repos first (higher signal per
// hit), then code matches. Total capped at n.
func (g *GitHub) Search(ctx context.Context, query string, n int) ([]searchcore.AdapterHit, error) {
	if _, err := exec.LookPath(g.binName()); err != nil {
		return nil, errGhMissing
	}
	if n <= 0 {
		n = 10
	}

	out := make([]searchcore.AdapterHit, 0, n)

	// 1) repositories
	repoBytes, err := g.runGh(ctx, "api", "-X", "GET", "search/repositories", "-f", "q="+query)
	if err == nil {
		var rr ghRepoResp
		if jerr := json.Unmarshal(repoBytes, &rr); jerr == nil {
			for _, r := range rr.Items {
				if len(out) >= n {
					break
				}
				out = append(out, searchcore.AdapterHit{
					URL:     r.HTMLURL,
					Title:   r.FullName,
					Snippet: r.Description,
					Trust:   g.Trust(),
				})
			}
		}
	}

	// 2) code
	if len(out) < n {
		codeBytes, err := g.runGh(ctx, "api", "-X", "GET", "search/code", "-f", "q="+query)
		if err == nil {
			var cr ghCodeResp
			if jerr := json.Unmarshal(codeBytes, &cr); jerr == nil {
				for _, c := range cr.Items {
					if len(out) >= n {
						break
					}
					title := c.Repo.FullName
					if c.Path != "" {
						title = c.Repo.FullName + ":" + c.Path
					}
					out = append(out, searchcore.AdapterHit{
						URL:     c.HTMLURL,
						Title:   title,
						Snippet: c.Name,
						Trust:   g.Trust(),
					})
				}
			}
		}
	}

	return out, nil
}

type ghReadmeResp struct {
	Content  string `json:"content"`
	Encoding string `json:"encoding"`
	Name     string `json:"name"`
}

// Fetch resolves a GitHub html URL to its repo README via
// `gh api repos/{owner}/{repo}/readme`, decodes the base64 content, and
// stashes a copy under ${NANO_RESEARCH_WORKSPACE}/github/. Returns
// AdapterContent.ArtifactPath pointing at the stash so downstream
// activities don't have to re-fetch.
func (g *GitHub) Fetch(ctx context.Context, hitURL string) (searchcore.AdapterContent, error) {
	if _, err := exec.LookPath(g.binName()); err != nil {
		return searchcore.AdapterContent{}, errGhMissing
	}

	owner, repo, ok := splitGitHubURL(hitURL)
	if !ok {
		return searchcore.AdapterContent{URL: hitURL},
			fmt.Errorf("github: cannot parse owner/repo from URL %q", hitURL)
	}

	readmeBytes, err := g.runGh(ctx, "api", fmt.Sprintf("repos/%s/%s/readme", owner, repo))
	if err != nil {
		return searchcore.AdapterContent{URL: hitURL}, fmt.Errorf("github: fetch readme: %w", err)
	}

	var rr ghReadmeResp
	if err := json.Unmarshal(readmeBytes, &rr); err != nil {
		return searchcore.AdapterContent{URL: hitURL}, fmt.Errorf("github: decode readme json: %w", err)
	}

	body := rr.Content
	if rr.Encoding == "base64" || rr.Encoding == "" {
		// GitHub's base64 is line-wrapped — strip whitespace before decoding.
		raw := strings.Map(func(r rune) rune {
			if r == '\n' || r == '\r' || r == ' ' || r == '\t' {
				return -1
			}
			return r
		}, rr.Content)
		decoded, derr := base64.StdEncoding.DecodeString(raw)
		if derr != nil {
			return searchcore.AdapterContent{URL: hitURL},
				fmt.Errorf("github: decode base64 readme: %w", derr)
		}
		body = string(decoded)
	}

	workspace := os.Getenv("NANO_RESEARCH_WORKSPACE")
	if workspace == "" {
		workspace = os.TempDir()
	}
	dir := filepath.Join(workspace, "github")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return searchcore.AdapterContent{URL: hitURL}, fmt.Errorf("github: mkdir workspace: %w", err)
	}
	artifactPath := filepath.Join(dir, fmt.Sprintf("%s_%s_README.md", owner, repo))
	if err := os.WriteFile(artifactPath, []byte(body), 0o644); err != nil {
		return searchcore.AdapterContent{URL: hitURL}, fmt.Errorf("github: write README: %w", err)
	}

	title := owner + "/" + repo
	snippet := body
	if len(snippet) > 500 {
		snippet = snippet[:500]
	}

	return searchcore.AdapterContent{
		URL:          hitURL,
		Title:        title,
		Snippet:      snippet,
		ArtifactPath: artifactPath,
	}, nil
}

// runGh executes the gh CLI with the given args and returns stdout.
// Stderr is captured into the returned error on non-zero exit.
func (g *GitHub) runGh(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, g.binName(), args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("gh %s: %w (stderr: %s)",
			strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func (g *GitHub) binName() string {
	if g.GhBinary != "" {
		return g.GhBinary
	}
	return "gh"
}

// splitGitHubURL extracts owner and repo from a github.com URL.
// Accepts forms like:
//
//	https://github.com/owner/repo
//	https://github.com/owner/repo/blob/main/file.go
//	https://github.com/owner/repo/...
func splitGitHubURL(s string) (owner, repo string, ok bool) {
	// Strip scheme + host.
	for _, prefix := range []string{
		"https://github.com/",
		"http://github.com/",
		"github.com/",
	} {
		if strings.HasPrefix(s, prefix) {
			s = strings.TrimPrefix(s, prefix)
			break
		}
	}
	parts := strings.Split(s, "/")
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

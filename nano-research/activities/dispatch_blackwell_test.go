package activities

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestShellQuoteNano(t *testing.T) {
	cases := []struct{ in, want string }{
		{"plain", "'plain'"},
		{"/tmp/nano-abc/repo", "'/tmp/nano-abc/repo'"},
		{"it's", `'it'\''s'`},
		{"", "''"},
	}
	for _, c := range cases {
		if got := shellQuoteNano(c.in); got != c.want {
			t.Errorf("shellQuoteNano(%q) = %s, want %s", c.in, got, c.want)
		}
	}
}

func TestJoinShell(t *testing.T) {
	got := joinShell([]string{"python", "../exec_experiments.py", "--workspace", "/tmp/nano x"})
	want := `'python' '../exec_experiments.py' '--workspace' '/tmp/nano x'`
	if got != want {
		t.Errorf("joinShell = %s, want %s", got, want)
	}
}

func TestTailStringNano(t *testing.T) {
	if got := tailStringNano("short", 100); got != "short" {
		t.Errorf("tailStringNano(short) = %q", got)
	}
	long := strings.Repeat("a", 50) + "TAIL"
	got := tailStringNano(long, 4)
	if !strings.HasPrefix(got, "...(truncated)...") || !strings.HasSuffix(got, "TAIL") {
		t.Errorf("tailStringNano(long) = %q", got)
	}
}

// Input-validation contract: with no host configured the activity must
// refuse immediately (the workflow's env-gated swap should have routed
// to ExecuteStub), and with a host set it must reject empty Workspace /
// Cmd before any ssh/rsync side effects.
func TestDispatchToBlackwellValidation(t *testing.T) {
	d := &DispatchBlackwellDeps{}
	ctx := context.Background()
	runID := uuid.New()

	t.Run("no host", func(t *testing.T) {
		t.Setenv("NANO_BLACKWELL_HOST", "")
		_, err := d.DispatchToBlackwell(ctx, DispatchBlackwellInput{
			RunID: runID, Workspace: "/tmp/x", Cmd: []string{"true"},
		})
		if err == nil || !strings.Contains(err.Error(), "NANO_BLACKWELL_HOST is empty") {
			t.Fatalf("err = %v, want NANO_BLACKWELL_HOST error", err)
		}
	})

	t.Run("empty workspace", func(t *testing.T) {
		t.Setenv("NANO_BLACKWELL_HOST", "nano@blackwell")
		_, err := d.DispatchToBlackwell(ctx, DispatchBlackwellInput{
			RunID: runID, Cmd: []string{"true"},
		})
		if err == nil || !strings.Contains(err.Error(), "Workspace is empty") {
			t.Fatalf("err = %v, want Workspace error", err)
		}
	})

	t.Run("empty cmd", func(t *testing.T) {
		t.Setenv("NANO_BLACKWELL_HOST", "nano@blackwell")
		_, err := d.DispatchToBlackwell(ctx, DispatchBlackwellInput{
			RunID: runID, Workspace: "/tmp/x",
		})
		if err == nil || !strings.Contains(err.Error(), "Cmd is empty") {
			t.Fatalf("err = %v, want Cmd error", err)
		}
	})
}

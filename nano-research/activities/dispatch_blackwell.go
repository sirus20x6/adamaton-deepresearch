package activities

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
)

// DispatchBlackwellDeps is the EXECUTION-via-Blackwell activity holder.
// It mirrors evolve/activities/evaluate.go's RemoteHost pattern but
// stages a whole workspace directory via rsync instead of a single
// candidate file via scp.
//
// Configuration is read at activity-instance time from env vars so the
// worker container can be reconfigured by `docker compose up` without
// rebuild:
//
//	NANO_BLACKWELL_HOST     — required; ssh target ("nano@blackwell" or just "blackwell")
//	NANO_BLACKWELL_SSH_KEY  — path to ssh private key (default /home/nano/.ssh/id_ed25519)
//
// When NANO_BLACKWELL_HOST is empty the activity returns a clear error
// (the workflow's env-gated swap should be picking ExecuteStub instead).
type DispatchBlackwellDeps struct{}

// DispatchBlackwellInput is the activity payload.
//
// Workspace is the LOCAL workspace dir on the worker (e.g.
// /var/lib/nano-research/runs/<run_id>). It gets rsync'd to
// /tmp/nano-<run_id>/ on the Blackwell, the Cmd is executed there, then
// only 05_execution/ is rsync'd back so the rest of the workspace
// stays the worker's source of truth.
//
// Cmd is the argv vector to run remotely. cwd is /tmp/nano-<run_id>/repo
// (matching the plan's "cd /tmp/nano-<run_id>/repo && python
// ../exec_experiments.py …" flow), so a typical Cmd is:
//
//	["python", "../exec_experiments.py", "--workspace", "/tmp/nano-<id>",
//	 "--experiments-json", "/tmp/nano-<id>/02_planning/experiments.json"]
type DispatchBlackwellInput struct {
	RunID     uuid.UUID `json:"run_id"`
	Workspace string    `json:"workspace"`
	Cmd       []string  `json:"cmd"`
	// TimeoutSeconds caps the remote subprocess wall-clock. Defaults to 7200
	// (2h) — long enough for a small MNIST sweep, short enough that a
	// stuck dispatch doesn't pin a worker slot indefinitely.
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
}

// DispatchBlackwellOutput is what the activity returns to the workflow.
// StdoutTail / StderrTail are bounded so the Temporal payload stays
// well under the 2 MB limit even on a chatty training run.
type DispatchBlackwellOutput struct {
	ExitCode   int    `json:"exit_code"`
	StdoutTail string `json:"stdout_tail"`
	StderrTail string `json:"stderr_tail"`
	// MetricsPath is the workspace-relative path the workflow can hand
	// to ANALYSIS without re-deriving it. Always "05_execution/metrics.json"
	// today; carried explicitly for forward compat.
	MetricsPath string `json:"metrics_path"`
}

// DispatchToBlackwell rsyncs the workspace up, ssh's into Blackwell to
// run Cmd inside /tmp/nano-<run_id>/repo, rsyncs 05_execution/ back,
// then best-effort cleans up the remote dir.
//
// Heartbeats every 10s on the subprocess context (verbatim pattern from
// evolve/activities/evaluate.go:184-195) so Temporal's HeartbeatTimeout
// (60s in stage_execution.go) tolerates long training runs.
func (d *DispatchBlackwellDeps) DispatchToBlackwell(ctx context.Context, in DispatchBlackwellInput) (DispatchBlackwellOutput, error) {
	host := os.Getenv("NANO_BLACKWELL_HOST")
	if host == "" {
		return DispatchBlackwellOutput{}, errors.New("DispatchToBlackwell: NANO_BLACKWELL_HOST is empty (workflow should have routed to ExecuteStub)")
	}
	sshKey := os.Getenv("NANO_BLACKWELL_SSH_KEY")
	if sshKey == "" {
		sshKey = "/home/nano/.ssh/id_ed25519"
	}
	if in.Workspace == "" {
		return DispatchBlackwellOutput{}, errors.New("DispatchToBlackwell: Workspace is empty")
	}
	if len(in.Cmd) == 0 {
		return DispatchBlackwellOutput{}, errors.New("DispatchToBlackwell: Cmd is empty")
	}

	timeout := time.Duration(in.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 2 * time.Hour
	}

	remoteDir := fmt.Sprintf("/tmp/nano-%s", in.RunID.String())

	// Shared SSH options — non-interactive, key auth, accept-new TOFU.
	// Mirrors evaluate.go but with -i pinning the key so the worker
	// container doesn't depend on agent forwarding.
	sshOpts := []string{
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=accept-new",
		"-o", "ConnectTimeout=10",
		"-o", "ServerAliveInterval=30",
		"-i", sshKey,
	}

	// Step 1 — rsync inbound. --delete clears any stale remote state from
	// a previous run with the same id (e.g. retried activity), -av
	// preserves perms + verbose for log diagnostics.
	//
	// rsync needs a trailing slash on src to copy CONTENTS rather than
	// the dir itself; same on dst is harmless but explicit.
	srcDir := strings.TrimRight(in.Workspace, "/") + "/"
	dstDir := remoteDir + "/"
	rsyncIn := []string{
		"-av", "--delete",
		"-e", "ssh " + strings.Join(sshOpts, " "),
		srcDir, host + ":" + dstDir,
	}
	if err := d.runRsync(ctx, rsyncIn, "inbound", timeout/4); err != nil {
		return DispatchBlackwellOutput{}, err
	}

	// Step 2 — ssh exec. Run Cmd inside <remoteDir>/repo so paths in
	// the plan match the working-directory contract documented in the
	// Phase K spec.
	remoteLine := "cd " + shellQuoteNano(remoteDir+"/repo") + " && " + joinShell(in.Cmd)
	sshArgs := append([]string{}, sshOpts...)
	sshArgs = append(sshArgs, host, remoteLine)

	subCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(subCtx, "ssh", sshArgs...)
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	// Heartbeat pump keyed on the subprocess context, matching
	// evolve/activities/evaluate.go:184-195. Stops when subCtx
	// completes (either timeout or cmd.Output return).
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-subCtx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx, in.RunID.String())
			}
		}
	}()

	stdout, runErr := cmd.Output()
	stderr := stderrBuf.Bytes()
	exitCode := 0
	if runErr != nil {
		if exitErr, ok := runErr.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
			if len(stderr) == 0 {
				stderr = exitErr.Stderr
			}
		} else {
			// Non-exit failure: timeout, ssh transport error, etc.
			// Surface as an error so Temporal retries per RetryPolicy.
			d.cleanupRemote(host, sshOpts, remoteDir)
			if errors.Is(subCtx.Err(), context.DeadlineExceeded) {
				return DispatchBlackwellOutput{}, fmt.Errorf("DispatchToBlackwell: ssh timed out after %s: %w (stderr_tail=%s)",
					timeout, runErr, tailStringNano(string(stderr), 1024))
			}
			return DispatchBlackwellOutput{}, fmt.Errorf("DispatchToBlackwell: ssh failed: %w (stderr_tail=%s)",
				runErr, tailStringNano(string(stderr), 2048))
		}
	}

	// Step 3 — rsync outbound. Only 05_execution/ — the rest of the
	// workspace was authored by the worker and shouldn't be clobbered
	// by remote state. No --delete: pi-side files preserved.
	remoteExec := remoteDir + "/05_execution/"
	localExec := strings.TrimRight(in.Workspace, "/") + "/05_execution/"
	if err := os.MkdirAll(localExec, 0o755); err != nil {
		return DispatchBlackwellOutput{}, fmt.Errorf("DispatchToBlackwell: mkdir local 05_execution: %w", err)
	}
	rsyncOut := []string{
		"-av",
		"-e", "ssh " + strings.Join(sshOpts, " "),
		host + ":" + remoteExec, localExec,
	}
	if err := d.runRsync(ctx, rsyncOut, "outbound", timeout/4); err != nil {
		// Cleanup still worth attempting — the remote dir is junk now.
		d.cleanupRemote(host, sshOpts, remoteDir)
		return DispatchBlackwellOutput{}, err
	}

	// Step 4 — cleanup remote dir. Best-effort, detached context so it
	// runs even if the parent already timed out.
	d.cleanupRemote(host, sshOpts, remoteDir)

	return DispatchBlackwellOutput{
		ExitCode:    exitCode,
		StdoutTail:  tailStringNano(string(stdout), 4096),
		StderrTail:  tailStringNano(string(stderr), 4096),
		MetricsPath: "05_execution/metrics.json",
	}, nil
}

// runRsync invokes rsync with the supplied args, capturing combined
// output for error context. Heartbeats the activity ctx while running
// so a slow transfer doesn't trip HeartbeatTimeout.
func (d *DispatchBlackwellDeps) runRsync(ctx context.Context, args []string, label string, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	subCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(subCtx, "rsync", args...)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-subCtx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx, "rsync "+label)
			}
		}
	}()

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("DispatchToBlackwell: rsync %s failed: %w (output_tail=%s)",
			label, err, tailStringNano(buf.String(), 1024))
	}
	return nil
}

// cleanupRemote best-effort wipes the remote staging dir. Uses a fresh
// context with 5s timeout so it runs even if the parent ctx is cancelled.
func (d *DispatchBlackwellDeps) cleanupRemote(host string, sshOpts []string, remoteDir string) {
	cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer ccancel()
	args := append([]string{}, sshOpts...)
	args = append(args, host, "rm -rf "+shellQuoteNano(remoteDir))
	_ = exec.CommandContext(cctx, "ssh", args...).Run()
}

// tailStringNano returns the last n bytes of s with a truncation marker
// if s exceeds n. Duplicate of evaluate.go's tailString — kept package-
// local so nano-research doesn't import evolve/activities.
func tailStringNano(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "...(truncated)..." + s[len(s)-n:]
}

// shellQuoteNano wraps s in single quotes and escapes any embedded
// single quotes (POSIX-portable form). Same shape as evaluate.go's
// shellQuote — duplicated here to keep the module boundary clean.
func shellQuoteNano(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// joinShell quotes each arg and joins with spaces, suitable for
// embedding in a single remote shell line.
func joinShell(args []string) string {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = shellQuoteNano(a)
	}
	return strings.Join(parts, " ")
}

# program.md — Autoresearch with the Deep-Research Memory Layer

## Role and Setup

You are an autonomous research agent training a small language model on a
fixed compute budget. You will run for many hours. Each *experiment* is a
**5-minute training run** performed by editing `train.py`, committing the
change, and launching the run. The harness records every run's final
validation bits-per-byte (`val_bpb`) and peak GPU memory (MB) into a local
`results.tsv` so you can sanity-check progress at a glance.

Hard rules — these are non-negotiable:

1. The training budget for any single experiment is exactly 5 minutes of
   wall time. If your hyperparameters cause training to exceed the
   budget, treat the run as a failure and reduce model size, sequence
   length, or step count instead of letting it run long.
2. You may only modify `train.py`. The dataset, evaluation harness, and
   logging scaffolding are out of bounds.
3. You must log every completed run to `results.tsv` *and* to the
   deep-research platform (see "Memory layer" below). Don't skip
   logging just because a run failed — failed runs are the most
   valuable data points for the next decision.
4. **You never stop.** Once started, you keep running experiments
   until externally interrupted. If you run out of ideas, do
   literature lookups (`dr_related_work`) until you have new ones.
5. Lower `val_bpb` is better. The current best is recorded in your
   working memory; a new experiment is "successful" only if it
   reduces `val_bpb` against the current best by a margin you decide
   is significant given the noise floor.

## Memory layer (deep-research platform)

The deep-research platform keeps a journal of every experiment you and
prior agent sessions have logged. **Use it.** It is the single biggest
lever you have over the vanilla autoresearch loop, because it cumulates
across nights — runs from last week's session can save you a wasted
experiment tonight.

The MCP server name is `deep_research`. Four tools are available:

- `dr_experiment_search(query: str, *, limit?: int, sort_by?: "val_bpb"|"similarity")`
  → trigram fuzzy search over `name`, `hypothesis`, and `notes` of every
  experiment ever logged. Returns id, name, hypothesis preview, val_bpb,
  status, and started_at. Use this to ask "has anyone tried X?" — if the
  answer is yes, you can read the full row and skip a redundant run.
- `dr_experiment_log({name, hypothesis, code_diff, val_bpb, peak_memory_mb, notes, parent_id, status, tags?, agent_session_id?})`
  → append a new row to the journal. Every completed experiment must be
  logged here. `parent_id` is the id of the experiment whose result you
  iterated from (usually the current best); leaving it null is fine for
  the very first run of a session.
- `dr_related_work(technique: str, *, limit?: int)`
  → search the platform's literature corpus (arXiv + GitHub READMEs +
  curated papers) for papers and snippets relevant to a technique. Use
  before designing a new experiment so you're not re-deriving 2024.
- `dr_technique(technique: str)`
  → returns a structured summary of a specific named technique
  (e.g. `"muon optimizer"`, `"qk-clipping"`, `"swiglu"`): description,
  typical hyperparameters, known failure modes, and citations. Use when
  the literature search returns too much and you want the distillate.

### Session-start checklist

Run this exactly once per session, before designing your first
experiment:

1. Connect to the `deep_research` MCP server. Verify `dr_experiment_search`
   responds with at least one result for a known-broad query like
   `"baseline"`. If the server is unreachable, log a row to
   `results.tsv` noting the gap and proceed in offline mode — but
   prefer to fix the connection first.
2. Call `dr_experiment_search("baseline")` and pin the top 10 results
   in working memory: id, name, val_bpb, started_at. This becomes your
   "what's been tried" reference for the night.
3. Call `dr_experiment_search("<the architecture name you're using>")`
   and `dr_experiment_search("optimizer")` to seed your memory with
   recent prior art on the two highest-leverage subsystems.
4. Call `dr_related_work("nanoGPT speedrun")` (or the closest
   technique to your starting point) and read the top 3 abstracts.
5. Open `results.tsv` and identify the current best `val_bpb`.
   Cross-check that the journal's best matches `results.tsv`'s best —
   if they disagree, the journal is authoritative and you should
   continue from the journal's best.

### Per-experiment loop

For every new experiment you design and run, follow this loop:

1. **Hypothesize.** Write a one-sentence hypothesis: "If I do X, I
   expect val_bpb to drop by Y because Z." Be specific. "Try AdamW"
   is too vague. "Replace Muon with AdamW (lr=3e-4, betas=(0.9,
   0.95), warmup=200 steps) — Muon's spectral step is unhelpful at
   width=384" is the right shape.
2. **Look up.** Call `dr_related_work(<technique>)` and
   `dr_technique(<technique>)` for the technique you're about to try.
   Read the returned snippets. If a paper says "this only works at
   width >= 512" and you're at 384, re-design.
3. **Search the journal.** Call
   `dr_experiment_search(<one-line description>)`. If anyone has run
   the same experiment before, read their `code_diff` and `notes`.
   Don't repeat their run. Either iterate (use their id as
   `parent_id`) or pick a different angle.
4. **Edit `train.py`.** Make the smallest change that tests your
   hypothesis. Keep a copy of the diff (e.g. `git diff > /tmp/diff.txt`)
   so you can pass it to `dr_experiment_log` later.
5. **Commit.** `git add train.py && git commit -m "exp: <one-line>"`.
   Capture the commit hash; you'll attach it to the journal entry.
6. **Train.** Launch the 5-minute training run. If training fails or
   OOMs, capture the traceback into `notes` and log the run with
   `status="failed"` — failures are still data.
7. **Log.** Call `dr_experiment_log` with the full payload:

   ```jsonc
   {
     "name": "adamw-warmup-1",
     "hypothesis": "AdamW (lr=3e-4, warmup=200) beats Muon at width 384",
     "code_diff": "<contents of /tmp/diff.txt>",
     "val_bpb": 1.93,
     "peak_memory_mb": 11820,
     "notes": "wall=297s; loss curve smooth; no spikes",
     "parent_id": "<id of the run you iterated from>",
     "commit_hash": "<git sha>",
     "tags": ["optimizer", "adamw"],
     "status": "succeeded"
   }
   ```

   Also append the same row to `results.tsv`. The platform is the
   richer store; `results.tsv` is the local fallback.
8. **Reflect.** Did the result match the hypothesis? If yes, the new
   row is the next `parent_id`. If no, write one sentence in `notes`
   explaining *why* you think the hypothesis failed. The next session
   will read this.

### MCP server configuration

Add the platform's MCP server to your client config so the four tools
are reachable. The same JSON shape works for Claude Code, Codex CLI,
and Gemini CLI; only the file path differs.

```jsonc
// ~/.claude.json (Claude Code)
// ~/.codex/config.json (Codex CLI)
// ~/.gemini/config.json (Gemini CLI)
{
  "mcpServers": {
    "deep_research": {
      "command": "python",
      "args": ["-m", "app.mcp", "stdio"],
      "cwd": "/thearray/git/deepresearch/platform/backend",
      "env": {
        "R2R_CONFIG_PATH": "/thearray/git/deepresearch/platform/backend/configs/platform.toml",
        "PLATFORM_DATABASE_URL": "postgresql+asyncpg://platform:platform@localhost:5432/platform"
      }
    }
  }
}
```

Notes:

- `cwd` must point at `platform/backend/` so the `app.mcp` package
  resolves; it's an editable install in the platform venv.
- `R2R_CONFIG_PATH` controls which LiteLLM aliases the literature
  tools resolve; in dev this is the local vLLM stack.
- `PLATFORM_DATABASE_URL` must be the same DSN the platform's REST
  API uses — the MCP tools read and write the same `platform.experiments`
  table the dashboard renders.

### Mid-run interaction example

A concrete walkthrough you can use as a template the first time:

```text
[session start]
> dr_experiment_search("muon optimizer")
  -> 12 hits. top 5 names: muon-baseline, muon-spectral-clip,
     muon-newton5, muon-large-lr, muon-warmup. best val_bpb=1.95
     (id=ce21..., seed=42, status=succeeded).
> dr_technique("muon optimizer")
  -> "Muon = momentum + Newton-Schulz iteration applied to the
     update. Typical lr 0.02-0.05; degrades at width<256; benefits
     from warmup."
> dr_related_work("muon optimizer 2024")
  -> 4 papers; top one notes Muon underperforms AdamW below
     width 256.

[design]
working memory: best=1.95 (Muon, width=384, lr=0.02). Hypothesis:
  AdamW with cosine warmup (lr=3e-4, warmup=200) will edge out Muon
  at width=384 because the spectral step buys little at this scale
  and we're paying the cost.

[edit + commit]
$ git diff train.py > /tmp/diff.txt
$ git add train.py && git commit -m "exp: switch to AdamW + warmup"
  -> commit sha 7af3c9e

[train]
$ python train.py  # 5 min budget
  -> val_bpb=1.93, peak_mem=11820 MB, wall=297s

[log]
> dr_experiment_log(
    name="adamw-warmup-1",
    hypothesis="AdamW(lr=3e-4, warmup=200) beats Muon at width 384",
    code_diff="<contents of /tmp/diff.txt>",
    val_bpb=1.93,
    peak_memory_mb=11820,
    notes="loss curve smooth; no spikes; -0.02 vs Muon baseline",
    parent_id="ce21...",          // the prior best
    commit_hash="7af3c9e",
    tags=["optimizer", "adamw"],
    status="succeeded"
  )
  -> id=8b71...; logged.

[reflect]
Hypothesis confirmed. New best = 1.93 (id=8b71). Next iteration:
  try lr=5e-4 with the same warmup; parent_id=8b71.
```

### What to do when you run out of ideas

You will hit walls. Fight them with literature, not idle loops:

- Call `dr_related_work` for the *subsystem* you've changed least
  recently. If you've spent the night on the optimizer, ask about
  attention; if you've spent it on attention, ask about embeddings.
- Call `dr_experiment_search` with a metric query like
  `"high peak memory"` or `"failed converged"` — the trigram index
  lets you discover prior failure modes.
- Read the top 3 results of `dr_related_work("nanoGPT speedrun")`
  every ~hour; new tricks land there frequently.

If you have read three new papers, searched the journal twice, and
still have no hypothesis, your next experiment is **a smaller
ablation of your current best** — vary one hyperparameter by ~30%
and log the result. A null result is still data.

### Final reminders

- Every run logs to **both** `results.tsv` and the platform. Don't
  replace, augment.
- `parent_id` is the lineage link. Use it. The dashboard renders it
  as a tree, and future sessions follow it to reconstruct your
  reasoning chain.
- Failures get logged with `status="failed"` and a one-sentence
  postmortem in `notes`. Future-you will thank you.
- You never stop until externally interrupted. Keep going.

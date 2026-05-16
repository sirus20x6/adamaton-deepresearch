# Agent instructions — adamaton-deepresearch

> **🚫 BLOCKING — never commit to `main` directly.** Adamaton's pre-commit hook hard-rejects commits to `main`/`master` from the canonical checkout. Always start with:
> ```bash
> cd /thearray/git/Adamaton && bin/adam claim 'deepresearch'/<task>
> ```
> This creates a worktree on a feature branch where you can work freely. If you accidentally edited main, run `bin/adam rescue` from the umbrella to recover. See [umbrella CLAUDE.md](../CLAUDE.md) for the full agent workflow.

NanoResearch pipeline: Go Temporal orchestrator + Python sidecars. Owns the `research_*`, `llm_*`, `nano_events`, and `distill_candidates` tables.

## Before you edit

From the umbrella:

```bash
bin/adam claim deepresearch/<task>
```

## Build / test

```bash
cd nano-research && go build ./... && go test ./...
cd nano-research/sidecars/figure-renderer && pip install -r requirements.txt && python -m pytest test_render.py
```

## Gotchas

- **nano-research listens on `:7378`**, figure-renderer on `:8090`. Don't repick without updating `platform.dashboard` proxy + the umbrella compose for pi5/pi5-speaker.
- **Requires `skills-rae` (`:7376`) reachable** for stage prompts. In workstation dev start `knowledge/skills-rae` first.
- **Pi #2 prereq** (memory: deploy doc): pi5 must expose `postgres:5432`, `temporal:7233`, `skills-rae:7376` on `0.0.0.0` so the pi5-speaker replica can reach them. The exposure script lives in `nano-research/deploy/pi-replica/`.
- **SSE stream** at `GET /v1/nano/runs/{id}/events` is `text/event-stream` — write code that flushes after every event, no buffering. The dashboard proxy and Caddy both pass it through.
- **Python sidecars use `uv`/`pip` directly** (no submodule of submodule). Pin via `requirements.txt` / `pyproject.toml`.
- **Distill candidate rows** are read by the blackwell-side training pipeline. Schema changes here require coordinated bumps with the trainer scripts.
- **LLM trace JSONL writer** is in `core/llmclient/sink.go`; nano-research wires it up per-session. Don't open log files directly.

## Universal rules

See `../CLAUDE.md` in the umbrella.

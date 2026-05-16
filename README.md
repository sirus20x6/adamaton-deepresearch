# adamomaton-deepresearch

NanoResearch — autonomous 9-stage research pipeline. Go orchestrator (`nano-research`) + Python sidecars (`figure-renderer`, training helpers). Writes long-form research artifacts, citation chains, distill candidates.

## Layout

| Dir | Purpose |
|---|---|
| `nano-research/` | Go module — Temporal workflows + activities + HTTP API + Postgres store |
| `nano-research/cmd/nano-research/` | Main binary (HTTP server + worker). Listens on **:7378** |
| `nano-research/sidecars/figure-renderer/` | Python FastAPI service that renders SVG/PNG figures. **:8090** |
| `nano-research/sidecars/nano-research-worker/` | Python helpers / training scripts (pyproject + tasks dir) |
| `nano-research/sidecars/figure-renderer/` | Includes `Dockerfile`, `requirements.txt`, `test_render.py` |
| `nano-research/activities/` | Temporal activities (per-stage: plan, search, extract, synthesize, etc.) |
| `nano-research/workflows/` | Temporal workflows orchestrating the 9 stages |
| `nano-research/store/` | Postgres persistence for `evo.research_runs`, `research_artifacts`, `llm_sessions`, `llm_traces`, `nano_events`, `distill_candidates` |
| `nano-research/routes/` | HTTP handlers — `/v1/nano/runs/*` (list, get, SSE stream) |
| `nano-research/deploy/pi-replica/` | pi5-speaker bring-up scripts |

## Build

```bash
cd nano-research && go build ./...

# Python sidecars
cd nano-research/sidecars/figure-renderer && pip install -r requirements.txt
cd nano-research/sidecars/nano-research-worker && uv pip install -e .  # pyproject.toml
```

Docker images via the umbrella's `bin/adam deploy <host>`.

## Test

```bash
cd nano-research && go test ./...
cd nano-research/sidecars/figure-renderer && python -m pytest test_render.py
```

## Dev DSN / endpoints

- Postgres: `postgres://evo:evo@localhost:5432/evo`
- Temporal: `localhost:7233`
- nano-research HTTP: `:7378`
- figure-renderer HTTP: `:8090`
- skills-rae dependency: `http://localhost:7376/v1/rae/{compile,search}`

Schemas owned: `evo.research_runs`, `evo.research_artifacts`, `evo.llm_sessions`, `evo.llm_traces`, `evo.nano_events`, `evo.distill_candidates`.

## Where this fits

Calls `adamomaton-knowledge` (skills-rae) for per-stage skill context. Read by `adamomaton-platform` (dashboard `/nano` page proxies `/v1/nano/runs/*` + SSE). Writes to `evo.insights` (shared with `evolve`). Depends on `adamomaton-core`. Deployed on `pi5` (full stack) + `pi5-speaker` (worker replica). See `docs/ARCHITECTURE.md` in the umbrella.

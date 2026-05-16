# Autoresearch fork pattern reference

Quick notes synthesised from three forks of `karpathy/autoresearch` that
sit alongside this repo at `/thearray/git/autoresearch-forks/`. None of
the upstream code is integrated; these are *patterns to copy* when we
build the steering-vector / RWKV / MLA / spectral experiment runners on
top of `platform.experiments`.

## 1 · Single-file research harness — `ilmari99-egw-loss`

The simplest harness that's still useful. The repo-level contract:

| File          | Read by agent | Modified by agent | Notes |
|---------------|:------:|:------:|--|
| `loss.py`     | yes    | **yes** | The single tunable surface |
| `data.py`     | yes    | no     | Read-only fixtures |
| `test.py`     | yes    | no     | The fixed evaluation harness |
| `program.md`  | yes    | no     | The agent's instructions |
| `pyproject.toml` | yes | no     | Dep set is locked; no install drift |
| `results.tsv` | no     | append | TSV journal: `commit`, `loss_suitability`, `status`, `description` |

Inner-loop properties worth lifting verbatim:

* **Fixed wall-clock budget per experiment** (10 min) enforced inside
  `test.py` itself. Timeouts surface as a status, not a crash.
* **One file is the universe.** Modify exactly one path; everything else
  is read-only. Drastically narrows the agent's escape valves.
* **Output schema is one line per metric** (`^key: value$`) so a single
  `grep` extracts the summary without parsing the whole log.
* **Per-test scorecard above the summary** drives the agent's next
  decision. The harness prints what's still weak so the agent knows
  which axis to attack.
* **Keep / discard / crash** is the only journal vocabulary. Three
  states; no halfway. After each run the agent either advances the
  branch (keep) or `git reset` (discard).

For our use:

* Steering-vectors runner: lock `model.py` + `eval.py`, let agent edit
  `steering.py`. Eval suite measures (a) probe AUROC on a held-out
  classifier task, (b) generation-time KL divergence vs. baseline at
  matched temperature.
* MLA / RWKV / spectral runners: same shape, single editable file is
  the attention or optimiser block. Eval is val_bpb on the standard
  shard.

## 2 · Population search — `hgarud/evo_db.py`

Already lifted into `platform.experiments` via migration `0006`:

* `island` (smallint) — population island for MAP-Elites / island model
* `generation` (smallint) — depth from root parent
* `evo_strategy` (text) — `exploit` / `explore` / `random` / `seed`

Runtime behaviour we *did not* lift (deferred until we wire a real
sampler):

* MAP-Elites grid in `(num_params_M, peak_vram_mb)` — adaptive min-max
  binning, rebuilt on every add. With Postgres we'd compute this at
  query time as `width_bucket` over the visible row set.
* Migration interval — every 15 adds, copy the best from each island
  to the next.
* Population cap (200) with protected ids — best, archive top-20, and
  one elite per occupied grid cell are immune to eviction.
* `p_exploit=0.70 / p_explore=0.20 / p_random=0.10` strategy mix when
  sampling the next parent.

Sampler implementation lives in the upstream
`evo_db.py:_select_parent` and `_select_inspirations`. ~250 lines of
Python; portable to a new module under `app/research/` when we
actually need it.

## 3 · HPC orchestration — `chenjunlin110-hpc`

We don't run on SLURM, but the task layout in `tasks/autoresearch/` is
useful as a template for any "fan out N parallel agents" wrapper:

* `create-full.js` mints job records (one per agent) with
  preassigned `gpu0-claude` / `gpu1-claude` / ... worker tags — same
  scheme novix-science used for their TSV.
* `manager-full.js` polls the cluster, restarts crashed agents, and
  rolls walltime into the experiment journal so post-mortem analysis
  has wall-clock context.
* `submit.sbatch` / `baseline-submit.sbatch` are the entry points;
  swap with `docker compose run --rm -e AGENT_ID=...` for our stack.
* `infra/hpc_agent/` ships a GPU-probe (`detect_gpus.sh`-style) and a
  shared key pool so multiple agents can compete for limited
  Anthropic-API quota without colliding.

Translation table to our world:

| HPC piece      | Our equivalent                                     |
|----------------|----------------------------------------------------|
| sbatch script  | `docker compose run --rm trainer ...`              |
| job DB         | `platform.experiments` (already exists)            |
| GPU probe      | `nvidia-smi --query-gpu=index,memory.free`         |
| walltime cap   | `arq` `job_timeout` (already used elsewhere)       |
| key pool       | new — small Redis ZSET with rate-limit budgets     |
| manager loop   | new arq lo-queue task that drains a job-spec table |

## 4 · Hand-written CUDA kernels — `m0at/rustbrain`

Reference implementations live in
`backends/rust/brain/kernels/*.cu`. Useful for a Blackwell (RTX PRO
6000) tuning pass even though we won't rewrite the trainer in Rust:

* `adamw.cu`, `muon.cu` (in the .vec variant) — fused optimiser steps;
  reference for matching upstream behaviour while removing the eager
  pytorch overhead.
* `fused_norm_residual.cu.vec` — RMSNorm + residual add in one kernel,
  the classic Blackwell/Hopper win.
* `rms_norm.cu`, `rope.cu`, `softcap.cu`, `embedding.cu`,
  `cross_entropy.cu`, `relu_sq.cu` — clean, single-file kernel
  implementations to crib from.
* `fa3/` directory — Flash-Attention-3 kernel wrappers; the
  Hopper→Blackwell inheritance path is direct (sm_100 keeps the
  warpgroup MMA pipeline). Use these as ground-truth for what the
  Python trainer should be calling under `torch.compile`.

When we get to MFU tuning on Blackwell:

1. Profile our trainer with `torch.profiler` to find the kernels that
   dominate.
2. Cross-reference the dominant ops against the rustbrain kernel set —
   if a `.cu` exists, that's the canonical fused form.
3. Either swap to the same primitive (e.g.
   `torch.nn.functional.rms_norm` + a fused-residual `torch.compile`
   path) or, if Python overhead is the bottleneck, write a
   `torch.utils.cpp_extension` wrapper around the rustbrain kernel.

The Cargo build (`build.rs`, `Cargo.toml` in `backends/rust/brain/`)
also shows how to compile + link these from a Python extension via
PyO3 — useful if we want to keep one Rust crate as the source of
truth and call it from both Python and the Rust trainer.

---

**Status as of 2026-04-28**

* Item 1 (Muon priors) — `platform.experiments` now has 8 seed rows
  tagged `["novix-science", "muon", "prior"]` with `evo_strategy='seed'`.
  Query with `SELECT name, val_bpb FROM platform.experiments
  WHERE evo_strategy = 'seed' ORDER BY val_bpb`.
* Item 4 (evo schema) — migration `0006_experiment_evo` applied.
* Items 2, 3, 5 (this doc) — captured as a pattern reference; no code
  changes yet. Pull from this doc when the relevant runner gets built.

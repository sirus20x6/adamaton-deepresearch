#!/usr/bin/env python3
"""exec_experiments.py — run all planned experiments + variants on the Blackwell.

Phase K's Blackwell-side entrypoint. Reads experiments.json (authored by
the PLANNING stage; shape `[{id, ind_var, values, controlled}, ...]`),
spawns `python <workspace>/repo/experiments/<id>/run.py` per variant
with the variant injected via `NANO_VARIANT_<INDVAR_UPPER>=<value>`,
captures stdout JSONL into `<workspace>/05_execution/logs/<id>_<variant>.jsonl`,
and aggregates the final metrics into `<workspace>/05_execution/metrics.json`
matching the stub's shape so ANALYSIS keeps working unchanged:

    {
      "<exp_id>": {
        "<variant_name>": {
          "epoch_test_acc":   [...],
          "epoch_train_loss": [...],
          "final_test_acc":   float
        },
        ...
      },
      ...,
      "_stub": false
    }

Run.py contract: emits one JSON object per line on stdout. Each line
SHOULD have a `step` field; metric fields are open-ended but
`metric_value` + `metric_name=test_acc` and `loss` are recognised for
the aggregator. Missing fields are silently skipped.

Missing run.py for an experiment id → logged warning + skipped (the
experiment still appears in metrics.json with empty arrays so the
downstream ANALYSIS prompt sees the planned variants).

Python 3.10+.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path


def _slug(value) -> str:
    """Convert an ind_var value into a safe variant slug for filenames + json keys."""
    s = str(value)
    s = re.sub(r"[^A-Za-z0-9_\-.]+", "_", s).strip("_")
    return s or "v"


def _run_variant(
    *,
    workspace: Path,
    exp_id: str,
    run_py: Path,
    ind_var: str,
    value,
    log_path: Path,
) -> dict:
    """Run a single (experiment, variant) and return its aggregated metrics dict.

    Always returns a dict with the standard shape; on failure the arrays
    are empty + final_test_acc is None so the downstream pipeline can
    still emit a placeholder figure / analysis paragraph.
    """
    env = os.environ.copy()
    env[f"NANO_VARIANT_{ind_var.upper()}"] = str(value)
    env["NANO_EXP_ID"] = exp_id
    env["NANO_WORKSPACE"] = str(workspace)

    log_path.parent.mkdir(parents=True, exist_ok=True)
    epoch_test_acc: list[float] = []
    epoch_train_loss: list[float] = []
    final_test_acc: float | None = None

    print(
        f"[exec] running exp_id={exp_id} ind_var={ind_var} value={value}",
        flush=True,
    )
    proc = subprocess.Popen(
        [sys.executable, str(run_py)],
        cwd=str(run_py.parent),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    with log_path.open("w", encoding="utf-8") as logf:
        # Stream stdout JSONL to disk + parse for aggregation.
        assert proc.stdout is not None
        for line in proc.stdout:
            logf.write(line)
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                # run.py emitted non-JSON noise — preserve in log, skip aggregation.
                continue
            if not isinstance(row, dict):
                continue
            if "loss" in row:
                try:
                    epoch_train_loss.append(float(row["loss"]))
                except (TypeError, ValueError):
                    pass
            metric_name = row.get("metric_name")
            metric_value = row.get("metric_value")
            if metric_name == "test_acc" and metric_value is not None:
                try:
                    val = float(metric_value)
                    epoch_test_acc.append(val)
                    final_test_acc = val
                except (TypeError, ValueError):
                    pass
            elif row.get("final_test_acc") is not None:
                try:
                    final_test_acc = float(row["final_test_acc"])
                except (TypeError, ValueError):
                    pass

    rc = proc.wait()
    stderr = ""
    if proc.stderr is not None:
        stderr = proc.stderr.read()
    if rc != 0:
        # Append stderr tail to the log so debug can pick it up.
        with log_path.open("a", encoding="utf-8") as logf:
            logf.write(
                json.dumps(
                    {
                        "_exec_meta": True,
                        "exit_code": rc,
                        "stderr_tail": stderr[-2048:],
                    }
                )
                + "\n"
            )
        print(
            f"[exec] WARN exp_id={exp_id} variant={value} exit_code={rc}",
            file=sys.stderr,
            flush=True,
        )

    return {
        "epoch_test_acc": epoch_test_acc,
        "epoch_train_loss": epoch_train_loss,
        "final_test_acc": final_test_acc,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Run nano-research experiments on Blackwell")
    ap.add_argument("--workspace", required=True, help="absolute workspace dir (e.g. /tmp/nano-<id>)")
    ap.add_argument(
        "--experiments-json",
        required=True,
        help="path to experiments.json (array of {id, ind_var, values, controlled})",
    )
    args = ap.parse_args()

    workspace = Path(args.workspace).resolve()
    experiments_json = Path(args.experiments_json).resolve()
    if not experiments_json.is_file():
        print(f"[exec] FATAL experiments.json not found at {experiments_json}", file=sys.stderr)
        return 2

    try:
        experiments = json.loads(experiments_json.read_text(encoding="utf-8"))
    except json.JSONDecodeError as e:
        print(f"[exec] FATAL bad experiments.json: {e}", file=sys.stderr)
        return 2
    if not isinstance(experiments, list):
        print("[exec] FATAL experiments.json must be a JSON array", file=sys.stderr)
        return 2

    exec_dir = workspace / "05_execution"
    logs_dir = exec_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    metrics: dict = {"_stub": False}

    for exp in experiments:
        if not isinstance(exp, dict):
            continue
        exp_id = str(exp.get("id") or "").strip()
        if not exp_id:
            continue
        ind_var = str(exp.get("ind_var") or "variant").strip() or "variant"
        values = exp.get("values") or []
        if not isinstance(values, list) or not values:
            print(f"[exec] WARN exp_id={exp_id} has no values; skipping", file=sys.stderr)
            metrics[exp_id] = {}
            continue

        run_py = workspace / "repo" / "experiments" / exp_id / "run.py"
        if not run_py.is_file():
            print(
                f"[exec] WARN run.py missing for exp_id={exp_id} at {run_py}; skipping",
                file=sys.stderr,
            )
            # Still emit empty variant rows so ANALYSIS sees the plan shape.
            metrics[exp_id] = {
                _slug(v): {
                    "epoch_test_acc": [],
                    "epoch_train_loss": [],
                    "final_test_acc": None,
                }
                for v in values
            }
            continue

        per_exp: dict = {}
        for value in values:
            variant = _slug(value)
            log_path = logs_dir / f"{exp_id}_{variant}.jsonl"
            per_exp[variant] = _run_variant(
                workspace=workspace,
                exp_id=exp_id,
                run_py=run_py,
                ind_var=ind_var,
                value=value,
                log_path=log_path,
            )
        metrics[exp_id] = per_exp

    out_path = exec_dir / "metrics.json"
    out_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(f"[exec] wrote {out_path}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

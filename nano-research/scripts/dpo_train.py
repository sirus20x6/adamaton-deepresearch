#!/usr/bin/env python3
"""
dpo_train.py — Unsloth-backed DPO LoRA trainer for the Phase Q self-
distillation pipeline.

Runs on the Blackwell. The Go-side DistillTrainActivity dispatches this
script via ssh after staging the workspace with rsync. The Activity
parses the final stdout line as JSON to capture the final loss + step
count.

CLI:
    python dpo_train.py --jsonl <path> --base-ckpt <path>
                        --output-adapter <path>
                        [--num-epochs 1] [--learning-rate 5e-5]
                        [--beta 0.1] [--lora-r 16] [--lora-alpha 32]

JSONL format (one row per line):
    {"prompt": "...", "chosen": "...", "rejected": "...", "model_id": "..."}

Output contract:
    1. Saves the LoRA adapter via trainer.save_model(<output-adapter>).
    2. Prints exactly one JSON line on stdout as the LAST line:
       {"final_loss": <float>, "steps": <int>, "duration_sec": <float>}

Operational notes:
    - Requires unsloth + trl + peft + transformers + datasets + accelerate
      + torch on the Blackwell. Install via scripts/requirements_trainer.txt.
    - The base checkpoint MUST be the trainable head currently serving in
      vLLM (e.g. /opt/models/qwen3.6-27b-nvfp8). DPO loads it twice — once
      as the policy, once as the frozen reference — so plan for ~2x VRAM
      of inference baseline.
    - vLLM must have been started with --enable-lora; the LoRA adapter is
      hot-swapped via POST /v1/load_lora_adapter post-train. See
      swap_vllm_lora.sh.
"""

import argparse
import json
import sys
import time
from pathlib import Path


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Unsloth DPO trainer for nano-research")
    p.add_argument("--jsonl", required=True, help="path to DPO training JSONL")
    p.add_argument("--base-ckpt", required=True, help="path to base checkpoint dir")
    p.add_argument("--output-adapter", required=True, help="path to write LoRA adapter")
    p.add_argument("--num-epochs", type=int, default=1)
    p.add_argument("--learning-rate", type=float, default=5e-5)
    p.add_argument("--beta", type=float, default=0.1, help="DPO beta")
    p.add_argument("--lora-r", type=int, default=16)
    p.add_argument("--lora-alpha", type=int, default=32)
    p.add_argument("--lora-dropout", type=float, default=0.05)
    p.add_argument("--max-seq-length", type=int, default=4096)
    p.add_argument("--per-device-batch-size", type=int, default=1)
    p.add_argument("--gradient-accumulation-steps", type=int, default=8)
    return p.parse_args()


def load_dataset_from_jsonl(path: str):
    """Load the DPO JSONL into a HuggingFace Dataset with the
    {prompt, chosen, rejected} schema TRL's DPOTrainer expects."""
    from datasets import Dataset

    rows = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            rows.append(
                {
                    "prompt": row["prompt"],
                    "chosen": row["chosen"],
                    "rejected": row["rejected"],
                }
            )
    if not rows:
        raise SystemExit(f"dpo_train: jsonl {path} is empty")
    return Dataset.from_list(rows)


def main() -> int:
    args = parse_args()

    # Imported lazily so --help works without unsloth installed.
    from unsloth import FastLanguageModel
    from trl import DPOTrainer, DPOConfig

    started = time.time()

    model, tokenizer = FastLanguageModel.from_pretrained(
        model_name=args.base_ckpt,
        max_seq_length=args.max_seq_length,
        dtype=None,
        load_in_4bit=False,
    )
    # LoRA targets match the plan's spec — attention + MLP projections.
    model = FastLanguageModel.get_peft_model(
        model,
        r=args.lora_r,
        lora_alpha=args.lora_alpha,
        lora_dropout=args.lora_dropout,
        target_modules=[
            "q_proj",
            "k_proj",
            "v_proj",
            "o_proj",
            "gate_proj",
            "up_proj",
            "down_proj",
        ],
        bias="none",
        use_gradient_checkpointing="unsloth",
    )

    ds = load_dataset_from_jsonl(args.jsonl)

    output_dir = Path(args.output_adapter).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    cfg = DPOConfig(
        output_dir=str(output_dir),
        num_train_epochs=args.num_epochs,
        learning_rate=args.learning_rate,
        beta=args.beta,
        per_device_train_batch_size=args.per_device_batch_size,
        gradient_accumulation_steps=args.gradient_accumulation_steps,
        logging_steps=10,
        save_strategy="no",  # adapter saved by trainer.save_model below
        max_length=args.max_seq_length,
        max_prompt_length=args.max_seq_length // 2,
        remove_unused_columns=False,
    )

    trainer = DPOTrainer(
        model=model,
        ref_model=None,  # unsloth's get_peft_model lets DPOTrainer derive ref
        args=cfg,
        train_dataset=ds,
        tokenizer=tokenizer,
    )
    train_output = trainer.train()
    trainer.save_model(str(output_dir))

    duration = time.time() - started
    final_loss = float(train_output.training_loss) if hasattr(train_output, "training_loss") else float("nan")
    steps = int(train_output.global_step) if hasattr(train_output, "global_step") else 0

    # Final contract line — MUST be the last line of stdout. The Go
    # activity scans from the bottom up to find it, so log chatter
    # after this point breaks the parse.
    print(
        json.dumps(
            {
                "final_loss": final_loss,
                "steps": steps,
                "duration_sec": duration,
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

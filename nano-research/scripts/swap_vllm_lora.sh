#!/usr/bin/env bash
# swap_vllm_lora.sh — hot-load a LoRA adapter into the running vLLM.
#
# Usage:
#   swap_vllm_lora.sh <name> <adapter_path>
#
# Prerequisite (one-time op): vLLM must have been started with
# --enable-lora. Without that flag the /v1/load_lora_adapter endpoint
# returns 404. To enable on the Blackwell:
#
#   vllm serve <base-checkpoint> --enable-lora --max-loras 4 ...
#
# This script is the manual / fallback path for the swap; the Go
# DistillPromoteActivity invokes the same endpoint directly when it has
# the vLLM host configured. Keep them in sync.

set -euo pipefail

if [[ $# -lt 2 ]]; then
  echo "usage: $0 <name> <adapter_path>" >&2
  exit 2
fi

NAME="$1"
ADAPTER_PATH="$2"
VLLM_HOST="${VLLM_HOST:-localhost}"
VLLM_PORT="${VLLM_PORT:-9080}"

PAYLOAD=$(printf '{"name":"%s","path":"%s"}' "$NAME" "$ADAPTER_PATH")

# -f: fail on non-2xx; --show-error: emit body even with -s; --silent
# suppresses progress meter but preserves error output.
curl -fsS --show-error \
  -X POST "http://${VLLM_HOST}:${VLLM_PORT}/v1/load_lora_adapter" \
  -H 'Content-Type: application/json' \
  -d "$PAYLOAD"

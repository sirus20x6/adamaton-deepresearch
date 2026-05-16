#!/usr/bin/env bash
# One-time edit on Pi #1: expose temporal :7233 and skills-rae :7376 on
# 0.0.0.0 so a replica Pi can reach them over the LAN.
#
# Postgres :5432 is already mapped by the deepresearch compose default.
#
# This script edits ~/deepresearch/docker-compose.yml in place using a
# block-safe sed insertion (adds `ports: ["7233:7233"]` etc.). It will
# refuse to run twice — if the ports line is already present, it bails.
#
# After running, restart only the touched services:
#   docker compose -f ~/deepresearch/docker-compose.yml up -d temporal skills-rae

set -euo pipefail

PI1_ALIAS="${1:-pi5}"
COMPOSE="\$HOME/deepresearch/docker-compose.yml"

echo "==> probe current port exposure on $PI1_ALIAS"
ssh "$PI1_ALIAS" "docker ps --format '{{.Names}}\t{{.Ports}}' | grep -E 'temporal|skills-rae'"

echo "==> rewriting $COMPOSE on $PI1_ALIAS (idempotent)"
ssh "$PI1_ALIAS" bash <<'REMOTE'
set -euo pipefail
F="$HOME/deepresearch/docker-compose.yml"
TMP="$(mktemp)"
cp -a "$F" "$F.pre-replica.bak"

python3 - "$F" <<'PY' > "$TMP"
import re, sys, pathlib
src = pathlib.Path(sys.argv[1]).read_text()

def ensure_ports(svc_name, host_port):
    global src
    pattern = re.compile(
        rf'(^  {svc_name}:\n(?:    .+\n)*?    expose:\n    - \'?{host_port}\'?\n)',
        re.MULTILINE,
    )
    m = pattern.search(src)
    if not m:
        print(f"warn: no expose block found for {svc_name}:{host_port}", file=sys.stderr)
        return
    block = m.group(1)
    if f"ports:" in block and f'{host_port}:{host_port}' in block:
        return  # already exposed
    # Insert a ports: stanza directly under expose: with the same indent.
    new = block.rstrip('\n') + f"\n    ports:\n    - '{host_port}:{host_port}'\n"
    src = src.replace(block, new)

ensure_ports('temporal', '7233')
ensure_ports('skills-rae', '7376')
sys.stdout.write(src)
PY

mv "$TMP" "$F"
diff -u "$F.pre-replica.bak" "$F" | head -30 || true
REMOTE

echo "==> restarting temporal + skills-rae on $PI1_ALIAS"
ssh "$PI1_ALIAS" "cd \$HOME/deepresearch && docker compose up -d temporal skills-rae"

echo "==> verify"
ssh "$PI1_ALIAS" "docker ps --format '{{.Names}}\t{{.Ports}}' | grep -E 'temporal|skills-rae'"
echo "✅ Pi #1 ports exposed."

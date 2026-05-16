#!/usr/bin/env bash
# Deploy nano-research-worker + figure-renderer to a replica Pi.
# Idempotent — re-run to push fresh binaries / image / compose.
#
# Usage:
#   ./deploy.sh <replica-ssh-alias>          # e.g. ./deploy.sh pi5-speaker
#
# Prereqs on the replica:
#   - docker + docker compose installed
#   - SSH key auth working from the workstation
# Prereqs on Pi #1 (one-time, see expose_pi1_ports.sh in this dir):
#   - temporal :7233 exposed on 0.0.0.0
#   - skills-rae :7376 exposed on 0.0.0.0 (optional but recommended)
#   - postgres :5432 already exposed (deepresearch default)

set -euo pipefail

REPLICA="${1:?replica ssh alias is required, e.g. pi5-speaker}"
PI1_ALIAS="${PI1_ALIAS:-pi5}"
REPO_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"

echo "==> [1/6] verify replica reachable + has docker"
# Resolve remote HOME up front — scp's sftp backend doesn't expand $HOME
# on the remote side, but ssh's shell does.
REMOTE_HOME=$(ssh -o ConnectTimeout=8 "$REPLICA" 'echo $HOME' | tr -d '\r')
REMOTE_DIR="${REMOTE_DIR:-$REMOTE_HOME/nano-replica}"
ssh "$REPLICA" 'docker --version && docker compose version >/dev/null && uname -m' >/dev/null

echo "==> [2/6] cross-compile arm64 binaries on workstation"
( cd "$REPO_ROOT" && make pi-nano-research-worker pi-nano-research )

echo "==> [3/6] ship arm64 images from Pi #1 to replica via rsync"
# Wifi to pi5-speaker drops a streaming `docker save | ssh load` pipe.
# rsync handles partial-file resume so the long transfer survives blips.
# Piggyback on Pi #1's images so versions stay in lockstep.
IMG_TAR="/tmp/nano-images.tar"
ssh "$PI1_ALIAS" "docker save evo-nano-research:dev evo-nano-figure-renderer:dev -o $IMG_TAR && ls -lh $IMG_TAR"
# Pull the tar from Pi #1 to the workstation, then push to the replica.
# Workstation is wired, replica is wifi — rsync over wifi handles drops.
WS_TMP="/tmp/nano-images-from-pi1.tar"
rsync -avP --partial "$PI1_ALIAS:$IMG_TAR" "$WS_TMP"
rsync -avP --partial "$WS_TMP" "$REPLICA:$IMG_TAR"
ssh "$REPLICA" "docker load -i $IMG_TAR && rm $IMG_TAR"
ssh "$PI1_ALIAS" "rm $IMG_TAR"
rm -f "$WS_TMP"

echo "==> [4/6] push compose + .env to replica:$REMOTE_DIR"
ssh "$REPLICA" "mkdir -p $REMOTE_DIR"
scp "$(dirname "$0")/docker-compose.yml" "$REPLICA:$REMOTE_DIR/docker-compose.yml"
# If the replica doesn't have its own .env yet, seed it with Pi #1's eth0 IP.
PI1_IP=$(ssh "$PI1_ALIAS" "ip -4 addr show eth0 | awk '/inet / {sub(/\/.*/,\"\",\$2); print \$2; exit}'")
ssh "$REPLICA" "test -f $REMOTE_DIR/.env || { echo 'PI1_HOST=$PI1_IP' > $REMOTE_DIR/.env; cat $REMOTE_DIR/.env; }"

echo "==> [5/6] start services on replica"
ssh "$REPLICA" "cd $REMOTE_DIR && docker compose up -d"

echo "==> [6/6] verify both Temporal workers polling the nano-research queue"
sleep 5
ssh "$PI1_ALIAS" \
    'docker exec deepresearch-temporal-1 temporal --address temporal:7233 \
        task-queue describe --task-queue nano-research 2>&1 | tail -20'
echo
echo "✅ Replica deploy complete."
echo "   Verify failover with: ssh $PI1_ALIAS 'docker stop deepresearch-nano-research-worker-1'"
echo "   then trigger a fresh /api/v1/nano/runs and watch the SPA timeline."

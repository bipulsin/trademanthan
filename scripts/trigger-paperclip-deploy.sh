#!/usr/bin/env bash
# Deploy TradeWithCTO on paperclip-vm (Docker twcto stack).
# Default: pull multi-arch GHCR images (fast). Use REBUILD=1 only as fallback.
#
# Usage:
#   ./scripts/trigger-paperclip-deploy.sh
#   REBUILD=1 ./scripts/trigger-paperclip-deploy.sh
#
# Requires: SSH access to paperclip-vm (see scripts/paperclip-ssh.sh).

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REBUILD="${REBUILD:-0}"
NO_CACHE="${NO_CACHE:-0}"
TRADEMANTHAN_REF="${TRADEMANTHAN_REF:-main}"
TWCTO_DIR="${TWCTO_DIR:-/home/ubuntu/twcto}"

# Deploy / restart guard: block 08:45–09:50 IST
#   08:45–09:35 OLH pre-market window; extended to 09:50 for KAIROS
#   (Morning Setup upload → 09:14 WS arm → 09:15–09:18 C3/C4 → 09:45 freeze).
#   A restart in this window drops the in-memory WS arm / cycle state and can lose signals.
# Override: OLH_DEPLOY_GUARD_FORCE=1 or FORCE_DEPLOY=1
_olh_deploy_guard() {
  local force="${OLH_DEPLOY_GUARD_FORCE:-${FORCE_DEPLOY:-0}}"
  if [[ "$force" == "1" || "$force" == "true" || "$force" == "yes" ]]; then
    echo "[deploy-guard] FORCE override — proceeding inside/outside OLH/KAIROS window"
    return 0
  fi
  local ist_hm
  ist_hm="$(TZ=Asia/Kolkata date '+%H%M')"
  ist_hm=$((10#$ist_hm))
  if [[ "$ist_hm" -ge 845 && "$ist_hm" -lt 950 ]]; then
    echo "[deploy-guard] BLOCKED: IST $(TZ=Asia/Kolkata date '+%H:%M') is inside 08:45–09:50 (OLH + KAIROS) window." >&2
    echo "[deploy-guard] Do not restart production during Open Low High / KAIROS Stage 2. Retry after 09:50 IST." >&2
    echo "[deploy-guard] Override only if intentional: OLH_DEPLOY_GUARD_FORCE=1 $0" >&2
    exit 42
  fi
  echo "[deploy-guard] OK: IST $(TZ=Asia/Kolkata date '+%H:%M') outside 08:45–09:50"
}
_olh_deploy_guard

# Resolve branch tip to commit SHA so Docker src layers re-clone on every app push
# (avoids stale frontend when TRADEMANTHAN_REF would otherwise stay the string "main").
_resolve_trademanthan_ref() {
  local ref="${1:-main}"
  if [[ "$ref" == "main" || "$ref" == "master" ]]; then
    if git -C "$ROOT" rev-parse "origin/${ref}" >/dev/null 2>&1; then
      git -C "$ROOT" rev-parse "origin/${ref}"
    elif git -C "$ROOT" rev-parse HEAD >/dev/null 2>&1; then
      git -C "$ROOT" rev-parse HEAD
    else
      git ls-remote https://github.com/bipulsin/trademanthan.git "refs/heads/${ref}" | awk '{print $1}'
    fi
  else
    echo "$ref"
  fi
}

TRADEMANTHAN_REF="$(_resolve_trademanthan_ref "${TRADEMANTHAN_REF}")"
APP_SRC_REV="${APP_SRC_REV:-${TRADEMANTHAN_REF}}"
FRONTEND_SRC_REV="${FRONTEND_SRC_REV:-${TRADEMANTHAN_REF}}"

echo "Deploying to paperclip-vm (REBUILD=${REBUILD}, NO_CACHE=${NO_CACHE}, TRADEMANTHAN_REF=${TRADEMANTHAN_REF:0:12}...)..."

"${ROOT}/scripts/paperclip-ssh.sh" "REBUILD=${REBUILD} NO_CACHE=${NO_CACHE} TRADEMANTHAN_REF=${TRADEMANTHAN_REF} APP_SRC_REV=${APP_SRC_REV} FRONTEND_SRC_REV=${FRONTEND_SRC_REV} TWCTO_DIR=${TWCTO_DIR} bash -s" <<'REMOTE'
set -euo pipefail
cd "${TWCTO_DIR:-/home/ubuntu/twcto}"

export TRADEMANTHAN_REF="${TRADEMANTHAN_REF:-main}"
export APP_SRC_REV="${APP_SRC_REV:-${TRADEMANTHAN_REF}}"
export FRONTEND_SRC_REV="${FRONTEND_SRC_REV:-${TRADEMANTHAN_REF}}"

echo "[deploy] git pull twcto_docker..."
git fetch origin main
git reset --hard origin/main

if [[ "${REBUILD:-0}" == "1" ]]; then
  if [[ "${NO_CACHE:-0}" == "1" ]]; then
    echo "[deploy] REBUILD=1 NO_CACHE=1: fresh src from Git rev ${TRADEMANTHAN_REF:0:12}..."
    docker buildx build -f Dockerfile.app \
      --no-cache-filter app-src \
      --build-arg "TRADEMANTHAN_REF=${TRADEMANTHAN_REF}" \
      --build-arg "APP_SRC_REV=${APP_SRC_REV}" \
      -t ghcr.io/bipulsin/twcto-app:latest \
      --load \
      .
    docker buildx build -f Dockerfile.nginx \
      --no-cache-filter frontend-src \
      --build-arg "TRADEMANTHAN_REF=${TRADEMANTHAN_REF}" \
      --build-arg "FRONTEND_SRC_REV=${FRONTEND_SRC_REV}" \
      -t ghcr.io/bipulsin/twcto-nginx:latest \
      --load \
      .
  else
    echo "[deploy] REBUILD=1: building app + nginx (rev ${TRADEMANTHAN_REF:0:12})..."
    docker compose build app nginx
  fi
else
  echo "[deploy] pulling app + nginx from GHCR (linux/arm64)..."
  if ! docker compose pull app nginx; then
    echo "[deploy] pull failed — CI may still be building. Run:" >&2
    echo "  ./scripts/wait-twcto-docker-build.sh && REBUILD=0 ./scripts/trigger-paperclip-deploy.sh" >&2
    echo "  or REBUILD=1 ./scripts/trigger-paperclip-deploy.sh" >&2
    exit 1
  fi
  echo "[deploy] sanity-checking pulled app image (core modules present)..."
  if ! docker compose run --rm --no-deps -T --entrypoint python3 app -c '
from pathlib import Path
import importlib, sys
required = [
  "backend/main.py",
  "backend/services/kavach_10m.py",
  "backend/services/kavach_engine.py",
  "backend/services/daily_checklist_trade_state.py",
  "backend/services/daily_checklist_chop_gates.py",
]
missing = [p for p in required if not Path(p).is_file()]
if missing:
  print("MISSING:", missing, file=sys.stderr); sys.exit(1)
for m in ("backend.services.kavach_10m", "backend.services.kavach_engine"):
  importlib.import_module(m)
print("pulled app image sanity OK")
' </dev/null; then
    echo "[deploy] GHCR app image failed sanity check — refusing to recreate." >&2
    echo "  Prefer: wait for twcto_docker CI, or REBUILD=1 ./scripts/trigger-paperclip-deploy.sh" >&2
    exit 1
  fi
fi

echo "[deploy] recreating app + nginx..."
# Stop and fully remove app/nginx (including hashed compose orphans) before recreate.
docker compose stop app nginx 2>/dev/null || true
sleep 2
while read -r cid; do
  [[ -n "$cid" ]] && docker rm -f "$cid" 2>/dev/null || true
done < <(docker ps -aq --filter "name=twcto-app")
while read -r cid; do
  [[ -n "$cid" ]] && docker rm -f "$cid" 2>/dev/null || true
done < <(docker ps -aq --filter "name=twcto-nginx")
if ! docker compose up -d --remove-orphans app nginx; then
  echo "[deploy] compose up failed — retrying after orphan cleanup" >&2
  while read -r cid; do
    [[ -n "$cid" ]] && docker rm -f "$cid" 2>/dev/null || true
  done < <(docker ps -aq --filter "name=twcto-app")
  while read -r cid; do
    [[ -n "$cid" ]] && docker rm -f "$cid" 2>/dev/null || true
  done < <(docker ps -aq --filter "name=twcto-nginx")
  sleep 2
  docker compose up -d --remove-orphans app nginx || {
    echo "[deploy] compose up failed after retry" >&2
    docker compose ps -a
    exit 1
  }
fi

echo "[deploy] waiting for health..."
for _ in $(seq 1 40); do
  if curl -fsS http://127.0.0.1:8080/scan/health >/dev/null 2>&1; then
    echo "[deploy] healthy"
    curl -fsS http://127.0.0.1:8080/scan/health | head -c 200
    echo ""
    exit 0
  fi
  sleep 3
done

echo "[deploy] health check timed out" >&2
docker compose ps
exit 1
REMOTE

echo ""
echo "Verifying public URL..."
curl -fsS --max-time 20 "https://www.tradewithcto.com/scan/health" | head -c 200
echo ""
echo "Deploy complete."

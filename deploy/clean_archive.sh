#!/usr/bin/env bash
# 批69 R-7d：archive.db 离线清理宿主包装脚本
# - 默认/传入 --dry-run：不停止 webui 容器，以 :ro 卷挂载副本只读零触原库；
# - 传入 --apply：先停 webui 服务 → docker run --rm 执行 webui_archive_clean.py → trap 保底重启 webui。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
COMPOSE_FILE="${COMPOSE_FILE:-$SCRIPT_DIR/docker-compose.yml}"

env_get() { sed -n "s/^$1=//p" "$SCRIPT_DIR/.env" 2>/dev/null | head -n1 || true; }
PROJECT="${COMPOSE_PROJECT_NAME:-$(env_get COMPOSE_PROJECT_NAME)}"
if [[ -n "$PROJECT" ]]; then
  export COMPOSE_PROJECT_NAME="$PROJECT"
fi
if docker compose version >/dev/null 2>&1; then
  COMPOSE=(docker compose)
else
  COMPOSE=(docker-compose)
fi

DATA_ROOT="${DATA_ROOT:-$(env_get DATA_ROOT)}"
DATA_ROOT="${DATA_ROOT:-/opt/mqtt-agent}"
IMAGE_TAG="${IMAGE_TAG:-$(env_get IMAGE_TAG)}"
IMAGE_TAG="${IMAGE_TAG:-v2.3.1}"
IMAGE="mqtt-agent:${IMAGE_TAG}"
SAMPLE_RETENTION_DAYS="${SAMPLE_RETENTION_DAYS:-30}"
EXPECT_UV="${EXPECT_UV:-3}"

DO_APPLY=0
DO_VACUUM=0
AS_JSON=0
EXTRA_ARGS=()

for arg in "$@"; do
  case "$arg" in
    --apply) DO_APPLY=1 ;;
    --dry-run) DO_APPLY=0 ;;
    --vacuum) DO_VACUUM=1 ;;
    --json) AS_JSON=1 ;;
    --offline) ;;
    *) EXTRA_ARGS+=("$arg") ;;
  esac
done

CLEAN_ARGS=(
  --db /data/webui-data/archive.db
  --sample-retention-days "$SAMPLE_RETENTION_DAYS"
  --expect-uv "$EXPECT_UV"
)
if [[ "$AS_JSON" -eq 1 ]]; then
  CLEAN_ARGS+=(--json)
fi

if [[ "$DO_APPLY" -eq 0 ]]; then
  if [[ "$DO_VACUUM" -eq 1 ]]; then
    echo "✗ --vacuum 仅允许与 --apply 同用" >&2
    exit 2
  fi
  CLEAN_ARGS+=(--dry-run ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"})
  exec docker run --rm \
    --entrypoint python \
    -v "${DATA_ROOT}/data:/data:ro" \
    "$IMAGE" \
    /app/webui_archive_clean.py "${CLEAN_ARGS[@]}"
fi

WEBUI_STOPPED=0
restart_webui() {
  if [[ "$WEBUI_STOPPED" -eq 1 ]]; then
    echo "[clean_archive] 正在重启 webui 服务……" >&2
    "${COMPOSE[@]}" -f "$COMPOSE_FILE" start webui || \
      IMAGE_TAG="$IMAGE_TAG" DATA_ROOT="$DATA_ROOT" "${COMPOSE[@]}" -f "$COMPOSE_FILE" up -d webui
    WEBUI_STOPPED=0
  fi
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
trap restart_webui EXIT

WEBUI_STOPPED=1
echo "[clean_archive] 正在停止 webui 服务（确保离线独占 archive.db）……" >&2
"${COMPOSE[@]}" -f "$COMPOSE_FILE" stop webui

CLEAN_ARGS+=(--apply --offline)
if [[ "$DO_VACUUM" -eq 1 ]]; then
  CLEAN_ARGS+=(--vacuum)
fi
CLEAN_ARGS+=(${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"})

docker run --rm \
  --entrypoint python \
  -v "${DATA_ROOT}/data:/data" \
  "$IMAGE" \
  /app/webui_archive_clean.py "${CLEAN_ARGS[@]}"

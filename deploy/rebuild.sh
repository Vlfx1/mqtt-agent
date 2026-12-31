#!/usr/bin/env bash
# rebuild.sh —— mqtt-agent 生产环境可复现构建/升级脚本
# 用法: ./rebuild.sh [tag] | --check | --no-fetch | --force | --json | --allow-major [tag]
#       ./rebuild.sh --rollback rollback-<ts>
# 安全边界: 脏树保护/更新前 tar + SQLite .backup 一致性快照/并发锁 flock/禁 --remove-orphans/down/
#   按 archive.db user_version 与目标镜像 CURRENT_SCHEMA_VERSION 上限比对决定快照保存与
#   自动/手动回滚整组同源还库（兼容持久化快照目录与 .pre-v3.bak/.pre-v2.bak）。
set -euo pipefail
SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEPLOY_DIR="$SRC_DIR/deploy"
DATA_ROOT="${DATA_ROOT:-/opt/mqtt-agent}"
BROKER_DATA="$DATA_ROOT/data/broker-data"
BACKUP_DIR="${BACKUP_DIR:-/opt/backups/mqtt-agent}"
KEEP_BACKUPS=5
LOCK_FILE="$DATA_ROOT/data/update.lock"
WEBUI_HEALTH_URL="${WEBUI_HEALTH_URL:-http://127.0.0.1:8619/api/health}"
WEBUI_PORT="${WEBUI_PORT:-8619}"
PROJECT="${COMPOSE_PROJECT_NAME:-$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$DEPLOY_DIR/.env" 2>/dev/null | head -n1)}"
[ -n "$PROJECT" ] || PROJECT="$(basename "$DEPLOY_DIR")"
export COMPOSE_PROJECT_NAME="$PROJECT"
WILL_WAIT=${WILL_WAIT:-20}
HEALTH_WINDOW=${HEALTH_WINDOW:-150}
JSON=0
log()  { [ "$JSON" -eq 1 ] || printf '\033[36m[rebuild]\033[0m %s\n' "$*"; }
warn() { [ "$JSON" -eq 1 ] || printf '\033[33m[rebuild] %s\033[0m\n' "$*" >&2; }
die()  { printf '\033[31m[rebuild] %s\033[0m\n' "$*" >&2; exit 1; }
jout() { [ "$JSON" -eq 1 ] && printf '%s\n' "$*" || true; }
env_get() { sed -n "s/^$1=//p" "$DEPLOY_DIR/.env" 2>/dev/null | head -n1 || true; }
if docker compose version >/dev/null 2>&1; then COMPOSE="docker compose"; else COMPOSE="docker-compose"; fi

# ── H1 自检：任何 compose 调用禁 --remove-orphans / down ──
compose_up() {
  local a
  for a in "$@"; do
    case "$a" in
      --remove-orphans|down) die "H1 自检拒绝：compose 参数含禁用动作 '$a'（prev/rollback 孤儿防线）";;
    esac
  done
  ( cd "$DEPLOY_DIR" && $COMPOSE "$@" )
}
cid_of() {
  docker ps -aq --filter "label=com.docker.compose.project=$PROJECT" \
                --filter "label=com.docker.compose.service=$1" | head -n1
}
image_of() {
  local c; c="$(cid_of "$1")"
  [ -n "$c" ] && docker inspect "$c" --format '{{.Config.Image}}' 2>/dev/null || echo '<未运行>'
}

# 三元恒等（镜像 tag / 检出 HEAD / 裸仓 tag）
verify_triple_identity() {
  local want running checkout repohead rc=0
  want="${1:-$(env_get IMAGE_TAG)}"
  running="$(image_of broker)"
  checkout="$(git -C "$SRC_DIR" describe --tags --always 2>/dev/null || echo '<无 git>')"
  repohead="$(git -C "$SRC_DIR" rev-parse -q --verify "refs/tags/${want:-}" >/dev/null 2>&1 \
              && echo "$want" || echo '<无此 tag>')"
  printf '  运行镜像   %s\n  源码检出   %s\n  裸仓 tag   %s\n' "$running" "$checkout" "$repohead"
  [ -n "$want" ] || return 0
  [ "$running" = "mqtt-agent:$want" ] || rc=1
  [ "$checkout" = "$want" ] || rc=1
  [ "$repohead" = "$want" ] || rc=1
  return $rc
}

# health 探活：ok==true && mqtt==connected && version==tag去v
health_ok() {
  python3 - "$WEBUI_HEALTH_URL" "${1:-}" <<'PY'
import json, sys, urllib.request
url, want = sys.argv[1], sys.argv[2].lstrip("vV")
try:
    with urllib.request.urlopen(url, timeout=10) as r:
        h = json.load(r)
except Exception:
    sys.exit(1)
ok = h.get("ok") is True and h.get("mqtt") == "connected"
if ok and want:
    ok = str(h.get("version")) == want
sys.exit(0 if ok else 1)
PY
}

# 同步 updater 戳 current-version.txt（仅当目录已存在才写，严禁 mkdir）
sync_updater_current_version() {
  local dir="$DATA_ROOT/data/updater" f="$DATA_ROOT/data/updater/current-version.txt" tmp
  [ -d "$dir" ] || return 0
  [ -n "${1:-}" ] || return 0
  tmp="$f.tmp.$$"
  if printf '%s\n' "$1" >"$tmp" && mv -f "$tmp" "$f"; then
    log "updater 戳已同步：current-version.txt=$1"
  else
    rm -f "$tmp"
    warn "updater 戳同步失败（不影响本次结果；面板版本以代码常量为准）"
  fi
}

# H5 端口探测：rc 0=空闲（connect_ex!=0），rc 1=占用（connect_ex==0）
port_probe() {
  python3 - "$WEBUI_PORT" <<'PY'
import socket, sys
s = socket.socket(); s.settimeout(2)
sys.exit(0 if s.connect_ex(("127.0.0.1", int(sys.argv[1]))) != 0 else 1)
PY
}
port_free_or_wait() {
  port_probe && return 0
  warn "端口 $WEBUI_PORT 仍被占用，等 15s 重试一次（H5）"
  sleep 15
  port_probe && return 0
  warn "端口 $WEBUI_PORT 重试后仍占用——落审计事件后继续（up 失败会走回滚腿）"
  jout "{\"event\":\"port-busy\",\"port\":$WEBUI_PORT}"
}
rollback_exists() { docker images "mqtt-agent:$1" --format '{{.Tag}}' 2>/dev/null | grep -qx "$1"; }
major_of() {
  local v="${1:-}"
  [[ "$v" =~ ^v?([0-9]+)\.[0-9]+\.[0-9]+$ ]] || return 1
  printf '%s\n' "${BASH_REMATCH[1]}"
}

# 从镜像 RepoTags（优先 mqtt-agent:vX.Y.Z）或 OCI label 解析真实 semver 版本
resolve_image_version_str() {
  local ref="${1:-}" rt ocid
  [ -n "$ref" ] && [ "$ref" != "<未运行>" ] || return 1
  for rt in $(docker image inspect "$ref" --format '{{range .RepoTags}}{{println .}}{{end}}' 2>/dev/null || true); do
    if [ "${rt#mqtt-agent:}" != "$rt" ] && major_of "${rt#mqtt-agent:}" >/dev/null 2>&1; then
      printf '%s\n' "${rt#mqtt-agent:}"; return 0
    fi
  done
  ocid="$(docker image inspect "$ref" --format '{{ index .Config.Labels "org.opencontainers.image.version" }}' 2>/dev/null || true)"
  [ -n "$ocid" ] && [ "$ocid" != "<no value>" ] && major_of "$ocid" >/dev/null 2>&1 && { printf '%s\n' "$ocid"; return 0; }
  return 1
}
current_running_version() {
  local v
  v="$(resolve_image_version_str "$(image_of broker || true)" 2>/dev/null || true)"
  if [ -n "$v" ]; then printf '%s\n' "$v"; return 0; fi
  if [ -n "${PREV_TAG:-}" ] && major_of "$PREV_TAG" >/dev/null 2>&1; then
    printf '%s\n' "$PREV_TAG"; return 0
  fi
  v="$(git -C "$SRC_DIR" describe --tags --abbrev=0 2>/dev/null || true)"
  if [ -n "$v" ] && major_of "$v" >/dev/null 2>&1; then printf '%s\n' "$v"; fi
  return 0
}

# ── schema user_version 探测：目标镜像支持上限与当前 archive.db 实际版本 ──
schema_from_ver() {  # semver 兜底映射：1.x→1，2.0~2.2→2，其余→3
  local v="${1:-}" ma mi
  [[ "$v" =~ ^v?([0-9]+)\.([0-9]+)\.[0-9]+$ ]] || return 1
  ma=$((10#${BASH_REMATCH[1]})); mi=$((10#${BASH_REMATCH[2]}))
  if [ "$ma" -le 1 ]; then printf '1\n'
  elif [ "$ma" -eq 2 ] && [ "$mi" -le 2 ]; then printf '2\n'
  else printf '3\n'; fi
}
source_schema_version() {  # 检出源码（=目标构建原料）的 CURRENT_SCHEMA_VERSION
  local f="$SRC_DIR/code/webui_archive.py" v=""
  [ -f "$f" ] || return 1
  v="$(sed -n 's/^CURRENT_SCHEMA_VERSION *= *\([0-9][0-9]*\).*/\1/p' "$f" | head -n1 || true)"
  [[ "$v" =~ ^[0-9]+$ ]] || return 1
  printf '%s\n' "$v"
}
image_schema_version() {  # 目标镜像支持的 CURRENT_SCHEMA_VERSION 上限
  local ref="${1:-}" v="" ver=""
  [ -n "$ref" ] && [ "$ref" != "<未运行>" ] || return 1
  ver="$(resolve_image_version_str "$ref" 2>/dev/null || true)"
  if [ -n "$ver" ]; then
    v="$(git -C "$SRC_DIR" show "refs/tags/$ver:code/webui_archive.py" 2>/dev/null \
         | sed -n 's/^CURRENT_SCHEMA_VERSION *= *\([0-9][0-9]*\).*/\1/p' | head -n1 || true)"
    if [[ "$v" =~ ^[0-9]+$ ]]; then printf '%s\n' "$v"; return 0; fi
  fi
  v="$(docker run --rm --entrypoint cat "$ref" /app/webui_archive.py 2>/dev/null \
       | sed -n 's/^CURRENT_SCHEMA_VERSION *= *\([0-9][0-9]*\).*/\1/p' | head -n1 || true)"
  if [[ "$v" =~ ^[0-9]+$ ]]; then printf '%s\n' "$v"; return 0; fi
  if [ -n "$ver" ]; then schema_from_ver "$ver" && return 0; fi
  return 1
}
archive_user_version() {  # $1=db 路径（缺省 webui-data/archive.db）→ PRAGMA user_version（缺失→0；探针异常→stderr 报错+输出 -1+exit 1）
  python3 - "${1:-$DATA_ROOT/data/webui-data/archive.db}" <<'PY'
import contextlib, shutil, sqlite3, sys, tempfile
from pathlib import Path
p = Path(sys.argv[1])
if not p.is_file():
    print(0); raise SystemExit(0)
try:
    with tempfile.TemporaryDirectory(prefix="uv-probe-") as td:
        tdb = Path(td) / "probe.db"
        shutil.copyfile(p, tdb)
        wal = Path(str(p) + "-wal")
        if wal.is_file(): shutil.copyfile(wal, Path(str(tdb) + "-wal"))
        with contextlib.closing(sqlite3.connect(str(tdb), timeout=5)) as con:
            print(int(con.execute("PRAGMA user_version").fetchone()[0]))
except Exception as exc:
    print(f"archive_user_version probe failed: {p}: {type(exc).__name__}: {exc}", file=sys.stderr)
    print(-1); raise SystemExit(1)
PY
}

LAST_SNAP_DIR=""
make_consistent_snapshot() {  # $1=label → 对 archive.db 与池库做在线 .backup + integrity_check（0600）
  local label="$1" stamp snap_dir
  stamp="$(date +%Y%m%d-%H%M%S)-$$"
  snap_dir="$BACKUP_DIR/${label}-snap-${stamp}"
  mkdir -p "$snap_dir" || return 1
  chmod 700 "$snap_dir" 2>/dev/null || true
  if ! ( umask 077; python3 - "$DATA_ROOT/data/webui-data" "$snap_dir" <<'PY'
import os, sqlite3, sys
from pathlib import Path
src_root, snap_root = Path(sys.argv[1]), Path(sys.argv[2])
archive = src_root / "archive.db"
if not archive.is_file():
    print(f"snapshot error: archive.db missing at {archive}", file=sys.stderr); sys.exit(1)
targets = [archive] + sorted((src_root / "humanuser").glob("*.db"))
seen, files = set(), []
for p in targets:
    rp = str(p.resolve())
    if rp not in seen and p.is_file():
        seen.add(rp)
        name = "archive.db" if p.name == "archive.db" else f"pool-{p.name}"
        files.append((p, snap_root / name))
if not files:
    sys.exit(1)
for src, dst in files:
    try:
        s = sqlite3.connect(str(src), timeout=15)
        d = sqlite3.connect(str(dst), timeout=15)
        try:
            s.backup(d)
            row = d.execute("PRAGMA integrity_check").fetchone()
        finally:
            d.close(); s.close()
        if not row or row[0] != "ok":
            raise RuntimeError(f"integrity_check failed for {src.name}: {row}")
        os.chmod(dst, 0o600)
        print(f"snapshot_ok {dst.name} mode=0600 integrity_check=ok")
    except Exception as exc:
        try:
            if dst.exists():
                dst.unlink()
        except OSError:
            pass
        print(f"snapshot failed on {src}: {type(exc).__name__}", file=sys.stderr); sys.exit(1)
PY
  ); then
    warn "一致性快照生成/验库失败（label=$label）——清理未完成快照目录"
    rm -rf "$snap_dir" 2>/dev/null || true
    return 1
  fi
  LAST_SNAP_DIR="$snap_dir"
  log "一致性快照完成（0600, integrity_check=ok）：$snap_dir"
  return 0
}

recover_prev_containers() {
  if health_ok ""; then log "原容器当前健康（未停机或已恢复）"; return 0; fi
  local orig_tag deadline
  orig_tag="${PREV_RUNNING_TAG:-${PREV_TAG:-}}"
  if [ -z "$orig_tag" ]; then orig_tag="$(env_get IMAGE_TAG || true)"; fi
  warn "尝试拉起原版本容器恢复健康（IMAGE_TAG=${orig_tag:-${PREV_TAG:-}}）..."
  if [ -n "$orig_tag" ]; then IMAGE_TAG="$orig_tag" compose_up up -d || true; else compose_up up -d || true; fi
  deadline=$(( $(date +%s) + HEALTH_WINDOW ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if health_ok ""; then log "原容器已恢复运行且 health 通过"; return 0; fi
    sleep 1
  done
  warn "严重：快照失败后恢复原容器 health 仍失败——请立即人工介入！"
  return 1
}

set_acl_env_in_dotenv() {  # $1=0|1：将 BROKER_ACL_ENABLED 写回 .env 并同步 .build-info
  local val="$1"
  [ -f "$DEPLOY_DIR/.env" ] || return 0
  if grep -q '^BROKER_ACL_ENABLED=' "$DEPLOY_DIR/.env" 2>/dev/null; then
    sed -i "s/^BROKER_ACL_ENABLED=.*/BROKER_ACL_ENABLED=$val/" "$DEPLOY_DIR/.env"
  else
    printf 'BROKER_ACL_ENABLED=%s\n' "$val" >> "$DEPLOY_DIR/.env"
  fi
  cp "$DEPLOY_DIR/.env" "$DEPLOY_DIR/.build-info"
}

record_pre_major_snapshot() {  # $1=快照目录 $2=升级前版本 $3=升级前 DB user_version（可选）
  local state="$DATA_ROOT/data/.pre-major-snapshot" tmp="${DATA_ROOT}/data/.pre-major-snapshot.tmp.$$" from_uv="${3:-}" snap_dir="$1"
  mkdir -p "$DATA_ROOT/data"; if command -v cygpath >/dev/null 2>&1; then snap_dir="$(cygpath -m "$snap_dir")"; fi
  if ( umask 077; { printf 'SNAP_DIR=%s\nFROM_VER=%s\n' "$snap_dir" "$2"; \
        [ -z "$from_uv" ] || printf 'FROM_UV=%s\n' "$from_uv"; } > "$tmp" ) && mv -f "$tmp" "$state"; then
    chmod 600 "$state" 2>/dev/null || true
  else
    rm -f "$tmp" 2>/dev/null || true
    warn "记录升级前快照路径失败（回滚仍可回退 .pre-v3.bak/.pre-v2.bak）"
  fi
}

# 按目标镜像支持的 user_version 上限整组同源还库：阶段 1 只读规划 keep/restore（零写盘），
# 全过后同目录暂存并校验全部源再整组原子替换（旧 DB+sidecar 备份，异常回滚、全成后删备份）；keep 目标不动 -wal/-shm。
# $1=显式快照目录(可空) $2=目标支持上限(缺省 RB_SCHEMA/RB_IMAGE_MAJOR/C_MAJOR) $3=目标主版本
restore_pre_major_dbs() {
  python3 - "$DATA_ROOT/data/webui-data" "$DATA_ROOT/data/.pre-major-snapshot" "${1:-}" \
    "${2:-${RB_SCHEMA:-${RB_TARGET_SCHEMA:-${RB_IMAGE_MAJOR:-${C_MAJOR:-}}}}}" \
    "${3:-${RB_IMAGE_MAJOR:-${C_MAJOR:-}}}" <<'PY'
import os, re, sqlite3, sys
from pathlib import Path
def _norm_path(s):
    s = str(s or "").strip(); m = re.match(r"^/([a-zA-Z])/(.*)$", s) if os.name == "nt" else None
    return f"{m.group(1).upper()}:/{m.group(2)}" if m else s
data_root, state_file, explicit = Path(sys.argv[1]), Path(sys.argv[2]), _norm_path(sys.argv[3])
want_schema_s, want_major_s = sys.argv[4].strip(), sys.argv[5].strip()
archive, pool_dir = data_root / "archive.db", data_root / "humanuser"
def _clean_sidecars(p):
    for suf in ("-wal", "-shm"):
        p.with_name(p.name + suf).unlink(missing_ok=True)
def _probe(p, target_schema):
    if not p.is_file():
        return None
    try:
        con = sqlite3.connect(f"file:{p.as_posix()}?mode=ro", uri=True, timeout=10)
        try:
            row = con.execute("PRAGMA integrity_check").fetchone()
            uv = int(con.execute("PRAGMA user_version").fetchone()[0])
        finally:
            con.close()
        if not row or row[0] != "ok" or uv > target_schema:
            return None
        return uv
    except Exception:
        return None
def _major(s):
    head = s.strip().lstrip("v").split(".")[0]
    return int(head) if head.isdigit() else None
want_m = int(want_major_s) if want_major_s.isdigit() else None
if want_schema_s.isdigit():
    want_schema = int(want_schema_s)
elif want_m == 1:
    want_schema = 1
elif want_m == 2:
    want_schema = 2
elif want_m is not None:
    want_schema = 3
else:
    want_schema = 1
snap_dir, from_ver, from_uv = None, "", None
if state_file.is_file():
    for ln in state_file.read_text(encoding="utf-8").splitlines():
        if ln.startswith("SNAP_DIR=") and ln[9:].strip() and snap_dir is None and not explicit:
            snap_dir = Path(_norm_path(ln[9:].strip()))
        elif ln.startswith("FROM_VER="):
            from_ver = ln[9:].strip()
        elif ln.startswith("FROM_UV="):
            v = ln[8:].strip()
            from_uv = int(v) if v.isdigit() else None
if explicit:
    snap_dir = Path(_norm_path(explicit))
names = {p.name for p in pool_dir.glob("*.db")} if pool_dir.is_dir() else set()
if snap_dir and snap_dir.is_dir():
    names |= {p.name[5:] for p in snap_dir.glob("pool-*.db")}
for suf in (".pre-v3.bak", ".pre-v2.bak"):
    names |= {p.name[:-len(suf)] for p in pool_dir.glob("*" + suf)}
pool_names = sorted(n for n in names if n)
targets = [archive] + [pool_dir / n for n in pool_names]
compat = {dst: _probe(dst, want_schema) is not None for dst in targets}
def _state_group():
    if not snap_dir or not snap_dir.is_dir():
        return None
    if from_uv is not None and from_uv > want_schema:
        return None
    if from_uv is None and want_m is not None and from_ver and _major(from_ver) != want_m:
        return None
    arc = snap_dir / "archive.db"
    if _probe(arc, want_schema) is None:
        return None
    srcs = {archive: arc}
    for n in pool_names:
        src = snap_dir / f"pool-{n}"
        if _probe(src, want_schema) is None:
            return None
        srcs[pool_dir / n] = src
    return ("persisted-pre-snapshot", srcs)
def _bak_group(suffix):
    arc = archive.with_name(archive.name + suffix)
    if _probe(arc, want_schema) is None:
        return None
    srcs = {archive: arc}
    for n in pool_names:
        src, dst = pool_dir / f"{n}{suffix}", pool_dir / n
        if src.is_file():
            if _probe(src, want_schema) is None:
                return None
            srcs[dst] = src
        elif suffix == ".pre-v2.bak" or not compat[dst]:
            return None
    return (suffix, srcs)
candidates = []
for fn in (_state_group, lambda: _bak_group(".pre-v3.bak"), lambda: _bak_group(".pre-v2.bak")):
    try:
        g = fn()
    except Exception:
        g = None
    if g is not None:
        candidates.append(g)
chosen = None
if any(not compat[dst] for dst in targets):
    for label, srcs in candidates:
        if all(compat[dst] or dst in srcs for dst in targets):
            chosen = (label, srcs)
            break
plan = []
for dst in targets:
    if chosen is not None and dst in chosen[1]:
        plan.append(("restore", dst, chosen[1][dst]))
    elif compat[dst]:
        plan.append(("keep", dst, None))
    else:
        raise SystemExit(f"no complete compatible DB snapshot (user_version<={want_schema}) for {dst.name}; mixed sources refused, DB untouched")
restores = [(d, s) for a, d, s in plan if a == "restore" and s is not None]
keeps = [d for a, d, s in plan if a == "keep"]
tmps, olds, done = {}, {}, []
try:
    for dst, src in restores:
        tmp = dst.with_name(f".{dst.name}.restore-{os.getpid()}")
        tmp.write_bytes(src.read_bytes())
        if os.name == "posix": os.chmod(tmp, 0o600)
        if _probe(tmp, want_schema) is None: raise SystemExit(f"staged restore verify failed on {dst.name}")
        tmps[dst] = tmp
    for dst, _ in restores:
        olds[dst] = [(p, dst.with_name(f".{dst.name}.old-{os.getpid()}{suf}")) for suf in ("", "-wal", "-shm") if (p := dst.with_name(dst.name + suf)).is_file()]
        for p, o in olds[dst]: os.replace(p, o)
        done.append(dst)
        os.replace(tmps[dst], dst)
        if _probe(dst, want_schema) is None: raise SystemExit(f"post-restore verify failed on {dst.name}")
except BaseException:
    for dst in reversed(done):
        dst.unlink(missing_ok=True)
        for p, o in olds.pop(dst, []): os.replace(o, p)
    [tmp.unlink(missing_ok=True) for tmp in tmps.values()]
    raise
for o in [o for bak in olds.values() for _, o in bak]: o.unlink(missing_ok=True)
for dst in keeps + [d for d, _ in restores]:
    if (uv := _probe(dst, want_schema)) is None: raise SystemExit(f"post-restore verify failed on {dst.name}")
    src = next((s for d, s in restores if d == dst), None)
    print(f"restore_db: {dst.name} " + ("kept (sidecars untouched)" if src is None
          else f"restored from {src.parent.name}/{src.name}") + f" (user_version={uv}, integrity_check=ok)")
PY
}

# ── 参数解析 ───────────────────────────────────────────────
TARGET=""; ROLLBACK=""; DO_FETCH=1; FORCE=0; CHECK=0; ALLOW_MAJOR=0
for arg in "$@"; do
  case "$arg" in
    --allow-major) ALLOW_MAJOR=1 ;;
    --check)    CHECK=1 ;;
    --no-fetch) DO_FETCH=0 ;;
    --force)    FORCE=1 ;;
    --json)     JSON=1 ;;
    --rollback) ROLLBACK="__NEXT__" ;;
    -h|--help)  sed -n '2,7p' "$0"; exit 0 ;;
    -*)         die "未知参数：$arg" ;;
    *)
      if [ "$ROLLBACK" = "__NEXT__" ]; then ROLLBACK="$arg"; else TARGET="$arg"; fi ;;
  esac
done

# ── 白名单校验（禁任意 ref/argv） ─────────────────────────
if [ "$ROLLBACK" = "__NEXT__" ]; then die "--rollback 需要参数 rollback-<ts>"; fi
if [ -n "$ROLLBACK" ]; then
  [[ "$ROLLBACK" =~ ^rollback-[0-9]{8}-[0-9]{6}$ ]] || die "回滚白名单拒绝：'$ROLLBACK'（仅接受 rollback-YYYYmmdd-HHMMSS）"
elif [ -n "$TARGET" ]; then
  [[ "$TARGET" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "tag 白名单拒绝：'$TARGET'（仅接受 ^v\\d+\\.\\d+\\.\\d+\$）"
fi

# ── 并发锁（面板/SSH 共用；跨 webui 重启有效） ────────────
if [ "${MQTT_AGENT_REBUILD_LOCK_HELD:-0}" != "1" ]; then
  mkdir -p "$(dirname "$LOCK_FILE")"
  exec 9>"$LOCK_FILE"
  flock -n 9 || die "busy：已有更新在执行（锁 $LOCK_FILE）"
fi

# ── --check 腿：只读校验三元，不一致 rc=1 ─────────────────
if [ "$CHECK" -eq 1 ]; then
  log "当前版本三元："
  if verify_triple_identity; then exit 0; else die "三元不恒等（见上）"; fi
fi

# ── --rollback 腿：compose-native 镜像 tag 回切 + 按 user_version 整组还库 ─
if [ -n "$ROLLBACK" ]; then
  log "回滚：IMAGE_TAG=$ROLLBACK up -d --no-build（成对，up 天然覆盖两 service）"
  jout "{\"event\":\"start\",\"action\":\"rollback\",\"image\":\"$ROLLBACK\"}"
  rollback_exists "$ROLLBACK" || die "回滚镜像不存在：mqtt-agent:$ROLLBACK（留存断言失败）"
  PREV_RUNNING_TAG="$(image_of broker | sed 's/^mqtt-agent://')"
  if [ "$PREV_RUNNING_TAG" = "<未运行>" ]; then PREV_RUNNING_TAG=""; fi
  CUR_MAJOR_FOR_RB="$(major_of "$(resolve_image_version_str "mqtt-agent:$PREV_RUNNING_TAG" || true)" || true)"
  RB_VER_RAW="$(resolve_image_version_str "mqtt-agent:$ROLLBACK" || true)"
  RB_IMAGE_MAJOR="$(major_of "${ROLLBACK_MAJOR:-${RB_VER_RAW}}" || true)"
  if [ -z "$CUR_MAJOR_FOR_RB" ] || [ -z "$RB_IMAGE_MAJOR" ]; then
    die "无法解析回滚前后真实主版本（当前=${CUR_MAJOR_FOR_RB:-空} 目标=${RB_IMAGE_MAJOR:-空}）——未停机未改动，请显式传 ROLLBACK_MAJOR=<n>"
  fi
  CROSS_ROLLBACK_MAJOR=0
  if [ "$CUR_MAJOR_FOR_RB" != "$RB_IMAGE_MAJOR" ]; then CROSS_ROLLBACK_MAJOR=1; fi
  RB_SCHEMA="$(image_schema_version "mqtt-agent:$ROLLBACK" || true)"
  [ -n "$RB_SCHEMA" ] || RB_SCHEMA="$(schema_from_ver "${RB_VER_RAW:-}" || true)"
  [ -n "$RB_SCHEMA" ] || RB_SCHEMA="1"
  compose_up stop || true
  sleep "$WILL_WAIT"
  if ! make_consistent_snapshot "pre-rollback-$ROLLBACK"; then
    jout "{\"event\":\"result\",\"action\":\"rollback\",\"ok\":false,\"stage\":\"snapshot\"}"
    recover_prev_containers || warn "原容器自动恢复未通过 health——需人工立即处理"
    die "--rollback 前一致性快照/integrity_check 失败：已执行原容器恢复流程，回滚中止（未切新镜像）"
  fi
  CUR_DB_UV="$(archive_user_version "$DATA_ROOT/data/webui-data/archive.db" || true)"; [[ "$CUR_DB_UV" =~ ^[0-9]+$ ]] || die "archive.db user_version 探针失败（输出='$CUR_DB_UV'），拒绝继续回滚"
  RB_DB_RESTORED=0
  if [ "$CUR_DB_UV" -gt "$RB_SCHEMA" ]; then
    warn "回滚前 DB user_version=$CUR_DB_UV > 目标镜像 $ROLLBACK 上限 $RB_SCHEMA：整组同源还库（禁用本次 pre-rollback 快照）"
    if ! restore_pre_major_dbs "" "$RB_SCHEMA" "$RB_IMAGE_MAJOR"; then
      jout "{\"event\":\"result\",\"action\":\"rollback\",\"ok\":false,\"stage\":\"db-restore\"}"
      printf '%s\n' "人工恢复步骤：1) 将升级前快照或 .pre-v3.bak/.pre-v2.bak 拷回 $DATA_ROOT/data/webui-data（含 humanuser 池库）并删 -wal/-shm；2) cd $DEPLOY_DIR && BROKER_ACL_ENABLED=0 IMAGE_TAG=$ROLLBACK $COMPOSE up -d" >&2
      recover_prev_containers || warn "原容器自动恢复 health 未通过，请按上方人工步骤立即介入"
      die "回滚数据库恢复失败（无匹配快照或校验失败）——已尝试恢复原容器并输出人工恢复步骤"
    fi
    RB_DB_RESTORED=1
  fi
  port_free_or_wait
  if [ "$CROSS_ROLLBACK_MAJOR" -eq 1 ] && [ "$RB_IMAGE_MAJOR" -lt 2 ]; then
    BROKER_ACL_ENABLED=0 IMAGE_TAG="$ROLLBACK" compose_up up -d --no-build
  else
    IMAGE_TAG="$ROLLBACK" compose_up up -d --no-build
  fi
  log "等 health（窗口 ${HEALTH_WINDOW}s，先等 ${WILL_WAIT}s）..."
  sleep "$WILL_WAIT"
  deadline=$(( $(date +%s) + HEALTH_WINDOW ))
  until health_ok ""; do
    [ "$(date +%s)" -lt "$deadline" ] || { jout "{\"event\":\"result\",\"action\":\"rollback\",\"ok\":false}"; die "回滚后 health 失败——终止并人工介入（flap 防护：不再二次回滚）"; }
    sleep 5
  done
  RB_B="$(image_of broker)"; RB_W="$(image_of webui)"
  if [ "$RB_B" != "mqtt-agent:$ROLLBACK" ] || [ "$RB_W" != "mqtt-agent:$ROLLBACK" ]; then
    jout "{\"event\":\"result\",\"action\":\"rollback\",\"ok\":false,\"mixed\":true}"
    die "回滚混合态：broker=$RB_B webui=$RB_W（期望同 $ROLLBACK）——人工介入"
  fi
  sed -i "s/^IMAGE_TAG=.*/IMAGE_TAG=$ROLLBACK/" "$DEPLOY_DIR/.env"
  cp "$DEPLOY_DIR/.env" "$DEPLOY_DIR/.build-info"
  if [ "$CROSS_ROLLBACK_MAJOR" -eq 1 ] && [ "$RB_IMAGE_MAJOR" -lt 2 ]; then set_acl_env_in_dotenv 0; fi
  log ".env 已回写 IMAGE_TAG=$ROLLBACK"
  sync_updater_current_version "$ROLLBACK"
  jout "{\"event\":\"result\",\"action\":\"rollback\",\"ok\":true,\"image\":\"$ROLLBACK\"}"
  if [ "$RB_DB_RESTORED" -eq 1 ]; then log "回滚完成：$ROLLBACK 已起且 health 通过；已连同快照还原 DB"; else log "回滚完成：$ROLLBACK 已起且 health 通过；DB 未变动"; fi
  exit 0
fi

cd "$SRC_DIR"

# ── 1. 脏树保护（只看 tracked） ────────────────────────────
if [ -n "$(git status --porcelain --untracked-files=no)" ] && [ "$FORCE" -ne 1 ]; then
  die "构建源有未提交的 tracked 改动，拒绝 reset。确认可丢弃后加 --force。"
fi

# ── 2. 取最新 ───────────────────────────────────────────────
if [ "$DO_FETCH" -eq 1 ]; then
  log "fetching ${UPDATER_FETCH_REMOTE:-origin} ..."
  git fetch --tags --prune ${UPDATER_FETCH_REMOTE:-origin}
fi
if [ -z "$TARGET" ]; then TARGET="$(git tag --sort=-v:refname | head -n1)"; fi
[ -n "$TARGET" ] || die "仓库里没有任何 tag"
[[ "$TARGET" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "缺省选出的 tag 不合白名单：'$TARGET'"
git rev-parse -q --verify "refs/tags/$TARGET" >/dev/null || die "tag 不存在：$TARGET"
PREV_TAG="$(image_of broker | sed 's/^mqtt-agent://')"
[ "$PREV_TAG" = "<未运行>" ] && PREV_TAG=""
PREV_RUNNING_TAG="$PREV_TAG"

# ── 跨 major 硬门：git reset 之前判定；rollback-<ts>/不可解析 fail-closed ──
CUR_VER="$(current_running_version || true)"
T_MAJOR="$(major_of "$TARGET" || true)"
C_MAJOR="$(major_of "$CUR_VER" || true)"
CROSS_UPGRADE_MAJOR=0
if [ -n "$C_MAJOR" ] && [ -n "$T_MAJOR" ] && [ "$C_MAJOR" != "$T_MAJOR" ]; then CROSS_UPGRADE_MAJOR=1; fi
MAJOR_BLOCK=0
if [ -z "$C_MAJOR" ] || [ "$CROSS_UPGRADE_MAJOR" -eq 1 ] || [ "${PREV_TAG:-}" != "${PREV_TAG#rollback-}" ]; then
  MAJOR_BLOCK=1
fi
if [ "$MAJOR_BLOCK" -eq 1 ] && [ "$ALLOW_MAJOR" -ne 1 ]; then
  CUR_REF="$CUR_VER"
  if [ -z "$(major_of "$CUR_REF" || true)" ]; then
    if [ -n "${PREV_TAG:-}" ] && [ -n "$(major_of "$PREV_TAG" || true)" ]; then
      CUR_REF="$PREV_TAG"
    else
      CUR_REF="$(git -C "$SRC_DIR" rev-parse HEAD 2>/dev/null || echo HEAD)"
    fi
  fi
  jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":false,\"stage\":\"major-gate\"}"
  printf '%s\n' "✗ 跨大版本或版本不可解析（当前=${CUR_VER:-未知}，目标=$TARGET），默认拒绝自动升级。" >&2
  printf '%s\n' "确认现状无误可复位源码命令：git -C $SRC_DIR reset --hard $CUR_REF" >&2
  printf '%s\n' "如需明确放行跨大版本升级，请执行：$SRC_DIR/deploy/rebuild.sh --allow-major $TARGET" >&2
  exit 1
fi
if [ "$MAJOR_BLOCK" -eq 1 ] && [ "$ALLOW_MAJOR" -eq 1 ]; then
  warn "已传 --allow-major：显式放行当前=${CUR_VER:-未知} → 目标=$TARGET（跨 major/特殊形态）"
fi

log "checkout $TARGET"
git reset --hard "$TARGET" >/dev/null
COMMIT="$(git rev-parse --short HEAD)"

# ── 2.5 重放本地热修 ────────────────────────────────────────
PATCH_DIR="$DEPLOY_DIR/local-patches"
if compgen -G "$PATCH_DIR/*.patch" > /dev/null; then
  for p in "$PATCH_DIR"/*.patch; do
    name="$(basename "$p")"
    if git apply --check "$p" 2>/dev/null; then
      git apply "$p"; log "已重放本地热修：$name"
    elif git apply -R --check "$p" 2>/dev/null; then
      log "上游已包含，跳过：$name"
    else
      die "热修冲突，需人工处理：$p"
    fi
  done
fi

# ── schema 上限比对（目标镜像 vs 当前 archive.db user_version） ──
TARGET_SCHEMA="$(source_schema_version || true)"
[ -n "$TARGET_SCHEMA" ] || TARGET_SCHEMA="$(schema_from_ver "$TARGET" || true)"
[ -n "$TARGET_SCHEMA" ] || TARGET_SCHEMA="1"
DB_UV="$(archive_user_version "$DATA_ROOT/data/webui-data/archive.db" || true)"; [[ "$DB_UV" =~ ^[0-9]+$ ]] || die "archive.db user_version 探针失败（输出='$DB_UV'），拒绝继续升级"
SCHEMA_UPGRADE=0
if [ "$TARGET_SCHEMA" -gt "$DB_UV" ]; then SCHEMA_UPGRADE=1; fi
NEED_DB_RESTORE_UP=0
if [ "$DB_UV" -gt "$TARGET_SCHEMA" ]; then NEED_DB_RESTORE_UP=1; fi
log "schema 比对：DB user_version=$DB_UV，目标 $TARGET 支持上限=$TARGET_SCHEMA"

# ── 3. 备份（重启 broker 前的保险；H4 扩 webui-data 同批） ──
if [ -d "$BROKER_DATA" ]; then
  mkdir -p "$BACKUP_DIR"
  STAMP="$(date +%Y%m%d-%H%M%S)"
  BAK="$BACKUP_DIR/pre-$TARGET-$STAMP.tar.gz"
  BACKUP_PATHS="broker-data mqtt-agent webui-data"
  if [ -d "$DATA_ROOT/data/broker-auth" ]; then
    BACKUP_PATHS="$BACKUP_PATHS broker-auth"
  else
    warn "broker-auth 目录不存在（老机首升形态）：本次快照不含 WS 凭据"
  fi
  OLD_UMASK="$(umask)"
  umask 077
  if ! tar czf "$BAK" -C "$DATA_ROOT/data" $BACKUP_PATHS 2>/dev/null; then
    umask "$OLD_UMASK"; rm -f "$BAK" 2>/dev/null || true
    die "备份失败（tar 非零）——不静默继续：$BAK"
  fi
  if ! chmod 600 "$BAK"; then umask "$OLD_UMASK"; die "备份权限收紧失败：$BAK"; fi
  umask "$OLD_UMASK"
  log "已备份数据 → $BAK ($(du -h "$BAK" | cut -f1)；含 $BACKUP_PATHS)"
  if ! make_consistent_snapshot "pre-$TARGET"; then
    jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":false,\"stage\":\"snapshot\"}"
    recover_prev_containers || warn "原容器健康复核未通过——需人工立即处理"
    die "升级前一致性快照/integrity_check 失败：已核查原容器健康，升级中止"
  fi
  if [ "$CROSS_UPGRADE_MAJOR" -eq 1 ]; then record_pre_major_snapshot "$LAST_SNAP_DIR" "$CUR_VER"; fi
  if [ "$SCHEMA_UPGRADE" -eq 1 ]; then record_pre_major_snapshot "$LAST_SNAP_DIR" "$CUR_VER" "$DB_UV"; fi
  ls -1t "$BACKUP_DIR"/pre-*.tar.gz 2>/dev/null | tail -n +$((KEEP_BACKUPS+1)) | xargs -r rm -f
else
  die "H4 校验失败：$BROKER_DATA 不在场——快照对象缺失，拒绝无备份重建（首装请先完成 up 起 broker 后重试）"
fi

# ── 3.5 rollback-<ts> 钉住（更新前把旧镜像钉成回滚单元） ──
ROLLBACK_TAG=""
if [ -n "$PREV_TAG" ] && [[ "$PREV_TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  ROLLBACK_TAG="rollback-$(date +%Y%m%d-%H%M%S)"
  docker tag "mqtt-agent:$PREV_TAG" "mqtt-agent:$ROLLBACK_TAG"
  rollback_exists "$ROLLBACK_TAG" || die "rollback 留存断言失败：mqtt-agent:$ROLLBACK_TAG 不可查"
  log "旧镜像已钉住：mqtt-agent:$PREV_TAG → $ROLLBACK_TAG"
fi

jout "{\"event\":\"start\",\"action\":\"rebuild\",\"target\":\"$TARGET\",\"commit\":\"$COMMIT\",\"rollback\":\"$ROLLBACK_TAG\"}"

# ── 4. 构建（失败旧容器不动：build 在写 .env 与 up 之前） ──
IMAGE="mqtt-agent:$TARGET"
log "building $IMAGE (commit $COMMIT) ..."
if ! docker build -f "$DEPLOY_DIR/Dockerfile" -t "$IMAGE" "$SRC_DIR"; then
  jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":false,\"stage\":\"build\"}"
  die "构建失败——旧容器不动"
fi

# ── 5. 记录，让三元恒等 ─────────────────────────────────────
WS_PORT_ENV="$(env_get BROKER_WS_PORT)"; [ -z "${BROKER_WS_PORT:-}" ] || WS_PORT_ENV="$BROKER_WS_PORT"
TCP_PORT_ENV="$(env_get BROKER_TCP_PORT)"; [ -z "${BROKER_TCP_PORT:-}" ] || TCP_PORT_ENV="$BROKER_TCP_PORT"
PROJECT_ENV="$(env_get COMPOSE_PROJECT_NAME)"; [ -z "${COMPOSE_PROJECT_NAME:-}" ] || PROJECT_ENV="$COMPOSE_PROJECT_NAME"
INSTANCE_ENV="$(env_get MQTT_AGENT_INSTANCE_ID)"; [ -z "${MQTT_AGENT_INSTANCE_ID:-}" ] || INSTANCE_ENV="$MQTT_AGENT_INSTANCE_ID"
ACL_ENV="$(env_get BROKER_ACL_ENABLED)"; [ -z "${BROKER_ACL_ENABLED:-}" ] || ACL_ENV="$BROKER_ACL_ENABLED"
cat > "$DEPLOY_DIR/.env" <<EOF
# 由 deploy/rebuild.sh 自动生成，请勿手改
IMAGE_TAG=$TARGET
DATA_ROOT=$DATA_ROOT
BUILD_COMMIT=$COMMIT
BUILD_TIME=$(date -Iseconds)
${WS_PORT_ENV:+BROKER_WS_PORT=$WS_PORT_ENV}
${TCP_PORT_ENV:+BROKER_TCP_PORT=$TCP_PORT_ENV}
${PROJECT_ENV:+COMPOSE_PROJECT_NAME=$PROJECT_ENV}
${INSTANCE_ENV:+MQTT_AGENT_INSTANCE_ID=$INSTANCE_ENV}
${ACL_ENV:+BROKER_ACL_ENABLED=$ACL_ENV}
EOF
cp "$DEPLOY_DIR/.env" "$DEPLOY_DIR/.build-info"
log "已写入 $DEPLOY_DIR/.env 与 .build-info"

# ── 6. 起容器（成对：up -d 覆盖 broker+webui，H2；stop→Will 窗→还库→探测→up） ─
log "compose stop（旧容器优雅下线）..."
compose_up stop || true
sleep "$WILL_WAIT"
if [ "$NEED_DB_RESTORE_UP" -eq 1 ]; then
  warn "目标 $TARGET 支持 user_version<=$TARGET_SCHEMA，当前 DB=$DB_UV：compose stop 后整组同源还库"
  restore_pre_major_dbs "" "$TARGET_SCHEMA" "${T_MAJOR:-}" || {
    jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":false,\"stage\":\"db-restore\"}"
    die "拒绝带高版本 DB（user_version=$DB_UV）强切低版本镜像 $TARGET（上限 $TARGET_SCHEMA）：无匹配快照或校验失败"
  }
fi
port_free_or_wait
log "compose up -d（$COMPOSE）..."
if ! compose_up up -d; then
  jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":false,\"stage\":\"up\"}"
  die "compose up 失败"
fi

# ── 7. 自检：轮询 health（④+⑤ 并入；Will 窗已在 §6 stop 后等过） ──
log "探活（窗口 ${HEALTH_WINDOW}s）..."
deadline=$(( $(date +%s) + HEALTH_WINDOW ))
HEALTH=0
until health_ok "$TARGET"; do
  [ "$(date +%s)" -lt "$deadline" ] || break
  sleep 5
done
if health_ok "$TARGET"; then HEALTH=1; else warn "health/三元探活失败（ok+mqtt connected+version==$TARGET 未达成）"; fi
# H2 混合态断言：两 service 必须同 tag
B_IMG="$(image_of broker)"; W_IMG="$(image_of webui)"
if [ "$B_IMG" != "mqtt-agent:$TARGET" ] || [ "$W_IMG" != "mqtt-agent:$TARGET" ]; then
  HEALTH=0
  warn "H2 混合态：broker=$B_IMG webui=$W_IMG（期望 mqtt-agent:$TARGET）"
fi

# ── 8. 失败自动回滚一次（flap 防护；回滚后再失败⇒终止+红色告警） ──
if [ "$HEALTH" -ne 1 ]; then
  if [ -n "$ROLLBACK_TAG" ] && rollback_exists "$ROLLBACK_TAG"; then
    warn "自动回滚一次：$ROLLBACK_TAG（stop→Will 窗→H5 探测→up --no-build）"
    compose_up stop || true
    sleep "$WILL_WAIT"
    RB_SCHEMA="$(image_schema_version "mqtt-agent:$ROLLBACK_TAG" || true)"
    [ -n "$RB_SCHEMA" ] || RB_SCHEMA="$(schema_from_ver "${PREV_TAG:-${CUR_VER:-}}" || true)"
    [ -n "$RB_SCHEMA" ] || RB_SCHEMA="1"
    CUR_DB_UV_RB="$(archive_user_version "$DATA_ROOT/data/webui-data/archive.db" || true)"; [[ "$CUR_DB_UV_RB" =~ ^[0-9]+$ ]] || die "archive.db user_version 探针失败（输出='$CUR_DB_UV_RB'），拒绝继续自动回滚"
    if [ "$CUR_DB_UV_RB" -gt "$RB_SCHEMA" ]; then
      warn "自动回滚：当前 DB user_version=$CUR_DB_UV_RB > 回滚镜像 $ROLLBACK_TAG 上限 $RB_SCHEMA，整组同源还库"
      if ! restore_pre_major_dbs "" "$RB_SCHEMA" "${C_MAJOR:-}"; then
        jout "{\"event\":\"result\",\"action\":\"rollback\",\"ok\":false,\"stage\":\"db-restore\"}"
        printf '%s\n' "人工恢复步骤：从 $DATA_ROOT/data/.pre-major-snapshot 指向目录或 archive.db.pre-v3.bak/.pre-v2.bak 还原库、删 -wal/-shm 后，在 $DEPLOY_DIR 以 IMAGE_TAG=$ROLLBACK_TAG 执行 $COMPOSE up -d" >&2
        recover_prev_containers || warn "原容器自动恢复 health 未通过——立即人工介入"
        die "自动回滚数据库恢复失败（无匹配快照或校验失败）——已尝试恢复原容器，请按上方人工步骤处理"
      fi
    fi
    if [ "$CROSS_UPGRADE_MAJOR" -eq 1 ]; then
      warn "跨 major 自动回滚：关闭 broker ACL"
      set_acl_env_in_dotenv 0
      port_free_or_wait
      BROKER_ACL_ENABLED=0 IMAGE_TAG="$ROLLBACK_TAG" compose_up up -d --no-build || true
    else
      port_free_or_wait
      IMAGE_TAG="$ROLLBACK_TAG" compose_up up -d --no-build || true
    fi
    sleep "$WILL_WAIT"
    rb_deadline=$(( $(date +%s) + HEALTH_WINDOW ))
    RB_OK=0
    until health_ok ""; do
      [ "$(date +%s)" -lt "$rb_deadline" ] || break
      sleep 5
    done
    health_ok "" && RB_OK=1
    if [ "$RB_OK" -eq 1 ]; then
      RB_B="$(image_of broker)"; RB_W="$(image_of webui)"
      if [ "$RB_B" != "mqtt-agent:$ROLLBACK_TAG" ] || [ "$RB_W" != "mqtt-agent:$ROLLBACK_TAG" ]; then
        RB_OK=0
        warn "P2-5 回滚混合态：broker=$RB_B webui=$RB_W（期望同 $ROLLBACK_TAG）"
      fi
    fi
    if [ "$RB_OK" -eq 1 ]; then
      sed -i "s/^IMAGE_TAG=.*/IMAGE_TAG=$ROLLBACK_TAG/" "$DEPLOY_DIR/.env"
      cp "$DEPLOY_DIR/.env" "$DEPLOY_DIR/.build-info"
      sync_updater_current_version "$ROLLBACK_TAG"
      jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":false,\"rolled_back\":true,\"image\":\"$ROLLBACK_TAG\"}"
      die "更新失败已自动回滚至 $ROLLBACK_TAG（health 通过）；修复新 tag 后再试"
    else
      jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":false,\"rolled_back\":false}"
      printf '\033[41;97m[rebuild] 严重：更新失败且回滚后 health 仍失败——停止自动动作，立即人工介入\033[0m\n' >&2
      exit 2
    fi
  else
    jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":false,\"rolled_back\":false,\"reason\":\"no-rollback-image\"}"
    printf '\033[41;97m[rebuild] 严重：探活失败且无可回滚镜像——立即人工介入\033[0m\n' >&2
    exit 2
  fi
fi
sync_updater_current_version "$TARGET"
log "容器状态："
docker ps --filter "label=com.docker.compose.project=$PROJECT" --format '  {{.Names}}\t{{.Image}}\t{{.Status}}'
log "升级后版本三元："
verify_triple_identity "$TARGET" || warn "三元校验未过（探活已过，检出/裸仓腿请人工核对）"
log "对账提示：broker 刚重启，请按 SKILL §1 跑一次 peers 全景核对"
log "（重点看：已 unregister 的 id 是否复活、online 但心跳陈旧的幽灵）"
jout "{\"event\":\"result\",\"action\":\"rebuild\",\"ok\":true,\"image\":\"$TARGET\",\"rollback\":\"$ROLLBACK_TAG\"}"
exit 0

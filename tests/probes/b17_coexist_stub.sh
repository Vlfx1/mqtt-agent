#!/usr/bin/env bash
# ============================================================
# 批17 T2（R-2 ①'）桩探针：update.sh 共存自检三态演练
#
# 验收锚点：spec §六 V-2-2
#   · 残留态（C-1/C-2/C-3 单注 + 全注）⇒ 顶层 note 注入 + rc/state 不变
#     + --init 窗 journal 告警
#   · 干净态 ⇒ 零 note、零告警（且 result 形状与批16 逐字同形）
#   · docker 不可用 ⇒ 静默跳过该判据（不报错、不中断、C-2 仍生效）
#
# 桩：docker / flock / python3 / rebuild.sh（本机 Git Bash 无 docker/flock）。
# 真 update.sh 全程跑真代码；零生产触碰。
#
# 跑法：bash tests/probes/b17_coexist_stub.sh
# 退出码：0=全绿；1=有断言失败（逐条打印）
# ============================================================
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UPDATE_SH="$HERE/../../deploy/host/update.sh"
[ -f "$UPDATE_SH" ] || { echo "✗ 找不到 update.sh：$UPDATE_SH" >&2; exit 2; }

FAILS=0
CHECKS=0
check() {  # $1=name $2=cond(0/1) $3=detail
  CHECKS=$((CHECKS + 1))
  if [ "$2" -eq 0 ]; then
    printf '  ✓ %s\n' "$1"
  else
    printf '  ✗ %s  [%s]\n' "$1" "${3:-}"
    FAILS=$((FAILS + 1))
  fi
}

ROOT="$(mktemp -d "${TMPDIR:-/tmp}/b17-coexist-stub-XXXXXX")"
STACK="$ROOT/stack"
BIN="$ROOT/bin"
mkdir -p "$STACK/data/updater" "$STACK/data/webui-data" "$STACK/src/deploy" "$BIN"

# ── 桩：docker（按 STUB_* 环境变量回放不同形态；记录调用）
cat > "$BIN/docker" <<'EOF'
#!/usr/bin/env bash
echo "docker $*" >> "$STUB_LOG"
case "$1" in
  ps)
    case "$*" in
      *service=updater*) printf '%s' "${STUB_PS_UPDATER:-}" ;;
      *service=webui*)   printf '%s' "${STUB_PS_WEBUI:-}" ;;
      *) printf '' ;;
    esac
    ;;
  exec)
    printf '%s' "${STUB_EXEC_CMDLINE:-}"
    ;;
  images|inspect|rmi) printf '' ;;
  *) exit 0 ;;
esac
EOF
# ── 桩：flock（Git Bash 无 util-linux flock；恒成功=顺口径）
cat > "$BIN/flock" <<'EOF'
#!/usr/bin/env bash
exit 0
EOF
# ── 桩：python3（Windows 下 python3 常是 Store 别名，转发到真解释器）
REAL_PY="$(command -v python 2>/dev/null || command -v python3)"
cat > "$BIN/python3" <<EOF
#!/usr/bin/env bash
exec "$REAL_PY" "\$@"
EOF
# ── 桩：rebuild.sh（成功；记录入参）
cat > "$STACK/src/deploy/rebuild.sh" <<'EOF'
#!/usr/bin/env bash
echo "stub rebuild $*"
exit 0
EOF
chmod +x "$BIN/docker" "$BIN/flock" "$BIN/python3" "$STACK/src/deploy/rebuild.sh"

export DATA_ROOT="$STACK"
export SRC_DIR="$STACK/src"
export PATH="$BIN:$PATH"
export STUB_LOG="$ROOT/docker-calls.log"

run_update() {  # $1=label $2...=args
  local label="$1"; shift
  local err="$ROOT/$label.err"
  bash "$UPDATE_SH" "$@" >"$ROOT/$label.out" 2>"$err"
  rc=$?
  echo "$rc" > "$ROOT/$label.rc"
}

result_json() { cat "$STACK/data/updater/update-result.json" 2>/dev/null; }

json_get() {  # $1=json $2=key（顶层）
  printf '%s' "$1" | "$REAL_PY" -c 'import json,sys;d=json.load(sys.stdin);print(d.get(sys.argv[1],""))' "$2" 2>/dev/null
}

reset_stack() {
  rm -rf "$STACK/data/updater" "$STACK/data/update-request.json" "$STACK/data/update.lock"
  mkdir -p "$STACK/data/updater"
  : > "$ROOT/docker-calls.log"
}

echo "b17 共存自检桩探针 @ $ROOT"
echo

# ─────────────────────────────────────────────────────────
echo "[1] 干净态：无容器/无卷产物/无兼容壳"
reset_stack
STUB_PS_UPDATER="" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update clean-init --init
rc=$(cat "$ROOT/clean-init.rc")
check "干净态 --init rc=0" $([ "$rc" -eq 0 ] && echo 0 || echo 1) "rc=$rc"
grep -q "共存自检" "$ROOT/clean-init.err"
check "干净态 --init 无共存告警" $([ $? -ne 0 ] && echo 0 || echo 1) "stderr 出现共存自检"
res=$(result_json)
note=$(json_get "$res" note)
check "干净态 result 无顶层 note 键" $([ -z "$note" ] && echo 0 || echo 1) "note=$note"
# 干净态 result 形状与批16 同形：顶层键集不含 note
keys=$("$REAL_PY" -c 'import json,sys;print(",".join(sorted(json.load(open(sys.argv[1])).keys())))' \
       "$STACK/data/updater/update-result.json" 2>/dev/null)
case ",$keys," in
  *,note,*) check "干净态 result 键集零 note（批16 同形）" 1 "keys=$keys" ;;
  *)        check "干净态 result 键集零 note（批16 同形）" 0 "" ;;
esac
check "干净态 state=idle" $([ "$(json_get "$res" state)" = "idle" ] && echo 0 || echo 1) "state=$(json_get "$res" state)"
echo

# ─────────────────────────────────────────────────────────
echo "[2] 残留态 C-1 单注：updater 容器仍在拓扑"
reset_stack
STUB_PS_UPDATER="deploy_updater_1" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update c1-init --init
rc=$(cat "$ROOT/c1-init.rc")
check "C-1 残留 --init rc=0（P-3 不 exit 非 0）" $([ "$rc" -eq 0 ] && echo 0 || echo 1) "rc=$rc"
grep -q "updater-container" "$ROOT/c1-init.err"
check "C-1 残留 --init journal 告警含 updater-container" $([ $? -eq 0 ] && echo 0 || echo 1) \
      "$(tail -2 "$ROOT/c1-init.err")"
grep -q "updater-volume-files\|webui-legacy-sock" "$ROOT/c1-init.err"
check "C-1 单注不误报 C-2/C-3" $([ $? -ne 0 ] && echo 0 || echo 1) "误报了他判据"
echo

# ─────────────────────────────────────────────────────────
echo "[3] 残留态 C-2 单注：边车专属卷产物在场"
reset_stack
touch "$STACK/data/updater/state.json"
STUB_PS_UPDATER="" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update c2-init --init
rc=$(cat "$ROOT/c2-init.rc")
check "C-2 残留 --init rc=0" $([ "$rc" -eq 0 ] && echo 0 || echo 1) "rc=$rc"
grep -q "updater-volume-files" "$ROOT/c2-init.err"
check "C-2 残留 journal 告警含 updater-volume-files" $([ $? -eq 0 ] && echo 0 || echo 1) \
      "$(tail -2 "$ROOT/c2-init.err")"
echo

# ─────────────────────────────────────────────────────────
echo "[4] 残留态 C-3 单注：webui PID1 cmdline 带 --updater-sock"
reset_stack
STUB_PS_UPDATER="" STUB_PS_WEBUI="webui-cid-1" \
STUB_EXEC_CMDLINE="python /app/webui_server.py --port 8619 --updater-sock /run/updater/updater.sock" \
  run_update c3-init --init
rc=$(cat "$ROOT/c3-init.rc")
check "C-3 残留 --init rc=0" $([ "$rc" -eq 0 ] && echo 0 || echo 1) "rc=$rc"
grep -q "webui-legacy-sock" "$ROOT/c3-init.err"
check "C-3 残留 journal 告警含 webui-legacy-sock" $([ $? -eq 0 ] && echo 0 || echo 1) \
      "$(tail -2 "$ROOT/c3-init.err")"
# 负向：cmdline 不带该参数 ⇒ 不报
reset_stack
STUB_PS_UPDATER="" STUB_PS_WEBUI="webui-cid-1" \
STUB_EXEC_CMDLINE="python /app/webui_server.py --port 8619 --data /data/webui-data" \
  run_update c3-neg --init
grep -q "webui-legacy-sock" "$ROOT/c3-neg.err"
check "C-3 负向：cmdline 无 --updater-sock 不误报" $([ $? -ne 0 ] && echo 0 || echo 1) "误报"
echo

# ─────────────────────────────────────────────────────────
echo "[5] 残留态全注 + rebuild 窗：note 注入 result + rc/state 不变"
reset_stack
touch "$STACK/data/updater/state.json" "$STACK/data/updater/audit.jsonl"
NOW=$(date +%s)
printf '{"action":"rebuild","tag":"v0.6.7","timestamp":%s,"nonce":"deadbeef","requester":"webui"}' \
  "$NOW" > "$STACK/data/update-request.json"
STUB_PS_UPDATER="deploy_updater_1" STUB_PS_WEBUI="webui-cid-1" \
STUB_EXEC_CMDLINE="python /app/webui_server.py --updater-sock /run/updater/updater.sock" \
  run_update all-rebuild
rc=$(cat "$ROOT/all-rebuild.rc")
check "全注 rebuild rc=0（告警不拒绝）" $([ "$rc" -eq 0 ] && echo 0 || echo 1) "rc=$rc"
res=$(result_json)
state=$(json_get "$res" state)
check "全注 rebuild state=succeeded（状态机不变）" $([ "$state" = "succeeded" ] && echo 0 || echo 1) "state=$state"
note=$(json_get "$res" note)
check "全注 rebuild 顶层 note 存在" $([ -n "$note" ] && echo 0 || echo 1) "note 缺失"
case "$note" in
  "coexist-detected: "*) check "note 前缀 coexist-detected:" 0 "" ;;
  *) check "note 前缀 coexist-detected:" 1 "note=$note" ;;
esac
for crit in updater-container updater-volume-files webui-legacy-sock; do
  case "$note" in
    *"$crit"*) check "note 含判据 $crit" 0 "" ;;
    *)         check "note 含判据 $crit" 1 "note=$note" ;;
  esac
done
# 既有 result 语义零变化：result.ok/rc/note 三键原样
rok=$("$REAL_PY" -c 'import json,sys;d=json.load(open(sys.argv[1]));r=d.get("result") or {};print(str(r.get("ok")),str(r.get("rc")),str(r.get("note")))' \
     "$STACK/data/updater/update-result.json" 2>/dev/null)
check "既有 result 语义不变（ok/rc/note=ok）" $([ "$rok" = "True 0 ok" ] && echo 0 || echo 1) "实得=$rok"
# 请求文件处理后删除（主路语义不变）
check "请求文件处理后已删除" $([ ! -e "$STACK/data/update-request.json" ] && echo 0 || echo 1) "残留"
echo

# ─────────────────────────────────────────────────────────
echo "[6] 干净态 rebuild：零 note（不引入空告警）"
reset_stack
NOW=$(date +%s)
printf '{"action":"rebuild","tag":"v0.6.7","timestamp":%s,"nonce":"cafe","requester":"webui"}' \
  "$NOW" > "$STACK/data/update-request.json"
STUB_PS_UPDATER="" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update clean-rebuild
rc=$(cat "$ROOT/clean-rebuild.rc")
check "干净态 rebuild rc=0" $([ "$rc" -eq 0 ] && echo 0 || echo 1) "rc=$rc"
note=$(json_get "$(result_json)" note)
check "干净态 rebuild 无顶层 note" $([ -z "$note" ] && echo 0 || echo 1) "note=$note"
echo

# ─────────────────────────────────────────────────────────
echo "[7] docker CLI 不可用：静默跳过容器判据，C-2 仍生效"
reset_stack
touch "$STACK/data/updater/update-cache"          # 建个目录形态的 C-2
NODOCKER_BIN="$ROOT/bin-nodocker"
mkdir -p "$NODOCKER_BIN"
cp "$BIN/flock" "$BIN/python3" "$NODOCKER_BIN/"
# 从 PATH 中剔除桩目录 $BIN（其内有 docker 桩），其余系统路径保留（bash 等要用）
PATH_NODOCKER="$NODOCKER_BIN$(printf ':%s' $(printf '%s' "$PATH" | tr ':' ' ' | tr ' ' '\n' \
                  | grep -v -x -F "$BIN" | grep -v '^$'))"
PATH="$PATH_NODOCKER" bash "$UPDATE_SH" --init >"$ROOT/nodocker.out" 2>"$ROOT/nodocker.err"
echo $? > "$ROOT/nodocker.rc"
rc=$(cat "$ROOT/nodocker.rc")
check "docker 缺失 --init rc=0（不因缺 docker 失败）" $([ "$rc" -eq 0 ] && echo 0 || echo 1) "rc=$rc"
grep -qi "command not found\|No such file" "$ROOT/nodocker.err"
check "docker 缺失无命令报错噪音" $([ $? -ne 0 ] && echo 0 || echo 1) "$(head -3 "$ROOT/nodocker.err")"
grep -q "updater-volume-files" "$ROOT/nodocker.err"
check "docker 缺失仍检出 C-2（文件判据不依赖 docker）" $([ $? -eq 0 ] && echo 0 || echo 1) \
      "$(tail -2 "$ROOT/nodocker.err")"
echo

# ─────────────────────────────────────────────────────────
echo "[8] 只读性核：检测不新增/改动 /data/updater 内任何文件"
reset_stack
snapshot() {  # $1=out；列 /data/updater 全文件（名|size|mtime）
  STACK_DATA="$STACK/data/updater" "$REAL_PY" - "$1" <<'PY'
import os, sys
d = os.environ["STACK_DATA"]
out = []
for root, dirs, files in os.walk(d):
    dirs.sort(); files.sort()
    for f in files:
        p = os.path.join(root, f)
        try:
            st = os.stat(p)
            out.append(f"{os.path.relpath(p, d)}|{st.st_size}|{st.st_mtime_ns}")
        except OSError:
            out.append(f"{os.path.relpath(p, d)}|ERR")
open(sys.argv[1], "w", encoding="utf-8").write("\n".join(out))
PY
}
snapshot "$ROOT/before.txt"
# 比对口径：排除 --init 主路本来就会写的文件：
#   · stamp 三件（current-version/remote-latest/rollback-candidates 的 mtime
#     变化属既有 refresh_stamps 语义）；
#   · update-result.json（批17 T2 修复令 P2-1 起，--init = 自检刷新点，
#     会刷新 note 字段 —— 见 update.sh:refresh_result_note）。
# 本段核的是「**检测函数本身**零写」：判据文件（state.json/audit.jsonl/
# update-cache）不得被创建或改写。
snapshot_filtered() {  # $1=src $2=dst
  grep -v -E '^(current-version|remote-latest|rollback-candidates)\.txt\||^update-result\.json\|' \
    "$1" > "$2" || true
}
snapshot_filtered "$ROOT/before.txt" "$ROOT/before-f.txt"
# 快照必非空（stamp 已由前面 reset 前的 --init 建过？reset 清空后为空是合法的，
# 故先跑一次干净 --init 建立基线，再在残留态下二次 --init 比对）
STUB_PS_UPDATER="" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update ro-base --init
snapshot "$ROOT/before.txt"
snapshot_filtered "$ROOT/before.txt" "$ROOT/before-f.txt"
[ -s "$ROOT/before.txt" ]
check "只读性基线快照非空（防工具静默失效）" $([ $? -eq 0 ] && echo 0 || echo 1) \
      "快照空=快照函数失效，断言不可信"
STUB_PS_UPDATER="deploy_updater_1" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update ro --init
snapshot "$ROOT/after.txt"
snapshot_filtered "$ROOT/after.txt" "$ROOT/after-f.txt"
# 检测本身不写判据文件（--init 会刷 stamp 属既有主路语义，故只核判据文件集）
for f in state.json audit.jsonl update-cache; do
  check "只读性：检测未创建 $f" $([ ! -e "$STACK/data/updater/$f" ] && echo 0 || echo 1) "被创建"
done
# 二次 --init 在残留态下：非 stamp 文件集前后一致（检测零写入）
diff -q "$ROOT/before-f.txt" "$ROOT/after-f.txt" >/dev/null 2>&1
check "只读性：残留态 --init 前后非 stamp 文件集零差异" $([ $? -eq 0 ] && echo 0 || echo 1) \
      "$(diff "$ROOT/before-f.txt" "$ROOT/after-f.txt" 2>&1 | head -4)"
echo

# ─────────────────────────────────────────────────────────
echo "[9] P2-1 陈旧 note 清除腿（exp daa7e006 修复令）：残留→退役→--init ⇒ note 消失"
reset_stack
# ① 残留态 rebuild ⇒ note 写入
NOW=$(date +%s)
printf '{"action":"rebuild","tag":"v0.6.7","timestamp":%s,"nonce":"p21a","requester":"webui"}' \
  "$NOW" > "$STACK/data/update-request.json"
STUB_PS_UPDATER="deploy_updater_1" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update p21-rebuild
note=$(json_get "$(result_json)" note)
check "P2-1 前置：残留态 rebuild 后 note 在场" $([ -n "$note" ] && echo 0 || echo 1) "note 缺失"
st_before=$(json_get "$(result_json)" state)
check "P2-1 前置：state=succeeded（供后核 state 不被 --init 改写）" \
      $([ "$st_before" = "succeeded" ] && echo 0 || echo 1) "state=$st_before"

# ② 退役：清容器 + 清边车卷产物（模拟运维照 README §5.5 做完）
for f in state.json audit.jsonl update-cache; do rm -rf "$STACK/data/updater/$f"; done

# ③ 干净 --init ⇒ note 必须消失
STUB_PS_UPDATER="" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update p21-init --init
rc=$(cat "$ROOT/p21-init.rc")
check "P2-1 退役后 --init rc=0" $([ "$rc" -eq 0 ] && echo 0 || echo 1) "rc=$rc"
note=$(json_get "$(result_json)" note)
check "P2-1 ★退役后 --init 清除陈旧 note" $([ -z "$note" ] && echo 0 || echo 1) "note 仍滞留：$note"
st_after=$(json_get "$(result_json)" state)
check "P2-1 state 未被 --init 改写（仍 succeeded）" \
      $([ "$st_after" = "$st_before" ] && echo 0 || echo 1) "state: $st_before → $st_after"
# 干净态删键语义：result 键集不含 note
keys=$("$REAL_PY" -c 'import json,sys;print(",".join(sorted(json.load(open(sys.argv[1])).keys())))' \
       "$STACK/data/updater/update-result.json" 2>/dev/null)
case ",$keys," in
  *,note,*) check "P2-1 干净态 result 键集零 note（既有语义不变）" 1 "keys=$keys" ;;
  *)        check "P2-1 干净态 result 键集零 note（既有语义不变）" 0 "" ;;
esac
# 幂等：再跑一次仍无 note
STUB_PS_UPDATER="" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update p21-init2 --init
note=$(json_get "$(result_json)" note)
check "P2-1 再次干净 --init 仍无 note（幂等）" $([ -z "$note" ] && echo 0 || echo 1) "note=$note"
echo

# ─────────────────────────────────────────────────────────
echo "[10] P2-1 反向腿：干净后再注入残留 ⇒ --init 让 note 重现且是最新判据集"
reset_stack
# ① 先建干净基线
STUB_PS_UPDATER="" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update p21r-clean --init
note=$(json_get "$(result_json)" note)
check "P2-1 反向腿前置：干净基线无 note" $([ -z "$note" ] && echo 0 || echo 1) "note=$note"
# ② 注入 C-1 + C-2 残留后 --init
touch "$STACK/data/updater/state.json"
STUB_PS_UPDATER="deploy_updater_1" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update p21r-dirty --init
note=$(json_get "$(result_json)" note)
check "P2-1 ★反向腿：干净→注入残留 ⇒ note 重现" $([ -n "$note" ] && echo 0 || echo 1) "note 缺失"
case "$note" in
  *updater-container*) check "P2-1 反向腿 note 含新判据 C-1" 0 "" ;;
  *) check "P2-1 反向腿 note 含新判据 C-1" 1 "note=$note" ;;
esac
case "$note" in
  *updater-volume-files*) check "P2-1 反向腿 note 含新判据 C-2" 0 "" ;;
  *) check "P2-1 反向腿 note 含新判据 C-2" 1 "note=$note" ;;
esac
# ③ 判据集收窄：只留 C-2（清容器）⇒ note 应为最新集合（不含 C-1）
rm -f "$STACK/data/updater/state.json"; touch "$STACK/data/updater/audit.jsonl"
STUB_PS_UPDATER="" STUB_PS_WEBUI="" STUB_EXEC_CMDLINE="" run_update p21r-narrow --init
note=$(json_get "$(result_json)" note)
case "$note" in
  *updater-container*) check "P2-1 判据收窄后不含 C-1（新检出覆盖旧 note）" 1 "note=$note" ;;
  *)                   check "P2-1 判据收窄后不含 C-1（新检出覆盖旧 note）" 0 "" ;;
esac
case "$note" in
  *updater-volume-files*) check "P2-1 判据收窄后仍含 C-2" 0 "" ;;
  *) check "P2-1 判据收窄后仍含 C-2" 1 "note=$note" ;;
esac
echo

# ─────────────────────────────────────────────────────────
echo "────────────────────────────────────────"
# 卫生（批16 scratch 残留教训）：默认删自己的临时根；KEEP=1 保留供排障。
echo "runroot=$ROOT"                 # 删前先报路径，便于失败时复现
if [ "${KEEP:-0}" != "1" ]; then
  rm -rf "$ROOT" 2>/dev/null || echo "（临时根删除失败，可手工删：$ROOT）"
fi
if [ "$FAILS" -eq 0 ]; then
  echo "结果：$CHECKS/$CHECKS 全绿（三态 + 双窗 + 只读性 + P2-1 清除/反向双腿）"
  exit 0
else
  echo "结果：$CHECKS 项中 $FAILS 项失败"
  exit 1
fi

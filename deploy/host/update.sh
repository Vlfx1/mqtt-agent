#!/usr/bin/env bash
# ============================================================
# update.sh —— mqtt-agent host 侧一键更新执行体（批16 T2 / R-3 ②host 形态）
#
# 触发链：webui 按钮 → POST /api/admin/update/rebuild|rollback|cleanup
#         → webui 原子写 /data/update-request.json
#         → systemd path unit（mqtt-agent-update.path）拉起本脚本（oneshot）
#         → 本脚本校验请求 → 复用 deploy/rebuild.sh 构建/回切 → 写 stamp/result
#
# 权限模型（D-18 / spec §七）：docker 权限留在宿主（root 的 systemd），webui
# 容器零 docker 权限、零新增宿主挂载；本脚本不盲信请求内容——tag/image 白名单
# 在 host 侧执行，单飞锁 + 陈旧请求自检，失败必写 result（不静默）。
#
# 文件协议（与 code/webui_update.py 两侧一致，细则见 deploy/host/README.md）：
#   $DATA_ROOT/data/update-request.json      webui 写，本脚本处理后删除
#   $DATA_ROOT/data/update.lock              单飞锁（rebuild.sh 亦共用此路径）
#   $DATA_ROOT/data/updater/current-version.txt
#   $DATA_ROOT/data/updater/remote-latest.txt
#   $DATA_ROOT/data/updater/rollback-candidates.txt   # 每行 tag|created|size
#   $DATA_ROOT/data/updater/update-result.json
#   $DATA_ROOT/data/updater/keep-n.txt        webui 写（1..10），本脚本读取
#
# 用法：update.sh [--init] [--refresh-stamps] [--self-check-only <tag> [--src-dir D]]
#   --init  只刷新 stamp（current/remote-latest/rollback-candidates）并补 idle
#           result（已存在则不覆盖）；安装后首跑一次。systemd 触发不带参数。
#   --refresh-stamps  批17 tag 刷新周期（人裁 2026-11-23 裁 A）：git fetch --tags
#           后刷新 stamp——供 mqtt-agent-tag-refresh.timer 周期调用（旧边车
#           CACHE_TTL=600s 自动发现语义的 host 形态回归）。与 --init 区别：
#           先 fetch（联网）再刷 stamp；不写 idle result、不跑共存自检
#           （自检双窗语义属 init/rebuild，周期腿只管 tag 可见性）。
#           systemd 触发不带参数。
#           批19 T2（R-2）：本腿只读——**不做任何 git 写动作**，只做「检出是否
#           落后于最新 tag」的检测 + journal 告警（生产执行体的前移决策权留在
#           人裁提版窗，coord P0-1 汇裁采纳）。
#   --self-check-only --target <tag> [--src-dir D]
#           批19 T2 可测缝：只跑 _selfheal_and_check（自愈+自检）后打印 verdict
#           并按其返回码退出，**不 exec rebuild、不写 result、不删请求文件**。
#           供矩阵格 b19-srcdir-selfcheck 在临时 git 仓注入三态断言分支走向
#           （本机无 docker/flock，容器链不在矩阵面）。配 --src-dir 覆盖 SRC_DIR。
#           **verdict 三态（spec v1.1 task 核票新-2）**：
#             rc0 + verdict=pass         本就可执行，无需自愈
#             rc0 + verdict=self-healed  检出曾落后，reset 后放行（HEAD 前移）
#             rc3 + verdict=refuse:<r>   fail-closed 拒绝（r=tag-unreachable /
#                                        reset-failed / not-a-worktree /
#                                        exec-bit-missing(mode=…) / empty-target）
#           ⚠️ pass 与 self-healed 都是 rc0 ⇒ **必须看 verdict 串**才能区分，
#           否则「自愈有没有真发生」不可断言（禁「都 rc≠0 即过」式假绿）。
# ============================================================
set -uo pipefail
umask 022

DATA_ROOT="${DATA_ROOT:-/opt/mqtt-agent}"
SRC_DIR="${SRC_DIR:-/opt/mqtt-agent-src}"
STALE_SECONDS="${STALE_SECONDS:-300}"
KEEP_DEFAULT=3

# 批24 T2（R-3a，L-40/D-3）：执行体新鲜度机制——内容哈希比对 + 可注入检查路径。
# ------------------------------------------------------------
# 为什么需要它：批19 R-2 的两笔修复（e3fe237/9b2b064）在仓内、**但从未装机**——
# 生产 `/usr/local/bin/mqtt-agent-update` 一直停在批17 版（md5=75357b98…），
# 导致 verdict 三态在产线上整整三批都不可观测。根因不是「谁忘了装」，而是
# **没有任何机制能发现「装的那份 ≠ 仓里那份」**：执行体不自报版本、矩阵只看
# 仓内副本（hermetic）、装机是手动 sudo 步。三者叠加 = 无人看守。
#
# 判据（D-3 定稿）：**文件内容哈希**，不再内嵌任何版本标记——
#   ① 从 SRC_DIR 最新 vX.Y.Z tag 取 `deploy/host/update.sh` 的内容哈希；
#   ② 对 `$EXECUTOR_PATH`（安装位，可注入）取同法内容哈希；
#   ③ 两侧先 `tr -d '\r'` 归一（LF/CRLF 跨平台等价），完整 SHA-256 比对，
#      日志展示前 12 位；不等 ⇒ journal 告警（不 exit 非 0、不自动 install）。
#
# ⚠️ **为什么放弃版本标记**（L-40 根因）：旧机制拿执行体内嵌的版本号与最新
#    产品 tag 名字比对 ⇒ 哪怕本批对 update.sh 零逻辑改动，发新 tag 也会误报
#    「执行体陈旧、需五步重装」，与「面板一键升级」的产品形态冲突。内容哈希
#    只回答「装的是不是最新发布件」，版本号不再参与判据（T4 提版也不再机械
#    改本文件）。
# ⚠️ **为什么两侧都要 tr -d '\r'**：Windows Git Bash / 工作区检出可能产生
#    CRLF，而 `git show <tag>:path` 输出的是对象库 LF 原文；不归一会令同一
#    逻辑内容的哈希不同 ⇒ 跨平台假陈旧。归一是显式的，不依赖 `git hash-object`
#    的隐式转换（其行为随 core.autocrlf 漂移，实测不可靠）。
# ⚠️ **为什么比对最新 tag 的对象库内容而不是工作区文件**：rebuild 会在
#    `git reset --hard` 后重放 `deploy/local-patches/*.patch`，工作区可能带
#    本地热修；`git show` 读对象库，避开热修干扰。副作用是「从 master/带热修
#    树手工 install」会报陈旧——语义上正确（装的不是最新发布件），已在
#    deploy/host/README.md 注明。
#
# ⚠️ **只告警，绝不自动 install**（P-6）：自动 install = 执行体自我升级，
#    绕过「生产执行体变更走审批+权限」的纪律（install 须 sudo，走授权窗）。
# ⚠️ 检查路径可注入（EXECUTOR_PATH，D-19 采纳 task 可行性提示）：矩阵沙箱无
#    sudo，不可注入则五态无法成格。生产缺省 = 安装位本身。
EXECUTOR_PATH="${EXECUTOR_PATH:-/usr/local/bin/mqtt-agent-update}"

UPDATER_DIR="$DATA_ROOT/data/updater"
REQUEST="$DATA_ROOT/data/update-request.json"
LOCK_FILE="$DATA_ROOT/data/update.lock"
RESULT="$UPDATER_DIR/update-result.json"
KEEP_FILE="$UPDATER_DIR/keep-n.txt"
CURRENT_FILE="$UPDATER_DIR/current-version.txt"
LATEST_FILE="$UPDATER_DIR/remote-latest.txt"
CANDIDATES_FILE="$UPDATER_DIR/rollback-candidates.txt"

log() { printf '%s [mqtt-agent-update] %s\n' "$(date -Is)" "$*" >&2; }

die_usage() { log "$*"; exit 2; }

atomic_write() {  # $1=dest；stdin=content
  local dest="$1" tmp="$1.tmp.$$"
  cat >"$tmp" && mv -f "$tmp" "$dest"
}

write_result() {  # $1=state $2=action $3=target $4=rc $5=logfile $6=note [$7=verdict]
  local state="$1" action="$2" target="$3" rc="$4" logfile="$5" note="$6"
  local verdict="${7:-}"
  mkdir -p "$UPDATER_DIR"
  RESULT="$RESULT" STATE="$state" ACTION="$action" TARGET="$target" RC="$rc" \
  LOGFILE="$logfile" NOTE="$note" RESULT_NOTE="${RESULT_NOTE:-}" \
  VERDICT="$verdict" python3 - <<'PY'
import json, os, time

path = os.environ["RESULT"]
state = os.environ["STATE"]
action = os.environ["ACTION"]
target = os.environ["TARGET"]
rc_s = os.environ.get("RC") or ""
note = os.environ.get("NOTE") or ""
result_note = os.environ.get("RESULT_NOTE") or ""
verdict = os.environ.get("VERDICT") or ""
tail = ""
lf = os.environ.get("LOGFILE") or ""
if lf and os.path.exists(lf):
    try:
        with open(lf, encoding="utf-8", errors="replace") as f:
            tail = "\n".join(f.read().splitlines()[-40:])[-4000:]
    except OSError:
        pass
rc = int(rc_s) if rc_s.lstrip("-").isdigit() else None
now = time.strftime("%Y-%m-%dT%H:%M:%S%z")
events = [{"event": "start", "action": action}]
if rc is not None:
    events.append({"event": "result", "action": action,
                   "ok": rc == 0, "rc": rc})
payload = {
    "state": state,
    "action": action or None,
    "target": target or None,
    "updated_at": now,
    "events": events,
    "result": {"ok": rc == 0 if rc is not None else None, "rc": rc,
               "log_tail": tail, "note": note or None},
}
# 批22 T3（R-1b，D-14/D-12）：verdict 独立顶层键。
#   ⚠️ 刻意**不用 note 承载**——note 已被共存自检占用（`_check_coexistence`，
#      批17 T2），两者挤一个键会互相覆盖 ⇒ 面板看到的是谁最后写谁。
#   ⚠️ 空串 ⇒ **不写该键**（与 result_note 同款纪律）：idle/accepted 等无 verdict
#      的写入点保持既有 result 形状逐字不变（兼容旧面板/旧测试断言）。
#   ⚠️ 字符串契约（D-12）：值形态恒为 `pass` / `self-healed` / `refuse:<reason>`，
#      无空格——与批21 指纹行同族纪律，机械可解析。
if verdict:
    payload["verdict"] = verdict
# 批17 T2（R-2 ①'）：共存自检告警（顶层 note，webui_update.status_payload 透传
# 到面板）。空串 ⇒ 不写该键，既有无残留态 result 形状逐字不变。
if result_note:
    payload["note"] = result_note
# 终态保留既有 started_at（webui 进度卡显示阶段时长；缺失则等于 updated_at）
try:
    with open(path, encoding="utf-8") as f:
        old = json.load(f)
    if state in ("succeeded", "failed") and old.get("started_at"):
        payload["started_at"] = old["started_at"]
except (OSError, ValueError):
    pass
if "started_at" not in payload:
    payload["started_at"] = now
tmp = path + ".tmp"
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(payload, f, ensure_ascii=False)
    f.write("\n")
os.replace(tmp, path)
PY
}

json_field() {  # $1=key；读 $REQUEST 的字符串字段（缺/坏 ⇒ 空串 + rc1）
  python3 - "$REQUEST" "$1" <<'PY'
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as f:
        obj = json.load(f)
except (OSError, ValueError):
    sys.exit(1)
v = obj.get(sys.argv[2]) if isinstance(obj, dict) else None
if v is None:
    print("")
elif isinstance(v, (dict, list)):
    print(json.dumps(v, ensure_ascii=False))
else:
    print(v)
PY
}

running_image_tag() {
  command -v docker >/dev/null 2>&1 || return 0
  local proj="${COMPOSE_PROJECT_NAME:-deploy}" cid img
  cid=$(docker ps -q --filter "label=com.docker.compose.project=$proj" \
        --filter "label=com.docker.compose.service=broker" 2>/dev/null | head -n1)
  [ -n "$cid" ] || return 0
  img=$(docker inspect "$cid" --format '{{.Config.Image}}' 2>/dev/null)
  printf '%s\n' "${img#*:}"
}

refresh_candidates() {
  command -v docker >/dev/null 2>&1 || return 0
  docker images mqtt-agent --format '{{.Tag}}|{{.CreatedAt}}|{{.Size}}' 2>/dev/null \
    | grep -E '^rollback-[0-9]{8}-[0-9]{6}\|' | sort -r | atomic_write "$CANDIDATES_FILE"
}

refresh_latest() {
  local latest
  latest=$(git -C "$SRC_DIR" tag --sort=-v:refname 2>/dev/null \
           | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -n1)
  [ -n "$latest" ] && printf '%s\n' "$latest" | atomic_write "$LATEST_FILE"
}

refresh_current_if_missing() {
  [ -s "$CURRENT_FILE" ] && return 0
  local tag; tag=$(running_image_tag)
  [ -n "$tag" ] && printf '%s\n' "$tag" | atomic_write "$CURRENT_FILE"
}

refresh_stamps() {
  refresh_current_if_missing
  refresh_latest
  refresh_candidates
}

# ── 批17 T2（R-2 ①'）：旧执行体共存自检（只读；检出只告警，绝不阻断主路）──
# 背景（批16 生产实录）：形态切换窗=新旧执行体并存窗，边车与 host update.sh
# 曾各写各的 stamp/result（audit.jsonl by=updater-sidecar 抢跑同一次 rebuild），
# 面板滞留旧版本。本函数把「切换后忘退役」从人记变成机器报。
# P-3 铁律：只读判据；不写状态、不设白名单位、任何分支不 exit 非 0；
# docker CLI 缺失或命令失败 ⇒ 静默跳过该判据（沿 deploy_smoke 降级同款）。
# 输出（stdout）：命中的判据 id，空格分隔；全空=无残留。永不失败。
_detect_coexistence() {
  local hits="" out cid

  # C-1 容器拓扑：updater service 容器仍在跑（原边车容器名 deploy_updater_1）。
  # 过滤宽窄口径（spec §七-2 授权槽内定稿）：只按 service 标签过滤，**不加
  # project 过滤**——同一宿主上并存多部署时，任何 project 的 updater 容器都
  # 是旧执行体形态，都该退役；误报面=他处部署的同名 service，属可接受告警
  # （告警不拒绝，成本极低；反之漏报会让竞态复现）。
  if command -v docker >/dev/null 2>&1; then
    out=$(docker ps --filter label=com.docker.compose.service=updater \
          --format '{{.Names}}' 2>/dev/null)
    [ -n "$out" ] && hits="$hits updater-container"
  fi

  # C-2 边车专属卷产物（v0.6.5 updater.py:42-44：state.json/audit.jsonl/
  # update-cache 只有边车写；host 形态从不创建也不读）⇒ 存在即历史残留。
  if [ -e "$UPDATER_DIR/state.json" ] || [ -e "$UPDATER_DIR/audit.jsonl" ] \
     || [ -e "$UPDATER_DIR/update-cache" ]; then
    hits="$hits updater-volume-files"
  fi

  # C-3 旧镜像兼容壳：webui 运行实例的 PID 1 cmdline 仍带 --updater-sock
  # （v0.6.5 entrypoint.sh:49 缺省传边车 socket；现役 entrypoint 已删该传参）。
  # 这是「界面按钮还在走旧通道」的直接证据——比容器镜像名更贴语义。
  if command -v docker >/dev/null 2>&1; then
    cid=$(docker ps --filter label=com.docker.compose.service=webui \
          --format '{{.ID}}' 2>/dev/null | head -n1)
    if [ -n "$cid" ]; then
      out=$(docker exec "$cid" sh -c 'tr "\0" " " < /proc/1/cmdline' 2>/dev/null)
      case "$out" in *--updater-sock*) hits="$hits webui-legacy-sock" ;; esac
    fi
  fi

  printf '%s\n' "${hits# }"
}

# 检出 → journal 告警 + 设 RESULT_NOTE（供随后 write_result 写顶层 note）。
# 调用点只有两窗（写完 result 前后 + --init 尾部），见 main/do_init。
_check_coexistence() {  # $1=场景标签（rebuild/rollback/init）
  local hits
  hits=$(_detect_coexistence 2>/dev/null) || hits=""
  [ -n "$hits" ] || return 0
  RESULT_NOTE="coexist-detected: $(printf '%s' "$hits" | tr ' ' ';')"
  log "共存自检（$1）：检测到旧执行体残留 [$hits]——请按 README §5.5 即刻退役（"$RESULT_NOTE"）"
  return 0
}

# 批17 T2 修复令（P2-1，exp daa7e006 / 主裁 340300af）：--init 窗刷新 result 的
# note 字段（**只改 note 键**；state/action/target/started_at/events 逐字保留）。
#
# 缺陷：do_init 的 `[ ! -f "$RESULT" ]` 守卫使 result 已存在时 --init 完全不重写，
# 而 --init 窗自检又只打 journal ⇒ **退役后陈旧 note 永久滞留**，面板持续误报
# 「共存告警」。这正好反向打击 README §5.5 退役核验步（运维看到 journal「无残留」
# 但面板仍挂告警 ⇒ 机器误报驱动人做无谓操作）。
#
# 语义：把 --init 定为「自检刷新点」——每次 --init 都让 result.note 与当前实际
# 残留态一致（干净 ⇒ 删键；有残留 ⇒ 写最新判据集，新检出覆盖旧 note）。
# 只在 note 真变化时才写盘（避免无谓刷 mtime）。不动 state（上一次 succeeded
# 不该被 --init 改成 idle），不碰 busy（那是 webui 侧算的）。
refresh_result_note() {  # 用全局 RESULT_NOTE（空=应无 note 键）
  [ -f "$RESULT" ] || return 0
  RESULT="$RESULT" NEW_NOTE="${RESULT_NOTE:-}" python3 - <<'PY'
import json, os, sys

path = os.environ["RESULT"]
new_note = os.environ.get("NEW_NOTE") or ""
try:
    with open(path, encoding="utf-8") as f:
        old = json.load(f)
    if not isinstance(old, dict):
        sys.exit(0)
except (OSError, ValueError):
    sys.exit(0)                      # 坏/缺 result 不处理（init 的 idle 分支会建新的）
cur_note = old.get("note") or ""
if cur_note == new_note:
    sys.exit(0)                      # 无变化 ⇒ 不刷盘（保留 mtime）
if new_note:
    old["note"] = new_note
else:
    old.pop("note", None)            # 干净态：删键（空 note 不写键的既有语义）
tmp = path + ".tmp"
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(old, f, ensure_ascii=False)
    f.write("\n")
os.replace(tmp, path)
PY
}

keep_n() {
  local n="$KEEP_DEFAULT"
  if [ -r "$KEEP_FILE" ]; then
    local raw; raw=$(tr -d '[:space:]' <"$KEEP_FILE")
    case "$raw" in
      ''|*[!0-9]*) : ;;
      *) [ "$raw" -ge 1 ] && [ "$raw" -le 10 ] && n="$raw" ;;
    esac
  fi
  printf '%s\n' "$n"
}

auto_cleanup() {
  command -v docker >/dev/null 2>&1 || return 0
  local keep i=0 t
  keep=$(keep_n)
  while IFS= read -r t; do
    [ -n "$t" ] || continue
    i=$((i + 1))
    if [ "$i" -gt "$keep" ]; then
      if docker rmi "mqtt-agent:$t" >/dev/null 2>&1; then
        log "auto_cleanup：已删 rollback 镜像 $t（保留 $keep 个）"
      else
        log "auto_cleanup：删除 $t 失败（继续，不静默）"
      fi
    fi
  done < <(docker images mqtt-agent --format '{{.Tag}}' 2>/dev/null \
           | grep -E '^rollback-[0-9]{8}-[0-9]{6}$' | sort -r)
}

reject_request() {  # $1=action $2=reason
  log "请求拒绝：$2"
  write_result failed "${1:-}" "" 2 "" "$2"
  rm -f "$REQUEST"
  exit 2
}

# ── 批19 T2（R-2，L-12 重诊断版）：按钮链 exec 前自愈 + 自检（可测缝）──
#
# 根因（批18 runbook §九 + 三席预审汇裁 Z-1）：批18 按钮 rc=126 不是「构建原料
# 陈旧」，而是**被 exec 的执行体自身陈旧**——update.sh 直接执行
# "$SRC_DIR/deploy/rebuild.sh"（见 main 的 case 分支），而 timer 的
# `--refresh-stamps` 只 fetch 刷 refs，从不更新工作区检出；于是检出卡在旧提交、
# rebuild.sh 还是 11-23 那个 644 无执行位的件 ⇒ exec 即 Permission denied。
# （rebuild.sh:260 自己会 `git reset --hard $TARGET`，"原料新鲜度"根本不是它的
# 前提——这也解释了为什么 v1.1 的「HEAD==origin/master」判据恒不成立、
# exp P0-3 实测 v0.6.8..master 恒有 7 个提交差。）
#
# 治本 = 按钮触发时（=人裁提版窗内）先自愈再 exec：
#   ① fetch --tags --prune（把目标 tag 的 refs 取下来）
#   ② reset --hard refs/tags/<目标tag>（恢复内容 **与 exec 位**；与 rebuild 自身
#      reset 语义一致 ⇒ 不是新写路径，是既有写路径的前置对齐）
#   ③ 自检：-x "$SRC_DIR/deploy/rebuild.sh" + 目标 tag 可达（cat-file -e）
#   ④ exec（**新进程**：bash 同进程已把旧脚本读进内存，reset 不会让它们更新）
#
# fail-closed（P-5）：①~③ 任一失败 ⇒ journal warn + result failed + **不 exec**。
# 绝不做「尽力而为 exec 旧脚本」——那正是 rc=126 的形态。
#
# 可测缝（spec §四 T2 ④ / coord P1-1 路 A）：本函数不读 $REQUEST、不写 result、
# 不 exit，只吃参数、回 verdict；`--self-check-only` 直接调它 ⇒ 矩阵可在
# 临时 git 仓里注入三态断言分支走向（本机无 docker/flock，容器链不在矩阵面）。
#
# ⚠️⚠️ 新-1 禁令（spec v1.1 P-6 / task 核票 4af1c27e）：自愈 reset **之后**
#   绝对不得 `source`/预读/`eval` rebuild.sh 的内容——reset 换掉的是磁盘文件，
#   bash 若在 reset 之前已把旧字节读进内存（source 过、或 $(cat) 过、或 exec
#   的是函数而非路径），跑的还是旧脚本 ⇒ 自愈形同虚设。唯一正确形态是
#   **路径直调**让 fork+execve 重新解析。本文件的实现满足（exec 接的是路径
#   变量 `${SRC_DIR}/deploy/rebuild.sh`）；此注释防后来者退化。
_selfheal_and_check() {  # $1=目标 tag|image  $2=期望执行体路径（缺省 $SRC_DIR/deploy/rebuild.sh）
  # 返回码 + verdict 双轨（spec v1.1 task 核票新-2）：
  #   rc                     verdict             含义
  #   0                      pass                本就可执行，未自愈（无需动作）
  #   0                      self-healed         检出曾落后，reset 后放行
  #   3                      refuse:<reason>     fail-closed 拒绝
  #   ⚠️ 「三态可区分」是硬要求：若 pass 与 self-healed 都只靠 rc=0 表达，
  #      就无法断言「自愈真的发生了」——矩阵只能验「没拒绝」，验不出「自愈
  #      有实效」。verdict 串是 stdout 的结构化出口（journal 是给人看的，
  #      verdict 是给测试/脚本解析的）。
  #   兼容：调用方（main 的 exec 分支）只认 rc≠0 即拒绝，不看 verdict ——
  #      这样 verdict 是纯增量观测面，不改变主路语义。
  #
  # 内部 rc 细分（并入 refuse:reason，便于排障）：
  #   1 = reset 失败/非 worktree   2 = 执行体不可执行   3 = 目标 tag 不可达
  #   （对外统一 rc=3 + refuse:<reason>，因为 spec 只钉了「fail-closed 用 rc3」）
  local target="${1:-}" exec_path="${2:-$SRC_DIR/deploy/rebuild.sh}"
  local heals=0

  # 批22 T3（R-1b 单点持有，exp 补锚①）：verdict 由 emit_verdict 唯一产出。
  #
  # 改前形态：八处 `printf 'verdict=…\n'` 字面量散打 + `local verdict=""`
  # 声明后**全文从未赋值**（死变量）。下游 write_result 想拿 verdict 无处可取。
  #
  # 本函数**刻意不调 log()**：`--self-check-only` 缝（`:562`）直调本函数，
  # 若这里多打一条 stderr，缝的可观测面就变了——而 spec §六 明文要求
  # `b19-srcdir-selfcheck` 「T3 改其内部实现时断言不改，**缝行为不变**」。
  # journal 腿（带 `[mqtt-agent-update]` 前缀）改由主路捕获点统一打（一次），
  # 缝因此逐字节保持原样。
  emit_verdict() {  # $1=verdict 串（三态：pass / self-healed / refuse:<reason>）
    VERDICT_LAST="$1"                    # 供下游 write_result 取值（P-4）
    printf 'verdict=%s\n' "$1"           # stdout 结构化出口（矩阵腿断言此串）
  }

  if [ -z "$target" ]; then
    emit_verdict 'refuse:empty-target'
    log "自愈：目标为空——拒绝（不自愈，不 exec）"
    return 3
  fi

  # ① fetch：失败不致命（可能离线），但**不能静默**——目标 tag 若因此不可达，
  #    ③ 会 fail-closed 兜住。这里只 log 分级。
  if git -C "$SRC_DIR" fetch --tags --prune origin >/dev/null 2>&1; then
    log "自愈①：tag fetch 完成（SRC_DIR=$SRC_DIR）"
  else
    log "自愈①：tag fetch 失败（网络/远端不可达）——继续，由 ③ 自检兜底"
  fi

  # ②-a 目标 tag 可达（**放在 reset 之前**：reset 一个不存在的 ref 的报错含糊
  #     为「reset 失败」，与「检出不可写」混为一谈；先判可达 ⇒ 诊断精确，
  #     矩阵三态能逐值区分 verdict）。
  if ! git -C "$SRC_DIR" cat-file -e "refs/tags/${target}^{commit}" 2>/dev/null; then
    log "自检②-a：目标 tag 不可达 refs/tags/$target——fail-closed 拒绝 exec"
    emit_verdict 'refuse:tag-unreachable'
    return 3
  fi

  # ②-b reset 到目标 tag（内容 + exec 位一起回来）。
  #    ⚠️ 用 refs/tags/<tag> 而非裸 tag 名：裸名在 tag 与分支同名时行为含糊
  #    （git 会优先解释为分支），refs/tags 形态无歧义。
  #    ⚠️ --hard 会丢弃工作区改动：这棵树按设计只是构建原料（rebuild.sh:23
  #    自述「本脚本会对它 reset --hard」），且 local-patches 由 rebuild 自己
  #    在 reset 之后重放（rebuild.sh:266-282）⇒ 语义一致。
  #    ⚠️ 新-1：reset 之前先记下 HEAD sha，reset 后比对——用来判定「是否真的
  #    发生了自愈」（verdict=self-healed vs pass）。这个判定不依赖 rebuild.sh
  #    内容（不 source/不预读），只是 git 元数据比对。
  local head_before=""
  head_before=$(git -C "$SRC_DIR" rev-parse -q --verify HEAD 2>/dev/null || true)
  if git -C "$SRC_DIR" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    if git -C "$SRC_DIR" reset --hard "refs/tags/${target}" >/dev/null 2>&1; then
      log "自愈②：已 reset --hard refs/tags/$target（SRC_DIR=$SRC_DIR）"
    else
      log "自愈②：reset --hard refs/tags/$target 失败——fail-closed 拒绝 exec"
      emit_verdict 'refuse:reset-failed'
      return 3
    fi
  else
    log "自愈②：$SRC_DIR 不是 git 工作树——fail-closed 拒绝 exec"
    emit_verdict 'refuse:not-a-worktree'
    return 3
  fi

  # ②-c 判定自愈是否真的发生（HEAD 前移）——纯元数据比对，不碰脚本内容。
  local head_after=""
  head_after=$(git -C "$SRC_DIR" rev-parse -q --verify HEAD 2>/dev/null || true)
  if [ -n "$head_before" ] && [ "$head_before" != "$head_after" ]; then
    heals=1
  fi

  # ③ 执行体可执行位（**这才是批18 rc=126 的直接防线**）
  #    ⚠️ 双判据，缺一不可（coord 实测补充）：
  #    · ①git 索引模式：`git ls-files -s` 看到的是**仓里存的模式**——
  #      批17 eeb3112 丢 exec 位、批18 生产检出 644，事故的直接证据都在这里。
  #      且这个判据**跨平台准确**（Windows 的 core.filemode=false 影响工作区
  #      chmod 的记录，但不影响「索引里存的是 100755 还是 100644」）。
  #    · ②工作区 -x：反映**运行时真正能不能 exec**（reset 之后 git 会按索引
  #      模式写工作区；Linux 上两者一致，但边界态——比如 umask/挂载 noexec——
  #      只有这个判据能拦）。
  #    ⇒ 单靠 -x 在本机（Git Bash）会被 MSYS 的「有 shebang 即算可执行」语义
  #      骗过（实测：644 + shebang ⇒ test -x 真），态②判据失效；单靠索引模式
  #      则拦不住 noexec 挂载。两个一起才既跨平台准又贴运行时。
  local rel_exec="" idx_mode=""
  case "$exec_path" in
    "$SRC_DIR"/*) rel_exec="${exec_path#"$SRC_DIR"/}" ;;
    *) rel_exec="$exec_path" ;;
  esac
  idx_mode=$(git -C "$SRC_DIR" ls-files -s -- "$rel_exec" 2>/dev/null | awk '{print $1}' | head -n1)
  if [ -n "$idx_mode" ] && [ "$idx_mode" != "100755" ]; then
    log "自检③：执行体在仓内模式非可执行（$idx_mode）：$rel_exec——fail-closed 拒绝 exec"
    emit_verdict "refuse:exec-bit-missing(mode=$idx_mode)"
    return 3
  fi
  if [ ! -x "$exec_path" ]; then
    log "自检③：执行体不可执行（缺 -x）：$exec_path——fail-closed 拒绝 exec"
    emit_verdict 'refuse:exec-bit-missing(worktree)'
    return 3
  fi

  # 通过：区分「本就可执行」与「自愈后放行」——这是新-2 三态的核心价值面。
  if [ "$heals" -eq 1 ]; then
    log "自检③：通过（自愈生效：HEAD ${head_before:0:8}→${head_after:0:8}；执行体可执行 ${idx_mode:-<未跟踪>} $exec_path）"
    emit_verdict 'self-healed'
  else
    log "自检③：通过（本就可执行，未自愈 ${idx_mode:-<未跟踪>} $exec_path）"
    emit_verdict 'pass'
  fi
  return 0
}

# 批24 T2（R-3a，L-40/D-3）：执行体新鲜度检测——
# 「装的那份」vs「最新发布 tag 那份」的**文件内容哈希**。
#
# 判据（全部只读）：
#   ① 检查对端 `$EXECUTOR_PATH`（缺省 /usr/local/bin/mqtt-agent-update）可读；
#   ② 从 SRC_DIR 最新 vX.Y.Z tag 取 `deploy/host/update.sh` 内容哈希
#      （`git show <tag>:deploy/host/update.sh`），与 $EXECUTOR_PATH 内容哈希；
#      两侧均 `tr -d '\r'` 归一（LF/CRLF 等价）；
#   ③ 完整 SHA-256 不等 ⇒ journal 告警（**不 exit 非 0、不自动 install**）。
#
# 跳过态（均 rc0 + 一行日志，不误报）：对端不可读 / sha256sum 缺失 /
#   SRC_DIR 无 vX.Y.Z tag / tag 内无该文件或对象不可读。
#
# ⚠️ **为什么读安装位文件而不是读本进程自己的变量**（D-19 原则保留）：
#    本脚本可能从**仓内副本**被调起（矩阵/手工排查），此时「我正在跑的那份」
#    ≠「系统装的那份」。要回答的问题是「**装的那份**陈不陈旧」，只能去看
#    安装位那个文件。同时 EXECUTOR_PATH 可注入 ⇒ 矩阵沙箱（无 sudo）可以
#    指向临时执行体造陈旧态，五态才能成格。
# ⚠️ **为什么不再内嵌版本标记**（D-3）：旧机制把执行体里的版本号与最新 tag
#    名字比对，update.sh 零逻辑改动的新 tag 也会误报陈旧（L-40）。内容哈希
#    与产品版本号彻底解耦：只要 tag 里的 update.sh 内容未变，装旧执行体也 OK。
# ⚠️ **为什么显式 tr -d '\r'**：`git show` 输出对象库 LF 原文，而安装位/
#    Windows 工作区可能是 CRLF；不归一会跨平台假陈旧。归一必须显式做，
#    不能依赖 `git hash-object`（其隐式转换行为随 core.autocrlf 漂移）。
# ⚠️ **为什么用 git show 而不是 $SRC_DIR 工作区文件**：rebuild 会重放
#    deploy/local-patches 热修，工作区可能带本地改动；对象库才是「最新发布
#    tag 的原始内容」。
# ⚠️ 检测触发点（修复令 P2-1 订正）：本函数在 **--init（一次性装机腿）**、
#    **timer 周期（--refresh-stamps 腿）** 与 rebuild 后各跑一次——
#    timer 腿抓「装完就忘」，rebuild 后抓「刚跑完旧版就发现该换」（人还在场）。
#    （订正前注释把 --init 误标为 timer 周期；--init 是一次性装机腿。）
_check_executor_freshness() {  # $1=触发点标签（init|timer|rebuild）
  local where="${1:-unknown}"
  if [ ! -r "$EXECUTOR_PATH" ]; then
    log "执行体新鲜度：检查对端不可读（EXECUTOR_PATH=$EXECUTOR_PATH）——跳过（$where）"
    return 0
  fi
  if ! command -v sha256sum >/dev/null 2>&1; then
    log "执行体新鲜度：缺少 sha256sum（无法计算内容哈希）——跳过（$where）"
    return 0
  fi
  local latest_tag
  latest_tag=$(git -C "$SRC_DIR" tag --sort=-v:refname 2>/dev/null \
               | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -n1)
  if [ -z "$latest_tag" ]; then
    log "执行体新鲜度：SRC_DIR 无 vX.Y.Z tag，无从比对——跳过（$where）"
    return 0
  fi
  # ⚠️ set -o pipefail：git show 失败（tag 无该文件/对象不可读）会令整条
  #    管道非 0 ⇒ 落入跳过分支；sha256sum 缺失（已被上一条拦住）亦同理。
  local tag_hash exec_hash
  if ! tag_hash=$(git -C "$SRC_DIR" \
      show "${latest_tag}:deploy/host/update.sh" 2>/dev/null \
      | tr -d '\r' | sha256sum | cut -d' ' -f1); then
    log "执行体新鲜度：无法从 ${latest_tag} 取 deploy/host/update.sh（tag 不含该文件或对象不可读）——跳过（$where）"
    return 0
  fi
  if ! exec_hash=$(tr -d '\r' < "$EXECUTOR_PATH" | sha256sum | cut -d' ' -f1); then
    log "执行体新鲜度：读取已装执行体失败——跳过（$where）"
    return 0
  fi
  if [ -z "$tag_hash" ] || [ -z "$exec_hash" ]; then
    log "执行体新鲜度：哈希计算为空（tag=${tag_hash:-空} exec=${exec_hash:-空}）——跳过（$where）"
    return 0
  fi
  if [ "$tag_hash" = "$exec_hash" ]; then
    log "执行体新鲜度：OK（sha256=${exec_hash:0:12} = ${latest_tag}:deploy/host/update.sh）[$where]"
  else
    # ⚠️ 措辞刻意带「未自动重装」——这条告警的结构价值就是让人知道
    #    「系统发现了但没动」，而不是等人去猜为什么没修。
    log "⚠ 执行体陈旧：已装执行体 sha256=${exec_hash:0:12} ≠ ${latest_tag} 的 ${tag_hash:0:12}——请按授权窗五步重装（fetch tags→checkout tag→md5 校验→install→装后校验）；本检测**未自动重装**（执行体自我升级须人裁授权）[$where]"
  fi
  return 0      # 恒 rc0：这是观测面，不是判据面（P-1 主路 rc 语义不变）
}

do_init() {
  mkdir -p "$UPDATER_DIR"
  refresh_stamps
  if [ ! -f "$RESULT" ]; then
    write_result idle "" "" "" "" "init"
  fi
  log "stamps 已刷新：current=$(cat "$CURRENT_FILE" 2>/dev/null || echo '?') latest=$(cat "$LATEST_FILE" 2>/dev/null || echo '?')"
  # 批17 T2（R-2 ①' 第二窗）：装机/刷新时自检旧执行体共存态 ⇒ journal 告警。
  # 不 exit 非 0（P-3）。
  # 批17 T2 修复令 P2-1：--init = 「自检刷新点」——让 result.note 与当前实际
  # 残留态保持一致（干净 ⇒ 删键；有残留 ⇒ 写最新判据集）。此前只打 journal
  # 不刷 result，导致退役后陈旧 note 永久滞留、面板持续误报（见 refresh_result_note
  # 上方长注释）。state/action/target/started_at/events 逐字保留，不动 busy。
  RESULT_NOTE=""                       # 显式归零：干净态的「应无 note」= 空串
  _check_coexistence "init"
  refresh_result_note
  # 批22 T3（R-1a）：执行体新鲜度检测（只告警，不重装——P-6）
  _check_executor_freshness "init"
}

# 批17 tag 刷新周期（人裁 2026-11-23 裁 A）：先 fetch 再刷 stamp。
# fetch 失败不致命——本次 stamp 维持旧值（与旧边车「docker/git 抖动：旧快照
# 继续服务」同降级语义），下个周期重试；不 exit 非 0（timer oneshot 失败会进
# systemd 失败态，周期任务无告警消费方，静默重试更合适；journal 有 fetch 痕迹）。
#
# 批19 T2（R-2，coord P0-1 汇裁）：本腿**只读**——不加自动 merge/ff-only。
# 理由三条（P-6）：①生产树内容被无人监督前移 = 执行体自动升级，违反「生产
# 执行体变更走提版窗+人裁授权」纪律；②`git merge --ff-only` 遇脏树直接拒绝，
# 与 rebuild 的 local-patches 重放（rebuild.sh:266-282）是同树相反预期；
# ③前移决策权应在人裁。⇒ 这里只检测「HEAD 是否落后于最新 tag」并 journal 告警，
# 让「树上还是旧提交」从静默状态变成可见状态。
do_refresh_stamps() {
  mkdir -p "$UPDATER_DIR"
  if git -C "$SRC_DIR" fetch --tags --prune origin >/dev/null 2>&1; then
    log "tag fetch 完成（SRC_DIR=$SRC_DIR）"
  else
    log "tag fetch 失败（网络/远端不可达）——stamp 维持旧值，下周期重试"
  fi
  refresh_stamps
  # ── 只读落后检测（无任何写动作）────────────────────────────────────
  # 判据：SRC_DIR 的 HEAD 是否等于「最新 tag 指向的提交」。不等 ⇒ 告警。
  # ⚠️ 与 v1.1 已作废的「HEAD==origin/master」判据的区别：master 通常领先最新
  #    tag（v0.6.8..master 实测恒 7 个提交差，exp P0-3）⇒ 那个判据恒不成立；
  #    这里判的是「执行体处于某个已发布状态」，是能成立的。
  # ⚠️ 比对对象写死「最新 tag」（task 核票新-3 口径三确认）——三条候选里：
  #    · origin/master：恒不成立（见上，实测 7 提交差）
  #    · current-version.txt（运行中镜像版本）：那是「在跑什么」，不是「树该在
  #      哪」；且回滚场景下它会一直等于旧 tag，落后永远检不出
  #    · 最新 tag（`git tag --sort=-v:refname | head -1`）：**采用**——它是
  #      「树上可取到的最新发布态」，与按钮请求的 target 同源。
  #    这里**直接现算**而不是读 $LATEST_FILE：后者是 refresh_latest 的产物，
  #    若 tag 列举失败会留下陈旧值（静默用旧判据 = 假告警/漏告警）。
  local latest_src head_sha tag_sha
  latest_src=$(git -C "$SRC_DIR" tag --sort=-v:refname 2>/dev/null \
               | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -n1)
  if [ -n "$latest_src" ]; then
    head_sha=$(git -C "$SRC_DIR" rev-parse -q --verify HEAD 2>/dev/null || true)
    tag_sha=$(git -C "$SRC_DIR" rev-parse -q --verify "refs/tags/${latest_src}^{commit}" 2>/dev/null || true)
    if [ -n "$head_sha" ] && [ -n "$tag_sha" ] && [ "$head_sha" != "$tag_sha" ]; then
      log "⚠ 检出落后：SRC_DIR HEAD=${head_sha:0:8} != 最新 tag ${latest_src}（${tag_sha:0:8}）——按钮触发时将自愈 reset（不在此腿自动前移）"
    elif [ -n "$head_sha" ] && [ -n "$tag_sha" ]; then
      log "检出与最新 tag 一致：SRC_DIR HEAD=${head_sha:0:8} = ${latest_src}"
    else
      log "⚠ 落后检测跳过：HEAD 或 tag 对象不可解析（SRC_DIR=$SRC_DIR latest=$latest_src）"
    fi
  else
    log "⚠ 落后检测跳过：仓内无 vX.Y.Z 形态 tag（SRC_DIR=$SRC_DIR）"
  fi
  log "stamps 已刷新：current=$(cat "$CURRENT_FILE" 2>/dev/null || echo '?') latest=$(cat "$LATEST_FILE" 2>/dev/null || echo '?')"
  # 批22 T3（修复令 P2-1）：timer 周期也查执行体新鲜度——这是「装完就忘」的
  # 唯一周期抓手。--init 是**一次性装机腿**（不是周期），故 timer 必须自己查。
  # 只读恒 rc0（P-1/P-6：观测面，绝不自动重装）。
  _check_executor_freshness "timer"
}

main() {
  # ── 批19 T2 可测缝：--self-check-only --target <tag> [--src-dir D] ──────
  # 位置在 python3 依赖检查之前：本腿不写 JSON result，不需要 python3
  #（矩阵/无 python 的环境也能跑分支级断言）。
  #
  # ⚠️ 参数形态按 spec v1.1（task 核票新-3 夹具配方）：目标用 **--target**
  #    显式旗标，不是位置参数。理由：本腿将来可能加更多旗标，位置参数会和
  #    `--src-dir` 之类混起来产生「第 2 个参数是 tag 还是路径」的歧义；
  #    显式旗标让夹具调用形态稳定（矩阵按 spec 写的形态调，实现不得自创）。
  #    兼容：位置形态（旧）也接受——已交付的调用方不受影响，但 spec 形态优先。
  if [ "${1:-}" = "--self-check-only" ]; then
    local sc_target="" sc_src=""
    shift
    while [ $# -gt 0 ]; do
      case "$1" in
        --target)   sc_target="${2:-}"; shift 2 ;;
        --src-dir)  sc_src="${2:-}"; shift 2 ;;
        -*)         log "--self-check-only 未知旗标：$1"; exit 2 ;;
        *)
          # 位置形态兼容：首个非旗标参数当 target（若 --target 未给）
          if [ -z "$sc_target" ]; then sc_target="$1"; shift
          else log "--self-check-only 多余参数：$1"; exit 2; fi
          ;;
      esac
    done
    [ -n "$sc_target" ] || { log "--self-check-only 需要 --target <tag>"; exit 2; }
    [ -n "$sc_src" ] && SRC_DIR="$sc_src"
    local sc_rc=0 sc_verdict=""
    # verdict 由函数打到 stdout（结构化出口）；这里只透传 rc。
    _selfheal_and_check "$sc_target" "" || sc_rc=$?
    printf 'self-check-only: tag=%s src=%s rc=%d\n' "$sc_target" "$SRC_DIR" "$sc_rc"
    exit "$sc_rc"
  fi

  command -v python3 >/dev/null 2>&1 || die_usage "缺少 python3（JSON 解析与 result 写入依赖）"
  mkdir -p "$UPDATER_DIR"

  if [ "${1:-}" = "--refresh-stamps" ]; then
    do_refresh_stamps
    exit 0
  fi

  if [ "${1:-}" = "--init" ] || [ "${1:-}" = "--refresh" ]; then
    # 更新执行中拒绝 init（避免覆盖 active 状态）
    exec 9>"$LOCK_FILE"
    if ! flock -n 9; then
      log "busy：更新执行中，--init 拒绝（锁 $LOCK_FILE）"
      exit 3
    fi
    do_init
    exit 0
  fi

  [ -f "$REQUEST" ] || { log "无请求文件（$REQUEST），退出"; exit 0; }

  local action tag image ts nonce now age target logf rc state
  action=$(json_field action) || reject_request "" "bad-json"
  tag=$(json_field tag)
  image=$(json_field image)
  ts=$(json_field timestamp)
  nonce=$(json_field nonce)

  if [ -z "$ts" ] || ! [ "$ts" -gt 0 ] 2>/dev/null; then
    reject_request "$action" "bad-timestamp"
  fi
  now=$(date +%s)
  age=$((now - ts))
  if [ "$age" -gt "$STALE_SECONDS" ] || [ "$age" -lt -5 ]; then
    log "陈旧请求（age=${age}s，阈值 ${STALE_SECONDS}s）——写 failed 后清理，不静默"
    write_result failed "$action" "${tag:-$image}" 2 "" "stale-request"
    rm -f "$REQUEST"
    exit 2
  fi

  # 单飞锁（与 rebuild.sh 同一把；webui busy 探测也看这把锁）
  exec 9>"$LOCK_FILE"
  if ! flock -w 30 9; then
    log "busy：锁 $LOCK_FILE 被占用 30s 未释放，本次请求放弃（保留请求文件）"
    exit 3
  fi

  case "$action" in
    rebuild)
      [[ "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || reject_request "$action" "tag-not-allowed"
      target="$tag"; state="rebuilding"
      ;;
    rollback|cleanup)
      [[ "$image" =~ ^rollback-[0-9]{8}-[0-9]{6}$ ]] || reject_request "$action" "image-not-allowed"
      target="$image"; state="rolling_back"
      [ "$action" = "cleanup" ] && state="succeeded"
      ;;
    *)
      reject_request "$action" "unknown-action"
      ;;
  esac

  if [ "$action" != "cleanup" ]; then
    write_result "$state" "$action" "$target" "" "" "accepted nonce=$nonce"
    log "受理 $action $target（nonce=$nonce）"
  fi

  logf=$(mktemp "${TMPDIR:-/tmp}/mqtt-agent-update.XXXXXX")
  rc=0
  case "$action" in
    rebuild|rollback)
      # ── 批19 T2（R-2）：exec 前自愈 + 自检（fail-closed）──────────────
      # 目标：rebuild 用请求里的 tag；rollback 用回切目标 image 名（其检出
      # 新鲜度不关键，但执行体可执行位同样要过——rollback 也 exec 同一个
      # rebuild.sh，rc=126 会同样发生）。
      # ⚠️ 自愈用的 target 对 rollback 是 image 名（形如 rollback-<ts>），不是
      #    tag ⇒ reset 到 refs/tags/<image> 必失败。rollback 腿**不 reset**，
      #    只做执行体自检（③-b）：回滚要的是旧镜像，不该把树往新 tag 推。
      local heal_rc=0
      # 批22 T3（修复令 P3-1）：heal_out / VERDICT_LAST 显式入 local 清单——
      #   避免依赖隐式全局、也不污染外层同名变量（含将来 main 扩展）。
      local heal_out="" VERDICT_LAST=""
      # 批22 T3（P-3 三动作一体：捕获 → 原样回打 → 再解析）：
      #   ① 捕获：$( ) 把 _selfheal_and_check 的 stdout（含 `verdict=…` 行）收进
      #      heal_out。注意 `|| heal_rc=$?` 仍取子 shell 的 rc——$() 不改变退出码。
      #   ② 原样回打：逐字打到 stderr（进 journal），**不加任何前缀重写**——
      #      verdict 行本体必须保持 `verdict=<value>` 机械可解析（D-12 落面契约）。
      #      同时补一条带前缀的 `[mqtt-agent-update] verdict=…` 供人读/检索
      #      （journal 腿，D-12）；两条并存：一条机械面、一条人面。
      #   ③ 再解析：从 heal_out 提取值存 VERDICT_LAST，供下面 write_result 传参（P-4）。
      #   ⚠️ 三动作缺一即缺陷：只捕获不回打 ⇒ verdict 从 journal 消失（制造新的
      #      可观测性缺口，L-24 同族）；只回打不解析 ⇒ result JSON 拿不到值。
      if [ "$action" = "rebuild" ]; then
        heal_out=$(_selfheal_and_check "$tag") || heal_rc=$?
        # ② 原样回打（机械面，逐字节）——空串时跳过（避免空白行噪声）
        if [ -n "$heal_out" ]; then
          printf '%s\n' "$heal_out" >&2
        fi
        # ③ 再解析：从 heal_out 提 verdict（P-4）。
        #   ⚠️ **必须从 stdout 解析，不能读 VERDICT_LAST**：`$( )` 是子 shell，
        #      emit_verdict 在其中赋的 VERDICT_LAST 随子进程消失，父进程读到的
        #      是空串（实测确认：子 shell 变量不回传）。这正是 P-3「三动作一体」
        #      里「再解析」这一步存在的理由——值只能从捕获的文本里取。
        #   解析规则（D-12 落面契约）：取最后一条 `verdict=` 开头的行，剥前缀。
        #   用 `tail -n1` 而非 `head`：函数若因将来扩展打了多条，以最终结论为准。
        VERDICT_LAST=$(printf '%s\n' "$heal_out" \
                       | sed -n 's/^verdict=\(.*\)$/\1/p' | tail -n1)
        # ②' 人面 journal 腿（带前缀，D-12）
        if [ -n "$VERDICT_LAST" ]; then
          log "verdict=$VERDICT_LAST"
        fi
      else
        # rollback：跳过 ①②（不 reset），只跑执行体双判据自检（与 ③ 同源）。
        # 复用同一判据实现（不另写一套）——两处判据一旦分叉，回滚腿就会出现
        # 「rebuild 拦得住、rollback 拦不住」的漏洞。
        if [ -x "$SRC_DIR/deploy/rebuild.sh" ] \
           && [ "$(git -C "$SRC_DIR" ls-files -s -- deploy/rebuild.sh 2>/dev/null \
                  | awk '{print $1}' | head -n1)" = "100755" ]; then
          heal_rc=0
          # rollback 腿不走 _selfheal_and_check（不 reset），但语义等价于
          # 「自检通过、未自愈」⇒ 显式落 pass，让 result JSON 的 verdict 键
          # 在 rollback 路径上也有确定值而不是空缺（P-4 六因可分的另一面：
          # 空值本身也是一种可区分的状态，但要显式声明，不留给读者猜）。
          VERDICT_LAST='pass'
        else
          log "自检（rollback 腿）：执行体不可执行（缺 -x 或仓内模式非 100755）：$SRC_DIR/deploy/rebuild.sh"
          heal_rc=3
          VERDICT_LAST='refuse:exec-bit-missing(rollback)'
        fi
      fi
      if [ "$heal_rc" -ne 0 ]; then
        # fail-closed（P-5）：告警 + failed result + 不 exec。绝不「尽力而为」。
        echo "自愈/自检失败（rc=$heal_rc），拒绝 exec rebuild.sh" >>"$logf"
        sed 's/^/[update] /' "$logf" >&2 || true
        refresh_candidates
        # 批22 T3（P-4）：verdict 串传进 write_result——此前 note 只有
        # `selfcheck-failed(rc=3)`，六种 refuse 原因**不可分**（task 问①）。
        # 现在第 7 参数带完整 `refuse:<reason>`，JSON 顶层 verdict 键可直接读出
        # 到底是 empty-target / tag-unreachable / reset-failed / not-a-worktree /
        # exec-bit-missing(mode) / exec-bit-missing(worktree)。
        write_result failed "$action" "$target" "$heal_rc" "$logf" \
                     "selfcheck-failed(rc=$heal_rc)" "${VERDICT_LAST:-}"
        log "失败 $action $target（自愈/自检 rc=$heal_rc，verdict=${VERDICT_LAST:-<空>}）——result 已写 failed，未 exec（不静默）"
        rm -f "$REQUEST" "$logf"
        exit "$heal_rc"
      fi
      # ④ exec 新进程（P-6）：bash 同进程已把旧脚本读进内存，reset 不会让
      #    已在内存里的字节更新 ⇒ 必须 exec 重新读盘。这里用 `exec` 替换当前
      #    进程（systemd oneshot 视角的 rc 就是 rebuild.sh 的 rc，与既有
      #    「rc 透传」语义一致）。
      #    ⚠️ exec 后本脚本剩余代码不再执行（日志转发/result 写入都做不到了）
      #    ⇒ 把 rebuild 的输出直接接到 stderr（journal）+ 一个临时文件不可行
      #    （exec 之后无人写 result）。因此这里用**子 shell + exec**：
      #    ( exec ... ) 在子进程里 exec，父进程仍可继续写 result。
      case "$action" in
        rebuild)
          ( MQTT_AGENT_REBUILD_LOCK_HELD=1 exec "$SRC_DIR/deploy/rebuild.sh" --json "$tag" ) \
            >>"$logf" 2>&1 || rc=$?
          ;;
        rollback)
          ( MQTT_AGENT_REBUILD_LOCK_HELD=1 exec "$SRC_DIR/deploy/rebuild.sh" --json --rollback "$image" ) \
            >>"$logf" 2>&1 || rc=$?
          ;;
      esac
      ;;
    cleanup)
      if command -v docker >/dev/null 2>&1; then
        docker rmi "mqtt-agent:$image" >>"$logf" 2>&1 || rc=$?
      else
        echo "docker CLI 不可用" >>"$logf"; rc=127
      fi
      ;;
  esac
  # 执行日志进 journal（失败可见性 = V-4-1 映射判据）
  sed 's/^/[update] /' "$logf" >&2 || true

  # 批17 T2（R-2 ①' 第一窗）：执行完成后、写终态 result 之前自检共存残留。
  # 检出 ⇒ 顶层 note 进 update-result.json（面板可见）+ journal 告警；
  # 不改变 rc / state / 任何主路语义（P-3/P-4）。
  RESULT_NOTE=""
  case "$action" in
    rebuild|rollback) _check_coexistence "$action" ;;
  esac

  if [ "$rc" -eq 0 ]; then
    case "$action" in
      rebuild) printf '%s\n' "$tag" | atomic_write "$CURRENT_FILE"; auto_cleanup ;;
      rollback) printf '%s\n' "$image" | atomic_write "$CURRENT_FILE" ;;
    esac
    refresh_latest
    refresh_candidates
    # 批22 T3（P-4）：终态点带 verdict——这是 V-1-1b 的直接证据面（走查时
    # 从 update-result.json 顶层 verdict 键读「这次是 pass 还是 self-healed」）。
    write_result succeeded "$action" "$target" "$rc" "$logf" "ok" "${VERDICT_LAST:-}"
    log "完成 $action $target（verdict=${VERDICT_LAST:-<空>}）"
    # 批22 T3（R-1a）：rebuild 后立刻查执行体新鲜度——此刻人还在场（刚点过按钮），
    # 「装的是旧版」这条告警最可能被当场处理；挪到 timer 才报就晚了半拍。
    _check_executor_freshness "rebuild"
  else
    refresh_candidates
    write_result failed "$action" "$target" "$rc" "$logf" "exec-failed" "${VERDICT_LAST:-}"
    log "失败 $action $target（rc=$rc，verdict=${VERDICT_LAST:-<空>}）——result 已写 failed（不静默）"
  fi
  rm -f "$REQUEST" "$logf"
  [ "$rc" -eq 0 ] || exit "$rc"
}

main "$@"

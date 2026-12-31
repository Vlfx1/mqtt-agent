#!/usr/bin/env python3
"""updater.py —— mqtt-agent 面板更新边车（批5 S-A，需求单 §二/§七裁定2/§九H洞/§十终裁）。

⚠️ 批16 T2（R-3）**已退役出活动部署**：生产形态改为 ②host（webui 按钮写
/data/update-request.json → 宿主 deploy/host/update.sh 执行，webui 零 docker
权限）。本文件保留为 a 保底参考实现 + 纯函数单测对象；恢复方式见
deploy/host/README.md「a 保底」段（从 tag v0.6.5 取回 compose/Dockerfile）。
`UPDATER_SOCK` 现必须显式提供（默认空=拒绝启动）。

原形态（裁定2 三收窄 + §十白名单终态）：
  * 独立容器 service（compose profiles 隔离，默认不随 rebuild 起停——自举风险规避）；
  * 只它挂 /var/run/docker.sock；webui 容器零新增宿主挂载（P0-b），
    经共享 named volume 里的 unix socket 访问本边车；
  * 零端口映射（host 网络仅用于探 127.0.0.1:8619 health）；
  * API 仅固定端点（批8 R-5 起扩 /config），零参数或受限枚举，禁任意 ref/argv/shell 拼接：
      POST /rebuild   {"tag": "v0.5.0"}          tag 白名单 ^v\\d+\\.\\d+\\.\\d+$
      POST /rollback  {"image": "rollback-<ts>"}  仅现存 rollback-* 镜像
      GET  /status    零参数（含检查更新/候选清单）
      POST /cleanup   {"image": "rollback-<ts>"}  仅现存 rollback-* 镜像，显式单删（人工通道）
      GET  /config    零参数 → {"keep_n": N}      批8 R-5：保留策略只读
      POST /config    {"keep_n": N}  int 1..10    批8 R-5：保留数配置（纯 state 读写）
  * 进度状态机与审计落宿主卷文件（/data/updater/），跨 webui 重启有效；
  * 批8 R-5：rebuild 成功且 health 通过后按保留策略自动清理旧 rollback-* 镜像
    （N 存 state.json，缺省 3、1..10 可配；失败/回滚绝不触发——失败不清）；
  * 并发锁与 SSH 手工 rebuild 共用同一把 flock（rebuild.sh 拿锁，边车先试锁探测 busy）。

本文件可测性设计：白名单/事件解析/状态迁移/载荷组装全为纯函数，
不依赖 docker/AF_UNIX——Windows 开发机可跑全部单测；
执行腿（subprocess/unix socket）只在 Linux 边车容器内激活。
"""
from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ── 路径与常量（边车容器内默认；测试用 env 覆盖） ─────────────────
DATA_DIR = os.environ.get("UPDATER_DATA_DIR", "/data/updater")
SOCK_PATH = os.environ.get("UPDATER_SOCK", "")
REBUILD_SH = os.environ.get("UPDATER_REBUILD_SH", "/opt/mqtt-agent-src/deploy/rebuild.sh")
LOCK_FILE = os.environ.get("UPDATER_LOCK", "/data/update.lock")
STATE_FILE = os.path.join(DATA_DIR, "state.json")
AUDIT_FILE = os.path.join(DATA_DIR, "audit.jsonl")
CACHE_DIR = os.path.join(DATA_DIR, "update-cache")
CACHE_TTL = int(os.environ.get("UPDATER_CACHE_TTL", "600"))
HEALTH_URL = os.environ.get("UPDATER_HEALTH", "http://127.0.0.1:8619/api/health")
REMOTE_URL = os.environ.get("UPDATER_REMOTE", "/opt/git/mqtt-agent.git")


def _env_int(name, default):
    """env 整数解析：缺失/非法一律回落默认（边车配置坏值不该拖垮启动）。"""
    try:
        return int(os.environ.get(name, ""))
    except (TypeError, ValueError):
        return default


# B1：请求体上限。Content-Length 由客户端任意声明，无上限=一次 POST 可读满内存；
# 默认 64 KiB（白名单端点载荷都是几十字节），UPDATER_MAX_BODY 可覆盖。
MAX_BODY = _env_int("UPDATER_MAX_BODY", 64 * 1024)

TAG_RE = re.compile(r"^v\d+\.\d+\.\d+$")                    # §131 rebuild tag 白名单
ROLLBACK_RE = re.compile(r"^rollback-\d{8}-\d{6}$")          # §229 cleanup 受限枚举

# 批9 R-4（P1-G）：版本 tag 语义化排序——**硬约束禁字典序**。
# v0.9.9 > v0.10.0 字典序陷阱会不可逆删掉最新版本镜像（req :77 汇裁升格）；
# rollback 的「定宽时间戳字典序=时间序」先例（updater.py:213-218 旧注）不迁移。
_TAG_SEMVER_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")


def semver_key(tag):
    """版本 tag → (major, minor, patch) int 元组（semver 语义序）。

    非法形态（TAG_RE 不匹配）返回 None——调用方过滤，绝不参与排序比较。
    """
    m = _TAG_SEMVER_RE.match(tag or "")
    return None if m is None else (int(m.group(1)), int(m.group(2)), int(m.group(3)))

# 批8 R-5（§224 人裁 2026-11-15 改判）：rollback 镜像保留策略。
# N 持久化在 state.json 的 keep_n 字段；越界/坏值一律回落缺省 3。
DEFAULT_KEEP_N = 3
KEEP_N_MIN, KEEP_N_MAX = 1, 10

# 状态机枚举（§131 状态机落边车；轮询腿）
STATES = ("idle", "rebuilding", "rolling_back", "succeeded",
          "failed_rolled_back", "failed", "failed_red")
TERMINALS = ("succeeded", "failed_rolled_back", "failed", "failed_red")

_lock = threading.Lock()


# ── 纯函数面（本机可测） ─────────────────────────────────────
def validate_tag(s):
    """rebuild 入参 tag：仅 semver 白名单（裁定2②，禁任意 ref）。"""
    return isinstance(s, str) and bool(TAG_RE.match(s))


def validate_rollback(s):
    """rollback/cleanup 入参：仅 rollback-<ts> 受限枚举。"""
    return isinstance(s, str) and bool(ROLLBACK_RE.match(s))


def validate_keep_n(n):
    """批8 R-5：/config keep_n 校验——int 1..10。

    bool 是 int 子类（JSON true 会解析成 True），必须显式拒；
    float（如 3.0）也拒——与「int 1..10」契约严格一致。
    """
    return (isinstance(n, int) and not isinstance(n, bool)
            and KEEP_N_MIN <= n <= KEEP_N_MAX)


def parse_event(line):
    """rebuild.sh --json 事件行 → dict；非 JSON/非事件行返回 None（日志噪声容错）。

    port-busy（H5 复探仍占用）也入白名单——exp 008b4323 顺手项：否则审计丢失。
    """
    line = line.strip()
    if not line.startswith("{"):
        return None
    try:
        obj = json.loads(line)
    except ValueError:
        return None
    return obj if isinstance(obj, dict) and obj.get("event") in ("start", "result", "port-busy") else None


def next_state(cur, event):
    """状态迁移纯函数。event = parse_event 产物或 None。返回 (新状态, 是否终态)。"""
    if not event:
        return cur, False
    action, ok = event.get("action"), event.get("ok")
    if event.get("event") == "start":
        return ("rolling_back" if action == "rollback" else "rebuilding"), False
    # port-busy：H5 观测事件（无 action/ok），记录不改状态——否则会被误判 failed
    if event.get("event") == "port-busy":
        return cur, False
    # result 腿
    if action == "rollback":
        return ("succeeded" if ok else "failed_red"), True
    if ok:
        return "succeeded", True
    if event.get("rolled_back"):
        return "failed_rolled_back", True
    return "failed", True


def resolve_final_state(cur, rc, saw_result_event):
    """P1-1（修复令）：wait 收尸后的终态裁决纯函数。

    rebuild.sh 可能 die 于任何事件行之前（rc≠0 且从未见过 result 事件），
    此时状态机会卡在 rebuilding/rolling_back——必须落 failed 并带 rc，
    绝不允许「静默失败=永远轮询到 rebuilding」。
    安全侧原则：**收尸时非终态一律 forced failed**（saw_result_event 但
    未落终态=状态机漏事件，同样强制收口，宁误判失败不漏判卡死）。
    返回 (state, terminal, forced_failed)。
    """
    if cur in TERMINALS:
        return cur, True, False
    return "failed", True, True


def preflight(rebuild_sh_text, lock_env, data_root):
    """P0-1（修复令）：边车启动自检纯函数——路径错配不能靠人记得。

    返回 (ok, problems[])：
      ① rebuild.sh 的 LOCK_FILE 行解析出的路径必须 == UPDATER_LOCK
         （同路径 bind 形态下两者都是宿主路径 ⇒ flock 同 inode）；
      ② $DATA_ROOT/data/broker-data 目录存在（H4 快照对象在场）；
      ③ rebuild.sh 文本在场且含 --json 事件契约行（版本匹配）。
    """
    problems = []
    m = re.search(r'^LOCK_FILE="\$DATA_ROOT/data/([^"]+)"', rebuild_sh_text, re.M)
    if not m:
        problems.append("rebuild.sh 未找到 LOCK_FILE 定义行（脚本版本不匹配）")
    else:
        expect_lock = f"{data_root}/data/{m.group(1)}"
        if lock_env != expect_lock:
            problems.append(
                f"锁路径不一致：UPDATER_LOCK={lock_env!r} != rebuild.sh 推导 "
                f"{expect_lock!r}（P0-1：必须同路径 bind，否则 flock 非同一 inode）")
    if "--json" not in rebuild_sh_text:
        problems.append("rebuild.sh 缺 --json 事件契约（边车状态机无输入）")
    else:
        # bash 里 jout 写的是转义引号（\"event\"）——归一化后再查契约标记
        norm = rebuild_sh_text.replace('\\"', '"')
        if '"event":"start"' not in norm:
            problems.append("rebuild.sh 缺 start 事件行（边车状态机无输入）")
    return (not problems), problems


def strip_v(tag):
    """health.version 比对口径：tag 去 v 前缀（deploy_smoke ⑤）。"""
    return (tag or "").lstrip("vV")


def health_verdict(health, want_tag):
    """④+⑤ 并入判据：ok==True && mqtt==connected && version==tag去v。"""
    if not isinstance(health, dict):
        return False
    if health.get("ok") is not True or health.get("mqtt") != "connected":
        return False
    if want_tag:
        return str(health.get("version")) == strip_v(want_tag)
    return True


def cleanup_candidates(images):
    """docker images 输出 → rollback-* 候选清单（含创建时间/占用，§210）。
    images: [(tag, created, size), ...]。只留受限枚举形态。"""
    out = []
    for tag, created, size in images:
        if ROLLBACK_RE.match(tag):
            out.append({"image": f"mqtt-agent:{tag}", "tag": tag,
                        "created": created, "size": size})
    return out


def auto_cleanup_candidates(images, keep_n=DEFAULT_KEEP_N):
    """批8 R-5：保留策略待删清单（纯函数）——保留最新 keep_n 个 rollback-*。

    images 同 cleanup_candidates：[(tag, created, size), ...]。
    只有 rollback-<ts> 入候选：版本镜像/其它 tag 匹配不到 ROLLBACK_RE ⇒ 永不
    入候选（零动作，白名单语义不破）。超出保留数的旧回滚单元返回待删清单
    （与 cleanup_candidates 同 dict 形态，image 字段为完整 ref）。

    排序口径：rollback tag 自带 YYYYMMDD-HHMMSS 定宽时间戳，字典序即时间序；
    docker 的 CreatedSince 是「2 days ago」相对文本不可排序，created 仅随载荷
    回传（展示用），不参与排序。keep_n 非法时回落缺省 3（防御；入口已校验）。
    """
    if not validate_keep_n(keep_n):
        keep_n = DEFAULT_KEEP_N
    newest_first = sorted(cleanup_candidates(images),
                          key=lambda c: c["tag"], reverse=True)
    return newest_first[keep_n:]


def should_auto_cleanup(action, final_state):
    """批8 R-5：自动清理触发判据（纯函数）——失败不清。

    仅 rebuild 成功（final=succeeded）才清：rebuild.sh 的 result ok:true 只在
    health 三元探活 + H2 同 tag 断言通过后发射（deploy/rebuild.sh :335-343/:400）。
    rollback 成功同样落 succeeded，但 action=rollback ⇒ 不清；失败/forced failed
    自然不满足（运维现场保留完整回滚单元链供人工介入）。
    """
    return action == "rebuild" and final_state == "succeeded"


def version_cleanup_candidates(images, current_tag=None, target_tag=None):
    """批9 R-4（P1-G）：版本镜像待删清单（纯函数）——只留当次 target 1 个。

    images: [(tag, created, size), ...]（与 cleanup_candidates 同载荷）。
    版本 tag 入候选（TAG_RE 形态）；rollback-* 由 ROLLBACK_RE 另枚举，两套
    逻辑零交集（req R-4 边界：rollback keep_n 逻辑零触碰）。
    保留集 = {当次 rebuild 的 target tag（state.target）} ∪ {运行中容器 tag}；
    其余版本 tag 按 **semver 旧→新**排序返回待删清单（任何中断不伤最新——
    P1-G 删除顺序硬约束；字典序 v0.9.9>v0.10.0 陷阱由 semver_key 排除）。
    current_tag/target_tag 任一非法（非 semver 形态）按缺None 处理，不猜测。
    """
    keep = set()
    for t in (current_tag, target_tag):
        if t and semver_key(t) is not None:
            keep.add(t)
    cands = []
    for tag, created, size in images:
        if not TAG_RE.match(tag):
            continue                       # rollback-* / 其它 tag：零动作
        if tag in keep:
            continue
        cands.append({"image": f"mqtt-agent:{tag}", "tag": tag,
                      "created": created, "size": size})
    # semver 旧→新：删最旧的先；任何中断都只损失更旧的（最新保留到最后）
    cands.sort(key=lambda c: semver_key(c["tag"]))
    return cands


def version_gap(current_tag, latest_tag, behind_count):
    """检查更新载荷（§48/§147）：离线/取不到时字段为 None，前端显示「无法获取」。"""
    return {"current": current_tag, "latest": latest_tag,
            "behind_commits": behind_count,
            "up_to_date": bool(current_tag and latest_tag
                               and strip_v(current_tag) == strip_v(latest_tag))}


# ── 执行面（Linux 边车内激活；单测不触） ─────────────────────
def _default_state():
    """批8 R-5：state 缺省形态（文件缺失/损坏/非 object 时统一回落）。"""
    return {"state": "idle", "action": None, "target": None,
            "started_at": None, "updated_at": None, "events": [],
            "result": None, "keep_n": DEFAULT_KEEP_N}


def _load_state():
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            st = json.load(f)
        # 合法 JSON 但非 object（如 []/5）同样算坏 state：下游一律按 dict 访问
        if isinstance(st, dict):
            return st
    except (OSError, ValueError):
        pass
    return _default_state()


def _save_state(st):
    os.makedirs(DATA_DIR, exist_ok=True)
    st["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False)
    os.replace(tmp, STATE_FILE)


# ── 批8 R-5：保留数 N 的 state 持久化（纯读写，不触 docker） ──────────
def _normalize_keep_n(raw):
    """state.keep_n 归一：坏值打印警告并回落缺省 3（坏状态不该拖垮清理/面板）。"""
    if validate_keep_n(raw):
        return raw
    print(f"[updater] WARN: state.keep_n={raw!r} 非法（须 int "
          f"{KEEP_N_MIN}..{KEEP_N_MAX}），回落 {DEFAULT_KEEP_N}",
          file=sys.stderr, flush=True)
    return DEFAULT_KEEP_N


def load_keep_n():
    """批8 R-5：读保留数 N（state.json 的 keep_n；缺失=缺省 3，坏值回落 3+告警）。"""
    st = _load_state()
    if "keep_n" not in st:
        return DEFAULT_KEEP_N
    return _normalize_keep_n(st.get("keep_n"))


def save_keep_n(n):
    """批8 R-5：写保留数 N 到 state.json（与状态机共用文件/原子写）。

    调用方持 _lock（Handler._config_set / 单测直调均无并发，见锁注释）。
    """
    st = _load_state()
    st["keep_n"] = n
    _save_state(st)


def audit(action, result, detail=None):
    """审计落边车宿主卷（§131）；webui 侧 kind=admin 审计由代理腿补（S-D）。"""
    os.makedirs(DATA_DIR, exist_ok=True)
    rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "action": action,
           "result": result, "detail": detail or {}, "by": "updater-sidecar"}
    with open(AUDIT_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def lock_busy():
    """试锁探测（与 rebuild.sh flock 同一把）；拿到即放。"""
    try:
        import fcntl
    except ImportError:
        return False  # 非 POSIX（开发机）无锁语义，不拦
    try:
        fd = os.open(LOCK_FILE, os.O_RDWR | os.O_CREAT, 0o600)
    except OSError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    except OSError:
        return True
    finally:
        os.close(fd)


def _docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=60)


def list_rollback_images():
    r = _docker("images", "mqtt-agent", "--format", "{{.Tag}}\t{{.CreatedSince}}\t{{.Size}}")
    if r.returncode != 0:
        return []
    rows = []
    for line in r.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 3:
            rows.append(tuple(parts))
    return rows


def run_auto_cleanup(keep_n):
    """批8 R-5：保留策略自动清理执行腿（仅 rebuild 成功且 health 通过后调用）。

    逐个 docker rmi 待删 rollback-*：单删失败不中断其余（无 -f，运行中镜像
    由 docker 自身拒绝，符合安全侧）。audit(action=auto_cleanup) 留痕：保留 N、
    待删/已删 tag、各自 ok 与失败原因（docker stderr 截断 200 字符，无 secret）。
    返回 (removed_tags, results)。
    """
    cands = auto_cleanup_candidates(list_rollback_images(), keep_n)
    results = []
    for c in cands:
        tag = c["tag"]
        ok, detail = False, ""
        try:
            r = _docker("rmi", f"mqtt-agent:{tag}")
            ok = r.returncode == 0
            detail = (r.stderr or "").strip()[:200]
        except Exception as e:  # 超时/OSError：单删失败不中断其余
            detail = str(e)[:200]
        results.append({"tag": tag, "ok": ok, "detail": detail})
        print(f"[updater] auto_cleanup {'ok' if ok else 'FAIL'}: {tag}"
              + ("" if ok else f"（{detail}）"), file=sys.stderr, flush=True)
    audit("auto_cleanup",
          "ok" if all(r["ok"] for r in results) else "partial",
          {"keep_n": keep_n, "candidates": len(cands),
           "removed": [r["tag"] for r in results if r["ok"]],
           "results": results})
    return [r["tag"] for r in results if r["ok"]], results


def run_auto_cleanup_versions():
    """批9 R-4（P1-G）：版本镜像保留策略执行腿（仅 rebuild 成功后调用）。

    保留集={当次 target（state.target）+运行中 tag}；其余版本 tag 按 semver
    旧→新逐个 docker rmi（无 -f，运行中由 docker 自身拒绝 ⇒ 失败跳过不中断，
    下轮再试——in-use 例外）。audit(action=auto_cleanup_versions) 留痕含
    version_removed 删除清单。rollback-* 逻辑零触碰（两枚举分立）。
    返回 (removed_tags, results)。
    """
    st = _load_state()
    target = st.get("target")
    cur = running_tag()
    cands = version_cleanup_candidates(list_rollback_images(),
                                       current_tag=cur, target_tag=target)
    results = []
    for c in cands:
        tag = c["tag"]
        ok, detail = False, ""
        try:
            r = _docker("rmi", f"mqtt-agent:{tag}")
            ok = r.returncode == 0
            detail = (r.stderr or "").strip()[:200]
        except Exception as e:  # 超时/OSError：单删失败不中断其余
            detail = str(e)[:200]
        results.append({"tag": tag, "ok": ok, "detail": detail})
        print(f"[updater] auto_cleanup_versions {'ok' if ok else 'FAIL'}: {tag}"
              + ("" if ok else f"（{detail}）"), file=sys.stderr, flush=True)
    removed = [r["tag"] for r in results if r["ok"]]
    audit("auto_cleanup_versions",
          "ok" if all(r["ok"] for r in results) else "partial",
          {"keep": sorted(x for x in (cur, target) if x),
           "candidates": len(cands),
           "version_removed": removed,
           "results": results})
    return removed, results


def running_tag():
    """当前运行镜像 tag：compose labels 解析，禁硬编码容器名（§210）。"""
    proj = os.environ.get("COMPOSE_PROJECT_NAME", "deploy")
    r = _docker("ps", "-q", "--filter", f"label=com.docker.compose.project={proj}",
                "--filter", "label=com.docker.compose.service=broker")
    cid = r.stdout.strip().splitlines()
    if not cid:
        return None
    r2 = _docker("inspect", cid[0], "--format", "{{.Config.Image}}")
    img = r2.stdout.strip()
    return img.split(":", 1)[1] if ":" in img else None


def check_update(cur_tag):
    """检查更新（§147）：update-cache 独立 clone + TTL，绝不动部署裸仓。"""
    latest = behind = None
    try:
        if not os.path.isdir(CACHE_DIR):
            os.makedirs(DATA_DIR, exist_ok=True)
            subprocess.run(["git", "clone", "--bare", REMOTE_URL, CACHE_DIR],
                           capture_output=True, timeout=120)
        else:
            mtime = os.path.getmtime(os.path.join(CACHE_DIR, "packed-refs")) \
                if os.path.exists(os.path.join(CACHE_DIR, "packed-refs")) else 0
            if time.time() - mtime > CACHE_TTL:
                subprocess.run(["git", "-C", CACHE_DIR, "fetch", "--tags", "--prune", "origin"],
                               capture_output=True, timeout=120)
        r = subprocess.run(["git", "-C", CACHE_DIR, "tag", "--sort=-v:refname"],
                          capture_output=True, text=True, timeout=30)
        tags = [t for t in r.stdout.splitlines() if TAG_RE.match(t)]
        latest = tags[0] if tags else None
        if latest and cur_tag:
            # P2-1（修复令）：rev 一律用 refs/tags/ 全名——裸仓 tag 带 v 前缀，
            # 旧写法 strip_v(cur_tag)（如 "0.4.0"）在 clone 里解析不到 rev，
            # rev-list rc≠0 ⇒ behind 恒 None（面板永远「无法获取」落后数）。
            cur_ref = cur_tag if cur_tag.startswith("v") else f"v{cur_tag}"
            c = subprocess.run(
                ["git", "-C", CACHE_DIR, "rev-list", "--count",
                 f"refs/tags/{cur_ref}..refs/tags/{latest}"],
                capture_output=True, text=True, timeout=30)
            behind = int(c.stdout.strip()) if c.returncode == 0 and c.stdout.strip().isdigit() else None
    except Exception:
        pass  # 优雅降级：None → 前端「无法获取」（§2.3 验收）
    return version_gap(cur_tag, latest, behind)


def spawn_exec(argv, action, target):
    """后台线程跑 rebuild.sh --json，逐事件行更新状态机（异步受理，进度轮询）。

    P2-2（修复令）：action/target **显式传参**——不再从 argv 猜（旧逻辑
    argv[1] 在 --rollback 腿拿到的是 '--rollback' 而非 'rollback'，且 target
    取 argv[-1] 对无 tag 的 rebuild 会拿到 '--json'）。
    P1-1（修复令）：stderr 收临时文件（不用 DEVNULL，避免管道写满死锁），
    wait 收尸后若状态机仍非终态 ⇒ 写 failed + rc + stderr 尾行，绝不静默卡死。
    """
    st = _load_state()
    st.update({"state": "rebuilding" if action != "rollback" else "rolling_back",
               "action": action, "target": target,
               "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
               "events": [], "result": None})
    _save_state(st)

    def run():
        import tempfile
        cur = st["state"]
        rc = -1
        saw_result = False
        errf = tempfile.NamedTemporaryFile(prefix="updater-err-", suffix=".log",
                                           delete=False)
        errf.close()
        try:
            proc = subprocess.Popen(["bash", REBUILD_SH, *argv],
                                    stdout=subprocess.PIPE, stderr=open(errf.name, "w"),
                                    text=True, bufsize=1)
            for line in proc.stdout:
                ev = parse_event(line)
                if ev:
                    if ev.get("event") == "result":
                        saw_result = True
                    cur, terminal = next_state(cur, ev)
                    with _lock:
                        st2 = _load_state()
                        st2["state"] = cur
                        st2["events"].append(ev)
                        if terminal:
                            st2["result"] = ev
                        _save_state(st2)
            rc = proc.wait()
        except Exception as e:
            rc = -1
            with _lock:
                st2 = _load_state()
                st2["state"] = "failed"
                st2["result"] = {"event": "result", "ok": False, "error": str(e)}
                _save_state(st2)
            saw_result = True
            cur = "failed"
        # P1-1：收尸裁决——非终态/无 result 事件 ⇒ failed + rc + stderr 尾
        final, terminal, forced = resolve_final_state(cur, rc, saw_result)
        if forced:
            tail = ""
            try:
                with open(errf.name, encoding="utf-8", errors="replace") as f:
                    tail = "".join(f.readlines()[-5:])
            except OSError:
                pass
            with _lock:
                st2 = _load_state()
                st2["state"] = final
                st2["result"] = {"event": "result", "action": action, "ok": False,
                                 "rc": rc, "stderr_tail": tail[-500:]}
                _save_state(st2)
        try:
            os.unlink(errf.name)
        except OSError:
            pass
        # R-4（批15 W-5）：终态落盘后主动刷新 /status 快照（落盘后、audit 前）——
        # 前台 3s 轮询 ≤15s 内即见新 versions.current（旧路径须等 CACHE_TTL=600s
        # daemon 轮）。本行在 rebuild 线程而非请求线程执行，慢腿不阻塞面板
        # （P2-1「请求线程绝不跑慢腿」边界不破）；失败保留旧快照优雅降级
        # （与 refresher 同语义，:616）。
        _refresh_status_cache()
        audit(action, "ok" if final == "succeeded" else f"rc={rc}:state={final}",
              {"target": target})
        # 批8 R-5：自动清理执行点——仅 rebuild 成功且 health 通过之后。
        # 判据依据：rebuild.sh 的 result ok:true 只在 health 三元探活
        # （:335-343）与 H2 两 service 同 tag 断言后才发射（:400）；rollback
        # 成功（action=rollback→succeeded）与失败/forced failed 一律不清
        # （失败不清）。锁沿用状态机现有 _lock 形态，串行化清理动作。
        if should_auto_cleanup(action, final):
            with _lock:
                try:
                    removed, _res = run_auto_cleanup(load_keep_n())
                    print(f"[updater] auto_cleanup 完成：删除 {len(removed)} 个旧 "
                          f"rollback 镜像", file=sys.stderr, flush=True)
                except Exception as e:  # 清理腿异常绝不改 rebuild 终态
                    print(f"[updater] auto_cleanup 跳过（异常：{e}）",
                          file=sys.stderr, flush=True)
                # 批9 R-4：版本镜像保留——同一执行点（rebuild 成功+锁内+失败不清）。
                # 保留集={state.target 当次}∪运行中；semver 旧→新逐删（P1-G 硬约束）。
                try:
                    v_removed, _v_res = run_auto_cleanup_versions()
                    print(f"[updater] auto_cleanup_versions 完成：删除 "
                          f"{len(v_removed)} 个旧版本镜像", file=sys.stderr, flush=True)
                except Exception as e:  # 清理腿异常绝不改 rebuild 终态
                    print(f"[updater] auto_cleanup_versions 跳过（异常：{e}）",
                          file=sys.stderr, flush=True)

    threading.Thread(target=run, daemon=True).start()


# ── /status 快照缓存（B2：慢腿后台刷新，请求线程只读快照） ────────────
# 背景：/status 原先在请求线程里同步跑 check_update()（git clone/fetch 最长
# 120s×2）和 list_rollback_images()（docker 子进程），任一慢腿都把面板轮询
# 拖成秒级甚至分钟级。/status 降级为「最多陈旧 CACHE_TTL 秒」——versions /
# rollback_candidates 走这里后台刷新的快照，换 /status 恒定快响应（本地文件
# 读 + flock 试锁）；busy 仍实时探测（409 语义依赖它，不能吃缓存）。
_STATUS_CACHE = {"payload": None, "ts": 0.0}   # {"versions":..., "rollback_candidates":...}
_status_lock = threading.Lock()


def _refresh_status_cache():
    """后台线程专用：组装慢腿快照并原子回填；失败保留旧快照（优雅降级）。"""
    try:
        versions = check_update(running_tag())
        cands = cleanup_candidates(list_rollback_images())
    except Exception:
        return False  # docker/git 抖动：旧快照继续服务，最多陈旧 CACHE_TTL
    with _status_lock:
        _STATUS_CACHE["payload"] = {"versions": versions,
                                    "rollback_candidates": cands}
        _STATUS_CACHE["ts"] = time.time()
    return True


def _status_refresher(interval):
    """daemon 刷新循环：间隔 = CACHE_TTL（与 check_update 内部 fetch TTL 同频）。"""
    while True:
        _refresh_status_cache()
        time.sleep(interval)


def _status_snapshot():
    """读快照；缓存为空（启动后首轮 refresher 未完成/刷新失败）直接返回空快照。

    P2-1（修复令 fe9862d5）：请求线程**绝不**跑慢腿——旧「同步兜底」形态经云端
    实测（本席 f2c716f9 信 L4 腿）：首请求 4.38s 且与 refresher 首轮并发重复
    clone（两行时间戳差 19µs）。慢腿 check_update 最长 120s ⇒ webui 代理 10s
    超时 = 假 502。慢腿唯一来源=refresher 单线程；versions=null 由前端
    update.js「无法获取」降级承接（||{} 语义已核）。busy 仍实时（409 语义）。
    """
    with _status_lock:
        return _STATUS_CACHE["payload"] or {}


# ── unix socket HTTP（AF_UNIX；Windows 开发机跳过类定义，纯函数腿仍可测） ──
if hasattr(socket, "AF_UNIX"):
    class _UnixStreamServer(ThreadingHTTPServer):
        address_family = socket.AF_UNIX

        def server_bind(self):
            try:
                os.unlink(self.server_address)
            except OSError:
                pass
            super().server_bind()
            # 控制面收窄：bind 后 socket 权限受进程 umask 支配（容器内 root
            # umask 022 ⇒ 同宿主任意本地进程都可连入触发 rebuild/rollback），
            # 故显式 chmod 0600。边车与 webui 同为基础镜像默认 root、同 uid，
            # 0600 不会断链；若未来任一容器改非 root 运行，必须改为同组方案
            # （如 0660 + 共享 gid），否则 webui 将无法连接此 socket。
            os.chmod(self.server_address, 0o600)
else:
    _UnixStreamServer = None


class _BodyTooLarge(Exception):
    """B1：Content-Length 超 MAX_BODY——读取前中止，由 do_POST 统一回 413。"""


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):  # 静默，审计走 audit()
        pass

    def _send(self, code, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            return None
        # B1：上限判定必须发生在 read 之前（只看 header 的 n，不先读字节）。
        # 超限抛 _BodyTooLarge 而非就地应答：各 POST 处理函数在 _body() 之前
        # 零副作用，异常一路穿到 do_POST 的单一捕获点，三端点同时短路且
        # 不存在「已应答又继续跑」的二次应答路径。
        if n > MAX_BODY:
            raise _BodyTooLarge()
        if n < 0:
            return None
        if n == 0:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except ValueError:
            return None

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/status":
            return self._status()
        if path == "/config":                       # 批8 R-5：保留策略只读
            return self._config_get()
        self._send(404, {"error": "not_found"})

    def do_POST(self):
        path = self.path.split("?")[0]
        try:
            if path == "/rebuild":
                return self._rebuild()
            if path == "/rollback":
                return self._rollback()
            if path == "/cleanup":
                return self._cleanup()
            if path == "/config":                   # 批8 R-5：保留数配置
                return self._config_set()
        except _BodyTooLarge:
            # 请求体未读，滞留字节会被 keep-alive 当成下一个请求行解析（协议错位），
            # 故明确断开连接后再回 413。
            self.close_connection = True
            return self._send(413, {"error": "body_too_large"})
        self._send(404, {"error": "not_found"})

    # 白名单端点之外一律 404：白名单即路由表，禁任意路径（批8 R-5 端点族扩 /config）。

    def _status(self):
        st = _load_state()          # 快腿：本地 state.json
        snap = _status_snapshot()   # 快腿：内存快照（慢腿已在后台刷新）
        payload = {"state": st["state"], "action": st.get("action"),
                   "target": st.get("target"), "updated_at": st.get("updated_at"),
                   "events": st.get("events", [])[-20:], "result": st.get("result"),
                   "busy": lock_busy(),
                   "versions": snap.get("versions"),
                   "rollback_candidates": snap.get("rollback_candidates", [])}
        self._send(200, payload)

    def _rebuild(self):
        body = self._body()
        if not isinstance(body, dict):
            return self._send(400, {"error": "bad_json"})
        tag = body.get("tag")
        if tag is not None and not validate_tag(tag):
            return self._send(400, {"error": "tag_not_allowed"})   # 白名单拒绝
        if lock_busy():
            return self._send(409, {"error": "busy"})              # §2.3 并发防护
        argv = ["--json"] + ([tag] if tag else [])
        spawn_exec(argv, "rebuild", tag)
        audit("rebuild", "accepted", {"tag": tag})
        # from_ver=受理时刻运行 tag（§2.3 审计 from_ver/to_ver 的边车腿来源；
        # webui 代理腿透传进 container_update 审计）
        self._send(202, {"accepted": True, "tag": tag, "from_ver": running_tag()})

    def _rollback(self):
        body = self._body()
        if not isinstance(body, dict):
            return self._send(400, {"error": "bad_json"})
        img = body.get("image")
        if not validate_rollback(img):
            return self._send(400, {"error": "image_not_allowed"})
        if img not in [c["tag"] for c in cleanup_candidates(list_rollback_images())]:
            return self._send(404, {"error": "rollback_image_missing"})  # 留存断言前置
        if lock_busy():
            return self._send(409, {"error": "busy"})
        spawn_exec(["--json", "--rollback", img], "rollback", img)
        audit("rollback", "accepted", {"image": img})
        self._send(202, {"accepted": True, "image": img})

    def _cleanup(self):
        body = self._body()
        if not isinstance(body, dict):
            return self._send(400, {"error": "bad_json"})
        img = body.get("image")
        if not validate_rollback(img):
            return self._send(400, {"error": "image_not_allowed"})
        if img not in [c["tag"] for c in cleanup_candidates(list_rollback_images())]:
            return self._send(404, {"error": "rollback_image_missing"})
        if lock_busy():
            return self._send(409, {"error": "busy"})
        r = _docker("rmi", f"mqtt-agent:{img}")
        ok = r.returncode == 0
        audit("cleanup", "ok" if ok else "fail", {"image": img, "stderr": r.stderr[:200]})
        # 按保留策略自动清理（N 可配 1~10 缺省 3，人裁 2026-11-15 改判 §224）；
        # /cleanup 显式单删保留为人工通道（只删这一个、不批量）。
        self._send(200 if ok else 500, {"removed": ok, "image": img})

    def _config_get(self):
        """批8 R-5：GET /config → {"keep_n": N}（纯 state 读，不触 docker）。"""
        self._send(200, {"keep_n": load_keep_n()})

    def _config_set(self):
        """批8 R-5：POST /config {"keep_n": N}（int 1..10；纯 state 写，不触 docker）。

        越界/非 int（含 JSON true/3.0）→ 422 {"error": "keep_n must be int 1..10"}。
        与 rebuild/rollback/cleanup 不同：无 docker、无 lock_busy 探测（不排队更新）。
        """
        body = self._body()
        if not isinstance(body, dict):
            return self._send(400, {"error": "bad_json"})
        n = body.get("keep_n")
        if not validate_keep_n(n):
            return self._send(422, {"error": "keep_n must be int 1..10"})
        with _lock:
            save_keep_n(n)
        audit("config", "ok", {"keep_n": n})
        self._send(200, {"keep_n": n})


def _preflight_live():
    """P0-1 启动自检（非纯函数腿）：读 rebuild.sh 实文本 + 查 broker-data 在场。

    不一致 ⇒ 红警 + 拒绝启动（rc 非零，healthcheck 随之红）。
    """
    problems = []
    try:
        with open(REBUILD_SH, encoding="utf-8") as f:
            text = f.read()
    except OSError as e:
        return [f"rebuild.sh 不可读：{REBUILD_SH}（{e}）"]
    data_root = os.environ.get("DATA_ROOT", "/opt/mqtt-agent")
    ok, ps = preflight(text, LOCK_FILE, data_root)
    problems += ps
    bd = f"{data_root}/data/broker-data"
    if not os.path.isdir(bd):
        problems.append(f"broker-data 目录不在场：{bd}（同路径 bind 未生效？）")
    return problems


def serve():
    if not SOCK_PATH:
        sys.exit("updater 边车已退役（批16 T2 ②host 形态）；如作 a 保底恢复，"
                 "请显式设置 UPDATER_SOCK=<unix socket 路径>")
    probs = _preflight_live()
    if probs:
        for p in probs:
            print(f"[updater] PREFLIGHT FAIL: {p}", file=sys.stderr, flush=True)
        audit("preflight", "fail", {"problems": probs})
        sys.exit("updater 启动自检失败（P0-1 路径错配防线）——拒绝启动")
    audit("preflight", "ok", {})
    os.makedirs(os.path.dirname(SOCK_PATH), exist_ok=True)
    srv = _UnixStreamServer(SOCK_PATH, Handler)
    # B2：慢腿（git fetch / docker images）只在后台 daemon 线程跑，首轮立即刷新；
    # /status 请求线程只读快照，换恒定快响应。缓存未就绪时返回空快照（P2-1：
    # 请求线程绝不跑慢腿；慢腿唯一来源=本 refresher 线程，首轮立即刷）。
    threading.Thread(target=_status_refresher, args=(CACHE_TTL,), daemon=True).start()
    audit("serve", "start", {"sock": SOCK_PATH})
    srv.serve_forever()


if __name__ == "__main__":
    if not hasattr(socket, "AF_UNIX"):
        sys.exit("updater 边车只能在 POSIX（AF_UNIX）运行；开发机请跑 test_updater.py 纯函数腿")
    serve()

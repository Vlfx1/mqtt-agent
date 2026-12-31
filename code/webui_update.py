"""批16 T2（R-3 ②host 形态 + R-4 映射）：更新执行体的卷文件协议面。

②形态（spec §四-T2 / D-18）：webui 容器零 docker 权限、零新增宿主挂载；
真正执行升级的是宿主侧 `deploy/host/update.sh`（systemd path unit 触发）。
webui 与 host 的唯一通信面 = 既有 `/data` 卷内的固定文件（不新增挂载）：

    <data 父目录>/updater/                  # 目录存在 = host 执行体已安装
        current-version.txt                 # 单行运行镜像 tag：vX.Y.Z 或 rollback-<ts>
                                           # （批61 D-4 A′：运行版本以代码常量为真源，
                                           #   webui 仅用 rollback-* 戳识别回滚态）
        remote-latest.txt                   # 单行 vX.Y.Z（最近一次 fetch 的裸仓最新 tag）
        rollback-candidates.txt             # 每行 tag|created|size
        update-result.json                  # host 写：状态机快照（见 deploy/host/README.md）
        keep-n.txt                          # 1..10 整数（webui 写、host 读）
    <data 父目录>/update-request.json       # webui 原子写；host 处理后删除
    <data 父目录>/update.lock               # host flock 单飞锁；webui 只探忙

缺失降级（spec「格式+缺失降级 spec 内钉」的落地）：
  · updater 目录不存在 ⇒ 未安装 host 执行体 ⇒ 调用方回 502
    `updater-unreachable`（与旧边车不可达同口径，既有 502 矩阵腿零改断言）；
  · 目录在、单文件缺失 ⇒ 200 + 对应字段 null/空列表（面板显示「无法获取」）。

兼容壳（spec 可驳回清单 #3）：`--updater-sock` 非空时仍走旧边车代理
（第三方部署兼容）；生产缺省为空 ⇒ 本模块的卷读/请求面。
"""
from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path

from common_config import MQTT_AGENT_VERSION, now_iso

UPDATER_DIRNAME = "updater"
CURRENT_FILE = "current-version.txt"
LATEST_FILE = "remote-latest.txt"
CANDIDATES_FILE = "rollback-candidates.txt"
RESULT_FILE = "update-result.json"
KEEP_FILE = "keep-n.txt"
REQUEST_NAME = "update-request.json"
LOCK_NAME = "update.lock"

DEFAULT_KEEP_N = 3
ACTIVE_STATES = ("rebuilding", "rolling_back")
ROLLBACK_STAMP_PREFIX = "rollback-"   # update.sh/rebuild.sh 回滚成功写入的戳前缀


def updater_dir(gw) -> Path:
    """`/data/updater`（data 参数的同级目录）：容器内 data=/data/webui-data。"""
    return Path(gw.data).parent / UPDATER_DIRNAME


def request_path(gw) -> Path:
    return Path(gw.data).parent / REQUEST_NAME


def lock_path(gw) -> Path:
    return Path(gw.data).parent / LOCK_NAME


def installed(gw) -> bool:
    """host 执行体安装判据 = updater 目录存在（安装步骤一次性 mkdir）。"""
    return updater_dir(gw).is_dir()


def _read_line(path: Path) -> str | None:
    try:
        line = path.read_text(encoding="utf-8").strip().splitlines()
    except OSError:
        return None
    if not line:
        return None
    return line[0].strip() or None


def strip_v(tag: str | None) -> str:
    return str(tag or "").lstrip("vV")


def current_version(gw) -> str:
    """当前运行版本（批61 D-4 A′）：代码常量为第一真源，仅 `rollback-*` 戳保留回滚态。

    戳文件只在 `update.sh` 腿写入，手工 `rebuild.sh` 升版后可能陈旧（批 60 升
    v1.17.0 后面板滞留 v1.16.0 的根因）；容器内 `MQTT_AGENT_VERSION` 与正在运行
    的代码恒一致。回滚成功时 host 写 `rollback-<ts>`，是「正在回滚镜像上」的唯一
    标识，予以保留（面板据此不误标「已是最新」）。
    """
    stamp = _read_line(updater_dir(gw) / CURRENT_FILE)
    if stamp and stamp.startswith(ROLLBACK_STAMP_PREFIX):
        return stamp
    return f"v{MQTT_AGENT_VERSION}"


def latest_version(gw) -> str | None:
    return _read_line(updater_dir(gw) / LATEST_FILE)


def rollback_candidates(gw) -> list[dict]:
    """`tag|created|size` 每行；坏行跳过（只报不修）。"""
    out: list[dict] = []
    try:
        lines = (updater_dir(gw) / CANDIDATES_FILE).read_text(
            encoding="utf-8").splitlines()
    except OSError:
        return out
    for line in lines:
        parts = [p.strip() for p in line.split("|")]
        tag = parts[0] if parts else ""
        if not tag:
            continue
        out.append({
            "image": f"mqtt-agent:{tag}",
            "tag": tag,
            "created": parts[1] if len(parts) > 1 else "",
            "size": parts[2] if len(parts) > 2 else "",
        })
    return out


def read_result(gw) -> dict:
    try:
        obj = json.loads((updater_dir(gw) / RESULT_FILE).read_text(
            encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return obj if isinstance(obj, dict) else {}


def read_keep_n(gw) -> int | None:
    try:
        n = int((updater_dir(gw) / KEEP_FILE).read_text(
            encoding="utf-8").strip())
    except (OSError, ValueError):
        return None
    return n if 1 <= n <= 10 else None


def write_keep_n(gw, n: int) -> None:
    _atomic_write(updater_dir(gw) / KEEP_FILE, f"{int(n)}\n")


def _lock_busy(gw) -> bool:
    """host flock 探测：拿得到锁=空闲，拿不到=更新执行中。

    Windows 开发机无 fcntl（测试栈演练在 Linux 侧；本机矩阵走 502/降级腿），
    退回「活动状态」判据，与 UI 的 busy 语义一致。
    """
    try:
        import fcntl
    except ImportError:
        state = str(read_result(gw).get("state") or "")
        return state in ACTIVE_STATES
    p = lock_path(gw)
    try:
        f = open(p, "a")
    except OSError:
        return False
    try:
        try:
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return True
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        return False
    finally:
        f.close()


def busy(gw) -> bool:
    st = str(read_result(gw).get("state") or "")
    if st in ACTIVE_STATES:
        return True
    if request_path(gw).exists():
        return True
    return _lock_busy(gw)


def status_payload(gw) -> dict:
    """`GET /api/admin/update/status` 新形态载荷。

    批24 R-3b（D-4）：`versions` 只保留 host 形态真实可得的
    `current` / `latest` / `up_to_date` 三键——旧边车时代的 `behind_commits`
    在 host 形态恒 None（无 git rev-list），面板却在待升级态渲染「落后：
    无法获取」，已连同前端「落后」栏一并删除。退役边车 `deploy/updater.py`
    的载荷保持原样（不回改历史退役件）。
    """
    res = read_result(gw)
    state = str(res.get("state") or "idle")
    cur = current_version(gw)
    latest = latest_version(gw)
    events = res.get("events") if isinstance(res.get("events"), list) else []
    return {
        "state": state,
        "action": res.get("action"),
        "target": res.get("target"),
        "updated_at": res.get("updated_at"),
        "events": events[-20:],
        "result": res.get("result"),
        # 批17 T2（R-2 ①'）：host update.sh 共存自检告警的顶层透传
        # （如 "coexist-detected: updater-container;updater-volume-files"）。
        # 无残留时 host 不写该键 ⇒ None；面板据此显示/隐藏告警行。
        "note": res.get("note"),
        # 批22 T3（R-1b，D-B）：host update.sh 写的 verdict 顶层键透传。
        #   形态：`pass` / `self-healed` / `refuse:<reason>`；无 verdict 的写入点
        #   （idle/accepted）host 不写该键 ⇒ None，前端据此隐藏该行。
        #   ⚠️ 与 note 分立：note 是共存自检告警、verdict 是自愈三态结论，
        #   两者语义不同、可同时存在（一个 rebuild 既可 self-healed 又有残留告警）。
        # ⚠️ 批22 修复令 P2-2（主裁裁 ②删键）：**不加 incidents 键**——
        #    D-20 采纳时未验证写入方存在：update-result.json 属 updater 域，
        #    矩阵 incidents 属矩阵域，两者无共享面板，「日志事故 vs 面板全绿」
        #    场景在结构上不存在。incidents 只属矩阵日志面（V-3-1 判据=stdout 可见）。
        "verdict": res.get("verdict"),
        "busy": busy(gw),
        "versions": {
            "current": cur,
            "latest": latest,
            # 批61 D-4 A′：回滚镜像（rollback-* 戳）恒不判「已是最新」
            "up_to_date": bool(latest and strip_v(cur) == strip_v(latest)
                               and not cur.startswith(ROLLBACK_STAMP_PREFIX)),
        },
        "rollback_candidates": rollback_candidates(gw),
    }


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp.{os.getpid()}")
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def write_request(gw, *, action: str, tag: str | None = None,
                  image: str | None = None) -> tuple[bool, str | None]:
    """写 `/data/update-request.json`（协议见 deploy/host/README.md）。

    返回 (ok, err)：err ∈ {updater-unreachable, busy}。原子写=tmp+fsync+replace，
    防 host 读到半截 JSON（host 侧另有陈旧/坏请求自检，双保险）。
    """
    if not installed(gw):
        return False, "updater-unreachable"
    if busy(gw):
        return False, "busy"
    payload = {
        "action": action,
        "tag": tag,
        "image": image,
        "timestamp": int(time.time()),
        "requested_at": now_iso(),
        "nonce": uuid.uuid4().hex[:16],
        "requester": "webui",
    }
    try:
        _atomic_write(request_path(gw),
                      json.dumps(payload, ensure_ascii=False) + "\n")
    except OSError:
        return False, "updater-unreachable"
    return True, None

"""agentc doctor：只读一键体检（批28 T3 / D-2；批31 T2 深度探活）。

纯只读编排既有原语：四源在岗（`do_self_check`）、云端桥 `/cloud/status` 辅助诊断、
broker 深度探活（CONNACK 四态
`OK`/`NET_UNREACHABLE`/`TLS_CERT_INVALID`/`AUTH_REJECTED`）、bundle 三副本
（`confsel_bundle.bundle_check`）、唤醒队列滞留与 `wake-state.json`（批34 契约①④）。
批50 T2（D-4）：零平台硬编码——通配符 `*-wake-cloud.json` 直调云端 `bus_doctor`
权威判活（无 `-c` 与 `-c <seat>@<ns>` 无本地 TOML 均生效），`*-wake-bridge.json`
仅作本机桥辅助诊断；无云端文件时 100% 保持原 SKIP 语义。严禁写库/发 card/抢
holder/删文件，任何输出绝不回显 token。

用法：`agentc doctor [--json]`（无 -c 跑本机环境+bundle+云端直判；带 -c 另验身份/
钩子/端口）。退出码 0=全 PASS/SKIP（WARN 不拦）、1=存在 FAIL、2=参数/配置错。
"""
from __future__ import annotations

import contextlib
import http.client
import io
import json
import os
import re
import ssl
import sys
import time
import urllib.parse
from pathlib import Path

from agentc_cmds_peers import do_self_check
from bus_ops import _scan_spaces, classify_peer_liveness, pid_alive
from common_config import _validate_agent_id, _validate_namespace, iter_identities, load_config
from confsel_bundle import bundle_check
import env_store
from mqtt_conn import effective_endpoint, probe_broker

PASS, SKIP, WARN, FAIL = "PASS", "SKIP", "WARN", "FAIL"

# 批34 T3（spec §三 契约④）：滞留判龄优先用文件名内嵌的 13 位毫秒——
# V-1-3 夹具是历史时间戳但 mtime=now，只用 mtime 会把新建夹具误判为热文件。
WAKE_STALE_SECONDS = 600
_WAKE_NAME_RE = re.compile(r"wake-(\d{13})-([0-9a-f]{8})\.json")
_FULL_ID_RE = re.compile(r"[0-9a-f]{32}")


def _capture(fn):
    """跑一个会打印的原语，返回 (rc, stdout+stderr 文本)。"""
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = fn()
        except SystemExit as exc:             # _connect 失败等历史 rc3 路径
            rc = exc.code if isinstance(exc.code, int) else 1
            err.write(f"SystemExit({exc.code!r})\n")
        except Exception as exc:              # noqa: BLE001 —— 体检不因单段炸整轮
            rc = 1
            err.write(f"{type(exc).__name__}: {exc}\n")
    text = (out.getvalue() + err.getvalue()).strip()
    return rc, text


def _last(text: str, default: str = "") -> str:
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    return lines[-1] if lines else default


# ───── 批50 T2（D-4 升级版 A）：云端直判与通配符桥，零平台硬编码 ─────
# 不再维护平台桥文件名白名单：统一按 `*-wake-cloud.json` 直调云端
# `POST <url>/mcp` `bus_doctor` 权威判活，`*-wake-bridge.json` 仅作本机辅助诊断。
_CLOUD_SUFFIX, _BRIDGE_SUFFIX = "-wake-cloud.json", "-wake-bridge.json"
_LEASE_ID_RE = re.compile(r"[0-9a-f]{32}\Z")
_BRIDGE_TOKEN_RE = re.compile(r"[0-9a-f]{64}\Z")
_URL_RE = re.compile(r"https?://[^\s]+")
_CODE_RE = re.compile(r"[A-Za-z0-9_.-]{1,40}")
CLOUD_DEADLINE_S, CLOUD_HTTP_TIMEOUT_S = 8.0, 2.0
_ENV_ROOTS = ("MQTT_AGENT_HOME", "ANTIGRAVITY_WAKE_HOME")


def _read_json_obj(path: Path):
    """只读解析 JSON 对象；不存在/损坏/非 dict 一律 None。"""
    try:
        if not path.is_file():
            return None
        obj = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return obj if isinstance(obj, dict) else None


def _short(value, limit: int = 32) -> str:
    """把外部 JSON 值压成可安全回显的短串（去控制字符/空白，限长）。"""
    text = re.sub(r"\s+", " ", str(value if value is not None else "")).strip()
    return text[:limit] if text else "None"


def _cloud_roots() -> list[Path]:
    """通配符发现的候选根目录（去重保序）：环境变量覆盖优先，回落 ~/.mqtt-agent。"""
    raws = [os.environ.get(name) for name in _ENV_ROOTS]
    explicit = str(os.environ.get("ASTRBOT_MQTT_BRIDGE") or "").strip()
    if explicit:
        raws.append(str(Path(explicit).parent))
    raws.append(str(Path.home() / ".mqtt-agent"))
    roots: list[Path] = []
    for raw in raws:
        if not raw or not raw.strip():
            continue
        try:
            root = Path(raw).expanduser()
        except (OSError, RuntimeError, ValueError):
            continue
        if root not in roots:
            roots.append(root)
    return roots


def _cloud_files(suffix: str, deadline: float) -> list[Path]:
    """按候选根目录通配符发现文件（去重保序；超 deadline 即停）。"""
    found: list[Path] = []
    for root in _cloud_roots():
        if time.monotonic() >= deadline:
            break
        try:
            paths = sorted(root.glob("*" + suffix))
        except OSError:
            continue
        for path in paths:
            if path not in found:
                found.append(path)
    return found


def _cloud_configs(deadline: float) -> list[dict]:
    """通配符发现 `*-wake-cloud.json`；token 仅驻内存，绝不外泄。

    校验 `url` 为 http(s)、`token` 为 64hex、`seats` 为 dict；`mode` 为
    off/agentd 的配置按非云端跳过。
    """
    found: list[dict] = []
    for path in _cloud_files(_CLOUD_SUFFIX, deadline):
        obj = _read_json_obj(path)
        if not obj or str(obj.get("mode") or "").strip() in ("off", "agentd"):
            continue
        url, token, seats = obj.get("url"), obj.get("token"), obj.get("seats")
        if (not isinstance(url, str) or not _URL_RE.fullmatch(url)
                or not isinstance(token, str) or not _BRIDGE_TOKEN_RE.fullmatch(token)
                or not isinstance(seats, dict)):
            continue
        found.append({"name": path.name, "url": url, "token": token,
                      "seats": {str(k).strip() for k in seats}})
    return found


def _split_ref(ref: str):
    """`<seat>@<ns>` → (ns, seat)；非法返回 None（不猜）。"""
    text = str(ref or "").strip()
    if "@" not in text:
        return None
    seat, ns = text.rsplit("@", 1)
    try:
        _validate_agent_id(seat)
        _validate_namespace(ns)
    except (ValueError, TypeError):
        return None
    return ns, seat


def cloud_seat_match(raw: str):
    """doctor 的 `-c` 值是否命中本机云端配置席位 ⇒ (ns, seat)，否则 None。

    只认非路径形态（非 `.toml`、无路径分隔符）：`<seat>@<ns>` 精确命中，或跨
    全部云端配置唯一的裸短名；多命中/未命中/像路径一律 None（main 维持原 rc2）。
    """
    text = str(raw or "").strip()
    if not text or text.lower().endswith(".toml") or "/" in text or "\\" in text:
        return None
    keys = [k for cfg in _cloud_configs(time.monotonic() + CLOUD_DEADLINE_S)
            for k in cfg["seats"]]
    if "@" in text:
        return _split_ref(text) if text in keys else None
    hits = [k for k in keys if k.rsplit("@", 1)[0] == text]
    return _split_ref(hits[0]) if len(hits) == 1 else None


def _iter_bridges(deadline: float):
    """通配符发现 `*-wake-bridge.json`，产出 `(path, bridge|None, reason)`。

    `$ASTRBOT_MQTT_BRIDGE` 显式路径优先直纳；`bridge=None` 表示不可探活
    （非 cloud 模式 / 字段非法 / 进程已死），`reason` 供辅助诊断且不含 token。
    """
    explicit = str(os.environ.get("ASTRBOT_MQTT_BRIDGE") or "").strip()
    paths: list[Path] = []
    if explicit:
        try:
            paths.append(Path(explicit).expanduser())
        except (OSError, RuntimeError, ValueError):
            pass
    for path in paths + [p for p in _cloud_files(_BRIDGE_SUFFIX, deadline)
                         if p not in paths]:
        if time.monotonic() >= deadline:
            break
        obj = _read_json_obj(path)
        if not obj:
            continue
        port, token, pid = obj.get("port"), obj.get("token"), obj.get("pid")
        mode = str(obj.get("mode") or "").strip()
        if mode and mode != "cloud":
            yield path, None, f"mode={_short(mode, 16)}（非 cloud，未探活）"
        elif (isinstance(port, bool) or not isinstance(port, int) or not 0 < port < 65536
                or not isinstance(token, str) or not _BRIDGE_TOKEN_RE.fullmatch(token)
                or isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0):
            yield path, None, "桥文件字段非法"
        elif pid_alive(pid) is not True:
            yield path, None, f"进程已死（pid={pid}）"
        else:
            yield path, {"port": port, "token": token}, ""


def _cloud_status(bridge, timeout: float = CLOUD_HTTP_TIMEOUT_S):
    """GET 127.0.0.1 插件 /cloud/status（直连禁代理/禁 3xx/≤timeout/响应有界）。"""
    conn = None
    try:
        conn = http.client.HTTPConnection("127.0.0.1", int(bridge["port"]), timeout=max(0.2, float(timeout)))
        conn.request("GET", "/cloud/status",
                     headers={"Authorization": "Bearer " + bridge["token"],
                              "Connection": "close"})
        resp = conn.getresponse()
        raw = resp.read(1024 * 1024 + 1)
        if resp.status != 200 or len(raw) > 1024 * 1024:
            return None
        obj = json.loads(raw.decode("utf-8"))
        return obj if isinstance(obj, dict) else None
    except (OSError, http.client.HTTPException, ValueError, UnicodeDecodeError):
        return None
    finally:
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()


def _cloud_plugin_ok(cfg, deadline: float | None = None):
    """纯单插件只读探测（入口③，本地身份）：通配符桥 active lease + broker retained
    fresh cloud-<lease8>；全流程受总墙钟 deadline 约束。"""
    ref = f"{cfg.agent_id}@{cfg.namespace}"
    if deadline is None:
        deadline = time.monotonic() + CLOUD_DEADLINE_S
    candidates = []
    for path, bridge, _why in _iter_bridges(deadline):
        if bridge is None or time.monotonic() >= deadline:
            continue
        st = _cloud_status(bridge, deadline - time.monotonic())
        if not isinstance(st, dict) or st.get("ok") is not True:
            continue
        if st.get("configured") is not True or st.get("connected") is not True:
            continue
        lease_id = st.get("lease_id")
        if not isinstance(lease_id, str) or not _LEASE_ID_RE.fullmatch(lease_id):
            continue
        seats = st.get("seats")
        info = seats.get(ref) if isinstance(seats, dict) else None
        if not isinstance(info, dict) or info.get("leaseState") != "active":
            continue
        candidates.append((path.name, lease_id))
    if not candidates:
        return None
    out, err = io.StringIO(), io.StringIO()
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            cards, statuses = _scan_spaces(cfg, 0.8)
    except (SystemExit, Exception):
        return None
    sp = statuses.get((cfg.namespace, cfg.agent_id))
    card = cards.get((cfg.namespace, cfg.agent_id))
    if not isinstance(sp, dict):
        return None
    cls = classify_peer_liveness(sp, cfg, card=card)
    if not (cls.get("online") is True and cls.get("liveness") == "fresh"
            and not cls.get("ghost")):
        return None
    holder = str(sp.get("holder") or "")
    for name, lease_id in candidates:
        if holder == "cloud-" + lease_id[:8]:
            return {"bridge": name, "holder": holder}
    return None


def _cloud_bus_doctor_once(url: str, token: str, agent_ref: str, timeout: float):
    """单次 `POST <url>/mcp` `tools/call bus_doctor`（纯 stdlib 直连，禁代理）。"""
    parts = urllib.parse.urlsplit(url.rstrip("/") + "/mcp")
    try:
        host, port = parts.hostname, parts.port or (443 if parts.scheme == "https" else 80)
        if not host or parts.scheme not in ("https", "http"): return None, "bad_scheme"
        mk_conn = lambda: http.client.HTTPSConnection(host, port, timeout=timeout, context=ssl.create_default_context())
        if parts.scheme == "http": mk_conn = lambda: http.client.HTTPConnection(host, port, timeout=timeout)
    except (ValueError, TypeError, OSError, ssl.SSLError) as exc:
        return None, type(exc).__name__
    conn = mk_conn()
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "bus_doctor", "arguments": {"agent": agent_ref}}}).encode("utf-8")
    try:
        conn.request("POST", parts.path or "/", body=body, headers={
            "Authorization": "Bearer " + token, "Content-Type": "application/json",
            "Accept": "application/json", "Content-Length": str(len(body)), "Connection": "close"})
        resp = conn.getresponse()
        raw = resp.read(1024 * 1024 + 1)
        status, ctype = resp.status, str(resp.headers.get("Content-Type") or "").lower()
    except (OSError, http.client.HTTPException, ValueError) as exc:
        return None, type(exc).__name__
    finally:
        conn.close()
    if len(raw) > 1024 * 1024: return None, "oversize"
    if status != 200: return None, f"http_{status}"
    try:
        text = raw.decode("utf-8", "replace")
        if "text/event-stream" in ctype:
            msg = None
            for line in text.splitlines():
                if line.startswith("data:"):
                    msg = json.loads(line[5:].strip())
        else:
            msg = json.loads(text)
        result = msg.get("result") if isinstance(msg, dict) else None
        if isinstance(result, dict) and result.get("content"):
            payload = json.loads(result["content"][0]["text"])
        elif isinstance(msg, dict) and isinstance(msg.get("error"), dict):
            jerr = msg["error"]
            dc = jerr.get("data") if isinstance(jerr.get("data"), dict) else {}
            payload = {"ok": False, "error": jerr, "error_code": dc.get("code") or jerr.get("code")}
        else:
            return None, "bad_json"
    except (AttributeError, KeyError, IndexError, TypeError, ValueError):
        return None, "bad_json"
    return (payload, "") if isinstance(payload, dict) else (None, "bad_json")


def _cloud_bus_doctor(url: str, token: str, ref: str, timeout: float):
    """云端权威判活：直接发 v2 严格 `<ns>/<seat>`，不再先发 `<seat>@<ns>` 制造 invalid_args 审计噪声。"""
    if "@" in ref and "/" not in ref:
        seat, ns = ref.split("@", 1)
        ref = f"{ns}/{seat}"
    return _cloud_bus_doctor_once(url, token, ref, timeout)


def _seat_liveness(payload: dict, ns: str, seat: str) -> tuple[str, str]:
    """云端 `bus_doctor` 载荷 → (PASS/FAIL, detail)：`seat.online && liveness=="fresh"` 才 PASS。"""
    ref = f"{seat}@{ns}"
    if payload.get("ok") is not True:
        err = payload.get("error") if isinstance(payload.get("error"), dict) else {}
        code = str(err.get("code") or payload.get("error_code") or payload.get("code") or "unknown")
        return FAIL, f"{ref}：云端 bus_doctor 未成功（error_code={_short(code, 40)}）"
    info = payload.get("seat") if isinstance(payload.get("seat"), dict) else {}
    state = (f"state={_short(info.get('state'))} liveness={_short(info.get('liveness'))}"
             f" known={_short(info.get('known'))}")
    if info.get("connection_mode") or info.get("node_name"):
        state += f" node={_short(info.get('node_name'), 24)}/{_short(info.get('connection_mode'), 16)}"
    if info.get("online") is True and info.get("liveness") == "fresh":
        return PASS, f"{ref}：云端单插件托管活跃（{state}）"
    return FAIL, f"{ref}：云端席位不可达（{state}）"


def _bridge_notes(refs, deadline: float) -> list[str]:
    """本机 `*-wake-bridge.json` 辅助诊断（每桥一条、≤6 条）：connected/active、conflict、死 PID。"""
    notes: list[str] = []
    for path, bridge, why in _iter_bridges(deadline):
        if len(notes) >= 6 or time.monotonic() >= deadline:
            break
        if bridge is None:
            notes.append(f"{path.name}：{why}")
            continue
        st = _cloud_status(bridge, deadline - time.monotonic())
        if not isinstance(st, dict) or st.get("ok") is not True:
            notes.append(f"{path.name}：桥不可达（127.0.0.1:{bridge['port']}）")
            continue
        seats = st.get("seats") if isinstance(st.get("seats"), dict) else {}
        states = {ref: seats[ref].get("leaseState") for ref in refs
                  if isinstance(seats.get(ref), dict)}
        if not states:
            continue
        link = "connected" if st.get("connected") is True else str(st.get("state") or "disconnected")
        odd = [f"{ref}={_short(v, 24)}" for ref, v in states.items() if v != "active"]
        notes.append(f"{path.name}：{_short(link, 16)}/"
                     + ("、".join(odd) if odd else "active"))
    return notes


def _credentials_warn(deadline: float) -> list[str]:
    """只读扫描本机插件桥：credentialsReady=False 时给出 agy-sync 指引。"""
    notes: list[str] = []
    for path, bridge, _why in _iter_bridges(deadline):
        if bridge is None or time.monotonic() >= deadline:
            continue
        st = _cloud_status(bridge, min(CLOUD_HTTP_TIMEOUT_S, max(0.2, deadline - time.monotonic())))
        if not isinstance(st, dict):
            continue
        if st.get("credentialsReady") is False:
            src = _short(st.get("credentialsSource") or "none", 24)
            notes.append(f"{path.name}：credentialsReady=False（source={src}）；"
                         "请在 Antigravity 会话执行 `agentc wake agy-sync` 或重新 bind")
    return notes


def _prune_hint() -> str | None:
    """D-4 只读提示：发现 TTL 已过期席位配置时引导显式 `agentc prune`（绝不暗写/删除）。"""
    expired: list[str] = []
    try:
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc).astimezone()
        for path, ns, aid in iter_identities():
            try:
                cfg = load_config(str(path), mkdir=False, resolve_broker=False)
            except Exception:  # noqa: BLE001 — 坏配置交由 prune 领域
                continue
            exp = getattr(cfg, "ttl_expires_at", None)
            if not exp:
                continue
            try:
                if now >= datetime.fromisoformat(exp):
                    expired.append(f"{aid}@{ns}")
            except (TypeError, ValueError):
                continue
    except Exception:  # noqa: BLE001 — 只读提示失败不炸体检
        return None
    if not expired:
        return None
    sample = "、".join(expired[:6]) + (" 等" if len(expired) > 6 else "")
    return (f"发现 {len(expired)} 个 TTL 已过期席位（只读提示，不暗写）：{sample}；"
            "如需出清请显式执行 `agentc prune`（默认 dry-run，--yes 执行）")


def _cloud_identity(ref, deadline: float | None = None) -> dict | None:
    """云端权威判活（入口①无 -c / 入口② `-c` 席位无本地 TOML）。

    返回 None = 本机未发现任何 `*-wake-cloud.json`（调用方维持原 SKIP 语义）；
    否则 `{"status","detail","port_status","port_detail"}`：逐席 `bus_doctor`，
    全 PASS 才 PASS；`port` 复用云端 `broker.connected`；附本机桥辅助诊断。
    `ref=None` 表示判活本机全部云端配置席位。
    """
    if deadline is None:
        deadline = time.monotonic() + CLOUD_DEADLINE_S
    configs = _cloud_configs(deadline)
    if not configs:
        return None
    jobs = []
    if ref is not None:
        key = f"{ref[1]}@{ref[0]}"
        jobs = [(cfg, ref[0], ref[1]) for cfg in configs if key in cfg["seats"]]
        if not jobs:
            return {"status": FAIL, "detail": f"{key}：未命中本机任何云端配置的席位",
                    "port_status": FAIL, "port_detail": "云端 broker 状态未知（席位未命中）"}
    else:
        for cfg in configs:
            for key in cfg["seats"]:
                hit = _split_ref(key)
                if hit:
                    jobs.append((cfg, hit[0], hit[1]))
    if not jobs:
        return {"status": SKIP, "detail": "云端配置已发现但未绑定席位（"
                + "、".join(cfg["name"] for cfg in configs) + "）",
                "port_status": SKIP, "port_detail": "无云端席位可探活，broker 地址未知"}
    rows, broker = [], None
    for cfg, ns, seat in jobs:
        tag, remain = f"{seat}@{ns}", deadline - time.monotonic()
        if remain <= 0.2:
            rows.append((FAIL, f"{tag}：超出总墙钟预算（{CLOUD_DEADLINE_S:.0f}s），未探活"))
            continue
        payload, err = _cloud_bus_doctor(cfg["url"], cfg["token"], tag, min(CLOUD_HTTP_TIMEOUT_S, remain))
        if payload is None:
            rows.append((FAIL, f"{tag}：云端不可达（{err}）"))
            continue
        if broker is None:
            binfo = payload.get("broker") if isinstance(payload.get("broker"), dict) else {}
            broker = binfo.get("connected") is True
        rows.append(_seat_liveness(payload, ns, seat))
    status = PASS if rows and all(s == PASS for s, _d in rows) else FAIL
    detail = "云端直判：" + "；".join(d for _s, d in rows)
    notes = _bridge_notes([f"{seat}@{ns}" for _c, ns, seat in jobs], deadline)
    if notes:
        detail += "｜本机桥：" + "；".join(notes)
    return {"status": status, "detail": detail, "port_status": PASS if broker else FAIL,
            "port_detail": (f"云端 bus_doctor：broker.connected={broker}（proxy=none 直连）"
                            if broker is not None else
                            "云端 bus_doctor：broker 状态未知（席位全部不可达或超预算）")}


def _check_identity(cfg):
    rc, text = _capture(lambda: do_self_check(cfg))
    if rc == 0:
        return PASS, "四源一致（进程/holder/心跳/本地持锁）"
    if rc == 3:
        return FAIL, f"连不上 broker：{_last(text, 'rc=3')}"
    try:
        cloud = _cloud_plugin_ok(cfg)
    except Exception:  # noqa: BLE001 — 云端探测失败绝不炸体检
        cloud = None
    if cloud is not None:
        return PASS, ("云端单插件托管活跃（无本地 agentd，"
                      f"holder={cloud['holder']}）")
    return FAIL, _last(text, f"peers --self rc={rc}")


def _check_hook(cfg):
    """旧本地守护钩子已随 v2.0.0 退役；保留稳定检查行供既有诊断维度兼容。"""
    return SKIP, "本地守护钩子已退役（v2.0.0）；云端唤醒走 /mcp/wake/*"


def _proxy_note(cfg) -> str:
    """设计性忽略系统代理的提示（不改 PASS/FAIL 状态）。"""
    if str(getattr(cfg, "broker_proxy", "none") or "none") != "none":
        return ""
    if os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY"):
        return "；NOTE: 已按 proxy=none 设计忽略系统代理"
    return ""


def _check_port(cfg):
    """深度探活：完整 CONNECT/CONNACK，输出稳定四态码（不写库/不发 card）。"""
    try:
        res = probe_broker(cfg, timeout=5.0)
    except ValueError as exc:
        return FAIL, f"CONFIG_ERROR：{exc}", None
    detail = f"{res.code}：{res.detail}{_proxy_note(cfg)}"
    return (PASS if res.ok else FAIL), detail, res.code


def _linked_worktree() -> bool:
    """仓库根下 `.git` 为文件 = git 链接工作树（副本滞后属合流窗预期）。"""
    return (Path(__file__).resolve().parent.parent / ".git").is_file()


def _check_bundle():
    rc, text = _capture(lambda: bundle_check())
    if rc == 0:
        return PASS, "repo/proj/user 三副本 drift=0"
    if rc == 2 and "基准缺失" in text:
        return SKIP, "环境缺锚（无可比的 repo 基准或副本目录）"
    # worktree 态副本滞后既可能是 MISSING/DIFF，也可能是旧文件被删除后的
    # EXTRA（例如批65 物理退役后的旧分发副本）；只有 UNLISTED/锚失效 是结构
    # 性异常，仍必须 FAIL。其余漂移在合流窗 sync 前沿用 WARN 口径。
    hard = any(k in text for k in ("UNLISTED", "锚失效"))
    if rc == 1 and _linked_worktree() and not hard:
        return WARN, ("worktree 态副本可能滞后（合流窗 sync 前属预期）；"
                      + _last(text))
    return FAIL, _last(text, f"bundle-check rc={rc}")


def _broker_cfg_from_args(args):
    """批32 T3：从 doctor 覆盖参数构造 broker-only cfg（无第二套 TOML 解析）。

    返回 None = 未给任何覆盖参数；非法组合/坏 profile 抛 ValueError（调用方 rc2）。
    复用 env_store.registration_broker：profile > url > host/port，与 register 同源。
    """
    profile = str(getattr(args, "profile", None) or "").strip()
    url = str(getattr(args, "url", None) or "").strip()
    host = getattr(args, "host", None)
    port = getattr(args, "port", None)
    if not (profile or url or host is not None or port is not None):
        return None
    if profile and (url or host is not None or port is not None):
        raise ValueError("--profile 与 --url/--host/--port 互斥（整源切换）")
    if url and (host is not None or port is not None):
        raise ValueError("--url 与 --host/--port 互斥（整源切换）")
    sel = env_store.registration_broker(
        profile=profile or None, url=url or None, host=host, port=port)
    return sel["scan_cfg"]


def _endpoint_key(cfg) -> tuple:
    """端点等价判据：用于判断「覆盖 broker」是否仍是席位原 broker。"""
    try:
        ep = effective_endpoint(cfg)
        return (ep.scheme, ep.host, ep.port, ep.ws_path or "")
    except (ValueError, OSError, AttributeError):
        return (str(getattr(cfg, "host", "")), int(getattr(cfg, "port", 0) or 0))


# ───────────────────────── 批34 T3：第 5 项 wake ─────────────────────────

def _wake_age_seconds(path: Path, now: float) -> float:
    """滞留判龄：优先文件名内嵌 13 位毫秒，解析失败回落 mtime。"""
    m = _WAKE_NAME_RE.fullmatch(path.name)
    if m is not None:
        try:
            return max(0.0, now - int(m.group(1)) / 1000.0)
        except ValueError:      # pragma: no cover - 正则已保证纯数字
            pass
    try:
        return max(0.0, now - path.stat().st_mtime)
    except OSError:
        return 0.0


def _read_wake_state(data_dir: Path) -> dict | None:
    """契约①只读解析 `wake-state.json`；不存在/损坏/非 dict 一律安全忽略。"""
    path = data_dir / "wake-state.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    raw_ids = data.get("msg_ids")
    if not isinstance(raw_ids, list):
        raw_ids = []
    ids = [x for x in raw_ids
           if isinstance(x, str) and _FULL_ID_RE.fullmatch(x)]
    updated_ms = data.get("updated_ms")
    try:
        updated_ms = int(updated_ms)
    except (TypeError, ValueError):
        updated_ms = None
    if updated_ms is None:          # 坏字段回落状态文件 mtime，不静默放过
        try:
            updated_ms = int(path.stat().st_mtime * 1000)
        except OSError:
            updated_ms = None
    return {"ids": ids, "updated_ms": updated_ms}


def _check_wake(cfg):
    """第 5 项：唤醒滞留文件与 wake-state 元数据只读检查（不读本地旧收件库，仅看元数据）。"""
    if cfg is None:
        return SKIP, "无 -c：跳过唤醒队列体检"
    try:
        data_dir = Path(cfg.data_dir)
    except (AttributeError, TypeError, OSError):
        return SKIP, "身份配置无数据目录"
    if not data_dir.is_dir():
        return PASS, "数据目录不存在（无残留）"

    now = time.time()
    files: list[tuple[float, Path]] = []
    try:
        for p in data_dir.glob("wake-*.json"):
            if p.name == "wake-state.json" or not p.is_file():
                continue
            files.append((_wake_age_seconds(p, now), p))
    except OSError as exc:
        return WARN, f"扫描失败（{type(exc).__name__}: {exc}），无法确认滞留"

    stale = [(age, p) for age, p in files if age >= WAKE_STALE_SECONDS]
    total = len(files)
    state = _read_wake_state(data_dir)
    queued_ids = state["ids"] if state else []
    queued_count = len(queued_ids)
    queued_age = None
    if queued_count and state and state["updated_ms"] is not None:
        queued_age = max(0.0, now - state["updated_ms"] / 1000.0)
    cloud_hint = "可用 `agentc bus brief` 或 `agentc bus query messages` 查云端未读"

    if stale:
        oldest = max(age for age, _p in stale)
        detail = (f"滞留 {len(stale)} 个（最旧 {oldest / 60:.1f} 分钟），{cloud_hint}")
        extra = {"stale_count": len(stale), "total_count": total}
        if queued_count:
            detail += f"；另：wake-state 记录待消化 {queued_count} 条"
            extra["queued_count"] = queued_count
        return WARN, detail, "wake-residue", extra
    if queued_count and queued_age is not None and queued_age >= WAKE_STALE_SECONDS:
        return WARN, (
            f"wake-state 记录待消化 {queued_count} 条，距上次入队 "
            f"{queued_age / 60:.1f} 分钟；{cloud_hint}"), "wake-queued-stale", {
            "queued_count": queued_count, "total_count": total,
        }
    if queued_count:
        return PASS, (f"wake-state 记录待消化 {queued_count} 条"
                      + (f"；热文件 {total} 个（投递中）" if total else ""))
    if total:
        return PASS, f"热文件 {total} 个（投递中）"
    return PASS, "无滞留"


def cmd_doctor(cfg, args) -> int:
    """只读聚合体检；返回 0（无 FAIL）/1（有 FAIL）。配置错误由 main rc2。"""
    seat_cfg = cfg
    try:
        broker_cfg = _broker_cfg_from_args(args)
    except (ValueError, OSError) as exc:
        print(f"✗ doctor broker 覆盖参数非法：{exc}", file=sys.stderr)
        return 2
    override = broker_cfg is not None
    if broker_cfg is None:
        broker_cfg = seat_cfg

    checks = []
    cloud = None
    if seat_cfg is None:
        # 批50 T2（D-4）：无本地身份 ⇒ 云端直判；本机无 `*-wake-cloud.json`
        # 时 cloud=None，identity/port 两行 100% 维持原 SKIP 语义。
        try:
            cloud = _cloud_identity(getattr(args, "cloud_seat_ref", None))
        except Exception as exc:  # noqa: BLE001 — 云端探测异常按 FAIL，绝不炸体检
            cloud = {"status": FAIL, "detail": f"云端直判异常（{type(exc).__name__}），未完成",
                     "port_status": FAIL, "port_detail": "云端直判异常，broker 状态未知"}
    if cloud is not None:
        checks.append(("identity", "身份与四源", cloud["status"], cloud["detail"]))
    elif seat_cfg is None:
        checks.append(("identity", "身份与四源", SKIP, "无 -c：跳过身份/端口体检"))
    elif override and _endpoint_key(seat_cfg) != _endpoint_key(broker_cfg):
        checks.append(("identity", "身份与四源", SKIP,
                       "已指定 broker 覆盖，跳过原席位四源"))
    else:
        checks.append(("identity", "身份与四源", *_check_identity(seat_cfg)))
    checks.append(("hook", "钩子与平台桥", *_check_hook(seat_cfg)))
    if broker_cfg is None and cloud is not None:
        checks.append(("port", "Broker 端口", cloud["port_status"], cloud["port_detail"]))
    elif broker_cfg is None:
        checks.append(("port", "Broker 端口", SKIP, "无 -c：broker 地址未知"))
    else:
        checks.append(("port", "Broker 端口", *_check_port(broker_cfg)))
    checks.append(("bundle", "Bundle 三副本", *_check_bundle()))
    checks.append(("wake", "唤醒队列与滞留", *_check_wake(seat_cfg)))
    cred_notes = _credentials_warn(time.monotonic() + min(CLOUD_DEADLINE_S, 2.0))
    if cred_notes:
        checks.append(("credentials", "插件凭据", WARN, "；".join(cred_notes)))
    prune_hint = _prune_hint()
    if prune_hint:
        checks.append(("prune", "过期席位提示", WARN, prune_hint))

    rows = []
    for item in checks:
        cid, name, status, detail = item[0], item[1], item[2], item[3]
        row = {"id": cid, "name": name, "status": status, "detail": detail}
        if len(item) > 4 and item[4]:
            row["code"] = item[4]
        if len(item) > 5 and item[5]:
            row.update(item[5])
        rows.append(row)
    counts = {k: sum(1 for r in rows if r["status"] == k)
              for k in (PASS, SKIP, WARN, FAIL)}
    failed = counts[FAIL] > 0
    if getattr(args, "json", False):
        print(json.dumps({"ok": not failed, "exit": 1 if failed else 0,
                          "checks": rows, "summary": counts},
                         ensure_ascii=False, indent=2))
    else:
        print("=== agentc doctor（只读体检）===")
        for r in rows:
            print(f"  [{r['status']}] {r['name']}：{r['detail']}")
        print(f"  ⇒ {PASS} {counts[PASS]} / {SKIP} {counts[SKIP]} / "
              f"{WARN} {counts[WARN]} / {FAIL} {counts[FAIL]}")
    return 1 if failed else 0

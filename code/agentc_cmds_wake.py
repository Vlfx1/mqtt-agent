"""`agentc wake`：ZCode 云端唤醒辅助命令（批46 T3 / 契约 B）。
子命令：setup / bind / unbind / status；云端配置 0600 原子写、绝不入仓；
本地桥在线优先走桥，桥不在时 `bind --offline` 可写盘；输出一律脱敏（只显 token_id）。
"""
from __future__ import annotations

import contextlib
import hashlib
import http.client
import json
import os
import re
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from common_config import _validate_agent_id, _validate_namespace
from agentc_wake_wait import register_wake_wait_subparser

CLOUD_FILE = "zcode-wake-cloud.json"
BRIDGE_FILE = "zcode-wake-bridge.json"
AGY_CLOUD_FILE = "antigravity-wake-cloud.json"
AGY_BRIDGE_FILE = "antigravity-wake-bridge.json"
GEMINI_CLOUD_FILE = "gemini-wake-cloud.json"
GEMINI_BRIDGE_FILE = "gemini-wake-bridge.json"
GEMINI_LEASE_FILE = "gemini-wake-lease.json"
_VALID_TARGETS = ("zcode", "antigravity", "gemini")
CLOUD_FILES = {"zcode": CLOUD_FILE, "antigravity": AGY_CLOUD_FILE,
               "gemini": GEMINI_CLOUD_FILE}
BRIDGE_FILES = {"zcode": BRIDGE_FILE, "antigravity": AGY_BRIDGE_FILE,
                "gemini": GEMINI_BRIDGE_FILE}
LEASE_FILES = {"zcode": "zcode-wake-lease.json",
               "antigravity": "antigravity-wake-lease.json",
               "gemini": GEMINI_LEASE_FILE}
_TOKEN_RE = re.compile(r"[0-9a-f]{64}\Z")
_MACHINE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_TOKENISH_RE = re.compile(r"[0-9a-fA-F]{64}")
_REDACT_KEYS = {"token", "cloud_token", "bridge_token", "authorization", "headers",
                "csrf_token", "csrftoken", "csrf"}
_REPLACE_DELAYS = (0.02, 0.04, 0.08)


def _err(message: str, rc: int = 2) -> int:
    print(f"✗ {message}", file=sys.stderr)
    return rc
def _home(override=None) -> Path:
    if override is not None:
        return Path(override)
    return Path(os.environ.get("USERPROFILE") or os.environ.get("HOME") or str(Path.home()))
def _target(args) -> str:
    raw = getattr(args, "target", None) or getattr(args, "wake_target", None) or "zcode"
    name = str(raw)
    if name not in _VALID_TARGETS:
        raise ValueError(f"未知 --target：{name!r}（可选：{', '.join(_VALID_TARGETS)}）")
    return name
def _state_dir(home=None, target: str = "zcode") -> Path:
    """状态目录：未显式传 home 时 antigravity/gemini 各读专属 *_WAKE_HOME（状态目录本身）。"""
    if target not in _VALID_TARGETS:
        raise ValueError(f"未知 --target：{target!r}（可选：{', '.join(_VALID_TARGETS)}）")
    if target in ("antigravity", "gemini") and home is None:
        env_key = "ANTIGRAVITY_WAKE_HOME" if target == "antigravity" else "GEMINI_WAKE_HOME"
        env_home = os.environ.get(env_key, "").strip()
        if env_home:
            return Path(env_home)
    return _home(home) / ".mqtt-agent"
def cloud_config_path(home=None, target: str = "zcode") -> Path:
    if target not in CLOUD_FILES:
        raise ValueError(f"未知 --target：{target!r}（可选：{', '.join(_VALID_TARGETS)}）")
    return _state_dir(home, target) / CLOUD_FILES[target]
def bridge_file_path(home=None, target: str = "zcode") -> Path:
    if target not in BRIDGE_FILES:
        raise ValueError(f"未知 --target：{target!r}（可选：{', '.join(_VALID_TARGETS)}）")
    return _state_dir(home, target) / BRIDGE_FILES[target]
def token_id(token: str) -> str:
    return hashlib.sha256(str(token).encode("utf-8")).hexdigest()[:8]
def _redact_secrets(text, secrets):
    out = _TOKENISH_RE.sub("[REDACTED]", text)
    for secret in secrets or ():
        if isinstance(secret, str) and len(secret) >= 4:
            out = out.replace(secret, "[REDACTED]")
    return out
def _redact(obj, secrets=()):
    """递归脱敏：敏感键整体遮蔽，任意 64hex 串与显式秘密原值替换为 [REDACTED]。"""
    if isinstance(obj, dict):
        return {k: ("[REDACTED]" if str(k).lower() in _REDACT_KEYS
                    else _redact(v, secrets)) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_redact(x, secrets) for x in obj]
    return _redact_secrets(obj, secrets) if isinstance(obj, str) else obj
_NS_SEG_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}\Z")
def validate_ns(ns) -> str:
    """与 wake_core.validateNs 同规则的全量 namespace 校验（零 token）。"""
    hint = "请按 NS_SEG_RE 重命名（小写字母/数字开头、仅 a-z0-9._-、≤8 段/128B、首段禁纯数字）"
    if not isinstance(ns, str) or not ns or len(ns) > 128 or len(ns.encode("utf-8")) > 128:
        raise ValueError(f"namespace 非法：{ns!r}；{hint}")
    if any(ch in ns for ch in "@:%$+#") or any(ch.isupper() for ch in ns) or any(ch.isspace() for ch in ns):
        raise ValueError(f"namespace 非法：{ns!r}；{hint}")
    segs = ns.split("/")
    if (not (1 <= len(segs) <= 8)
            or any(seg in (".", "..") or not _NS_SEG_RE.fullmatch(seg) for seg in segs)
            or re.fullmatch(r"[0-9]+", segs[0])):
        raise ValueError(f"namespace 非法：{ns!r}；{hint}")
    return ns
def _cfg_err(msg, path=None):
    return f"{msg}（配置：{path}；请恢复 {path}.v1.bak 或修复配置）" if path is not None else msg
def _validate_wake_config(obj, path=None):
    """v2 双读/损坏 fail-closed：schema 仅 1/2/缺，seats 必须对象且键全量 validate_ns。"""
    if not isinstance(obj, dict):
        return _cfg_err("配置不是 JSON 对象", path)
    ver = obj.get("config_schema_version")
    if ver is not None and (isinstance(ver, bool) or not isinstance(ver, int) or ver not in (1, 2)):
        return _cfg_err(f"配置 config_schema_version 非法（仅接受 1/2）：{ver!r}", path)
    seats = obj.get("seats")
    if seats is not None and not isinstance(seats, dict):
        return _cfg_err("配置 seats 损坏（须为对象）", path)
    for key, entry in (seats or {}).items():
        try:
            _parse_seat(key)
        except ValueError as exc:
            return _cfg_err(f"席位/namespace 非法：{exc}", path)
        if not isinstance(entry, dict):
            return _cfg_err(f"席位配置损坏：{key!r}（须为对象）", path)
    if obj.get("seat") not in (None, ""):
        try:
            _parse_seat(obj.get("seat"))
        except ValueError as exc:
            return _cfg_err(f"seat/namespace 非法：{exc}", path)
    return None
def _read_cfg_for_write(path: Path):
    """返回 (cfg, raw_bytes, error, needs_backup)；missing => ({}, None, None, False)。"""
    if not path.exists():
        return {}, None, None, False
    try:
        raw = path.read_bytes()
        obj = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        return None, None, f"现有配置损坏（拒绝覆盖）：{path}", False
    err = _validate_wake_config(obj, path)
    if err:
        return None, None, err, False
    ver = obj.get("config_schema_version")
    return obj, raw, None, ver is None or (isinstance(ver, int) and not isinstance(ver, bool) and ver == 1)
def _write_v1_backup(path: Path, raw: bytes) -> None:
    backup = Path(str(path) + ".v1.bak")
    if backup.exists():
        return
    backup.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(str(backup), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(raw); fh.flush(); os.fsync(fh.fileno())
        with contextlib.suppress(OSError):
            os.chmod(backup, 0o600)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(str(backup))
        raise
def _stamp_v2(cfg: dict) -> dict:
    out = dict(cfg)
    out["version"] = 1
    out["config_schema_version"] = 2
    if not out.get("migrated_at"):
        out["migrated_at"] = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
    return out
def _commit_cfg(path: Path, cfg: dict, raw, needs_backup: bool) -> None:
    if needs_backup and raw is not None:
        _write_v1_backup(path, raw)
    _atomic_write_json(path, _stamp_v2(cfg))


def _load_json(path: Path):
    """返回 (obj, state)：state ∈ missing|ok|corrupt。"""
    if not path.exists():
        return None, "missing"
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None, "corrupt"
    return (obj, "ok") if isinstance(obj, dict) else (None, "corrupt")
def _atomic_write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        os.chmod(path.parent, 0o700)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(obj, ensure_ascii=False, indent=2) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        for delay in _REPLACE_DELAYS:
            try:
                os.replace(tmp, path)
                break
            except PermissionError:
                time.sleep(delay)
        else:
            os.replace(tmp, path)
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)
    finally:
        if os.path.exists(tmp):
            with contextlib.suppress(OSError):
                os.unlink(tmp)
def _validate_url(raw) -> str:
    url = str(raw or "").strip()
    parsed = urlparse(url)
    if (not url or any(ch.isspace() for ch in url) or "?" in url or "#" in url
            or parsed.scheme not in ("http", "https") or not parsed.netloc):
        raise ValueError("--url 须为 http(s)://<host>[/<base>]（禁空白/查询串/片段）")
    return url.rstrip("/")
def _url_warning(url: str) -> str:
    parsed = urlparse(str(url or ""))
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "http" and host not in ("localhost", "127.0.0.1", "::1"):
        return "⚠ 非回环 http:// 将明文传输机器 Token，请改用 https://"
    return ""
def _pid_alive(pid) -> bool:
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if os.name == "nt":
        try:
            import ctypes
            from ctypes import wintypes
            kernel = ctypes.windll.kernel32
            handle = kernel.OpenProcess(0x1000, False, int(pid))
            if not handle:
                return False
            try:
                code = wintypes.DWORD()
                if not kernel.GetExitCodeProcess(handle, ctypes.byref(code)):
                    return False
                return code.value == 259
            finally:
                kernel.CloseHandle(handle)
        except Exception:
            return False
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True
def _parse_seat(raw) -> str:
    aid, at, ns = str(raw or "").strip().partition("@")
    if not at or not aid or not ns:
        raise ValueError("席位须为 <id>@<ns>")
    _validate_agent_id(aid)
    validate_ns(ns)
    return f"{aid}@{ns}"
def _read_bridge(path: Path):
    obj, state = _load_json(path)
    if state != "ok":
        return None
    port, token, pid = obj.get("port"), obj.get("token"), obj.get("pid")
    if not isinstance(port, int) or isinstance(port, bool) or not 0 < port < 65536:
        return None
    if not isinstance(token, str) or not token:
        return None
    if not _pid_alive(pid):
        return None
    return {"port": port, "token": token, "pid": pid}
class _BridgeDown(Exception):
    pass
def _bridge_call(bridge: dict, method: str, path: str, payload=None, timeout: float = 5.0):
    """调 127.0.0.1 本地桥（不走系统代理）；返回 (http_status, json_obj)。"""
    conn = http.client.HTTPConnection("127.0.0.1", int(bridge["port"]), timeout=timeout)
    try:
        body, headers = None, {"Authorization": f"Bearer {bridge['token']}"}
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        raw, status = resp.read(2 * 1024 * 1024), int(resp.status)
    except (OSError, http.client.HTTPException) as exc:
        raise _BridgeDown(str(exc)) from exc
    finally:
        with contextlib.suppress(OSError):
            conn.close()
    try:
        data = json.loads(raw.decode("utf-8")) if raw else {}
    except (UnicodeDecodeError, ValueError):
        data = {"raw": raw.decode("utf-8", "replace")[:300]}
    return status, data
def _try_bridge(bridge, method: str, path: str, payload=None):
    if bridge is None:
        return None
    try:
        return _bridge_call(bridge, method, path, payload)
    except _BridgeDown:
        return None
def _agy_env_credentials(env=None):
    """从环境读取 Antigravity 凭据（两者齐全才返回 payload，否则 None）。"""
    env = os.environ if env is None else env
    ls_addr = str(env.get("ANTIGRAVITY_LS_ADDRESS") or "").strip()
    csrf = str(env.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
    exe = str(env.get("ANTIGRAVITY_AGENTAPI_EXE") or "").strip()
    if not (ls_addr and csrf):
        return None
    payload = {"lsAddress": ls_addr, "csrfToken": csrf, "source": "sync"}
    if exe:
        payload["agentapiExe"] = exe
    return payload
def _auto_sync_agy_credentials(bpath: Path, target: str, env=None) -> None:
    """批60 R-2c：Antigravity setup/bind 时若 env 凭据齐全，自动同步到本地桥。
    失败不阻断主流程，但输出清晰警告（绝不回显 csrf）。"""
    if target != "antigravity":
        return
    cfg_path = bpath.parent / AGY_CLOUD_FILE
    if cfg_path.exists():
        _cfg, _raw, _bad, _need = _read_cfg_for_write(cfg_path)
        if _bad:
            print(f"⚠ Antigravity 配置校验失败，跳过凭据自动同步：{_bad}", file=sys.stderr)
            return
    payload = _agy_env_credentials(env)
    if payload is None:
        return
    csrf = payload["csrfToken"]
    bridge = _read_bridge(bpath)
    if bridge is None:
        print("⚠ 检测到 Antigravity env 凭据，但本地桥未运行，未能自动同步；"
              "桥启动后请执行 `agentc wake agy-sync`", file=sys.stderr)
        return
    try:
        status, data = _bridge_call(bridge, "POST", "/cloud/credentials", payload)
    except _BridgeDown as exc:
        print("⚠ Antigravity 凭据自动同步失败（本地桥不可达）："
              + _redact(str(exc), (csrf,)) + "；请稍后执行 `agentc wake agy-sync`",
              file=sys.stderr)
        return
    safe = _redact(data, (csrf,))
    if status == 200 and isinstance(safe, dict) and safe.get("ok") is True:
        print(f"✓ 已自动同步 Antigravity env 凭据"
              f"（ready={bool(safe.get('credentialsReady'))}）")
        return
    print(f"⚠ Antigravity 凭据自动同步失败（HTTP {status}）："
          + json.dumps(safe, ensure_ascii=False)
          + "；可稍后重试 `agentc wake agy-sync`", file=sys.stderr)
def _silent_sync_agy_credentials(home=None, bridge_file=None, bpath=None, env=None,
                                 timeout: float = 0.15) -> bool:
    """D-5=B：env 凭据齐全且本地桥存在时静默同步（≤150ms、零输出、零落盘、零泄露）。"""
    payload = _agy_env_credentials(env)
    if payload is None:
        return False
    bf = bridge_file or bpath
    target_path = Path(bf) if bf else bridge_file_path(home, "antigravity")
    if not target_path.exists():
        return False
    bridge = _read_bridge(target_path)
    if bridge is None:
        return False
    try:
        status, data = _bridge_call(bridge, "POST", "/cloud/credentials", payload,
                                    timeout=min(0.15, max(0.01, float(timeout))))
    except Exception:  # noqa: BLE001 — 静默失败不阻断调用方
        return False
    return bool(status == 200 and isinstance(data, dict) and data.get("ok") is True)
def _read_stdin_token(stdin=None) -> str:
    src = stdin if stdin is not None else sys.stdin
    buf = getattr(src, "buffer", None)
    raw = buf.readline() if buf is not None else src.readline()
    return (raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)).strip()
def _pick_token(args, old: dict, stdin):
    use_stdin, raw = bool(getattr(args, "token_stdin", False)), getattr(args, "token", None)
    if use_stdin and raw is not None:
        return None, _err("--token-stdin 与 --token 互斥")
    if use_stdin:
        token = _read_stdin_token(stdin)
    elif raw is not None:
        token = str(raw).strip()
        print("提示：--token 会留在 shell 历史；下次建议用 --token-stdin", file=sys.stderr)
    else:
        token = str(old.get("token") or "")
    if not _TOKEN_RE.fullmatch(token):
        return None, _err("Token 非法或缺失：须为 64 位小写 hex（值已隐藏；可用 --token-stdin）")
    return token, 0
def _precheck_zcode_config(zpath: Path):
    """写云配置前先预检 ZCode 配置可解析且关键层为对象，避免半成功脏写。"""
    zobj, zstate = _load_json(zpath)
    if zstate == "corrupt":
        return f"ZCode 配置损坏（拒绝覆盖）：{zpath}"
    if zstate == "ok":
        mcp = zobj.get("mcp")
        if mcp is not None and not isinstance(mcp, dict):
            return f"ZCode 配置 mcp 非对象（拒绝覆盖）：{zpath}"
        servers = mcp.get("servers") if isinstance(mcp, dict) else None
        if servers is not None and not isinstance(servers, dict):
            return f"ZCode 配置 mcp.servers 非对象（拒绝覆盖）：{zpath}"
        entry = servers.get("mqtt-agent") if isinstance(servers, dict) else None
        if entry is not None and not isinstance(entry, dict):
            return f"ZCode 配置 mcp.servers.mqtt-agent 非对象（拒绝覆盖）：{zpath}"
        headers = entry.get("headers") if isinstance(entry, dict) else None
        if headers is not None and not isinstance(headers, dict):
            return f"ZCode 配置 headers 非对象（拒绝覆盖）：{zpath}"
    return None
def _sync_zcode_mcp(zpath: Path, *, url: str, token: str, machine: str) -> int:
    zobj, zstate = _load_json(zpath)
    if zstate == "corrupt":
        return _err(f"ZCode 配置损坏（拒绝覆盖）：{zpath}", 1)
    zobj = dict(zobj) if isinstance(zobj, dict) else {}
    mcp = dict(zobj["mcp"]) if isinstance(zobj.get("mcp"), dict) else {}
    servers = dict(mcp["servers"]) if isinstance(mcp.get("servers"), dict) else {}
    entry = dict(servers["mqtt-agent"]) if isinstance(servers.get("mqtt-agent"), dict) else {}
    headers = dict(entry["headers"]) if isinstance(entry.get("headers"), dict) else {}
    headers["Authorization"] = f"Bearer {token}"
    if machine:
        headers["X-MCP-Machine"] = machine
    entry.update({"type": "http", "url": f"{url}/mcp", "headers": headers})
    entry.setdefault("timeoutMs", 60000)
    servers["mqtt-agent"], mcp["servers"], zobj["mcp"] = entry, servers, mcp
    try:
        _atomic_write_json(zpath, zobj)
    except OSError as exc:
        return _err(f"ZCode 配置写盘失败：{type(exc).__name__}: {exc}", 1)
    print(f"✓ 已同步 ZCode MCP 配置 {zpath}：mcp.servers.mqtt-agent → {url}/mcp（其他键保留）")
    return 0
def cmd_wake_setup(args, *, home=None, bridge_file=None, zcode_config=None, stdin=None) -> int:
    try:
        url = _validate_url(getattr(args, "url", None))
    except ValueError as exc:
        return _err(f"非法 --url：{exc}")
    warning = _url_warning(url)
    if warning:
        print(warning, file=sys.stderr)
    try:
        target = _target(args)
    except ValueError as exc:
        return _err(str(exc))
    sync_mcp = bool(getattr(args, "sync_zcode_mcp", False))
    zpath = None
    if sync_mcp:
        if target != "zcode":
            return _err("--sync-zcode-mcp 仅适用于 --target zcode")
        explicit = getattr(args, "zcode_config", None) or zcode_config
        zpath = Path(explicit) if explicit else _home(home) / ".zcode" / "cli" / "config.json"
        problem = _precheck_zcode_config(zpath)
        if problem:
            return _err(problem, 1)
    cfg_path = cloud_config_path(home, target)
    old, old_raw, cfg_bad, needs_backup = _read_cfg_for_write(cfg_path)
    if cfg_bad:
        return _err(cfg_bad, 1)
    token, rc = _pick_token(args, old, stdin)
    if rc:
        return rc
    machine = (str(args.machine).strip() if getattr(args, "machine", None) is not None
               else str(old.get("machine") or ""))
    if target == "gemini" and not machine:
        machine = "gemini-desktop"
    if machine and not _MACHINE_RE.fullmatch(machine):
        return _err("--machine 须匹配 [A-Za-z0-9][A-Za-z0-9._-]{0,63}")
    seats = dict(old["seats"]) if isinstance(old.get("seats"), dict) else {}
    seat = ""
    if target == "gemini":
        raw_seat = getattr(args, "seat", None)
        try:
            if raw_seat is not None and str(raw_seat).strip():
                seat = _parse_seat(raw_seat)
            else:
                old_seat = str(old.get("seat") or "").strip()
                seat = _parse_seat(old_seat) if old_seat else (next(iter(seats), "") or "")
        except ValueError as exc:
            return _err(f"非法 --seat：{exc}")
        if seat:
            seats[seat] = seats.get(seat) if isinstance(seats.get(seat), dict) else {}
    cfg = dict(old)
    cfg.update({"version": 1, "url": url, "token": token, "machine": machine, "seats": seats})
    if target == "gemini":
        cfg["seat"] = seat
        for k, dv in (("geminiExe", ""), ("chatTitle", ""),
                      ("fallbackToCurrentChat", False), ("strictBackground", False),
                      ("waitIdle", True), ("waitIdleTimeoutS", 180)):
            cfg.setdefault(k, dv)
    try:
        _commit_cfg(cfg_path, cfg, old_raw, needs_backup)
    except OSError as exc:
        return _err(f"云端配置写盘失败：{type(exc).__name__}: {_redact_secrets(str(exc), (token,))}", 1)
    print(f"✓ 已写入 {cfg_path}（token_id={token_id(token)}，0600 原子写）")
    if zpath is not None:
        if _sync_zcode_mcp(zpath, url=url, token=token, machine=machine):
            return 1
    if target == "gemini":
        print("提示：Gemini 席位/会话由 gemini-wake-cloud.json 的 seat/chatTitle 配置；"
              "配置请勿放 OneDrive/同步盘。")
    else:
        print("提示：Token 轮换后需同步更新 ZCode MCP 配置与 zcode-wake-cloud.json 两处；"
              "配置请勿放 OneDrive/同步盘。")
    bpath = Path(bridge_file) if bridge_file else bridge_file_path(home, target)
    resp = _try_bridge(_read_bridge(bpath), "POST", "/cloud/config",
                       {"url": url, "token": token, "machine": machine})
    if resp is None:
        print("（本地桥未运行，已写盘；桥启动后读取新配置）")
        if target == "antigravity" and _agy_env_credentials() is not None:
            print("⚠ 检测到 Antigravity env 凭据，但本地桥未运行；"
                  "桥启动后请执行 `agentc wake agy-sync`", file=sys.stderr)
        return 0
    status, data = resp
    if status != 200:
        return _err(f"本地桥热重载失败（HTTP {status}）："
                    + json.dumps(_redact(data), ensure_ascii=False), 1)
    print("✓ 已通知本地桥热重载（POST /cloud/config）")
    _auto_sync_agy_credentials(bpath, target)
    return 0
def cmd_wake_bind(args, *, home=None, bridge_file=None) -> int:
    try:
        target = _target(args)
    except ValueError as exc:
        return _err(str(exc))
    if target == "gemini":
        return _err("Gemini 桌面端无宿主 sessionId，不支持 bind/unbind 会话绑定；请在 "
                    "gemini-wake-cloud.json 配置 seat / chatTitle 字段（或用 "
                    "agentc wake setup --target gemini --seat <id>@<ns>）")
    try:
        seat = _parse_seat(getattr(args, "seat", None))
    except ValueError as exc:
        return _err(f"非法席位：{exc}")
    session = getattr(args, "session", None)
    if session is None:
        if target == "antigravity":
            session = os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
        else:
            session = os.environ.get("ZCODE_SESSION_ID")
    session = str(session or "").strip()
    if not session or any(ch.isspace() for ch in session):
        env_name = ("ANTIGRAVITY_CONVERSATION_ID" if target == "antigravity"
                    else "ZCODE_SESSION_ID")
        return _err(f"缺少或非法 session：请用 --session 或设置 {env_name}")
    wait_idle = not bool(getattr(args, "no_wait_idle", False))
    payload = {"seat": seat, "sessionId": session, "waitIdle": wait_idle,
               "force": bool(getattr(args, "force", False)), "waitIdleTimeoutS": 300}
    bpath = Path(bridge_file) if bridge_file else bridge_file_path(home, target)
    resp = _try_bridge(_read_bridge(bpath), "POST", "/cloud/bind", payload)
    if resp is not None:
        status, data = resp
        if status == 200:
            print(f"✓ 已绑定 {seat} → {session}（本地桥已同步云端租约）")
            _auto_sync_agy_credentials(bpath, target)
            return 0
        code = "绑定冲突（HTTP 409）" if status == 409 else f"绑定失败（HTTP {status}）"
        return _err(code + "：" + json.dumps(_redact(data), ensure_ascii=False), 1)
    if not getattr(args, "offline", False):
        return _err("本地桥未运行或不可达；确认直接写盘请加 --offline", 1)
    cfg_path = cloud_config_path(home, target)
    if not cfg_path.exists():
        return _err(f"无法离线写盘（missing）：{cfg_path}；请先 agentc wake setup", 1)
    cfg, old_raw, cfg_bad, needs_backup = _read_cfg_for_write(cfg_path)
    if cfg_bad:
        return _err(cfg_bad, 1)
    seats = dict(cfg["seats"]) if isinstance(cfg.get("seats"), dict) else {}
    entry = seats.get(seat) if isinstance(seats.get(seat), dict) else {}
    entry = dict(entry)
    if target == "antigravity":
        entry.update({"conversationId": session, "waitIdle": wait_idle, "waitIdleTimeoutS": 300})
    else:
        entry.update({"sessionId": session, "waitIdle": wait_idle, "waitIdleTimeoutS": 300})
    seats[seat] = entry
    cfg.update({"seats": seats, "version": cfg.get("version", 1)})
    try:
        _commit_cfg(cfg_path, cfg, old_raw, needs_backup)
    except OSError as exc:
        return _err(f"写盘失败：{type(exc).__name__}: {exc}", 1)
    print(f"✓ 已离线写入 {cfg_path}：{seat} → {session}（本地桥启动后生效）")
    _auto_sync_agy_credentials(bpath, target)
    return 0
def cmd_wake_unbind(args, *, home=None, bridge_file=None) -> int:
    try:
        target = _target(args)
    except ValueError as exc:
        return _err(str(exc))
    if target == "gemini":
        return _err("Gemini 桌面端无宿主 sessionId，不支持 bind/unbind 会话解绑；请在 "
                    "gemini-wake-cloud.json 配置 seat / chatTitle 字段（或用 "
                    "agentc wake setup --target gemini --seat <id>@<ns>）")
    try:
        seat = _parse_seat(getattr(args, "seat", None))
    except ValueError as exc:
        return _err(f"非法席位：{exc}")
    bpath = Path(bridge_file) if bridge_file else bridge_file_path(home, target)
    resp = _try_bridge(_read_bridge(bpath), "POST", "/cloud/unbind", {"seat": seat})
    if resp is not None:
        status, data = resp
        if status == 200:
            print(f"✓ 已解绑 {seat}")
            return 0
        return _err(f"解绑失败（HTTP {status}）："
                    + json.dumps(_redact(data), ensure_ascii=False), 1)
    if not getattr(args, "offline", False):
        return _err("本地桥未运行或不可达；确认直接写盘请加 --offline", 1)
    cfg_path = cloud_config_path(home, target)
    if not cfg_path.exists():
        return _err(f"无法离线写盘（missing）：{cfg_path}", 1)
    cfg, old_raw, cfg_bad, needs_backup = _read_cfg_for_write(cfg_path)
    if cfg_bad:
        return _err(cfg_bad, 1)
    seats = cfg.get("seats")
    if isinstance(seats, dict) and seat in seats:
        del seats[seat]
        cfg["seats"] = seats
        try:
            _commit_cfg(cfg_path, cfg, old_raw, needs_backup)
        except OSError as exc:
            return _err(f"写盘失败：{type(exc).__name__}: {exc}", 1)
        if not seats:
            with contextlib.suppress(OSError):
                (cfg_path.parent / LEASE_FILES[target]).unlink()
        print(f"✓ 已离线移除 {seat}（{cfg_path}）")
        return 0
    print(f"（未绑定：{seat}）")
    return 0
def cmd_wake_agy_sync(args, *, home=None, bridge_file=None, env=None) -> int:
    env = os.environ if env is None else env
    ls_addr = str(env.get("ANTIGRAVITY_LS_ADDRESS") or "").strip()
    csrf = str(env.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
    exe = str(env.get("ANTIGRAVITY_AGENTAPI_EXE") or "").strip()
    missing = [name for name, val in (("ANTIGRAVITY_LS_ADDRESS", ls_addr),
                                      ("ANTIGRAVITY_CSRF_TOKEN", csrf)) if not val]
    if missing:
        return _err("缺少环境变量：" + ", ".join(missing))
    payload = {"lsAddress": ls_addr, "csrfToken": csrf, "source": "sync"}
    if exe:
        payload["agentapiExe"] = exe
    bpath = Path(bridge_file) if bridge_file else bridge_file_path(home, "antigravity")
    bridge = _read_bridge(bpath)
    if bridge is None:
        return _err("Antigravity 本地桥未运行或不可达")
    try:
        status, data = _bridge_call(bridge, "POST", "/cloud/credentials", payload)
    except _BridgeDown as exc:
        return _err("Antigravity 本地桥不可达：" + _redact(str(exc), (csrf,)))
    safe = _redact(data, (csrf,))
    if status != 200 or not isinstance(safe, dict) or safe.get("ok") is not True:
        return _err(f"凭据同步失败（HTTP {status}）："
                    + json.dumps(safe, ensure_ascii=False), 1)
    print(f"✓ 已同步 Antigravity 凭据（source={safe.get('credentialsSource') or 'sync'}，"
          f"ready={bool(safe.get('credentialsReady'))}）")
    return 0
def add_wake_parser(p) -> None:
    """向 `agentc wake` 子解析器挂 setup/bind/unbind/status/agy-sync。"""
    p.allow_abbrev = False
    p.add_argument("--target", dest="wake_target", choices=_VALID_TARGETS,
                   default=None, help="目标插件（默认 zcode）")
    wsub = p.add_subparsers(dest="wake_cmd", required=True)
    def _add_target(sp):
        sp.add_argument("--target", choices=_VALID_TARGETS, default=None,
                        help="目标插件（默认 zcode）")
    sp = wsub.add_parser("setup", help="写入云端唤醒配置（0600 原子写）")
    sp.add_argument("--url", required=True, help="云端基地址（如 https://host/mqtt-agent）")
    grp = sp.add_mutually_exclusive_group()
    grp.add_argument("--token-stdin", action="store_true", help="从 stdin 读 64hex 机器 Token（推荐）")
    grp.add_argument("--token", default=None, help="64hex 机器 Token（建议用 --token-stdin）")
    sp.add_argument("--machine", default=None, help="机器名（[A-Za-z0-9][A-Za-z0-9._-]{0,63}）")
    sp.add_argument("--seat", default=None, help="目标席位 <id>@<ns>（仅 --target gemini 使用）")
    sp.add_argument("--sync-zcode-mcp", action="store_true", help="同步 ZCode MCP 配置")
    sp.add_argument("--zcode-config", default=None, help="覆盖 ZCode 配置路径")
    _add_target(sp)
    sp.set_defaults(func=cmd_wake_setup)
    for name, fn, text in (("bind", cmd_wake_bind, "绑定席位到当前 ZCode 会话"),
                           ("unbind", cmd_wake_unbind, "解除席位绑定")):
        sp = wsub.add_parser(name, help=text)
        sp.add_argument("seat", help="<id>@<ns>")
        if name == "bind":
            sp.add_argument("--session", default=None, help="ZCode sessionId（缺省读 ZCODE_SESSION_ID）")
            sp.add_argument("--force", action="store_true", help="强制接管冲突租约")
            sp.add_argument("--no-wait-idle", action="store_true", help="不等空闲直接投递")
        sp.add_argument("--offline", action="store_true", help="本地桥不在时直接写盘")
        _add_target(sp)
        sp.set_defaults(func=fn)
    sp = wsub.add_parser("status", help="查询本地桥云端状态（脱敏，只显 token_id）")
    sp.add_argument("--json", action="store_true", dest="as_json", help="输出 JSON")
    _add_target(sp)
    sp.set_defaults(func=cmd_wake_status)
    sp = wsub.add_parser("agy-sync", help="把当前 env 的 Antigravity 凭据同步到本地桥（仅内存）")
    sp.set_defaults(func=cmd_wake_agy_sync)
    register_wake_wait_subparser(wsub)


# 批68 T1：状态命令拆至 agentc_wake_status.py，此处 re-export 保 `agentc.py` 零改动。
from agentc_wake_status import cmd_wake_status  # noqa: E402,F401

"""AstrBot 云端唤醒客户端 —— 配置/持久化/HTTP1.1/SSE 传输层（批49 T3）。

纯 Python stdlib asyncio；不 import astrbot；支持同目录按路径 importlib 加载。
安全口径：HTTPS 默认 CERT_REQUIRED + check_hostname=True（自签 CA 仅经 ca_cert 显式信任）、
禁跟随 3xx、直连不走代理、拒 URL userinfo、chunked/Content-Length/EOF 定界、2 MiB 上限。
"""
from __future__ import annotations

import asyncio, contextlib, hashlib, importlib.util, json, logging, os, re, ssl, sys, tempfile, time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

MODES = ("cloud", "off")
LEASE_RE = re.compile(r"^[0-9a-f]{32}$")
TOKEN_RE = re.compile(r"^[0-9a-f]{64}$")
TOKEN_ID_RE = re.compile(r"^[0-9a-f]{8}$")
AGENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_NS_SEG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}$")
_INSTANCE_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,62}$")
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]")
MAX_JSON = 2 * 1024 * 1024
MAX_HEADER = 64 * 1024
MAX_HEADER_LINE = 64 * 1024
MAX_LINE = MAX_JSON + 64 * 1024
MAX_SSE_LINE = MAX_LINE
SSE_WARN_LINE = 64 * 1024
_EVENT_ID_RE = re.compile(r'^\s*\{\s*(?:"v"\s*:\s*\d+\s*,\s*)?"event_id"\s*:\s*"([0-9a-f]{8}-\d+)"')
DEFAULT_REQUEST_TIMEOUT = 10.0
DEFAULT_SSE_IDLE = 45.0
CLOUD_DEFAULTS = {
    "requestTimeoutMs": 10000, "sseIdleTimeoutMs": 45000,
    "reconnectBaseMs": 1000, "reconnectMaxMs": 30000, "reconnectJitter": 0.2,
    "heartbeatFallbackMs": 30000, "backlogLimit": 50,
    "conflictProbeIntervalMs": 60000, "retryBaseMs": 1000, "retryMaxMs": 60000,
}
_ENV_MAP = (("ASTRBOT_WAKE_MODE", "mode"), ("ASTRBOT_WAKE_URL", "url"),
            ("ASTRBOT_WAKE_TOKEN", "token"), ("ASTRBOT_WAKE_CA_CERT", "ca_cert"),
            ("ASTRBOT_WAKE_MACHINE", "machine"))


class ConfigError(Exception):
    def __init__(self, code, message=None):
        super().__init__(message or code)
        self.code = code


class HttpError(Exception): pass


class SseStatusError(Exception):
    def __init__(self, status, text="", headers=None):
        super().__init__(f"http_{status}")
        self.status = status
        self.text = text
        self.headers = headers or {}


def default_home(env=None):
    env = os.environ if env is None else env
    home = str(env.get("MQTT_AGENT_HOME") or "").strip()
    return Path(home).expanduser() if home else Path.home() / ".mqtt-agent"


def cloud_config_path(home=None, env=None):
    env = os.environ if env is None else env
    explicit = str(env.get("ASTRBOT_WAKE_CLOUD_CONFIG") or "").strip()
    if explicit:
        return Path(explicit).expanduser()
    return (Path(home) if home else default_home(env)) / "astrbot-wake-cloud.json"


def lease_path_for(home=None, env=None):
    return (Path(home) if home else default_home(env)) / "astrbot-wake-lease.json"


def mask_umo(umo):
    parts = str(umo or "").split(":", 2)
    if len(parts) == 3 and parts[2]:
        sid = parts[2]
        parts[2] = (sid[:2] + "…" + sid[-2:]) if len(sid) > 6 else "…"
    return ":".join(parts)


def valid_agent_id(value):
    return isinstance(value, str) and bool(AGENT_ID_RE.fullmatch(value))


def valid_namespace(ns):
    if not isinstance(ns, str) or not ns or _CTRL_RE.search(ns):
        return False
    if any(ch in ns for ch in "+#") or any(ch.isspace() for ch in ns):
        return False
    if ns.startswith("/") or ns.endswith("/") or "//" in ns:
        return False
    return not any(seg in (".", "..") for seg in ns.split("/"))


def validate_ns_strict(ns):
    if not isinstance(ns, str) or not ns or len(ns.encode("utf-8")) > 128:
        return False
    if any(ch in ns for ch in "@:%$+#") or re.search(r"[A-Z\s]", ns):
        return False
    segs = ns.split("/")
    if not segs or len(segs) > 8:
        return False
    if any(not _NS_SEG_RE.fullmatch(seg) or seg in (".", "..") for seg in segs):
        return False
    return not segs[0].isdigit()


def parse_seat_key(key):
    if not isinstance(key, str) or "@" not in key:
        return None
    aid, ns = key.split("@", 1)
    if not valid_agent_id(aid) or not valid_namespace(ns):
        return None
    return f"{aid}@{ns}"


def validate_url(raw):
    if not isinstance(raw, str) or not raw.strip() or _CTRL_RE.search(raw):
        return None
    text = raw.strip()
    if any(ch.isspace() for ch in text):
        return None
    try:
        parsed = urlsplit(text)
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme not in ("http", "https") or not parsed.netloc or not parsed.hostname:
        return None
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        return None
    if parsed.query or parsed.fragment:
        return None
    if port is not None and not (0 < port < 65536):
        return None
    path = (parsed.path or "").rstrip("/")
    return f"{parsed.scheme}://{parsed.netloc}{path}"


def is_loopback_host(hostname):
    host = str(hostname or "").lower().strip("[]")
    return host in ("localhost", "127.0.0.1", "::1")


def url_warnings(url):
    try:
        parsed = urlsplit(url)
        return ["insecure_http_url"] if parsed.scheme == "http" and not is_loopback_host(parsed.hostname) else []
    except Exception:
        return []


def token_id(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:8] if isinstance(token, str) and TOKEN_RE.fullmatch(token) else None


def redact_secrets(text, secrets):
    out = str(text)
    for token in sorted((s for s in secrets if isinstance(s, str) and len(s) >= 4), key=len, reverse=True):
        out = out.replace(token, "[REDACTED]")
    return out


def atomic_write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        os.chmod(path.parent, 0o700)
    fd, tmp = tempfile.mkstemp(prefix=".astrbot-wake-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, separators=(",", ":"))
            fh.flush()
            os.fsync(fh.fileno())
        with contextlib.suppress(OSError):
            os.chmod(tmp, 0o600)
        os.replace(tmp, path)
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)
    finally:
        with contextlib.suppress(OSError):
            os.unlink(tmp)


def pid_alive(pid):
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes
        SYNCHRONIZE, WAIT_TIMEOUT = 0x00100000, 0x00000102
        k32 = ctypes.windll.kernel32
        k32.OpenProcess.restype = ctypes.c_void_p
        k32.WaitForSingleObject.argtypes = (ctypes.c_void_p, ctypes.c_uint32)
        k32.CloseHandle.argtypes = (ctypes.c_void_p,)
        handle = k32.OpenProcess(SYNCHRONIZE, False, pid)
        if not handle:
            return False
        try:
            return k32.WaitForSingleObject(handle, 0) == WAIT_TIMEOUT
        finally:
            k32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def load_lease_record(path):
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict) or raw.get("v") != 1:
        return None
    lid, url, tid, pid = raw.get("lease_id"), raw.get("url"), raw.get("token_id"), raw.get("pid")
    if not isinstance(lid, str) or not LEASE_RE.fullmatch(lid):
        return None
    if not isinstance(url, str) or not url:
        return None
    if not isinstance(tid, str) or not TOKEN_ID_RE.fullmatch(tid):
        return None
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return None
    return {"v": 1, "lease_id": lid, "url": url, "token_id": tid, "pid": pid,
            "updated_at": raw.get("updated_at") if isinstance(raw.get("updated_at"), str) else ""}


def clear_lease_record(path, expected=None):
    path = Path(path)
    try:
        if expected is not None:
            rec = load_lease_record(path)
            if rec and rec.get("lease_id") != expected:
                return False
        path.unlink()
        return True
    except OSError:
        return False


def _mode_from(env, raw):
    env_mode = str(env.get("ASTRBOT_WAKE_MODE") or "").strip()
    if env_mode in MODES:
        return env_mode
    if not isinstance(raw, dict):
        return "off"
    mode = raw.get("mode")
    if mode in MODES:
        return mode
    return "cloud" if mode is None and raw.get("url") and raw.get("token") else "off"


def resolve_mode(config_path, env=None):
    env = os.environ if env is None else env
    env_mode = str(env.get("ASTRBOT_WAKE_MODE") or "").strip()
    if env_mode in MODES:
        return env_mode
    p = Path(config_path)
    if not p.exists(): return "off"
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "off"
    return _mode_from(env, raw)


def _clean_opt_str(value, field, max_len=1024):
    if value is None:
        return ""
    if not isinstance(value, str) or len(value) > max_len or _CTRL_RE.search(value):
        raise ConfigError(f"config_bad_{field}")
    return value.strip()


_CACHED_NAME_MAX = 128


def clean_cached_name(value):
    """缓存展示名清洗：非空须为无空白/控制字符的字符串；脏值静默丢弃不阻断加载。"""
    if not isinstance(value, str) or len(value) > _CACHED_NAME_MAX:
        return ""
    if _CTRL_RE.search(value) or any(ch.isspace() for ch in value):
        return ""
    return value


def update_config_seat_names(path, updates):
    """原子回写配置 seats[key] 的缓存 space_name/seat_name，保留全部未知键。"""
    if not isinstance(updates, dict) or not updates:
        return False
    p = Path(path)
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(raw, dict) or not isinstance(raw.get("seats"), dict):
        return False
    seats = raw["seats"]
    changed = False
    for key, names in updates.items():
        entry = seats.get(key)
        if not isinstance(entry, dict) or not isinstance(names, dict):
            continue
        for field in ("space_name", "seat_name"):
            value = clean_cached_name(names.get(field))
            if value and entry.get(field) != value:
                entry[field] = value
                changed = True
    if not changed:
        return False
    try:
        atomic_write_json(p, raw)
    except OSError:
        return False
    return True


def _validate_seat(key, entry):
    if parse_seat_key(key) != key:
        raise ConfigError("config_bad_seat_key")
    ns = key.split("@", 1)[1]
    if not validate_ns_strict(ns):
        raise ConfigError("config_bad_seat_key")
    if not isinstance(entry, dict):
        raise ConfigError("config_bad_seat")
    umo = _clean_opt_str(entry.get("umo"), "umo", 512)
    parts = umo.split(":")
    if len(parts) != 3 or not all(parts):
        raise ConfigError("config_bad_umo")
    cid = _clean_opt_str(entry.get("cid"), "cid", 512)
    strict = entry.get("strict_cid", True)
    if not isinstance(strict, bool):
        raise ConfigError("config_bad_strict_cid")
    if strict and not cid:
        raise ConfigError("config_seat_cid_required")
    return {
        "umo": umo, "cid": cid, "strict_cid": strict,
        "group_id": _clean_opt_str(entry.get("group_id"), "group_id", 256),
        "self_id": _clean_opt_str(entry.get("self_id"), "self_id", 256),
        "sender_id": _clean_opt_str(entry.get("sender_id"), "sender_id", 256),
        "space_name": clean_cached_name(entry.get("space_name")),
        "seat_name": clean_cached_name(entry.get("seat_name")),
    }


def harden_config_perms(path):
    with contextlib.suppress(OSError):
        p = Path(path)
        if p.is_file():
            os.chmod(p, 0o600)
            os.chmod(p.parent, 0o700)


def _plan_config_migration(raw, env):
    if not isinstance(raw, dict):
        return {"ok": False, "action": "fail", "code": "config_invalid",
                "hint": "配置不是 JSON 对象", "config": None}
    schema = raw.get("config_schema_version")
    if schema is not None and schema not in (1, 2):
        return {"ok": False, "action": "fail", "code": "config_invalid",
                "hint": "不支持的 config_schema_version（仅接受 1/2）", "config": None}
    seats = raw.get("seats")
    if isinstance(seats, dict):
        for key in seats:
            if parse_seat_key(key) != key:
                return {"ok": False, "action": "fail", "code": "config_invalid",
                        "invalid_ns": key, "hint": f"seat/namespace 非法：{key!r}；请按 NS_SEG_RE 重命名"}
            ns = key.split("@", 1)[1]
            if not validate_ns_strict(ns):
                return {"ok": False, "action": "fail", "code": "config_invalid",
                        "invalid_ns": ns,
                        "hint": f"namespace 非法：{ns!r}；请按 NS_SEG_RE 重命名（小写字母/数字开头、仅 a-z0-9._-、≤8 段/128B、首段禁纯数字）"}
    if schema == 2:
        return {"ok": True, "action": "noop", "config": raw, "backup": False}
    out = json.loads(json.dumps(raw))
    out["config_schema_version"] = 2
    out["migrated_at"] = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
    inst = str(env.get("MQTT_AGENT_INSTANCE_ID") or "").strip() if isinstance(env, dict) else ""
    if inst and _INSTANCE_RE.fullmatch(inst):
        out["self_instance_id"] = inst
    return {"ok": True, "action": "migrate", "config": out, "backup": True,
            "backup_suffix": ".v1.bak"}
def _migrate_config_file(path, raw, text, env):
    plan = _plan_config_migration(raw, env)
    if not plan.get("ok"):
        plan["hint"] = f"{plan.get('hint') or ''}；恢复：cp {path}.v1.bak {path}"
        logging.getLogger(__name__).error("config_migration_failed recovery=cp %s.v1.bak %s", path, path)
        return plan
    if plan.get("action") != "migrate": return plan
    p = Path(path)
    try:
        backup = Path(str(p) + ".v1.bak")
        if not backup.exists():
            backup.parent.mkdir(parents=True, exist_ok=True)
            try: fd = os.open(str(backup), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError: fd = None
            if fd is not None:
                with os.fdopen(fd, "wb") as fh: fh.write(Path(path).read_bytes()); fh.flush(); os.fsync(fh.fileno())
        atomic_write_json(p, plan["config"])
    except OSError:
        logging.getLogger(__name__).error("config_migration_failed recovery=cp %s.v1.bak %s", p, p)
        return {"ok": False, "action": "fail", "code": "config_migrate_failed",
                "hint": f"配置迁移写盘失败；恢复：cp {p}.v1.bak {p}", "config": None}
    return plan


def load_cloud_config(path, env=None):
    env = os.environ if env is None else env
    raw = {}
    try:
        text = Path(path).read_text(encoding="utf-8")
    except FileNotFoundError:
        text = None
    except OSError:
        return {"ok": False, "mode": resolve_mode(path, env), "error": "config_unreadable", "config": None}
    if text is not None:
        try:
            raw = json.loads(text)
        except ValueError:
            return {"ok": False, "mode": resolve_mode(path, env), "error": "config_bad_json", "config": None}
        if not isinstance(raw, dict):
            return {"ok": False, "mode": resolve_mode(path, env), "error": "config_not_object", "config": None}
        raw = dict(raw)
    file_raw = dict(raw)
    for env_key, field in _ENV_MAP:
        if env_key in env and str(env.get(env_key) or "").strip() != "":
            raw[field] = str(env.get(env_key)).strip()
    mode = raw.get("mode", "off")
    if mode not in MODES:
        return {"ok": False, "mode": _mode_from(env, raw),
                "error": "config_bad_mode", "config": None}
    if mode != "cloud":
        if text is not None:
            migrated = _migrate_config_file(path, file_raw, text, env)
            if not migrated.get("ok"):
                return {"ok": False, "mode": mode, "error": migrated.get("code") or "config_invalid",
                        "hint": migrated.get("hint"), "invalid_ns": migrated.get("invalid_ns"),
                        "config": None}
        return {"ok": True, "mode": mode, "error": None, "config": {"mode": mode}}
    try:
        url = validate_url(raw.get("url"))
        if not url:
            raise ConfigError("config_bad_url")
        token = raw.get("token")
        if not isinstance(token, str) or not TOKEN_RE.fullmatch(token):
            raise ConfigError("config_bad_token")
        ca_cert = _clean_opt_str(raw.get("ca_cert"), "ca_cert", 1024)
        machine = _clean_opt_str(raw.get("machine"), "machine", 128)
        seats_raw = raw.get("seats")
        if not isinstance(seats_raw, dict) or not seats_raw:
            raise ConfigError("config_bad_seats")
        seats = {key: _validate_seat(key, entry) for key, entry in seats_raw.items()}
    except ConfigError as exc:
        if exc.code == "config_bad_seat_key":
            bad = next((k for k in (raw.get("seats") or {})
                        if not isinstance(k, str) or parse_seat_key(k) != k
                        or not validate_ns_strict(k.split("@", 1)[1])), "")
            ns = bad.split("@", 1)[1] if isinstance(bad, str) and "@" in bad else str(bad)
            logging.getLogger(__name__).error("config_invalid recovery=cp %s.v1.bak %s", path, path)
            return {"ok": False, "mode": mode, "error": "config_invalid", "invalid_ns": ns,
                    "hint": f"namespace 非法：{ns!r}；请按 NS_SEG_RE 重命名；恢复：cp {path}.v1.bak {path}", "config": None}
        return {"ok": False, "mode": mode, "error": exc.code, "config": None}
    out_cfg = {"mode": mode, "url": url, "token": token, "ca_cert": ca_cert or None,
               "machine": machine, "seats": seats}
    if text is not None:
        migrated = _migrate_config_file(path, file_raw, text, env)
        if not migrated.get("ok"):
            return {"ok": False, "mode": mode, "error": migrated.get("code") or "config_invalid",
                    "hint": migrated.get("hint"), "invalid_ns": migrated.get("invalid_ns"),
                    "config": None}
        for k in ("config_schema_version", "migrated_at", "self_instance_id"):
            if k in (migrated.get("config") or {}):
                out_cfg[k] = migrated["config"][k]
    return {"ok": True, "mode": mode, "error": None, "config": out_cfg}


def build_ssl_context(config):
    if urlsplit(config["url"]).scheme != "https":
        return None
    cafile = config.get("ca_cert") or None
    if cafile:
        ca_path = Path(cafile).expanduser()
        if not ca_path.is_file():
            raise ConfigError("config_bad_ca_cert")
        cafile = str(ca_path)
    ctx = ssl.create_default_context(cafile=cafile)
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


# ── 批59 T3：辅助函数已抽至 cloud_wake_helpers.py；保留旧属性只读兼容 ──
_HELPER_EXPORTS = frozenset((
    "_LineReader",
    "build_status", "advance_last_event_id", "remember_msg", "recent_msg_hit",
    "persist_lease_record", "build_event_payload", "stop_client", "handle_stream_end",
    "normalize_wake_error", "ack_404_decision", "dedup_key", "clock_jump", "retry_after_ms",
))


def _load_helpers():
    name = "astrbot_cloud_wake_helpers"
    mod = sys.modules.get(name)
    if mod is not None:
        return mod
    path = Path(__file__).resolve().parent / "cloud_wake_helpers.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def __getattr__(name):
    if name in _HELPER_EXPORTS:
        value = getattr(_load_helpers(), name)
        globals()[name] = value
        return value
    raise AttributeError(name)


# 模块加载末尾一次性绑定 helper（helpers 不再在 import 期回载 http，无循环）。
_HELPERS = _load_helpers()
for _name in _HELPER_EXPORTS:
    globals()[_name] = getattr(_HELPERS, _name)


# ── 批68 T2：HTTP/SSE 传输层下沉 cloud_wake_http_io.py；保留旧属性 re-export 兼容 ──
def _load_io():
    path = Path(__file__).resolve().parent / "cloud_wake_http_io.py"
    name = "astrbot_cloud_wake_http_io"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    host = sys.modules.get(__name__) or sys.modules.get("astrbot_cloud_wake_http")
    if host is not None:
        mod._bind(host)
    return mod


_IO = _load_io()
_IO_EXPORTS = ("_parse_target", "_connect", "_request_bytes", "_read_headers",
               "_BodyReader", "http_json", "sse_events")
for _name in _IO_EXPORTS:
    globals()[_name] = getattr(_IO, _name)

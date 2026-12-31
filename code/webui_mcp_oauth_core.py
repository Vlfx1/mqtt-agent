"""批56 T1：MCP OAuth 2.1 共享基座（canonical/元数据/well-known/redirect/HTTP/限速）。

P-1：唯一真源=经校验 canonical origin（env 覆盖 > config），绝不反射 Host/X-Forwarded-*；
未启用或配置非法 fail-closed（路由 404、/mcp 401 裸 Bearer）；契约 B：redirect_uri 按
「解析后逐段比较」校验（path 多轮解码防 %252e%252e / %00 穿越）；本模块同时提供
flow/admin 共用的 HTTP 小工具与全局限速桶（无状态，测试可注入时钟）。
"""
from __future__ import annotations

import ipaddress
import json
import os
import re
import threading
import time
from html import escape
from pathlib import Path
from urllib.parse import unquote, urlsplit

OAUTH_CFG_FILE = "mcp-oauth.json"
PUBLIC_ORIGIN_ENV = "MCP_OAUTH_PUBLIC_ORIGIN"
AT_PREFIX = "mqa_at_"
RT_PREFIX = "mqa_rt_"
CODE_PREFIX = "mqa_cd_"
CLIENT_PREFIX = "mqa_cid_"
DEFAULT_SCOPE = "mcp:tools"
PRM_PATH = "/.well-known/oauth-protected-resource"
AS_PATH = "/.well-known/oauth-authorization-server"
_HOST_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\Z")
_BAD_ESCAPES = ("%2f", "%5c", "%2e")
_OFF = {"enabled": False, "public_origin": ""}
SECURITY_HEADERS = {
    "Cache-Control": "no-store",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": ("default-src 'none'; style-src 'unsafe-inline'; "
                                "form-action 'self'; base-uri 'none'; "
                                "frame-ancestors 'none'"),
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
}


def _valid_host(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        return bool(host) and len(host) <= 253 and all(
            _HOST_RE.fullmatch(p) for p in host.split("."))


def validate_public_origin(raw) -> str | None:
    """https（本机回环额外允许 http）；禁 path/query/fragment/userinfo/空白。"""
    text = str(raw if raw is not None else "").strip()
    if not text or any(ch.isspace() for ch in text):
        return None
    try:
        parts = urlsplit(text)
        port = parts.port
    except ValueError:
        return None
    scheme = (parts.scheme or "").lower()
    if scheme not in ("https", "http") or parts.username or parts.password:
        return None
    if parts.query or parts.fragment or parts.path not in ("", "/"):
        return None
    host = (parts.hostname or "").lower()
    if not _valid_host(host) \
            or (scheme == "http" and host not in ("127.0.0.1", "::1", "localhost")):
        return None
    if port is not None and not 1 <= port <= 65535:
        return None
    netloc = f"[{host}]" if ":" in host else host
    if port is not None:
        netloc = f"{netloc}:{port}"
    return f"{scheme}://{netloc}"


def read_config(data_dir) -> tuple[dict, bool]:
    """读 config 段；损坏/形状非法 ⇒ (关闭, True)（fail-closed，绝不猜）。"""
    try:
        obj = json.loads(
            (Path(data_dir) / OAUTH_CFG_FILE).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return dict(_OFF), False
    except (OSError, ValueError):
        return dict(_OFF), True
    cfg = obj.get("config") if isinstance(obj, dict) else None
    if not isinstance(cfg, dict):
        return dict(_OFF), True
    origin = cfg.get("public_origin")
    return {"enabled": cfg.get("enabled") is True,
            "public_origin": origin if isinstance(origin, str) else ""}, False


def resolve_from_config(cfg, env_raw: str = "") -> dict:
    """由已读 config 段 + env 覆盖值推导开关（verify_access_token 单次读盘复用）。"""
    enabled = (cfg or {}).get("enabled") is True
    origin_raw = (cfg or {}).get("public_origin")
    origin_raw = origin_raw if isinstance(origin_raw, str) else ""
    if env_raw:
        origin = validate_public_origin(env_raw)
    elif enabled:
        origin = validate_public_origin(origin_raw)
    else:
        origin = None
    return {"enabled": enabled, "public_origin": origin_raw,
            "env_override": env_raw, "effective_origin": origin or "",
            "active": bool(origin), "corrupt": False}


def resolve_origin(data_dir) -> dict:
    """开关真源：env 覆盖（非法 ⇒ 禁用）> config.enabled + 合法 public_origin。"""
    cfg, corrupt = read_config(data_dir)
    out = resolve_from_config(
        cfg, (os.environ.get(PUBLIC_ORIGIN_ENV) or "").strip())
    out["corrupt"] = corrupt
    return out


def canonical(origin: str, base: str) -> dict:
    """契约 A：所有对外 URL 由 canonical origin + base 派生（零 Host 依赖）。"""
    b = (base or "").rstrip("/")
    return {"issuer": origin,
            "resource": f"{origin}{b}/mcp",
            "resource_metadata_url": f"{origin}{PRM_PATH}{b}/mcp",
            "authorization_endpoint": f"{origin}{b}/oauth/authorize",
            "token_endpoint": f"{origin}{b}/oauth/token",
            "revocation_endpoint": f"{origin}{b}/oauth/revoke"}


def protected_resource_metadata(canon: dict) -> dict:
    return {"resource": canon["resource"],
            "authorization_servers": [canon["issuer"]],
            "bearer_methods_supported": ["header"],
            "scopes_supported": [DEFAULT_SCOPE]}


def authorization_server_metadata(canon: dict) -> dict:
    return {"issuer": canon["issuer"],
            "authorization_endpoint": canon["authorization_endpoint"],
            "token_endpoint": canon["token_endpoint"],
            "revocation_endpoint": canon["revocation_endpoint"],
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": [
                "client_secret_basic", "client_secret_post"],
            "revocation_endpoint_auth_methods_supported": [
                "client_secret_basic", "client_secret_post"],
            "authorization_response_iss_parameter_supported": True,
            "scopes_supported": [DEFAULT_SCOPE]}


def match_well_known(path: str, base: str) -> str | None:
    """RFC 9728 子路径变体 + RFC 8414 根/带 base 变体。"""
    b = (base or "").rstrip("/")
    if path in (PRM_PATH, f"{PRM_PATH}{b}/mcp") or (b and path == f"{PRM_PATH}/mcp"):
        return "prm"
    if path == AS_PATH or (b and path == f"{AS_PATH}{b}"):
        return "as"
    return None


def is_oauth_get_path(path: str) -> bool:
    return path.startswith("/oauth/") or path.startswith("/.well-known/oauth-")


def unauthorized_header(data_dir, base) -> str:
    """启用态 401 头带 resource_metadata；禁用态逐字节裸 Bearer。"""
    state = resolve_origin(data_dir)
    if not state["active"]:
        return "Bearer"
    canon = canonical(state["effective_origin"], base)
    return f'Bearer resource_metadata="{canon["resource_metadata_url"]}"'


def _parse_redirect(uri):
    """严格审查 redirect URI（契约 B 第 1 步）；非法 ⇒ None。

    path 多轮 unquote 至稳定（≤4 轮）后逐段禁 `.`/`..`/空白/控制字符/NUL/斜杠/反斜杠，
    彻底拦截 `%252e%252e`、`%00`、`%255c` 等编码穿越（大小写不敏感）。
    """
    text = str(uri or "")
    if not text or len(text) > 2048:
        return None
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7f for ch in text):
        return None
    if "\\" in text or "*" in text:
        return None
    if any(bad in text.lower() for bad in _BAD_ESCAPES):
        return None
    try:
        parts = urlsplit(text)
        port = parts.port
    except ValueError:
        return None
    scheme = (parts.scheme or "").lower()
    if scheme not in ("https", "http"):
        return None
    if parts.username or parts.password or parts.query or parts.fragment:
        return None
    host = (parts.hostname or "").lower()
    if not host or host == "localhost":
        return None
    path = parts.path or ""
    if not path or path == "/":
        return None
    decoded = path
    for _ in range(4):
        nxt = unquote(decoded)
        if nxt == decoded:
            break
        decoded = nxt
    if unquote(decoded) != decoded:      # 4 轮仍未稳定 ⇒ 编码过深
        return None
    if "\\" in decoded or decoded.count("/") != path.count("/"):
        return None                      # 解码后引入分隔符/反斜杠 ⇒ 拒
    for seg in decoded.split("/"):
        if seg in (".", ".."):
            return None
        if any(ord(ch) < 0x20 or ord(ch) == 0x7f or ch.isspace()
               or ch in "\\/" for ch in seg):
            return None
    if scheme == "http" and host not in ("127.0.0.1", "::1"):
        return None
    if port is not None and not 1 <= port <= 65535:
        return None
    return {"scheme": scheme, "host": host, "port": port, "path": path}


def normalize_redirect_pattern(entry) -> str | None:
    """管理面保存前校验并归一化；非法 ⇒ None（422 invalid-redirect-uri）。"""
    p = _parse_redirect(entry)
    if p is None:
        return None
    netloc = f"[{p['host']}]" if ":" in p["host"] else p["host"]
    if p["port"] is not None:
        netloc = f"{netloc}:{p['port']}"
    return f"{p['scheme']}://{netloc}{p['path']}"


def match_redirect_uri(uri, allowlist) -> bool:
    """逐段解析比较：仅 https 尾 `/`（非根）按路径前缀；其余（含全部 http 回环）精确。"""
    req = _parse_redirect(uri)
    if req is None:
        return False
    for entry in allowlist or ():
        ent = _parse_redirect(entry)
        if ent is None or ent["scheme"] != req["scheme"] \
                or ent["host"] != req["host"]:
            continue
        if ent["scheme"] == "https":
            if (ent["port"] or 443) != (req["port"] or 443):
                continue
        elif ent["port"] is not None and ent["port"] != req["port"]:
            continue
        if (ent["path"].endswith("/") and len(ent["path"]) > 1
                and ent["scheme"] == "https"):
            if req["path"].startswith(ent["path"]):
                return True
        elif req["path"] == ent["path"]:
            return True
    return False


# ---------------------------------------------------------------- HTTP 基座

def send_raw(handler, code, body, ctype=None, headers=None):
    handler.send_response(code)
    if ctype:
        handler.send_header("Content-Type", ctype)
    handler.send_header("Content-Length", str(len(body)))
    for key, value in (headers or {}).items():
        handler.send_header(key, value)
    if getattr(handler, "close_connection", False):
        handler.send_header("Connection", "close")
    handler.end_headers()
    if body:
        try:
            handler.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass


def json_reply(handler, code, obj, headers=None):
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
    extra = {"Cache-Control": "no-store", "Pragma": "no-cache"}
    extra.update(headers or {})
    send_raw(handler, code, body, "application/json; charset=utf-8", extra)


def html_reply(handler, code, text):
    send_raw(handler, code, text.encode("utf-8"),
             "text/html; charset=utf-8", dict(SECURITY_HEADERS))


def error_page(handler, code, title, detail, echo_uri=None):
    echo = (f"<p>redirect_uri：<code>{escape(echo_uri)}</code></p>"
            if echo_uri else "")
    html_reply(handler, code,
               "<!doctype html><html lang=\"zh\"><head><meta charset=\"utf-8\">"
               f"<title>{escape(title)}</title></head><body>"
               f"<h1>{escape(title)}</h1><p>{escape(detail)}</p>{echo}"
               "</body></html>")


def redirect_to(handler, location):
    send_raw(handler, 302, b"", None,
             {"Location": location, "Cache-Control": "no-store"})


def client_remote(handler):
    try:
        return str(handler._remote_real())
    except Exception:                       # noqa: BLE001 — 审计失败不影响响应
        return "?"


class OAuthRateBucket:
    """全局限速桶（容量 30、3/s 回填，防 OAuth 面高频刷 fsync）；测试可注入时钟。"""

    def __init__(self, capacity=None, refill_per_s=None, clock=time.monotonic,
                 *, policy_key="oauth_authorize"):
        if capacity is None or refill_per_s is None:
            from v2_contract import V2_RATE_LIMIT_POLICY
            pol = V2_RATE_LIMIT_POLICY.get(policy_key, {})
            if capacity is None:
                capacity = float(pol.get("capacity", 30.0))
            if refill_per_s is None:
                refill_per_s = float(pol.get("refill_per_s", 3.0))
        self.capacity, self.refill, self._clock = float(capacity), float(refill_per_s), clock
        self._tokens, self._last = float(capacity), float(clock())
        self._lock = threading.Lock()

    def take(self, amount=1.0) -> bool:
        with self._lock:
            now = float(self._clock())
            self._tokens = min(self.capacity,
                               self._tokens + (now - self._last) * self.refill)
            self._last = now
            if self._tokens < amount:
                return False
            self._tokens -= amount
            return True


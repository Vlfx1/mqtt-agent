"""批56 T1：MCP OAuth 2.1 协议面（authorize 直签/token/revoke + 限速 + 安全头）。

`GET /oauth/authorize`（启用态）先过全局限速桶，再严格校验 HPP、client 与
`redirect_uri` 白名单、PKCE S256、scope 字符集与 `resource` 全等；全部通过即静默
`302` 签发 60s 一次性 `code`（+state+iss），任一非法 ⇒ 本地 400 HTML 安全页，绝不
302。静态 Client 由 64 位 `client_secret` + PKCE 独立保护，不依赖 WebUI 管理员
凭据。`POST /oauth/authorize` 恒 405（Allow: GET），禁用态一律 404。token/revoke
仅 form-urlencoded，Basic 按 RFC 6749 §2.3.1 unquote_plus 解码，畸形一律 401
`invalid_client`；scope 校验后统一收敛为服务端实际授予的 `mcp:tools`。
"""
from __future__ import annotations

import base64
import hashlib
import re
import threading
import time
from collections import OrderedDict
from urllib.parse import quote, unquote_plus

from webui_auth import log
from webui_mcp_oauth_core import (DEFAULT_SCOPE, OAuthRateBucket,
                                  authorization_server_metadata, canonical,
                                  client_remote, error_page, json_reply,
                                  match_redirect_uri, match_well_known,
                                  protected_resource_metadata, redirect_to,
                                  resolve_origin, send_raw)
from webui_mcp_oauth_store import (OAuthError, authorize_issue,
                                   client_lookup, exchange_code,
                                   refresh_exchange, revoke_token)

FORM_LIMIT = 16384
_FIELDS = ("client_id", "redirect_uri", "code_challenge",
           "code_challenge_method", "resource", "scope", "state")
_CHALLENGE_RE = re.compile(r"[A-Za-z0-9_-]{43}\Z")
_SCOPE_RE = re.compile(r"[A-Za-z0-9:_./-]{1,32}\Z")
_CLIENT_ID_RE = re.compile(r"mqa_cid_[0-9a-f]{32}\Z")
_BASIC_REALM = {"WWW-Authenticate": 'Basic realm="oauth"'}
_FLOW_SEM = threading.BoundedSemaphore(16)
_FALLBACK_RATE = OAuthRateBucket(policy_key="oauth_authorize")
_FALLBACK_TOKEN_RATE = OAuthRateBucket(policy_key="oauth_token")
_FALLBACK_REVOKE_RATE = OAuthRateBucket(policy_key="oauth_revoke")
_FALLBACK_PROBE_RATES: "OrderedDict[str, OAuthRateBucket]" = OrderedDict()
_PROBE_LOCK = threading.Lock()
_PROBE_MAX, _PROBE_IDLE_S = 1024, 3600.0

def set_semaphore_for_test(value) -> object:
    global _FLOW_SEM
    old, _FLOW_SEM = _FLOW_SEM, value
    return old

def _read_form(handler):
    """严格读 form：返回 (dict, None) 或 (None, 错误码)；禁 chunked/HPP/超限。"""
    handler._body_consumed = True
    if "chunked" in (handler.headers.get("Transfer-Encoding") or "").lower():
        handler.close_connection = True
        return None, "invalid_request"
    raw_cl = handler.headers.get("Content-Length")
    if raw_cl in (None, ""):
        return {}, None
    try:
        length = int(raw_cl)
    except (TypeError, ValueError):
        handler.close_connection = True
        return None, "invalid_request"
    if length < 0 or length > FORM_LIMIT:
        handler.close_connection = True
        return None, "invalid_request"
    if "application/x-www-form-urlencoded" not in (
            handler.headers.get("Content-Type") or "").lower():
        return None, "invalid_request"
    try:
        raw = handler.rfile.read(length) if length else b""
    except OSError:
        handler.close_connection = True
        return None, "invalid_request"
    out: dict[str, str] = {}
    for piece in raw.split(b"&"):
        if not piece:
            continue
        key_raw, _, val_raw = piece.partition(b"=")
        try:
            key = unquote_plus(key_raw.decode("utf-8"))
            val = unquote_plus(val_raw.decode("utf-8"))
        except UnicodeDecodeError:
            return None, "invalid_request"
        if key in out:                      # HPP：重复键一律拒绝
            return None, "invalid_request"
        out[key] = val
    return out, None

def _single(values):
    out = {}
    for key, items in values.items():
        if len(items) != 1:
            return None
        out[key] = items[0]
    return out

def _scope_ok(scope: str) -> bool:
    if not scope:
        return True
    if len(scope) > 128:
        return False
    return all(_SCOPE_RE.fullmatch(tok) for tok in scope.split(" "))

def _valid(params, canon, data_dir):
    """返回 (client, error, echo_uri)；error 为 None 表示通过。"""
    if (params.get("response_type") or "") != "code":
        return None, "response_type 必须为 code", None
    client_id = str(params.get("client_id") or "")
    client = (client_lookup(data_dir, client_id)
              if _client_id_format_ok(client_id) else None)
    if client is None:
        return None, "client 不存在或已删除", None
    redirect_uri = str(params.get("redirect_uri") or "")
    if not redirect_uri:
        return None, "缺少 redirect_uri", None
    if not match_redirect_uri(redirect_uri, client.get("redirect_uris")):
        return None, "redirect_uri 未登记（请管理员加入白名单）", redirect_uri
    challenge = str(params.get("code_challenge") or "")
    if not _CHALLENGE_RE.fullmatch(challenge):
        return None, "code_challenge 必须为 43 字符 base64url", None
    if (params.get("code_challenge_method") or "") != "S256":
        return None, "code_challenge_method 必须为 S256", None
    if not _scope_ok(str(params.get("scope") or "")):
        return None, "scope 非法（空格分隔，[A-Za-z0-9:_./-]{1,32}，≤128）", None
    resource = str(params.get("resource") or "")
    if resource and resource != canon["resource"]:
        return None, "resource 与受保护资源不匹配", None
    return client, None, None

def _bound(params, canon):
    out = {k: str(params.get(k) or "") for k in _FIELDS}
    out["resource"] = out["resource"] or canon["resource"]
    out["scope"] = out["scope"] or DEFAULT_SCOPE
    return out

def _rate(gw):
    return getattr(gw, "oauth_rate", None) or _FALLBACK_RATE

def _token_rate(gw):
    """token 独立限速桶：缺失时在 gw 实例懒创建并 setattr（不共享全局兜底桶）。"""
    if gw is None:
        return _FALLBACK_TOKEN_RATE
    rate = getattr(gw, "oauth_token_rate", None)
    if rate is None:
        rate = OAuthRateBucket(policy_key="oauth_token")
        setattr(gw, "oauth_token_rate", rate)
    return rate


def _revoke_rate(gw):
    """revoke 独立限速桶：与 token/authorize 桶互不挤占。"""
    if gw is None:
        return _FALLBACK_REVOKE_RATE
    rate = getattr(gw, "oauth_revoke_rate", None)
    if rate is None:
        rate = OAuthRateBucket(policy_key="oauth_revoke")
        setattr(gw, "oauth_revoke_rate", rate)
    return rate


def _probe_prune(table):
    now = time.monotonic()
    for key in list(table):
        bucket = table[key]
        if now - float(getattr(bucket, "_last", now)) > _PROBE_IDLE_S:
            table.pop(key, None)
    while len(table) > _PROBE_MAX:
        try:
            table.popitem(last=False)
        except TypeError:
            table.pop(next(iter(table)), None)


def _probe_rate(gw, handler):
    """per-IP pre-auth probe 桶：有效/无效 client_id 同键计数，零枚举侧信道。

    测试可注入单桶（`gw.oauth_probe_rate = OAuthRateBucket(...)`）或
    按 IP 映射字典；生产默认在 gw 上懒建 `{remote_ip: OAuthRateBucket}`，
    表上限 1024，按空闲过期/最久未用淘汰防内存无限增长。
    """
    remote = client_remote(handler)
    rate = getattr(gw, "oauth_probe_rate", None) if gw is not None else None
    if rate is not None and hasattr(rate, "take"):
        return rate
    table = rate if isinstance(rate, dict) else None
    if table is None:
        table = OrderedDict()
        if gw is not None:
            try:
                setattr(gw, "oauth_probe_rate", table)
            except Exception:                   # noqa: BLE001 — 只读 fake gw 兜底
                table = _FALLBACK_PROBE_RATES
        else:
            table = _FALLBACK_PROBE_RATES
    with _PROBE_LOCK:
        bucket = table.get(remote)
        if bucket is not None:
            if hasattr(table, "move_to_end"):
                table.move_to_end(remote)
            return bucket
        bucket = OAuthRateBucket(policy_key="oauth_probe")
        table[remote] = bucket
        _probe_prune(table)
        return bucket


def _client_id_format_ok(client_id) -> bool:
    return isinstance(client_id, str) and bool(_CLIENT_ID_RE.fullmatch(client_id))

def _authorize_get(handler, gw, base, qs):
    """校验通过即静默 302 签发短命 code；任一非法 ⇒ 本地 400 HTML，绝不 302。"""
    if not _rate(gw).take():
        return json_reply(handler, 429, {"error": "rate-limited"},
                          {"Retry-After": "60"})
    canon = canonical(resolve_origin(gw.data)["effective_origin"], base)
    params = _single(qs)
    if params is None:
        return error_page(handler, 400, "请求非法", "参数重复（HPP）")
    if not _probe_rate(gw, handler).take():
        return json_reply(handler, 429, {"error": "rate-limited"},
                          {"Retry-After": "60"})
    client, error, echo = _valid(params, canon, gw.data)
    if error is not None:
        return error_page(handler, 400, "授权请求被拒绝", error, echo)
    bound = _bound(params, canon)
    try:
        status, code = authorize_issue(
            gw.data, client_id=bound["client_id"],
            redirect_uri=bound["redirect_uri"],
            challenge=bound["code_challenge"], resource=bound["resource"],
            scope=DEFAULT_SCOPE, machine=str(client.get("machine") or ""))
    except OAuthError as exc:
        return error_page(handler, 500, "授权失败", f"存储错误：{exc.code}")
    if status != "ok" or not code:
        return error_page(handler, 400, "授权请求被拒绝", f"校验失败：{status}")
    query = f"code={quote(code, safe='')}"
    if bound["state"]:
        query += f"&state={quote(bound['state'], safe='')}"
    query += f"&iss={quote(canon['issuer'], safe='')}"
    return redirect_to(handler, f"{bound['redirect_uri']}?{query}")

def _authorize_post(handler):
    """启用态：授权只允许 GET，POST 一律 405（Allow: GET），绝不铸币。"""
    handler._drain_body()
    send_raw(handler, 405, b"", None,
             {"Allow": "GET", "Cache-Control": "no-store"})

def _client_credentials(handler, form):
    """返回 (client_id, secret, error)；basic 与 post 按键存在互斥（P1-1）。"""
    auth = (handler.headers.get("Authorization") or "").strip()
    parts = auth.split(None, 1)
    has_basic = (len(parts) == 2 and parts[0].lower() == "basic"
                 and bool(parts[1].strip()))
    has_post = "client_id" in form or "client_secret" in form
    if has_basic and has_post:
        return "", "", "invalid_request"
    if has_basic:
        try:
            text = base64.b64decode(parts[1].strip(), validate=True).decode("utf-8")
        except (ValueError, UnicodeDecodeError):
            return "", "", "invalid_client"
        cid, _, secret = text.partition(":")
        cid, secret = unquote_plus(cid), unquote_plus(secret)
        return (cid, secret, None) if cid and secret else ("", "", "invalid_client")
    if has_post:
        cid = str(form.get("client_id") or "")
        secret = str(form.get("client_secret") or "")
        return (cid, secret, None) if cid and secret else ("", "", "invalid_client")
    return "", "", "invalid_client"

def _audit(gw, action, remote, **extra):
    try:
        gw._audit_admin(action, remote, "/oauth", **extra)
    except Exception:                       # noqa: BLE001 — 审计失败不影响主流程
        log(f"oauth audit action={action} remote={remote}")

def _token_post(handler, gw, base):
    form, err = _read_form(handler)
    if err is not None:
        return json_reply(handler, 400, {"error": "invalid_request"})
    client_id, secret, err = _client_credentials(handler, form)
    if err == "invalid_request":
        return json_reply(handler, 400, {"error": "invalid_request"})
    if not _probe_rate(gw, handler).take():
        return json_reply(handler, 429, {"error": "slow_down"},
                          {"Retry-After": "10"})
    client = (None if err else
              (client_lookup(gw.data, client_id, secret)
               if _client_id_format_ok(client_id) else None))
    if client is None:                   # 已删除 client 自然 invalid_client，绝不铸币
        return json_reply(handler, 401, {"error": "invalid_client"},
                          _BASIC_REALM)
    if not _token_rate(gw).take():       # P2-3：token 独立桶防刷 fsync（不影响续期隔离）
        return json_reply(handler, 429, {"error": "slow_down"},
                          {"Retry-After": "10"})
    grant = str(form.get("grant_type") or "")
    remote = client_remote(handler)
    if grant == "authorization_code":
        code = str(form.get("code") or "")
        redirect_uri = str(form.get("redirect_uri") or "")
        verifier = str(form.get("code_verifier") or "")
        if not code or not redirect_uri or not verifier:
            return json_reply(handler, 400, {"error": "invalid_request"})
        canon = canonical(resolve_origin(gw.data)["effective_origin"], base)
        try:
            status, pair = exchange_code(
                gw.data, code, client_id, redirect_uri,
                str(form.get("resource") or "") or canon["resource"], verifier)
        except OAuthError:
            return json_reply(handler, 500, {"error": "server_error"})
        if status != "ok" or not isinstance(pair, dict):
            _audit(gw, "code_exchange", remote, result_status=status)
            return json_reply(handler, 400, {"error": "invalid_grant"})
        return json_reply(handler, 200, pair)
    if grant == "refresh_token":
        refresh = str(form.get("refresh_token") or "")
        if not refresh:
            return json_reply(handler, 400, {"error": "invalid_request"})
        try:
            status, pair = refresh_exchange(gw.data, refresh, client_id)
        except OAuthError:
            return json_reply(handler, 500, {"error": "server_error"})
        if status == "replay":
            _audit(gw, "refresh_replay", remote, client_id=client_id)
            log(f"oauth event=refresh_replay client={client_id[:16]} "
                f"remote={remote}")
            return json_reply(handler, 400, {"error": "invalid_grant"})
        if status != "ok" or not isinstance(pair, dict):
            return json_reply(handler, 400, {"error": "invalid_grant"})
        return json_reply(handler, 200, pair)
    return json_reply(handler, 400, {"error": "unsupported_grant_type"})

def _revoke_post(handler, gw):
    form, err = _read_form(handler)
    if err is not None:
        return json_reply(handler, 400, {"error": "invalid_request"})
    client_id, secret, err = _client_credentials(handler, form)
    if err == "invalid_request":
        return json_reply(handler, 400, {"error": "invalid_request"})
    if not _probe_rate(gw, handler).take():
        return json_reply(handler, 429, {"error": "slow_down"},
                          {"Retry-After": "10"})
    if (err or not _client_id_format_ok(client_id)
            or client_lookup(gw.data, client_id, secret) is None):
        return json_reply(handler, 401, {"error": "invalid_client"},
                          _BASIC_REALM)
    if not _revoke_rate(gw).take():
        return json_reply(handler, 429, {"error": "slow_down"},
                          {"Retry-After": "10"})
    token = str(form.get("token") or "")
    if token:
        try:
            revoke_token(gw.data, token, client_id)
        except OAuthError:
            return json_reply(handler, 500, {"error": "server_error"})
    return json_reply(handler, 200, {})

def handle_oauth_get(handler, gw, path, qs):
    """GET 发现端点与 /oauth/authorize；禁用态一律 404（绝不 401/403）。"""
    base = getattr(gw.args, "base", "") or ""
    state = resolve_origin(gw.data)
    kind = match_well_known(path, base)
    if kind is not None:
        if not state["active"]:
            return json_reply(handler, 404, {"error": "not-found"})
        canon = canonical(state["effective_origin"], base)
        meta = (protected_resource_metadata(canon) if kind == "prm"
                else authorization_server_metadata(canon))
        return json_reply(handler, 200, meta)
    if path == "/oauth/authorize":
        if not state["active"]:
            return json_reply(handler, 404, {"error": "not-found"})
        if not _FLOW_SEM.acquire(timeout=1.0):
            return json_reply(handler, 503, {"error": "busy"})
        try:
            return _authorize_get(handler, gw, base, qs)
        except Exception:                   # noqa: BLE001 — 最后防线
            return error_page(handler, 500, "内部错误", "authorize 处理失败")
        finally:
            _FLOW_SEM.release()
    if path in ("/oauth/token", "/oauth/revoke"):
        if not state["active"]:
            return json_reply(handler, 404, {"error": "not-found"})
        return send_raw(handler, 405, b"", None,
                        {"Allow": "POST", "Cache-Control": "no-store"})
    return json_reply(handler, 404, {"error": "not-found"})

def _post_dispatch(handler, gw, path):
    if path not in ("/oauth/authorize", "/oauth/token", "/oauth/revoke"):
        handler._drain_body()
        return json_reply(handler, 404, {"error": "not-found"})
    if not resolve_origin(gw.data)["active"]:
        handler._drain_body()
        return json_reply(handler, 404, {"error": "not-found"})
    if path == "/oauth/authorize":
        return _authorize_post(handler)
    if not _FLOW_SEM.acquire(timeout=1.0):
        handler._drain_body()
        return json_reply(handler, 503, {"error": "busy"})
    try:
        base = getattr(gw.args, "base", "") or ""
        if path == "/oauth/token":
            return _token_post(handler, gw, base)
        return _revoke_post(handler, gw)
    finally:
        _FLOW_SEM.release()

def handle_oauth_post(handler, gw, path):
    """POST authorize/token/revoke；禁用态 404（在 `_require_auth` 之前拦截）。"""
    try:
        return _post_dispatch(handler, gw, path)
    except Exception as exc:                # noqa: BLE001 — 兜底：脱敏 500 不裸断连
        digest = hashlib.sha256(str(exc).encode("utf-8", "replace")).hexdigest()[:8]
        log(f"oauth post error type={type(exc).__name__} digest={digest}")
        try:
            handler._drain_body()
        except Exception:                   # noqa: BLE001
            pass
        return json_reply(handler, 500, {"error": "server_error"})

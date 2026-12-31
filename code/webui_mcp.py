"""批38 T1 / 批62 T2：云端 Remote MCP 的 HTTP / JSON-RPC 传输层（Streamable HTTP, POST only）。

边界（spec §3.2 T2 / IN-02 / IN-04 / D-8 / D-9）：
  · 精确路由 `/mcp`；GET/DELETE 405 + `Allow: POST`（HTTP 405 体为 `bad_request` 信封）；
  · POST 闸序：认证(401) → Origin(403) → chunked/CL/1MiB/CT(400/411/413/415)
    → 并发信号量满 429 `rate_limited`+`Retry-After: 1` → JSON-RPC；
  · 协议协商：`initialize` 收 `2024-11-05`/未知版本 HTTP 200 回落 `2025-06-18` 并返
    `V2_MCP_INSTRUCTIONS`（`initialize` 豁免 `MCP-Protocol-Version` 头）；
    非 `initialize` 头非法 → HTTP 400 `bad_request`，头缺失兼容放行；
  · Layer 2 JSON-RPC 错误统一 HTTP 200 + `make_jsonrpc_error("bad_request", ...)`；
    Layer 3 成功与失败均带 `structuredContent == json.loads(content[0].text)`；
  · `mcp_tools_call` 限速消费 `gw.v2_limiter`（T1 未合流时安全回落跳过）；
  · 审计 `audit_mcp` 兼容新旧签名（T1 合流后自动带 auth_ctx/msg_id/target）。
"""
from __future__ import annotations

import hashlib
import json
import math
import threading
import types

from common_config import MQTT_AGENT_VERSION
from v2_contract import (ContractError, V2_MCP_INSTRUCTIONS,
                         make_error_envelope, make_jsonrpc_error,
                         make_mcp_tool_error, negotiate_protocol_header,
                         negotiate_protocol_version)
from webui_mcp_auth import audit_mcp, origin_allowed, verify_machine_token
from webui_mcp_oauth_core import unauthorized_header
from webui_mcp_oauth_store import verify_access_token

MCP_PATH = "/mcp"
MAX_BODY = 1048576
_CONCURRENCY = 32
_SEM = threading.BoundedSemaphore(_CONCURRENCY)
_UNAUTH_HINT = "请在 Authorization 头携带 Bearer 机器 Token 或 OAuth Access Token"
_UNKNOWN_TOOL_HINT = ("合法工具：bus_send / bus_brief / bus_query / bus_doctor；"
                      "旧 bus_reply→bus_send(reply_to)、bus_inbox→bus_query(scope=messages)、"
                      "bus_group_send→bus_send(room=...)、bus_group_history→bus_query(scope=group)")


def is_mcp_path(path: str) -> bool:
    return path == MCP_PATH


def _remote(handler) -> str:
    try:
        return str(handler._remote_real())
    except Exception:                    # noqa: BLE001 — 审计失败不影响响应
        return "?"


def _audit(machine: str, token_id: str, actor: str, tool: str, result: str, *,
           remote: str = "", http_status: int = 200, auth_ctx: dict | None = None,
           msg_id: str = "", target: str = "") -> None:
    """兼容 T1 未合流旧 `audit_mcp` 签名；合流后带 auth_ctx/msg_id/target。"""
    try:
        audit_mcp(machine, token_id, actor, tool, result, remote=remote,
                  http_status=http_status, auth_ctx=auth_ctx,
                  msg_id=msg_id, target=target)
    except TypeError:
        audit_mcp(machine, token_id, actor, tool, result, remote=remote,
                  http_status=http_status)


def _audit_exc(tool: str, exc: Exception, auth_ctx: dict | None, actor: str,
               remote: str) -> None:
    """未预期异常只记类型 + 消息摘要（8 hex），绝不记 str(exc) 明文。"""
    digest = hashlib.sha256(str(exc).encode("utf-8", "replace")).hexdigest()[:8]
    ctx = auth_ctx or {}
    _audit(str(ctx.get("machine") or ""), str(ctx.get("token_id") or ""), actor,
           tool, f"internal_error:{type(exc).__name__}:{digest}",
           remote=remote, http_status=500, auth_ctx=ctx)


def _send(handler, code: int, body: bytes = b"", ctype: str | None = None,
          extra: dict | None = None, *, close: bool = False) -> None:
    handler.send_response(code)
    if ctype:
        handler.send_header("Content-Type", ctype)
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-store")
    for key, value in (extra or {}).items():
        handler.send_header(key, value)
    if close:
        handler.send_header("Connection", "close")
        handler.close_connection = True
    handler.end_headers()
    if body:
        try:
            handler.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass


def _json(handler, code: int, obj, extra: dict | None = None,
          *, close: bool = False) -> None:
    body = json.dumps(obj, ensure_ascii=False,
                      separators=(",", ":")).encode("utf-8")
    _send(handler, code, body, "application/json; charset=utf-8", extra,
          close=close)


def _empty(handler, code: int, extra: dict | None = None) -> None:
    _send(handler, code, b"", None, extra)


def _envelope(code: str, message: str, hint: str | None = None) -> dict:
    return make_error_envelope(code, message, hint=hint or "")["error"]


def _err(handler, status: int, code: str, message: str, *, hint: str | None = None,
         extra: dict | None = None, close: bool = False) -> None:
    """Layer 1 错误：标准 `{ok:false,error:{code,message,retryable,hint}}` 体。"""
    _json(handler, status, {"ok": False, "error": _envelope(code, message, hint)},
          extra, close=close)


def _drain(handler) -> bool:
    """仅在 CL 合法且 ≤1MiB 时排空，返回是否安全排空（防 keep-alive desync）。"""
    if "chunked" in (handler.headers.get("Transfer-Encoding") or "").lower():
        return False
    raw_cl = handler.headers.get("Content-Length")
    if raw_cl is None:
        return True
    try:
        length = int(raw_cl)
    except (TypeError, ValueError):
        return False
    if length < 0 or length > MAX_BODY:
        return False
    if length > 0:
        try:
            handler.rfile.read(length)
        except OSError:
            return False
    return True


def _accept_mode(handler) -> str:
    """json | sse | none。缺省/含 application/json/*/* ⇒ json。"""
    accept = (handler.headers.get("Accept") or "").strip().lower()
    if not accept or "application/json" in accept or "*/*" in accept:
        return "json"
    if "text/event-stream" in accept:
        return "sse"
    return "none"


def _rpc(handler, mid, obj, *, code: int = 200) -> None:
    """JSON-RPC 单响应：默认 JSON；仅 SSE 客户端回单帧 event-stream。"""
    mode = _accept_mode(handler)
    if mode == "none":
        return _err(handler, 406, "bad_request", "not-acceptable",
                    hint="Accept 须为 application/json 或 text/event-stream")
    if mode == "sse":
        frame = ("event: message\ndata: "
                 + json.dumps(obj, ensure_ascii=False,
                              separators=(",", ":"))
                 + "\n\n").encode("utf-8")
        return _send(handler, code, frame,
                     "text/event-stream; charset=utf-8")
    return _json(handler, code, obj)


def _rpc_result(handler, mid, result) -> None:
    _rpc(handler, mid, {"jsonrpc": "2.0", "id": mid, "result": result})


def _rpc_error(handler, mid, message: str, *, jsonrpc_code: int, hint: str) -> None:
    """Layer 2：HTTP 200 + make_jsonrpc_error(bad_request, rpc 标准 4 码)。"""
    obj = make_jsonrpc_error("bad_request", message, request_id=mid,
                             hint=hint, jsonrpc_code=jsonrpc_code)
    _rpc(handler, mid, obj)


def _load_provider():
    """延迟 import T2 的 `webui_mcp_tools`；缺失 ⇒ None（工具不可用）。"""
    try:
        import webui_mcp_tools                  # noqa: PLC0415 — 冻结契约：延迟 import
    except Exception:                          # noqa: BLE001
        return None
    return webui_mcp_tools


def _norm_auth(auth: dict | None) -> dict:
    ctx = dict(auth or {})
    if not ctx.get("auth_mode"):
        ctx["auth_mode"] = "oauth" if ctx.get("oauth") else "machine-token"
    ctx.setdefault("client_id", None)
    if not ctx.get("node_name"):
        ctx["node_name"] = str(ctx.get("machine") or ctx.get("client_id") or "")
    return ctx


def _tool_response(handler, mid, payload: dict, is_error: bool) -> None:
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    _rpc_result(handler, mid, {
        "content": [{"type": "text", "text": text}],
        "structuredContent": payload,
        "isError": bool(is_error)})


def handle_mcp_get(handler) -> None:
    """GET 不做 SSE 长连：405 + Allow: POST + bad_request 信封。"""
    _drain(handler)
    _err(handler, 405, "bad_request", "method-not-allowed",
         hint="MCP Streamable HTTP 端点仅支持 POST /mcp", extra={"Allow": "POST"})


def handle_mcp_delete(handler) -> None:
    """无会话管理（stateless）：DELETE 405 + Allow: POST。"""
    _drain(handler)
    _err(handler, 405, "bad_request", "method-not-allowed",
         hint="MCP Streamable HTTP 端点仅支持 POST /mcp", extra={"Allow": "POST"})


def handle_mcp_post(handler, gw, *, tool_provider=None) -> None:
    """POST /mcp 唯一入口；严格按 spec 闸序执行。"""
    remote = _remote(handler)
    auth = verify_machine_token(gw.data, handler.headers)
    if auth is None:                     # 批56 T1 双轨第二腿：OAuth Access Token
        auth = verify_access_token(gw.data, handler.headers)
    if auth is None:
        drained = _drain(handler)
        store = getattr(gw, "mcp_enroll", None)
        if store is not None and origin_allowed(
                handler.headers.get("Origin") or ""):
            try:
                store.record(gw.data, handler.headers, remote)
            except Exception:            # noqa: BLE001 — 入队失败不影响 401
                pass
        if store is None or store.should_audit_denied(remote):
            _audit("", "", "", "mcp", "unauthorized", remote=remote,
                   http_status=401, auth_ctx=None)
        return _err(
            handler, 401, "unauthorized", "unauthorized", hint=_UNAUTH_HINT,
            extra={"WWW-Authenticate": unauthorized_header(
                gw.data, getattr(getattr(gw, "args", None), "base", "") or "")},
            close=not drained)

    ctx = _norm_auth(auth)
    machine = str(ctx.get("machine") or "")
    token_id = str(ctx.get("token_id") or "")
    origin = handler.headers.get("Origin") or ""
    if origin and not origin_allowed(origin):
        drained = _drain(handler)
        _audit(machine, token_id, "", "mcp", "origin_denied",
               remote=remote, http_status=403, auth_ctx=ctx)
        return _err(handler, 403, "forbidden", "forbidden-origin",
                    hint="Origin 不在 MCP_ALLOWED_ORIGINS 白名单",
                    close=not drained)

    te = (handler.headers.get("Transfer-Encoding") or "").lower()
    if "chunked" in te:
        _audit(machine, token_id, "", "mcp", "chunked_rejected",
               remote=remote, http_status=400, auth_ctx=ctx)
        return _err(handler, 400, "bad_request", "chunked-not-supported",
                    hint="请用 Content-Length 发送单条 JSON-RPC 请求", close=True)
    raw_cl = handler.headers.get("Content-Length")
    if raw_cl is None:
        _audit(machine, token_id, "", "mcp", "length_required",
               remote=remote, http_status=411, auth_ctx=ctx)
        return _err(handler, 411, "bad_request", "length-required",
                    hint="请提供合法的 Content-Length 头")
    try:
        length = int(raw_cl)
    except (TypeError, ValueError):
        _audit(machine, token_id, "", "mcp", "bad_length",
               remote=remote, http_status=411, auth_ctx=ctx)
        return _err(handler, 411, "bad_request", "length-required",
                    hint="请提供合法的 Content-Length 头")
    if length < 0:
        return _err(handler, 411, "bad_request", "length-required",
                    hint="请提供合法的 Content-Length 头")
    if length > MAX_BODY:
        _audit(machine, token_id, "", "mcp", "payload_too_large",
               remote=remote, http_status=413, auth_ctx=ctx)
        return _err(handler, 413, "payload_too_large", "payload-too-large",
                    hint="请求体不得超过 1MiB", close=True)
    ctype = (handler.headers.get("Content-Type") or "").lower()
    if "application/json" not in ctype:
        drained = _drain(handler)
        _audit(machine, token_id, "", "mcp", "unsupported_media_type",
               remote=remote, http_status=415, auth_ctx=ctx)
        return _err(handler, 415, "bad_request", "unsupported-media-type",
                    hint="Content-Type 须为 application/json", close=not drained)

    if not _SEM.acquire(timeout=1.0):
        drained = _drain(handler)
        _audit(machine, token_id, "", "mcp", "rate_limited",
               remote=remote, http_status=429, auth_ctx=ctx)
        return _err(handler, 429, "rate_limited", "rate_limited",
                    hint="并发请求已满，请按 Retry-After 退避重试",
                    extra={"Retry-After": "1"}, close=not drained)
    try:
        try:
            raw = handler.rfile.read(length) if length else b""
        except OSError:
            raw = b""
        try:
            _dispatch_body(handler, gw, raw, ctx, remote, tool_provider)
        except Exception as exc:            # noqa: BLE001 — 最后防线，不裸断连接
            _audit_exc("mcp", exc, ctx, "", remote)
            _err(handler, 500, "internal_error", "internal error",
                 hint="服务端内部错误，请稍后重试")
    finally:
        _SEM.release()


def _dispatch_body(handler, gw, raw: bytes, ctx: dict, remote: str,
                   tool_provider) -> None:
    machine = str(ctx.get("machine") or "")
    token_id = str(ctx.get("token_id") or "")
    try:
        msg = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        _audit(machine, token_id, "", "jsonrpc", "parse_error",
               remote=remote, http_status=200, auth_ctx=ctx)
        return _rpc_error(handler, None, "Parse error", jsonrpc_code=-32700,
                          hint="请求体须为合法 JSON-RPC 2.0 JSON")
    if isinstance(msg, list):
        _audit(machine, token_id, "", "jsonrpc", "batch_rejected",
               remote=remote, http_status=200, auth_ctx=ctx)
        return _rpc_error(handler, None, "Batch not supported", jsonrpc_code=-32600,
                          hint="仅支持单条 JSON-RPC 2.0 请求（不支持 batch）")
    if not isinstance(msg, dict):
        return _rpc_error(handler, None, "Invalid Request", jsonrpc_code=-32600,
                          hint="请求体须为 JSON-RPC 2.0 对象")

    method = msg.get("method")
    mid = msg.get("id")
    if not isinstance(method, str) or not method:
        return _rpc_error(handler, mid, "Invalid Request", jsonrpc_code=-32600,
                          hint="method 必须是非空字符串")
    if method != "initialize":
        try:
            negotiate_protocol_header(handler.headers.get("MCP-Protocol-Version"))
        except ContractError as exc:
            _audit(machine, token_id, "", "mcp", "bad_protocol_header",
                   remote=remote, http_status=400, auth_ctx=ctx)
            return _err(handler, 400, "bad_request", exc.message, hint=exc.hint)
    if "id" not in msg or method.startswith("notifications/"):
        return _empty(handler, 202)

    if method == "initialize":
        params = msg.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _rpc_error(handler, mid, "Invalid params", jsonrpc_code=-32602,
                              hint="initialize params 必须为对象")
        requested = str(params.get("protocolVersion") or "")
        version = negotiate_protocol_version(requested)
        _audit(machine, token_id, "", "initialize", "ok", remote=remote,
               http_status=200, auth_ctx=ctx)
        return _rpc_result(handler, mid, {
            "protocolVersion": version,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "mqtt-agent", "version": MQTT_AGENT_VERSION},
            "instructions": V2_MCP_INSTRUCTIONS})

    if method == "ping":
        _audit(machine, token_id, "", "ping", "ok", remote=remote,
               http_status=200, auth_ctx=ctx)
        return _rpc_result(handler, mid, {})

    if method in ("tools/list", "tools/call"):
        provider = tool_provider if tool_provider is not None else _load_provider()
        if provider is None:
            _audit(machine, token_id, "", method, "tools_unavailable",
                   remote=remote, http_status=500, auth_ctx=ctx)
            return _err(handler, 500, "internal_error", "Cloud tools unavailable",
                        hint="工具模块不可用，请检查服务端部署")
        if method == "tools/list":
            try:
                tools = getattr(provider, "CLOUD_TOOLS", None)
                if not isinstance(tools, list):
                    raise TypeError("CLOUD_TOOLS 必须是 list")
            except Exception as exc:        # noqa: BLE001
                _audit_exc("tools/list", exc, ctx, "", remote)
                return _err(handler, 500, "internal_error", "internal error",
                            hint="服务端内部错误，请稍后重试")
            _audit(machine, token_id, "", "tools/list", "ok", remote=remote,
                   http_status=200, auth_ctx=ctx)
            return _rpc_result(handler, mid, {"tools": tools})
        return _dispatch_tool(handler, gw, provider, msg, mid, ctx, remote)

    _audit(machine, token_id, "", str(method), "method_not_found",
           remote=remote, http_status=200, auth_ctx=ctx)
    return _rpc_error(handler, mid, f"Method not found: {method}",
                      jsonrpc_code=-32601,
                      hint="支持方法：initialize / ping / tools/list / tools/call")


def _audit_meta(provider, args, payload) -> dict:
    fn = getattr(provider, "audit_context", None)
    if callable(fn):
        try:
            meta = fn(args, payload)
            if isinstance(meta, dict):
                return {"actor": str(meta.get("actor") or ""),
                        "msg_id": str(meta.get("msg_id") or ""),
                        "target": str(meta.get("target") or "")}
        except Exception:                   # noqa: BLE001
            pass
    return {"actor": "", "msg_id": "", "target": ""}


def _rate_check(gw, bucket: str) -> tuple[bool, float]:
    limiter = getattr(gw, "v2_limiter", None)
    if limiter is None or not callable(getattr(limiter, "check", None)):
        return True, 0.0
    allowed, retry = limiter.check("mcp_tools_call", bucket)
    return bool(allowed), float(retry or 0.0)


def _dispatch_tool(handler, gw, provider, msg: dict, mid, ctx: dict,
                   remote: str) -> None:
    machine = str(ctx.get("machine") or "")
    token_id = str(ctx.get("token_id") or "")
    params = msg.get("params")
    if not isinstance(params, dict):
        return _rpc_error(handler, mid, "Invalid params", jsonrpc_code=-32602,
                          hint="tools/call params 必须为对象（name/arguments）")
    name = params.get("name")
    arguments = params.get("arguments")
    if arguments is None:
        arguments = {}
    if not isinstance(name, str) or not name or not isinstance(arguments, dict):
        return _rpc_error(handler, mid, "Invalid params", jsonrpc_code=-32602,
                          hint="name 为非空字符串，arguments 必须为对象")
    names = getattr(provider, "CLOUD_TOOL_NAMES", None) or ()
    actor_raw = arguments.get("agent") if isinstance(arguments.get("agent"), str) else ""
    pre_meta = _audit_meta(provider, arguments, None)
    actor = pre_meta["actor"] or actor_raw
    bucket_kind = "write" if name == "bus_send" else "read"
    bucket = f"tok:{token_id or ctx.get('client_id') or machine}:{bucket_kind}"
    allowed, retry = _rate_check(gw, bucket)
    if not allowed:
        retry_s = max(1, int(math.ceil(retry)))
        _audit(machine, token_id, actor, name, "rate_limited", remote=remote,
               http_status=429, auth_ctx=ctx)
        return _err(handler, 429, "rate_limited", "rate_limited",
                    hint="工具调用频率超限，请按 Retry-After 退避重试",
                    extra={"Retry-After": str(retry_s)})
    if name not in names:
        _audit(machine, token_id, actor, name, "unknown_tool", remote=remote,
               http_status=200, auth_ctx=ctx)
        payload, is_err = make_mcp_tool_error(
            "unknown_tool", f"未知工具：{name}", hint=_UNKNOWN_TOOL_HINT)
        return _tool_response(handler, mid, payload, is_err)
    try:
        result = provider.dispatch_cloud_tool(gw, ctx, name, arguments)
        if not (isinstance(result, tuple) and len(result) == 2):
            raise TypeError("dispatch_cloud_tool 必须返回 (payload, is_error)")
        payload, is_error = result
        if not isinstance(payload, dict):
            raise TypeError("dispatch payload 必须是 dict")
    except Exception as exc:                # noqa: BLE001 — 业务错误不炸连接
        _audit_exc(name, exc, ctx, actor, remote)
        return _err(handler, 500, "internal_error", "internal error",
                    hint="服务端内部错误，请稍后重试")
    is_error = bool(is_error)
    if isinstance(payload.get("error"), dict) and not payload["error"].get("hint"):
        payload["error"]["hint"] = "请根据错误码与 message 修正后重试"
    meta = _audit_meta(provider, arguments, payload)
    _audit(machine, token_id, meta["actor"] or actor, name,
           "error" if is_error else "ok", remote=remote, http_status=200,
           auth_ctx=ctx, msg_id=meta["msg_id"], target=meta["target"])
    return _tool_response(handler, mid, payload, is_error)


# 供 T1 测试注入/恢复（生产路径不使用）
def _set_semaphore_for_test(value) -> object:
    global _SEM
    old = _SEM
    _SEM = value
    return old


def _as_namespace(**kw):
    """小工具：给 fake gw 构造简单属性袋（测试用）。"""
    return types.SimpleNamespace(**kw)

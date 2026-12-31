"""批61 T2：v2.0 MCP / 错误契约纯函数共享底座（IN-02 / IN-03 / IN-04 冻结真源）。

边界（spec §三冻结表 + §3.2 T2）：仅 import stdlib；零外部 I/O；扁平顶层 `code/v2_*.py`
（禁子包）；批 62 W0 起仅显式白名单模块可 import `v2_*`（冻结禁区仍严禁），不改任何
未接入运行路径行为。
常量真源与总契约 `docs/guides/v2.0-protocol-and-api-contract.md` 内嵌 `contract:mcp-tools` /
`contract:error-codes` JSON 块深度相等（矩阵格 `b61-v2-mcp-schema-and-update` 守门）：
`V2_ERROR_CATALOG`（14 码双射）、`V2_MCP_TOOL_NAMES` / `V2_QUERY_SCOPES` / `V2_PROTOCOL_VERSIONS`
/ `V2_MCP_TOOLS`（强类型 Schema，全 4 工具 `agent` 必填进 `required`）/ `V2_MCP_INSTRUCTIONS`（≤2048B）。
纯函数：错误信封三层映射、多目标发送聚合、递归强类型守门、`bus_send` / `bus_query`
参数边界、protocolVersion 协商。不做地址完整解析与 Wake 状态机。
"""
from __future__ import annotations

import re
from typing import Any


class ContractError(ValueError):
    """契约级拒绝：`code` 必为 `V2_ERROR_CATALOG` 登记码，`envelope()` 给统一错误体。"""

    def __init__(self, code: str, message: str, *, hint: str | None = None,
                 details: Any = None):
        super().__init__(message)
        self.code, self.message, self.hint, self.details = code, message, hint, details

    def envelope(self) -> dict:
        return make_error_envelope(self.code, self.message, hint=self.hint,
                                   details=self.details)


class SchemaViolation(ValueError):
    """强类型 Schema 守门失败：`violations` 汇总全部违规（非首错即停）。"""

    def __init__(self, violations: list[str]):
        super().__init__("；".join(violations))
        self.violations = list(violations)


# ═══════════════════════════════ IN-02 统一错误信封与 14 码目录
# code → {http_status, jsonrpc_layer, retryable}；插入顺序即 spec §三编号，禁重排。
# layer：http / rpc 仅 HTTP 或 JSON-RPC 层；tool 仅 tools/call 业务层（HTTP 200 +
# isError=true）；*_or_* 两层皆可出现。
V2_ERROR_CATALOG: dict[str, dict[str, Any]] = {
    "bad_request":        {"http_status": 400, "jsonrpc_layer": "http_or_rpc",  "retryable": False},
    "invalid_args":       {"http_status": 400, "jsonrpc_layer": "tool",         "retryable": False},
    "semantic_conflict":  {"http_status": 422, "jsonrpc_layer": "tool",         "retryable": False},
    "unauthorized":       {"http_status": 401, "jsonrpc_layer": "http",         "retryable": False},
    "forbidden":          {"http_status": 403, "jsonrpc_layer": "tool_or_http", "retryable": False},
    "not_found":          {"http_status": 404, "jsonrpc_layer": "tool_or_http", "retryable": False},
    "ambiguous_target":   {"http_status": 409, "jsonrpc_layer": "tool",         "retryable": False},
    "lease_conflict":     {"http_status": 409, "jsonrpc_layer": "http",         "retryable": True},
    "invalid_ack_token":  {"http_status": 422, "jsonrpc_layer": "tool",         "retryable": False},
    "payload_too_large":  {"http_status": 413, "jsonrpc_layer": "http",         "retryable": False},
    "rate_limited":       {"http_status": 429, "jsonrpc_layer": "http",         "retryable": True},
    "unknown_tool":       {"http_status": 400, "jsonrpc_layer": "tool",         "retryable": False},
    "broker_unavailable": {"http_status": 503, "jsonrpc_layer": "tool_or_http", "retryable": True},
    "internal_error":     {"http_status": 500, "jsonrpc_layer": "tool_or_http", "retryable": True},
}
V2_ERROR_CODES: tuple[str, ...] = tuple(V2_ERROR_CATALOG)

# 1.17.x 散码 → v2 码（旧码合并多种成因时取主成因）：MCP tool 层 + HTTP 层 `{"error"}`。
OLD_TO_NEW_ERROR_MAP: dict[str, str] = {
    "invalid_args": "invalid_args", "invalid_agent": "invalid_args", "unknown_agent": "not_found",
    "forbidden": "forbidden", "ambiguous_msg_id": "ambiguous_target",
    "invalid_ack_token": "invalid_ack_token", "broker_unavailable": "broker_unavailable",
    "send_failed": "broker_unavailable", "reply_failed": "not_found", "unknown_tool": "unknown_tool",
    "group_send_failed": "broker_unavailable", "group_history_failed": "internal_error",
    "doctor_failed": "internal_error", "internal_error": "internal_error",
    "unauthorized": "unauthorized", "csrf": "forbidden", "password-mode": "semantic_conflict",
    "rate-limited": "rate_limited", "too_many_streams": "rate_limited",
    "not-found": "not_found", "no-card": "not_found", "message_not_found": "not_found",
    "rollback_image_missing": "not_found", "busy": "lease_conflict",
    "updater-unreachable": "internal_error", "bad-json": "bad_request", "bad_param": "bad_request",
    "bad_namespace": "bad_request", "bad-room": "bad_request", "invalid_msg_id": "bad_request",
    "invalid_limit": "bad_request", "invalid_days": "bad_request",
}
assert all(v in V2_ERROR_CATALOG for v in OLD_TO_NEW_ERROR_MAP.values())


def _layers(code: str) -> set[str]:
    return set(V2_ERROR_CATALOG[code]["jsonrpc_layer"].split("_or_"))


def make_error_envelope(code: str, message: str, *, hint: str | None = None,
                        retryable: bool | None = None, details: Any = None) -> dict:
    """统一错误体 `{ok:false, error:{code,message,retryable,hint[,details]}}`；`retryable=None`
    取目录缺省，显式传入仅允许与目录同值（防信封自相矛盾）；`hint` 缺省为空串（强类型宿主恒 string）。"""
    if code not in V2_ERROR_CATALOG:
        raise ValueError(f"未登记错误码：{code!r}")
    want = V2_ERROR_CATALOG[code]["retryable"]
    if retryable is not None and bool(retryable) is not want:
        raise ValueError(f"{code}.retryable 目录为 {want}，信封不得改写为 {retryable}")
    return {"ok": False, "error": {
        "code": code, "message": str(message), "retryable": want, "hint": hint if hint is not None else "",
        **({"details": details} if details is not None else {})}}


def make_mcp_tool_error(code: str, message: str, *, hint: str | None = None,
                        details: Any = None) -> tuple[dict, bool]:
    """`tools/call` 业务错：HTTP 200 + `result.isError=true`，返回 `(payload, True)`。"""
    if "tool" not in _layers(code):
        raise ValueError(f"{code} 不属 tool 层（{_layers(code)}），不得走 tools/call 业务错")
    return make_error_envelope(code, message, hint=hint, details=details), True


def make_jsonrpc_error(code: str, message: str, *, request_id: Any = None,
                       hint: str | None = None, jsonrpc_code: int | None = None) -> dict:
    """JSON-RPC 传输层错：`error.data` 携带 v2 码；仅 `rpc` 层码可用；`jsonrpc_code` 限标准 4 码。"""
    if "rpc" not in _layers(code):
        raise ValueError(f"{code} 不属 rpc 层（{_layers(code)}）")
    jc = -32600 if jsonrpc_code is None else int(jsonrpc_code)
    if jc not in (-32700, -32600, -32601, -32602): raise ValueError(f"JSON-RPC 码仅允许标准 4 码：{jc}")
    return {"jsonrpc": "2.0", "id": request_id,
            "error": {"code": jc, "message": str(message),
                      "data": make_error_envelope(code, message, hint=hint)["error"]}}


def _item_error(err: Any) -> dict:
    """逐项错误归一为完整信封 `error`：ContractError / 信封 dict / 裸码 / 其他。"""
    if isinstance(err, ContractError):
        return err.envelope()["error"]
    if isinstance(err, dict) and isinstance((e := err.get("error")), dict):
        if isinstance(e.get("retryable"), bool) and "hint" in e:
            return dict(e)
        err = e.get("code", "internal_error")
    code = err if isinstance(err, str) and err in V2_ERROR_CATALOG else "internal_error"
    return make_error_envelope(code, str(err or "发送失败"))["error"]


def make_multi_send_result(results: list[dict]) -> dict:
    """多目标发送聚合：全成 `ok`；部分成 `ok+partial`；全败 `ok:false` + 顶层 `error`。
    每项 `{"to", "ok"[, "msg_id"][, "error"]}`；逐项错误独立，顶层码取全败公共码。"""
    items, codes = [], []
    for raw in results:
        it = {"to": raw.get("to"), "ok": bool(raw.get("ok"))}
        if raw.get("msg_id") is not None:
            it["msg_id"] = raw["msg_id"]
        if not it["ok"]:
            it["error"] = _item_error(raw.get("error"))
            codes.append(it["error"]["code"])
        items.append(it)
    n_ok = sum(1 for i in items if i["ok"])
    out = {"ok": n_ok > 0, "partial": 0 < n_ok < len(items), "results": items}
    if n_ok == 0:
        common = codes[0] if codes and len(set(codes)) == 1 else "internal_error"
        out["error"] = make_error_envelope(
            common, "全部目标发送失败", details={"failed": len(items)})["error"]
    return out


# ═══════════════════════════════ IN-03 CSRF 门与限速策略表（现网基线导出）
V2_AUTH_GATE_ORDER: tuple[str, ...] = ("auth", "csrf", "body")   # 401 先于 403（A-6a）
V2_CSRF_EXEMPT_PREFIXES: tuple[str, ...] = (
    "/api/admin/login",     # Bearer 一次性注入：无环境凭据，CSRF 不适用
    "/mcp", "/wake",        # OAuth 2.1 / 机器 Token 走 Authorization 头（含 /mcp/wake/*）
    "/oauth",               # OAuth 协议端点（授权码 + PKCE，非 cookie 会话）
    "/.well-known/oauth-",  # 发现文档（只读）
)
_OAUTH = {"key": "bucket", "capacity": 30.0, "refill_per_s": 3.0, "http_status": 429,
          "source": "OAuthRateBucket"}
_V2_NEW = "v2"   # 现网无限速，v2 新增 per-token 桶；数值为契约缺省，批 62 落地可按 spec 调整
_V2_TOKEN = {"key": "token", "capacity": 60.0, "refill_per_s": 1.0,
             "http_status": 429, "source": _V2_NEW}
V2_RATE_LIMIT_POLICY: dict[str, dict[str, Any]] = {
    "login": {"key": "remote", "max_fails": 5, "window_s": 300.0, "lock_s": 300.0,
              "http_status": 429, "source": "webui_auth"},
    "oauth_authorize": dict(_OAUTH), "oauth_token": dict(_OAUTH),
    "oauth_revoke": dict(_OAUTH), "oauth_probe": dict(_OAUTH),
    "mcp_enroll_ip": {"key": "remote", "limit": 5, "window_s": 900.0,
                      "http_status": 429, "source": "webui_mcp_enroll"},
    "mcp_enroll_pending": {"capacity": 16, "ttl_s": 900.0, "source": "webui_mcp_enroll"},
    "mcp_enroll_denied": {"window_s": 60.0, "max_buckets": 1024, "source": "webui_mcp_enroll"},
    "wake_streams": {"max_streams": 32, "max_streams_per_machine": 4,
                     "http_status": 429, "source": "webui_wake_hub"},
    "mcp_tools_call": dict(_V2_TOKEN),
    "wake_control": {**_V2_TOKEN, "paths": ("lease", "ack", "backlog", "offline")},
}


# ═══════════════════════════════ IN-04 MCP 4 工具强类型 Schema
V2_MCP_TOOL_NAMES: tuple[str, ...] = ("bus_send", "bus_brief", "bus_query", "bus_doctor")
V2_QUERY_SCOPES: tuple[str, ...] = ("messages", "group", "seats", "outbox")
V2_PROTOCOL_VERSIONS: tuple[str, ...] = ("2025-03-26", "2025-06-18")
V2_PROTOCOL_LATEST = V2_PROTOCOL_VERSIONS[-1]
V2_INSTRUCTIONS_MAX_BYTES = 2048


def negotiate_protocol_version(requested: Any) -> str:
    """`initialize.params.protocolVersion` 协商：未命中（含缺省/非法）回落 LATEST。"""
    return requested if requested in V2_PROTOCOL_VERSIONS else V2_PROTOCOL_LATEST


def negotiate_protocol_header(raw: str | None) -> str:
    """`MCP-Protocol-Version` 请求头：缺失兼容（回落 LATEST），非法 → bad_request。"""
    if raw is None or not str(raw).strip():
        return V2_PROTOCOL_LATEST
    if raw in V2_PROTOCOL_VERSIONS:
        return raw
    raise ContractError("bad_request", f"非法 MCP-Protocol-Version：{raw!r}",
                        hint=f"合法值：{', '.join(V2_PROTOCOL_VERSIONS)}")


def _str(desc: str, **kw: Any) -> dict:
    return {"type": "string", "description": desc, **kw}


def _typed(typ: str, desc: str, default: Any) -> dict:
    return {"type": typ, "description": desc, **({"default": default} if default is not None else {})}


def _tool(name: str, desc: str, props: dict, required: list[str]) -> dict:
    return {"name": name, "description": desc,
            "inputSchema": {"type": "object", "properties": props, "required": required, "additionalProperties": False}}


_AGENT_DESC = "操作席位 `<ns>/<seat>`（跨实例 `<inst>:<ns>/<seat>`），禁裸 id。"
_TO_DESC = "收件人数组（禁空）；同 space 可省 `<ns>/`，`self` 指本席；与 `room` 互斥。"
_REPLY_DESC = "被回复 msg_id（8..32 hex 前缀）；私→群禁，群→私配 `to`；私信回复自动标读。"
_WAKE_DESC = "false 静默投递不唤醒（群聊同时清空 @mention）。"
_TRACK_DESC = "是否追回票（私聊默认 true，群聊默认 false）。"

V2_MCP_TOOLS: list[dict[str, Any]] = [
    _tool("bus_send", "发私信/群聊/回复。`to` 与 `room` 互斥；`reply_to` 可省目标反查原通道；部分失败 `ok:true+partial:true`。", {
              "agent": _str(_AGENT_DESC),
              "body": _str("非空正文。"),
              "to": {"type": "array", "items": {"type": "string"}, "description": _TO_DESC},
              "room": _str("本 space 群房间名；与 `to` 互斥。"),
              "reply_to": _str(_REPLY_DESC),
              "reply_to_origin_instance": _str("跨实例回复的原信 origin_instance。"),
              "wake": _typed("boolean", _WAKE_DESC, True),
              "track": _typed("boolean", _TRACK_DESC, None),
              "client_msg_id": _str("幂等键（可选）。"),
          }, ["agent", "body"]),
    _tool("bus_brief", "聚合本席状态、在岗活性、未读私信与默认群红点。调用即自动标读本次返回私信（`limit=0` 不标私信）；只读窥探用 `bus_query(scope=\"messages\",include_read=false)`；`wake ack direct` 已标读时返回 0 未读属正常。", {
              "agent": _str(_AGENT_DESC),
              "limit": _typed("integer", "返回并标读的未读私信上限 0..2000（0 不标私信）。", 20),
          }, ["agent"]),
    _tool("bus_query", "纯只读检索（零标读副作用）：`messages`/`group`/`seats`/`outbox`。", {
              "agent": _str(_AGENT_DESC),
              "scope": _str("检索域。", enum=list(V2_QUERY_SCOPES)),
              "msg_id": _str("8..32 位小写 hex 单查（支持 `messages`/`group`）。"),
              "room": _str("群房间名（`group`/`outbox`）。", default="default"),
              "peer_ns": _str("space 过滤（`seats`，`*` 为全部）。"),
              "include_read": _typed("boolean", "`messages` 是否含已读。", True),
              "unreplied_only": _typed("boolean", "`outbox` 仅未回票。", False),
              "since": _str("时间下界（ISO-8601 或相对量）。"),
              "limit": _typed("integer", "条数上限 1..2000。", 50),
          }, ["agent", "scope"]),
    _tool("bus_doctor", "云端只读体检（链路/归档/鉴权上下文，启用联邦时自动附联邦诊断）。", {
              "agent": _str(_AGENT_DESC),
          }, ["agent"]),
]

V2_MCP_INSTRUCTIONS = "\n".join((
    "mqtt-agent v2 云端总线 MCP（4 工具）。`agent` 必填 `<ns>/<seat>`（跨实例 `<inst>:<ns>/<seat>`），禁裸 id 与 `@`。",
    "bus_brief：聚合状态、未读私信与默认群红点；调用即自动标读本次返回私信（`limit=0` 不标私信）。`wake ack direct` 先标读后返 0 未读属正常；只读窥探用 `bus_query(scope=\"messages\",include_read=false)`。",
    "bus_query：纯只读，`scope=messages|group|seats|outbox`；单查传 `msg_id`（8..32 hex 前缀）。",
    "bus_send：私聊 `to:string[]`（同 space 可省 `<ns>/`，`self` 指本席），群聊 `room`（互斥）；`reply_to` 可省目标，私→群禁，私信回复自动标读；`wake=false` 静默。",
    "bus_doctor：只读体检（启用联邦时自动附联邦诊断）。错误体 `{ok:false,error:{code,message,retryable,hint}}`。",
))
assert len(V2_MCP_INSTRUCTIONS.encode("utf-8")) <= V2_INSTRUCTIONS_MAX_BYTES

# 旧 7 工具 → 新 4 工具能力对照（params = 旧键→新键；retired = 显式退役参数）。
V2_OLD_TO_NEW_CAPABILITIES: dict[str, dict[str, Any]] = {
    "bus_send": {"tool": "bus_send", "params": {"to": "to", "body": "body", "wake": "wake",
                                                "track": "track", "reply_to": "reply_to"},
                 "retired": {"no_check": "已移除"}},
    "bus_reply": {"tool": "bus_send", "params": {"msg_id": "reply_to", "body": "body", "to": "to",
                                                 "wake": "wake", "track": "track"},
                  "retired": {"no_mark_read": "已移除（私信回复恒自动标读）"}},
    "bus_group_send": {"tool": "bus_send", "params": {"body": "body", "room": "room",
                                                      "reply_to": "reply_to", "wake": "wake",
                                                      "track": "track"},
                       "retired": {"target_ns": "已移除（群聊限本 space）",
                                   "no_auto_mention": "已移除"}},
    "bus_brief": {"tool": "bus_brief", "params": {"private_limit": "limit"},
                  "retired": {"ack_token": "已移除（调用即自动标读）",
                              "compact": "已移除（固定精简投影）",
                              "include_group": "已移除（群正文走 bus_query）",
                              "room": "已移除（固定 default 房间红点）",
                              "peer_ns": "已移除", "group_limit": "已移除"}},
    "bus_inbox": {"tool": "bus_query", "scope": "messages", "params": {
        "msg_id": "msg_id", "include_read": "include_read", "since": "since", "limit": "limit"},
        "retired": {"ack_token": "已移除（bus_brief 自动标读）"}},
    "bus_group_history": {"tool": "bus_query", "scope": "group",
                          "params": {"room": "room", "since": "since", "limit": "limit"}},
    "bus_doctor": {"tool": "bus_doctor", "params": {},
                   "retired": {"profile": "stdio MCP 退役", "url": "stdio MCP 退役",
                               "include_federation": "已移除（按联邦启用态自动输出）"}},
}

# 每个 scope 允许的过滤键（跨域键 ⇒ semantic_conflict）。
V2_QUERY_SCOPE_KEYS: dict[str, tuple[str, ...]] = {
    "messages": ("msg_id", "include_read", "since", "limit"),
    "group": ("msg_id", "room", "since", "limit"),
    "seats": ("peer_ns",),
    "outbox": ("room", "unreplied_only", "since", "limit"),
}
_MSG_ID_RE = re.compile(r"[0-9a-f]{8,32}\Z")
_COMMON_KEYS = ("agent", "scope")
_AGENT_HINT = "agent 必带 space：<ns>/<seat>（跨实例 <instance_id>:<ns>/<seat>）"
_SEND_KEYS = ("body", "to", "room", "reply_to", "reply_to_origin_instance",
              "wake", "track", "client_msg_id")
# schema 中性默认（批61 S2 P1-2）：强类型宿主物化 `inputSchema.default` 的值与 None 均不算显式传入（bus_query 两处判定共用）。
_NEUTRAL = (("room", "default"), ("include_read", True), ("unreplied_only", False), ("limit", 50))


def _bad(message: str, *, hint: str | None = None) -> ContractError:
    return ContractError("invalid_args", message, hint=hint)


def _conflict(message: str, *, hint: str | None = None) -> ContractError:
    return ContractError("semantic_conflict", message, hint=hint)


def _check_common(args: Any, allowed: tuple[str, ...]) -> dict:
    """对象形状 / 未知键 / `agent` 边界预检（完整解析归 v2_addressing）。"""
    if not isinstance(args, dict):
        raise _bad("arguments 必须是对象")
    unknown = sorted(set(args) - set(allowed) - {"agent"})
    if unknown:
        raise _bad(f"未知参数：{unknown}", hint=f"合法参数：{sorted(allowed)}")
    agent = args.get("agent")
    if agent is not None:
        if not isinstance(agent, str) or not agent.strip():
            raise _bad("agent 必须是非空字符串", hint=_AGENT_HINT)
        if "@" in agent:
            raise _bad(f"agent {agent!r} 含 @", hint="v2 已弃用 @，请用 <ns>/<seat>（跨实例 <instance_id>:<ns>/<seat>）")
        if "/" not in agent:
            raise _bad(f"agent {agent!r} 为裸 id：显式传入必带 space", hint=_AGENT_HINT)
    return args


def _str_arg(args: dict, key: str) -> str | None:
    v = args.get(key)
    if v is not None and (not isinstance(v, str) or not v.strip()):
        raise _bad(f"{key} 必须是非空字符串")
    return v


def _bool_arg(args: dict, key: str) -> bool | None:
    v = args.get(key)
    if v is not None and not isinstance(v, bool):
        raise _bad(f"{key} 必须是布尔值（收到 {type(v).__name__}）")
    return v


def _only_with(args: dict, owner: str, keys: tuple[str, ...]) -> None:
    """`keys` 仅在 `owner` 缺席时才视为冲突（组合语义非法）；None/False/"" 不算显式传入。"""
    hit = [k for k in keys if args.get(k) not in (None, False, "")]
    if hit:
        raise _conflict(f"{' / '.join(hit)} 仅与 {owner} 同用")


def validate_bus_send_args(args: Any, *, has_origin_kind: str | None = None) -> dict:
    """`bus_send` 纯参数边界校验；通过返回归一摘要，拒绝抛 `ContractError`。

    `has_origin_kind`：被回复信原通道 "private" / "group"；None=未知（交服务端）。
    `to`/`room` 互斥；`reply_to` 可单独成目标；群→私保留、私→群禁止；无目标且无
    `reply_to` ⇒ semantic_conflict；`to: []` / 裸 agent / 类型非法 ⇒ invalid_args。
    """
    if has_origin_kind not in (None, "private", "group"):
        raise ValueError("has_origin_kind 仅允许 None/'private'/'group'")
    _check_common(args, _SEND_KEYS)
    if not isinstance(args.get("body"), str) or not args["body"].strip():
        raise _bad("body 必填且为非空字符串")
    to = args.get("to")
    if to is not None:
        if not isinstance(to, list):
            raise _bad("to 必须是字符串数组 string[]", hint="禁逗号串；跨 ns 用 <ns>/<seat>")
        if not to:
            raise _bad("to 不得为空数组", hint="私聊至少一个收件人；群聊改传 room")
        for t in to:
            if not isinstance(t, str) or not t.strip() or any(c.isspace() for c in t):
                raise _bad(f"to 含非法收件人 {t!r}", hint="元素须为非空无空白字符串")
            if "@" in t:
                raise _bad(f"收件人 {t!r} 含 @",
                           hint="v2 已弃用 @，请用 <ns>/<seat>（跨实例 <instance_id>:<ns>/<seat>）")
    room = _str_arg(args, "room")
    if to is not None and room is not None:
        raise _conflict("to 与 room 互斥：私聊传 to，群聊传 room",
                        hint="回复群消息想走私聊请用 reply_to + to")
    reply_to = _str_arg(args, "reply_to")
    if reply_to is not None and not _MSG_ID_RE.fullmatch(reply_to):
        raise _bad(f"reply_to {reply_to!r} 非法", hint="须为 8..32 位小写 hex 的 msg_id 前缀")
    if to is None and room is None and reply_to is None:
        raise _conflict("缺少目标：to / room / reply_to 至少其一")
    if reply_to is None:
        _only_with(args, "reply_to", ("reply_to_origin_instance",))
    if reply_to is not None and room is not None and has_origin_kind == "private":
        raise _conflict("私→群回复禁止：原信为私信，reply_to 不可配 room",
                        hint="回复原信请省略 room，或改用 to 私聊其他席位")
    for key in ("wake", "track"):
        _bool_arg(args, key)
    for key in ("reply_to_origin_instance", "client_msg_id"):
        _str_arg(args, key)
    if reply_to is not None:
        channel = "reply_private" if (to is not None or has_origin_kind == "private") else \
            "reply_group" if (room is not None or has_origin_kind == "group") else "reply_unknown"
    else:
        channel = "private" if to is not None else "group"
    return {"channel": channel, "reply_to": reply_to,
            "mark_read": bool(reply_to and channel != "reply_group")}


_FORBIDDEN_SCHEMA_KEYS = ("oneOf", "anyOf", "allOf", "not", "nullable")
_ALLOWED_TYPES = ("object", "array", "string", "boolean", "integer", "number")


def _walk_schema(node: Any, path: str, out: list[str]) -> None:
    """递归校验：禁联合类型 / oneOf 族 / nullable / 无 items 数组 / 裸 object / 缺 description。"""
    if not isinstance(node, dict):
        out.append(f"{path}: schema 节点必须是对象")
        return
    out.extend(f"{path}: 禁用 {k}（强类型宿主不兼容）" for k in _FORBIDDEN_SCHEMA_KEYS if k in node)
    typ = node.get("type")
    if not isinstance(typ, str):
        out.append(f"{path}.type: 必须是字符串（禁联合类型）")
    elif typ not in _ALLOWED_TYPES:
        out.append(f"{path}.type: 非法类型 {typ!r}")
    if "enum" in node and (not isinstance(node["enum"], list) or not node["enum"]):
        out.append(f"{path}.enum: 必须是非空数组")
    if typ == "array":
        items = node.get("items")
        if isinstance(items, dict) and isinstance(items.get("type"), str):
            _walk_schema(items, f"{path}.items", out)
        else:
            out.append(f"{path}.items: array 必须带 items.type")
    if typ != "object":
        return
    props = node.get("properties")
    if not isinstance(props, dict) or not props:
        if node.get("additionalProperties") is not False:
            out.append(f"{path}: object 无 properties 且未 additionalProperties:false")
        return
    for name, sub in props.items():
        if not isinstance(sub, dict):
            out.append(f"{path}.properties.{name}: 必须是对象")
            continue
        if not isinstance(sub.get("description"), str) or not sub["description"].strip():
            out.append(f"{path}.properties.{name}: 缺非空 description")
        _walk_schema(sub, f"{path}.properties.{name}", out)


def validate_strict_mcp_schema(tools: Any) -> None:
    """递归强类型守门；通过返回 None，失败抛 `SchemaViolation`（汇总全部违规）。"""
    if not isinstance(tools, list) or not tools:
        raise SchemaViolation(["tools: 必须是非空数组"])
    out, names = [], []
    for i, tool in enumerate(tools):
        path = f"tools[{i}]"
        if not isinstance(tool, dict):
            out.append(f"{path}: 必须是对象")
            continue
        name, schema = tool.get("name"), tool.get("inputSchema")
        if not isinstance(name, str) or not name:
            out.append(f"{path}.name: 缺非空工具名")
            continue
        names.append(name)
        if not isinstance(tool.get("description"), str) or not tool["description"].strip():
            out.append(f"{path}.description: 缺非空 description")
        if not isinstance(schema, dict):
            out.append(f"{path}.inputSchema: 必须是对象")
            continue
        if schema.get("type") != "object":
            out.append(f"{path}.inputSchema.type: 必须是 object")
        if schema.get("additionalProperties") is not False:
            out.append(f"{path}.inputSchema.additionalProperties: 必须为 false")
        props = schema.get("properties")
        props = props if isinstance(props, dict) else {}
        req = schema.get("required")
        if not isinstance(req, list) or not all(isinstance(r, str) for r in req):
            out.append(f"{path}.inputSchema.required: 必须是字符串数组")
            req = []
        if "agent" not in req:
            out.append(f"{path}: \"agent\" 必须进入 required（全 4 工具显式必填）")
        out.extend(f"{path}.inputSchema.required: {r!r} 不在 properties 中"
                   for r in req if r not in props)
        if name == "bus_send":
            items = props["to"].get("items") if isinstance(props.get("to"), dict) else None
            if items != {"type": "string"}:
                out.append(f"{path}.properties.to.items: 必须恰为 {{\"type\": \"string\"}}")
        _walk_schema(schema, f"{path}.inputSchema", out)
    if len(set(names)) != len(names):
        out.append("tools: 工具名重复")
    if out:
        raise SchemaViolation(out)


def validate_bus_query_args(args: Any) -> dict:
    """`bus_query` 纯参数边界校验；通过返回 `{"scope", "single"}`，拒绝抛 `ContractError`。
    规则：`scope` 必填且属 4 域；`ack_token` 严禁传入（invalid_args）；跨域过滤键 / `msg_id`
    单查混入过滤键 ⇒ semantic_conflict（None 与 schema 中性默认不算显式传入）；`limit` 1..2000。"""
    all_keys = ("scope", "msg_id", "room", "peer_ns", "include_read",
                "unreplied_only", "since", "limit")
    if not isinstance(args, dict):
        raise _bad("arguments 必须是对象")
    if "ack_token" in args:
        raise _bad("bus_query 不接受 ack_token",
                   hint="bus_brief 调用即自动标读，无需 ack_token")
    _check_common(args, all_keys)
    scope = args.get("scope")
    if scope is None:
        raise _bad("scope 必填", hint=f"合法值：{list(V2_QUERY_SCOPES)}")
    if scope not in V2_QUERY_SCOPES:
        raise _bad(f"scope {scope!r} 非法", hint=f"合法值：{list(V2_QUERY_SCOPES)}")
    def explicit(k: str) -> bool:   # 非 None 且非 schema 中性默认
        return args.get(k) is not None and (k, args[k]) not in _NEUTRAL
    allowed = V2_QUERY_SCOPE_KEYS[scope]
    illegal = sorted(k for k in set(args) - set(allowed) - set(_COMMON_KEYS) if explicit(k))
    if illegal:
        raise _conflict(f"scope={scope} 不接受过滤键 {illegal}",
                        hint=f"scope={scope} 允许：{list(allowed)}")
    msg_id = _str_arg(args, "msg_id")
    if msg_id is not None:
        if not _MSG_ID_RE.fullmatch(msg_id):
            raise _bad(f"msg_id {msg_id!r} 非法", hint="须为 8..32 位小写 hex 前缀")
        mixed_keys = ("include_read", "since", "limit") if scope == "group" else (
            "include_read", "since", "limit", "room")
        mixed = sorted(k for k in mixed_keys if explicit(k))
        if mixed:
            raise _conflict(f"msg_id 单查不接受过滤键 {mixed}")
    for key in ("room", "peer_ns", "since"):
        _str_arg(args, key)
    for key in ("include_read", "unreplied_only"):
        _bool_arg(args, key)
    limit = args.get("limit")
    if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int)
                              or not 1 <= limit <= 2000):
        raise _bad("limit 必须是 1..2000 的整数")
    return {"scope": scope, "single": msg_id is not None}

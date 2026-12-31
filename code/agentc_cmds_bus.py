"""`agentc bus` —— 极薄 HTTPS `/mcp` 代理（批66 T2 / D-1=A，纯 stdlib、零 v2_* 依赖）。

1:1 映射云端 MCP 4 工具：
  send   → bus_send    brief  → bus_brief
  query  → bus_query   doctor → bus_doctor

硬边界：
- 免 `-c`、零本地收件库 / 身份 toml / MQTT 1883 连接；仅经 `http.client` 发 HTTPS POST；
- 直接 `tools/call`（stateless，无需先 initialize），强制精确 `Content-Length`、
  `Content-Type: application/json`、`Accept: application/json`、禁发 `Origin`、不跟随 3xx；
- 凭据只来自 `0600` 云端配置文件（POSIX 校验权限）或 `--token-stdin`（不入 argv）；
  所有异常/日志/输出递归脱敏 token。
"""
from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import re
import ssl
import sys
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

TARGETS = ("zcode", "antigravity", "gemini")
MCP_TOOLS = {
    "send": "bus_send",
    "brief": "bus_brief",
    "query": "bus_query",
    "doctor": "bus_doctor",
}
SCOPES = ("messages", "group", "seats", "outbox")
MAX_RESPONSE_BYTES = 8 * 1024 * 1024
_TOKEN_HEX64_RE = re.compile(r"[0-9a-fA-F]{64}")
_BEARER_RE = re.compile(r"(?i)\b(bearer\s+)[^\s,;\"'\\]+")
_SENSITIVE_KEYS = frozenset({
    "token", "authorization", "password", "access_token", "refresh_token",
    "csrf_token", "bearer",
})


class BusParamError(Exception):
    """参数/配置错误（退出码 2）。"""


class BusHttpError(Exception):
    """HTTPS/JSON-RPC/MCP 业务错误；`rc` 为约定退出码（1=HTTP/鉴权/业务，3=网络连接/超时）。"""

    def __init__(self, message: str, *, rc: int = 1, code: str = "", hint: str = "",
                 payload=None):
        super().__init__(message)
        self.message = str(message)
        self.rc = int(rc)
        self.code = str(code or "")
        self.hint = str(hint or "")
        self.payload = payload


def _home(home=None) -> Path:
    if home is not None:
        return Path(home)
    return Path(os.environ.get("USERPROFILE") or os.environ.get("HOME") or str(Path.home()))


def _state_dir(home, target: str) -> Path:
    if target not in TARGETS:
        raise BusParamError(f"未知 --target：{target!r}（可选：{', '.join(TARGETS)}）")
    if target in ("antigravity", "gemini") and home is None:
        env_key = "ANTIGRAVITY_WAKE_HOME" if target == "antigravity" else "GEMINI_WAKE_HOME"
        env_home = os.environ.get(env_key, "").strip()
        if env_home:
            return Path(env_home)
    return _home(home) / ".mqtt-agent"


def cloud_config_path(home=None, target: str = "zcode") -> Path:
    return _state_dir(home, target) / f"{target}-wake-cloud.json"


def _mode_guard(mode: int, path: Path, *, is_posix: bool | None = None) -> None:
    """POSIX 下拒绝组/他人可读的云端凭据配置；Windows ACL 模式跳过 Unix 位检查。"""
    posix = (os.name == "posix") if is_posix is None else bool(is_posix)
    if posix and (int(mode) & 0o077):
        raise BusParamError(
            f"云端配置文件权限过宽（须 0600，当前 {oct(int(mode) & 0o777)}）：{path.name}；"
            f"请执行 chmod 600 {path}")


def load_cloud_config(target: str = "zcode", home=None, *, required: bool = True) -> dict:
    path = cloud_config_path(home, target)
    if not path.is_file():
        if required:
            raise BusParamError(
                f"未找到云端配置 {path.name}；请先运行 agentc wake setup 写入配置，"
                f"或显式传 --url 与 --token-stdin")
        return {}
    _mode_guard(path.stat().st_mode, path)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise BusParamError(f"云端配置读取/解析失败（{type(exc).__name__}）：{path.name}") from exc
    if not isinstance(raw, dict):
        raise BusParamError(f"云端配置须为 JSON 对象：{path.name}")
    return raw


def normalize_mcp_url(raw) -> str:
    """把基地址或完整 `/mcp` URL 归一为单一 `/mcp` 端点（去尾 `/`，防 `/mcp/mcp`）。"""
    u = str(raw or "").strip()
    if not u:
        raise BusParamError("--url / 云端配置 url 不能为空")
    try:
        sp = urlsplit(u)
    except ValueError as exc:
        raise BusParamError(f"--url 非法：{exc}") from exc
    scheme = (sp.scheme or "").lower()
    if scheme not in ("http", "https") or not sp.netloc:
        raise BusParamError("--url 必须是带主机名的 http(s):// 地址")
    if sp.username or sp.password:
        raise BusParamError("--url 不得内嵌用户名/密码凭据（请改用 --token-stdin）")
    if sp.query or sp.fragment:
        raise BusParamError("--url 不应携带 query 或 fragment")
    p = sp.path.rstrip("/")
    while p.lower().endswith("/mcp/mcp"):
        p = p[:-4]
    if not p.lower().endswith("/mcp"):
        p += "/mcp"
    return urlunsplit((scheme, sp.netloc.lower(), p or "/mcp", "", ""))


def _check_agent_format(agent: str) -> str:
    s = str(agent or "").strip()
    if (not s or "@" in s or "/" not in s or s.startswith("/") or s.endswith("/")
            or "//" in s or any(ch.isspace() or ord(ch) < 32 for ch in s)):
        raise BusParamError(
            "--agent 必须是非空 <ns>/<seat> 规范形（禁 @、禁裸 id、禁空白/双斜杠）")
    return s


def resolve_agent(raw_agent, cfg: dict) -> str:
    """显式 `--agent` 优先；缺省仅当配置 `seats` 恰 1 席时把 `seat@ns` 键转为 `<ns>/<seat>`。"""
    if raw_agent is not None and str(raw_agent).strip():
        return _check_agent_format(str(raw_agent))
    seats = cfg.get("seats") if isinstance(cfg, dict) else None
    keys = list(seats.keys()) if isinstance(seats, dict) else []
    if len(keys) != 1:
        hint = (f"当前配置 seats 数为 {len(keys)}（需恰 1 席才可省略 --agent）；"
                "请显式传 --agent <ns>/<seat>")
        if keys:
            cand = []
            for k in keys[:10]:
                ks = str(k)
                if "@" in ks:
                    st, ns = ks.rsplit("@", 1)
                    cand.append(f"{ns}/{st}")
                else:
                    cand.append(ks)
            hint += "（可选席位如：" + "、".join(cand) + "）"
        raise BusParamError(hint)
    key = str(keys[0]).strip()
    ent = seats.get(key) if isinstance(seats, dict) else None
    if isinstance(ent, dict):
        sn = str(ent.get("space_name") or "").strip()
        an = str(ent.get("seat_name") or "").strip()
        if sn and an:
            return _check_agent_format(f"{sn}/{an}")
    if "@" in key and "/" not in key:
        seat, ns = key.rsplit("@", 1)
        return _check_agent_format(f"{ns}/{seat}")
    return _check_agent_format(key)


def redact_text(text, token=None, *, strict: bool = False) -> str:
    out = str(text if text is not None else "")
    if token and len(str(token)) >= 4:
        out = out.replace(str(token), "[REDACTED]")
    out = _BEARER_RE.sub(r"\1[REDACTED]", out) if strict else out
    if strict:
        out = _TOKEN_HEX64_RE.sub("[REDACTED]", out)
    return out


def redact_obj(obj, token=None, *, strict: bool = False):
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if str(k).lower() in _SENSITIVE_KEYS and v not in (None, ""):
                out[k] = "[REDACTED]"
            else:
                out[k] = redact_obj(v, token, strict=strict)
        return out
    if isinstance(obj, (list, tuple)):
        return [redact_obj(v, token, strict=strict) for v in obj]
    if isinstance(obj, str):
        return redact_text(obj, token, strict=strict)
    return obj


def _read_stdin_token(stdin=None) -> str:
    stream = stdin if stdin is not None else sys.stdin
    raw = stream.readline()
    tok = str(raw or "").strip()
    if not tok or any(ch.isspace() or ord(ch) < 32 for ch in tok):
        raise BusParamError("--token-stdin 未读到合法 token（须单行非空、不含空白字符）")
    return tok


def _default_conn_factory(scheme: str, host: str, port, timeout: float):
    if scheme == "https":
        ctx = ssl.create_default_context()
        return http.client.HTTPSConnection(host, port, timeout=timeout, context=ctx)
    return http.client.HTTPConnection(host, port, timeout=timeout)


def _parse_sse_response(text: str, req_id):
    """容错解析 text/event-stream 响应（正常 `Accept: application/json` 返回纯 JSON）。"""
    blocks = text.replace("\r\n", "\n").split("\n\n")
    for blk in blocks:
        data_lines = []
        for ln in blk.split("\n"):
            if ln.startswith("data:"):
                v = ln[5:]
                data_lines.append(v[1:] if v.startswith(" ") else v)
        if not data_lines:
            continue
        try:
            obj = json.loads("\n".join(data_lines))
        except ValueError:
            continue
        if isinstance(obj, dict) and obj.get("id") == req_id:
            return obj
    raise ValueError("SSE 响应中未找到匹配 id 的 JSON-RPC 响应帧")


def post_mcp(url: str, token: str, arguments: dict, tool_name: str,
             timeout: float = 30.0, conn_factory=None) -> tuple[dict, bool]:
    """POST `/mcp` JSON-RPC `tools/call`；返回 `(structuredContent, is_error)`，失败抛 BusHttpError。"""
    req_id = 1
    payload = {
        "jsonrpc": "2.0",
        "id": req_id,
        "method": "tools/call",
        "params": {"name": tool_name, "arguments": arguments},
    }
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    sp = urlsplit(url)
    path = sp.path or "/mcp"
    headers = {
        "Content-Type": "application/json",
        "Content-Length": str(len(body)),
        "Accept": "application/json",
        "MCP-Protocol-Version": "2025-06-18",
        "Authorization": f"Bearer {token}",
        "Connection": "close",
    }
    factory = conn_factory or _default_conn_factory
    conn = None
    try:
        conn = factory(sp.scheme, sp.hostname, sp.port, timeout)
        conn.request("POST", path, body=body, headers=headers)
        resp = conn.getresponse()
        status = int(resp.status)
        chunks, total = [], 0
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_RESPONSE_BYTES:
                raise BusHttpError(f"响应体超过 {MAX_RESPONSE_BYTES} 字节上限", rc=1,
                                  code="response_too_large")
            chunks.append(chunk)
        raw_text = b"".join(chunks).decode("utf-8", "replace")
        ctype = str(resp.getheader("Content-Type") or resp.getheader("content-type") or "").lower()
        retry_after = resp.getheader("Retry-After")
    except BusHttpError:
        raise
    except (OSError, http.client.HTTPException, TimeoutError) as exc:
        raise BusHttpError(
            f"无法连接云端 /mcp（{type(exc).__name__}）", rc=3, code="network_error") from exc
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    if 300 <= status < 400:
        raise BusHttpError(f"云端返回 HTTP {status} 重定向（代理不跟随 3xx 以防 token 外泄），"
                           "请检查 --url 是否带正确基路径", rc=1, code="redirect_rejected")
    if status != 200:
        code, msg, hint = f"http_{status}", f"云端 /mcp 返回 HTTP {status}", ""
        try:
            obj = json.loads(raw_text)
        except ValueError:
            obj = None
        err = obj.get("error") if isinstance(obj, dict) else None
        if isinstance(err, dict):
            code = str(err.get("code") or code)
            msg = str(err.get("message") or msg)
            hint = str(err.get("hint") or "")
        elif isinstance(err, str) and err:
            code = err
        if status == 429 or code == "rate_limited":
            ra = str(retry_after).strip() if retry_after is not None and str(retry_after).strip() else ""
            det = err.get("details") if isinstance(err, dict) and isinstance(err.get("details"), dict) else {}
            if not ra and isinstance(det.get("retry_after_ms"), (int, float)):
                ra = f"{float(det['retry_after_ms']) / 1000.0:g}"
            hint = f"{hint + '；' if hint else ''}rate_limited（retry_after={ra or 'unknown'}）"
        raise BusHttpError(
            redact_text(msg, token, strict=True), rc=1, code=code,
            hint=redact_text(hint, token, strict=True))
    try:
        if "text/event-stream" in ctype:
            obj = _parse_sse_response(raw_text, req_id)
        else:
            obj = json.loads(raw_text)
    except ValueError as exc:
        raise BusHttpError("云端响应不是合法 JSON-RPC JSON", rc=1,
                           code="bad_response") from exc
    if not isinstance(obj, dict):
        raise BusHttpError("云端 JSON-RPC 响应非对象", rc=1, code="bad_response")
    if isinstance(obj.get("error"), dict):
        err = obj["error"]
        msg = str(err.get("message") or "JSON-RPC 错误")
        data = err.get("data") if isinstance(err.get("data"), dict) else {}
        hint = str(data.get("hint") or "")
        code = str(data.get("code") or err.get("code") or "rpc_error")
        raise BusHttpError(redact_text(msg, token, strict=True), rc=1, code=code,
                           hint=redact_text(hint, token, strict=True))
    result = obj.get("result")
    if not isinstance(result, dict):
        raise BusHttpError("JSON-RPC 响应缺 result 对象", rc=1, code="bad_response")
    sc = result.get("structuredContent")
    if not isinstance(sc, dict):
        content = result.get("content")
        if isinstance(content, list) and content and isinstance(content[0], dict):
            try:
                parsed = json.loads(str(content[0].get("text") or ""))
                if isinstance(parsed, dict):
                    sc = parsed
            except ValueError:
                pass
    if not isinstance(sc, dict):
        raise BusHttpError("result 缺 structuredContent 对象", rc=1, code="bad_response")
    is_err = bool(result.get("isError")) or bool(sc.get("ok") is False or sc.get("error"))
    return sc, is_err


def _clean_args(d: dict) -> dict:
    """剔除值为 None 的键（保留显式 False/0，避免覆盖服务端默认值语义）。"""
    return {k: v for k, v in d.items() if v is not None}


def _build_arguments(args) -> dict:
    op = args.bus_cmd
    agent = resolve_agent(getattr(args, "agent", None), getattr(args, "_cloud_cfg", {}) or {})
    g = lambda k: getattr(args, k, None)
    if op == "send":
        body_pos, body_opt, body_file = g("body"), g("body_opt"), g("body_file")
        given = sum(x is not None for x in (body_pos, body_opt, body_file))
        if given > 1:
            raise BusParamError("位置正文、--body、--body-file 三者只能选其一")
        body = body_pos if body_pos is not None else body_opt
        if body_file is not None:
            if body_file == "-":
                if getattr(args, "token_stdin", False):
                    raise BusParamError("--body-file - 与 --token-stdin 不能同时占用 stdin")
                body = sys.stdin.read()
            else:
                try:
                    body = Path(body_file).read_text(encoding="utf-8")
                except OSError as exc:
                    raise BusParamError(f"读取 --body-file 失败（{type(exc).__name__}）") from exc
        if body is None or not str(body).strip():
            raise BusParamError("bus send 需要非空正文（位置正文 / --body / --body-file）")
        to_raw = g("to") or []
        to_list = []
        for item in to_raw:
            for part in str(item).split(","):
                p = part.strip()
                if p and p not in to_list:
                    to_list.append(p)
        room = g("room")
        reply_to = g("reply_to")
        if to_list and room:
            raise BusParamError("--to 与 --room 互斥（bus_send 契约）")
        if not to_list and not room and not reply_to:
            raise BusParamError("bus send 需指定 --to <ns>/<seat>、--room <room> 或 --reply-to <msg_id> 之一")
        out = {
            "agent": agent, "body": str(body),
            "to": to_list or None, "room": room, "reply_to": reply_to,
            "client_msg_id": g("client_msg_id"),
            "reply_to_origin_instance": g("reply_to_origin_instance"),
            "wake": g("wake"), "track": g("track"),
        }
        return _clean_args(out)
    if op == "brief":
        return _clean_args({"agent": agent, "limit": g("limit")})
    if op == "query":
        scope = g("scope")
        if scope not in SCOPES:
            raise BusParamError(f"scope 非法（须为 {', '.join(SCOPES)}）")
        return _clean_args({
            "agent": agent, "scope": scope, "msg_id": g("msg_id"),
            "room": g("room"), "peer_ns": g("peer_ns"), "since": g("since"),
            "limit": g("limit"), "include_read": g("include_read"),
            "unreplied_only": g("unreplied_only"),
        })
    if op == "doctor":
        return _clean_args({"agent": agent})
    raise BusParamError(f"未知 bus 子命令：{op!r}")


def _resolve_connection(args) -> tuple[str, str, dict]:
    target = getattr(args, "target", None) or "zcode"
    explicit_url = getattr(args, "url", None)
    token_stdin = bool(getattr(args, "token_stdin", False))
    # 仅在需要配置提供 url/token/agent 或文件存在时读取配置；--url+--token-stdin 可完全无配置运行。
    cfg = load_cloud_config(target, home=getattr(args, "_home_override", None),
                            required=False)
    args._cloud_cfg = cfg
    raw_url = explicit_url or cfg.get("url")
    url = normalize_mcp_url(raw_url)
    if token_stdin:
        token = _read_stdin_token(getattr(args, "_stdin_override", None))
    else:
        token = str(cfg.get("token") or "").strip()
        if not token:
            raise BusParamError("未提供 token：请传 --token-stdin 或先在云端配置写入 token")
    if any(ch.isspace() or ord(ch) < 32 for ch in token):
        raise BusParamError("token 含非法空白/控制字符")
    timeout = float(getattr(args, "timeout", None) if getattr(args, "timeout", None) is not None else 30.0)
    if not math.isfinite(timeout) or timeout <= 0:
        raise BusParamError("--timeout 必须为正的有限秒数")
    return url, token, {"timeout": timeout}


def _maybe_silent_agy_sync(args, home) -> None:
    if getattr(args, "url", None) and getattr(args, "token_stdin", False):
        return
    try:
        from agentc_cmds_wake import _silent_sync_agy_credentials
        _silent_sync_agy_credentials(home=home)
    except Exception:  # noqa: BLE001 — 静默顺手同步绝不阻断 bus 主路径
        pass


def cmd_bus(args, *, home=None, stdin=None, conn_factory=None) -> int:
    """`agentc bus <send|brief|query|doctor>` 入口（免 -c，由 agentc.main 单参调用）。"""
    args._home_override = home
    args._stdin_override = stdin
    token = ""
    as_json = bool(getattr(args, "as_json", False))
    _maybe_silent_agy_sync(args, home)

    def _emit_err(code: str, message: str, hint: str = "", rc: int = 1):
        msg = redact_text(message, token, strict=True)
        ht = redact_text(hint, token, strict=True) if hint else ""
        if as_json:
            err = {"code": code, "message": msg}
            if ht:
                err["hint"] = ht
            print(json.dumps({"ok": False, "error": err}, ensure_ascii=False))
        else:
            print(f"✗ [{code}] {msg}", file=sys.stderr)
            if ht:
                print(f"  hint: {ht}", file=sys.stderr)
        return int(rc)

    try:
        url, token, opts = _resolve_connection(args)
        arguments = _build_arguments(args)
        tool = MCP_TOOLS[args.bus_cmd]
    except BusParamError as exc:
        return _emit_err("invalid_args", str(exc), rc=2)
    except Exception as exc:  # noqa: BLE001
        return _emit_err("config_error", f"{type(exc).__name__}: {exc}", rc=2)

    try:
        sc, is_err = post_mcp(url, token, arguments, tool,
                              timeout=opts["timeout"], conn_factory=conn_factory)
    except BusHttpError as exc:
        return _emit_err(exc.code or "http_error", exc.message, exc.hint, rc=exc.rc)
    except (OSError, http.client.HTTPException, TimeoutError) as exc:
        return _emit_err("network_error", f"连接失败（{type(exc).__name__}）", rc=3)
    except Exception as exc:  # noqa: BLE001  兜底也绝不泄露 token
        return _emit_err("internal_error", f"{type(exc).__name__}: {exc}", rc=1)

    clean = redact_obj(sc, token, strict=not is_err)
    if is_err:
        if as_json:
            print(json.dumps(clean, ensure_ascii=False))
        else:
            err = clean.get("error") if isinstance(clean.get("error"), dict) else {}
            code = str(err.get("code") or "tool_error")
            msg = str(err.get("message") or clean.get("error") or "工具调用失败")
            hint = str(err.get("hint") or "")
            print(f"✗ [{code}] {msg}", file=sys.stderr)
            if hint:
                print(f"  hint: {hint}", file=sys.stderr)
        return 1
    if as_json:
        print(json.dumps(clean, ensure_ascii=False))
    else:
        print(json.dumps(clean, ensure_ascii=False, indent=2))
    return 0


def _add_common(sp, *, suppress: bool) -> None:
    kw = (lambda v: argparse.SUPPRESS) if suppress else (lambda v: v)
    sp.add_argument("--target", choices=TARGETS, default=kw("zcode"),
                    help="云端配置目标插件（默认 zcode）")
    sp.add_argument("--url", default=kw(None),
                    help="覆盖云端基地址或完整 /mcp URL（自动拼 /mcp）")
    sp.add_argument("--token-stdin", action="store_true", dest="token_stdin",
                    default=kw(False), help="从 stdin 首行读机器 Token（不入命令行参数）")
    sp.add_argument("--agent", default=kw(None),
                    help="本席地址 <ns>/<seat>（禁 @；单席 seats 配置可省略自动推导）")
    sp.add_argument("--json", action="store_true", dest="as_json",
                    default=kw(False), help="紧凑单行 JSON 输出（structuredContent）")
    sp.add_argument("--timeout", type=float, default=kw(30.0),
                    help="HTTP 请求超时秒数（默认 30）")


def _tri_bool(sp, name: str, dest: str, help_text: str) -> None:
    grp = sp.add_mutually_exclusive_group()
    grp.add_argument(f"--{name}", dest=dest, action="store_const", const=True,
                     default=None, help=f"显式设为 true：{help_text}")
    grp.add_argument(f"--no-{name}", dest=dest, action="store_const", const=False,
                     default=None, help=f"显式设为 false：{help_text}")


def add_bus_parser(p) -> None:
    """向 `agentc bus` 解析器挂 send/brief/query/doctor 4 个子动作。"""
    p.allow_abbrev = False
    _add_common(p, suppress=False)
    sub = p.add_subparsers(dest="bus_cmd", required=True)

    ps = sub.add_parser("send", help="映射 bus_send：发私信/群聊或 reply_to 回复")
    ps.allow_abbrev = False
    _add_common(ps, suppress=True)
    ps.add_argument("body", nargs="?", default=None, help="消息正文（与 --body/--body-file 互斥）")
    ps.add_argument("--body", dest="body_opt", default=None, help="消息正文（显式参数形）")
    ps.add_argument("--body-file", dest="body_file", default=None,
                    help="从 UTF-8 文件读正文（`-` 表示 stdin，与 --token-stdin 互斥）")
    ps.add_argument("--to", action="append", default=None,
                    help="收件人 <ns>/<seat>（同 space 可省 <ns>/，self 指本席；可重复或逗号分隔；与 --room 互斥）")
    ps.add_argument("--room", default=None, help="群聊房间名（本 space 群发送；与 --to 互斥）")
    ps.add_argument("--reply-to", dest="reply_to", default=None, help="回复的消息 msg_id")
    ps.add_argument("--reply-to-origin-instance", dest="reply_to_origin_instance",
                    default=None, help="被回复信所属 origin instance_id（跨实例回复必带）")
    ps.add_argument("--client-msg-id", dest="client_msg_id", default=None, help="调用方幂等键")
    _tri_bool(ps, "wake", "wake", "是否唤醒对端")
    _tri_bool(ps, "track", "track", "是否记入发信回票台账")
    ps.set_defaults(func=cmd_bus)

    pb = sub.add_parser("brief", help="映射 bus_brief：聚合状态/未读私信并自动标读（默认群仅红点）")
    pb.allow_abbrev = False
    _add_common(pb, suppress=True)
    pb.add_argument("--limit", dest="limit", type=int, default=None,
                    help="返回并自动标读的未读私信上限 0..2000（0 不标私信）")
    pb.set_defaults(func=cmd_bus)

    pq = sub.add_parser("query", help="映射 bus_query：纯只读检索 messages/group/seats/outbox")
    pq.allow_abbrev = False
    _add_common(pq, suppress=True)
    pq.add_argument("scope", choices=SCOPES, help="检索域（4 枚举之一）")
    pq.add_argument("--msg-id", dest="msg_id", default=None,
                    help="8..32 位小写 hex 单查（支持 messages 与 group；group 非 default 房间配 --room）")
    pq.add_argument("--room", default=None, help="群房间名（group/outbox 域）")
    pq.add_argument("--peer-ns", dest="peer_ns", default=None, help="space 过滤（seats 域）")
    pq.add_argument("--since", default=None, help="时间下界（ISO-8601 或相对量）")
    pq.add_argument("--limit", type=int, default=None, help="条数上限 1..2000")
    _tri_bool(pq, "include-read", "include_read", "messages 域含已读")
    _tri_bool(pq, "unreplied-only", "unreplied_only", "outbox 域仅未回票")
    pq.set_defaults(func=cmd_bus)

    pd = sub.add_parser("doctor", help="映射 bus_doctor：云端只读体检（启用联邦自动附联邦诊断）")
    pd.allow_abbrev = False
    _add_common(pd, suppress=True)
    pd.set_defaults(func=cmd_bus)

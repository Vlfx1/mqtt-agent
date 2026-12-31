"""`agentc wake wait` —— 云端 HTTPS SSE 阻塞等唤醒（批66 T2 / D-4=A，纯 stdlib、零 v2_* 依赖）。

闭环：POST `/mcp/wake/lease` → GET `/mcp/wake/stream?lease_id=`（Last-Event-ID、ready/resync →
GET `/mcp/wake/backlog`）→ POST `/mcp/wake/ack`（私信 `delivery="queued"`）→ POST `/mcp/wake/offline`。

并发模型（单控制线程）：
- 主线程独占全部租约控制面写操作（建租/≤25s 续租/ack/offline/backlog），续租与 offline 天然串行，
  绝不存在「后台续租线程在 offline 后补发续租」竞态；
- 单个 SSE 读线程只做 `GET /stream` 并解析入队，退出时主线程先置 `stop` 并关闭当前连接唤醒阻塞读，
  再 `join` 同步回收；统一退出顺序：停读线程并 join → 私信 `delivery="queued"` ack（零 `mcp_read`
  新增）→ best-effort `offline` → 输出结果（lease 已释放）。

退出码：0 收到事件 / 124 超时无事件 / 5 租约冲突或 holder_overwritten / 2 参数用法错 /
3 初始建租网络连接失败 / 1 鉴权或云端 HTTP/协议错 / 130 SIGINT 中断（均先释放 lease）。
"""
from __future__ import annotations

import http.client
import json
import math
import os
import queue
import re
import secrets
import socket
import ssl
import sys
import threading
import time
from pathlib import Path
from urllib.parse import quote, urlsplit, urlunsplit

TARGETS = ("zcode", "antigravity", "gemini"); DEFAULT_TIMEOUT_S = 1800.0
EXIT_OK, EXIT_ERR, EXIT_PARAM, EXIT_NET, EXIT_CONFLICT, EXIT_TIMEOUT, EXIT_SIGINT = (0, 1, 2, 3, 5, 124, 130)
MAX_JSON_BYTES = 8 * 1024 * 1024
MAX_ERR_BODY = 65536; MAX_SSE_LINE = 1024 * 1024
MAX_SSE_FRAME_BYTES = 8 * 1024 * 1024; _SSE_ID_RE = re.compile(r"[0-9a-f]{8}-\d+")
MAX_BACKLOG_PAGES = 20; RENEW_CAP_S = 25.0

def _quiet_close(*objs) -> None:
    for o in objs:
        if o is not None:
            try:
                o.close()
            except Exception:
                pass

class WakeWaitError(Exception):
    def __init__(self, message: str, *, rc: int = EXIT_ERR, code: str = "", hint: str = ""):
        super().__init__(message)
        self.message, self.rc, self.code, self.hint = str(message), int(rc), str(code or ""), str(hint or "")

class WakeParamError(WakeWaitError):
    def __init__(self, message: str, *, code: str = "invalid_args", hint: str = ""):
        super().__init__(message, rc=EXIT_PARAM, code=code, hint=hint)

def redact_text(text, token=None, *, strict: bool = False) -> str:
    out = str(text if text is not None else "")
    if token and len(str(token)) >= 4: out = out.replace(str(token), "[REDACTED]")
    if strict:
        out = re.sub(r"(?i)\b(bearer\s+)[^\s,;\"'\\]+", r"\1[REDACTED]", out)
        out = re.sub(r"[0-9a-fA-F]{64}", "[REDACTED]", out)
    return out

def _pos_float(val, default: float) -> float:
    try:
        f = float(val)
        return f if math.isfinite(f) and f > 0 else float(default)
    except (TypeError, ValueError):
        return float(default)

def _home(home=None) -> Path:
    if home is not None: return Path(home)
    return Path(os.environ.get("USERPROFILE") or os.environ.get("HOME") or str(Path.home()))

def _state_dir(home, target: str) -> Path:
    if target not in TARGETS:
        raise WakeParamError(f"未知 --target：{target!r}（可选：{', '.join(TARGETS)}）")
    if target in ("antigravity", "gemini") and home is None:
        env_key = "ANTIGRAVITY_WAKE_HOME" if target == "antigravity" else "GEMINI_WAKE_HOME"
        env_home = os.environ.get(env_key, "").strip()
        if env_home: return Path(env_home)
    return _home(home) / ".mqtt-agent"

def cloud_config_path(home=None, target: str = "zcode") -> Path:
    return _state_dir(home, target) / f"{target}-wake-cloud.json"

def _mode_guard(mode: int, path: Path, *, is_posix: bool | None = None) -> None:
    posix = (os.name == "posix") if is_posix is None else bool(is_posix)
    if posix and (int(mode) & 0o077):
        raise WakeParamError(f"云端配置文件权限过宽（须 0600）：{path.name}；请执行 chmod 600 {path}")

def load_cloud_config(target: str = "zcode", home=None, *, required: bool = False) -> dict:
    path = cloud_config_path(home, target)
    if not path.is_file():
        if required:
            raise WakeParamError(f"未找到云端配置 {path.name}；请先 wake setup 或传 --url/--token-stdin")
        return {}
    _mode_guard(path.stat().st_mode, path)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise WakeParamError(f"云端配置读取/解析失败（{type(exc).__name__}）：{path.name}") from exc
    if not isinstance(raw, dict): raise WakeParamError(f"云端配置须为 JSON 对象：{path.name}")
    return raw

def normalize_base_url(raw) -> str:
    """归一云端基地址：去尾 `/` 与误带的 `/mcp` 尾段，供拼 `/mcp/wake/...`。"""
    u = str(raw or "").strip()
    if not u: raise WakeParamError("缺少云端基地址：请传 --url 或先 wake setup 写云端配置")
    try:
        sp = urlsplit(u)
    except ValueError as exc:
        raise WakeParamError(f"--url 非法：{exc}") from exc
    scheme = (sp.scheme or "").lower()
    if scheme not in ("http", "https") or not sp.netloc:
        raise WakeParamError("--url 必须是带主机名的 http(s):// 地址")
    if sp.username or sp.password: raise WakeParamError("--url 不得内嵌用户名/密码凭据")
    if sp.query or sp.fragment: raise WakeParamError("--url 不应携带 query 或 fragment")
    p = sp.path.rstrip("/")
    if p.lower().endswith("/mcp"): p = p[:-4].rstrip("/")
    return urlunsplit((scheme, sp.netloc.lower(), p, "", ""))

def parse_seat_arg(raw_seat) -> tuple[str, str, str]:
    """解析 `<ns>/<seat>` 或 `<id>@<ns>` → `(ns, seat, "id@ns")`。"""
    s = str(raw_seat or "").strip()
    if not s or any(ch.isspace() or ord(ch) < 32 for ch in s):
        raise WakeParamError("--seat 不能为空或含空白/控制字符（须 <ns>/<seat> 或 <id>@<ns>）")
    if "@" in s:
        seat, ns = s.rsplit("@", 1)
        if "/" in seat:
            raise WakeParamError("--seat 格式非法（混用了 `/` 与 `@`）；用 <ns>/<seat> 或 <id>@<ns>")
    elif "/" in s:
        ns, seat = s.rsplit("/", 1)
    else:
        raise WakeParamError("--seat 须带 space（<ns>/<seat> 或 <id>@<ns>，禁裸席位 id）")
    if (not ns or not seat or ns.startswith("/") or ns.endswith("/")
            or seat.startswith("/") or seat.endswith("/") or "@" in ns or "@" in seat):
        raise WakeParamError("--seat 切分后 ns/seat 为空或含非法字符；用 <ns>/<seat> 或 <id>@<ns>")
    return ns, seat, f"{seat}@{ns}"

def resolve_seat(raw_seat, cfg: dict) -> tuple[str, str, str]:
    if raw_seat is not None and str(raw_seat).strip(): return parse_seat_arg(raw_seat)
    seats = cfg.get("seats") if isinstance(cfg, dict) else None
    keys = list(seats.keys()) if isinstance(seats, dict) else []
    if len(keys) != 1:
        raise WakeParamError(f"无法确定目标席位：配置 seats 数为 {len(keys)}（需恰 1 席才可省略 --seat）；请传 --seat <ns>/<seat>")
    return parse_seat_arg(str(keys[0]))

def renew_interval_s(heartbeat_s, ttl_s) -> float:
    """续租间隔：`min(25, max(1, heartbeat_s*0.8))`，短 TTL 环境收缩到 `0.4*ttl_s` 内防过期。"""
    hb, ttl = _pos_float(heartbeat_s, 0.0), _pos_float(ttl_s, 0.0)
    base = min(RENEW_CAP_S, max(1.0, hb * 0.8)) if hb > 0 else 24.0
    if ttl > 0: base = min(base, max(0.05, ttl * 0.4))
    return base

def _retry_after_s(headers: dict, obj, default_s: float = 1.0) -> float:
    for k, v in (headers or {}).items():
        if str(k).lower() == "retry-after":
            try:
                val = float(str(v).strip())
                if math.isfinite(val) and val >= 0: return val
            except ValueError:
                pass
    if isinstance(obj, dict):
        err = obj.get("error") if isinstance(obj.get("error"), dict) else obj
        det = err.get("details") if isinstance(err, dict) and isinstance(err.get("details"), dict) else err
        if isinstance(det, dict):
            for key in ("retry_after_ms", "retry_after"):
                if key in det:
                    try:
                        val = float(det[key]) / (1000.0 if key == "retry_after_ms" else 1.0)
                        if math.isfinite(val) and val >= 0: return val
                    except (TypeError, ValueError):
                        pass
    return default_s

def _err_code(obj) -> str:
    if isinstance(obj, dict):
        err = obj.get("error")
        if isinstance(err, dict) and err.get("code") is not None: return str(err["code"])
        if isinstance(err, str) and err: return err
    return ""

def _default_conn_factory(scheme: str, host: str, port, timeout: float):
    if scheme == "https":
        return http.client.HTTPSConnection(host, port, timeout=timeout, context=ssl.create_default_context())
    return http.client.HTTPConnection(host, port, timeout=timeout)

class _HttpClient:
    def __init__(self, base_url: str, token: str, *, conn_factory=None):
        self.base_url = base_url.rstrip("/")
        sp = urlsplit(self.base_url); self.scheme, self.host, self.port = sp.scheme, sp.hostname or "", sp.port
        self.prefix, self.token = sp.path.rstrip("/"), token
        self.conn_factory = conn_factory or _default_conn_factory

    def new_conn(self, timeout: float):
        return self.conn_factory(self.scheme, self.host, self.port, timeout)

    def request(self, method: str, sub_path: str, body_obj=None, *, timeout: float = 15.0) -> tuple[int, dict, dict | None]:
        """单次短连接请求 `/mcp/wake/...`（不带 Origin；POST 强制 Content-Length）。"""
        headers = {"Authorization": f"Bearer {self.token}", "Accept": "application/json", "Connection": "close"}
        body = None
        if body_obj is not None:
            body = json.dumps(body_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"; headers["Content-Length"] = str(len(body))
        conn = None
        try:
            conn = self.new_conn(timeout)
            conn.request(method.upper(), self.prefix + sub_path, body=body, headers=headers)
            resp = conn.getresponse(); status = int(resp.status)
            limit = MAX_JSON_BYTES if status == 200 else MAX_ERR_BODY; raw = resp.read(limit + 1)
            if len(raw) > limit:
                raise WakeWaitError(f"响应超过大小上限（{limit} 字节）", rc=EXIT_ERR, code="too_large")
            hdrs = {str(k).lower(): str(v) for k, v in resp.getheaders()}
        except WakeWaitError:
            raise
        except (OSError, http.client.HTTPException, TimeoutError) as exc:
            raise WakeWaitError(f"网络请求失败（{type(exc).__name__}）", rc=EXIT_NET, code="network_error") from exc
        finally:
            _quiet_close(conn)
        obj = None
        if raw:
            try:
                obj = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                obj = None
        return status, hdrs, obj

class _ChunkDecoder:
    """极简增量 HTTP chunked 解码器。"""

    def __init__(self):
        self.buf, self.done = bytearray(), False

    def feed(self, data: bytes) -> bytes:
        if self.done: return b""
        self.buf.extend(data); out = bytearray()
        while (nl := self.buf.find(b"\n")) >= 0:
            if nl > 64: raise OSError("chunk size line too long")
            line = bytes(self.buf[:nl]).rstrip(b"\r")
            try:
                size = int(line.split(b";", 1)[0], 16)
            except ValueError as exc:
                raise OSError("bad chunk size") from exc
            if size < 0 or size > MAX_SSE_FRAME_BYTES: raise OSError("chunk size exceeds MAX_SSE_FRAME_BYTES")
            if size == 0:
                if len(self.buf) < nl + 3: return bytes(out)
                del self.buf[:nl + 3]
                self.done = True
                return bytes(out)
            if len(self.buf) < nl + 1 + size + 2: return bytes(out)
            out.extend(self.buf[nl + 1:nl + 1 + size])
            del self.buf[:nl + 1 + size + 2]
        return bytes(out)

class _SseReader:
    """单后台原始 socket SSE 读线程：0.25s 短超时切片自检 stop/代次，本线程独占关 socket。"""

    def __init__(self, http: _HttpClient, q: queue.Queue, stream_timeout: float = 75.0, sock_factory=None):
        self.http, self.q = http, q; self.stream_timeout = float(stream_timeout)
        self.sock_factory = sock_factory or self._open_socket
        self.stop, self.lock = threading.Event(), threading.Lock()
        self.lease_id = self.last_event_id = ""; self._gen = 0; self.thread = None

    @staticmethod
    def _open_socket(host, port, connect_timeout, use_ssl):
        raw = socket.create_connection((host, port), timeout=connect_timeout)
        return ssl.create_default_context().wrap_socket(raw, server_hostname=host) if use_ssl else raw

    def set_lease(self, lease_id: str, last_event_id: str = "") -> None:
        with self.lock:
            self.lease_id, self.last_event_id = str(lease_id), str(last_event_id or "")
            self._gen += 1  # 代次变化通知读线程在 ≤0.25s 切片内自行换流，不跨线程动 socket

    def reset_cursor(self, last_event_id: str) -> None:
        with self.lock: self.last_event_id = str(last_event_id or "")

    def start(self) -> None:
        if self.thread is None:
            self.thread = threading.Thread(target=self._run, name="agentc-wake-wait-sse", daemon=True)
            self.thread.start()

    def stop_and_join(self, timeout: float = 2.0) -> None:
        self.stop.set(); t = self.thread
        if t is not None and t.is_alive():
            try:
                t.join(timeout=max(0.05, float(timeout)))
            except Exception:
                pass

    def _connect_once(self, lid: str, eid: str):
        use_ssl = self.http.scheme == "https"; port = self.http.port or (443 if use_ssl else 80)
        sock = self.sock_factory(self.http.host, port, self.stream_timeout, use_ssl)
        host_hdr = self.http.host if port in (80, 443) else f"{self.http.host}:{port}"
        lines = [f"GET {self.http.prefix}/mcp/wake/stream?lease_id={quote(lid, safe='')} HTTP/1.0",
                 f"Host: {host_hdr}", f"Authorization: Bearer {self.http.token}",
                 "Accept: text/event-stream", "Cache-Control: no-cache"]
        if eid: lines.append(f"Last-Event-ID: {eid}")
        try:
            sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("utf-8")); sock.settimeout(0.25)
            head, deadline = bytearray(), time.monotonic() + max(5.0, min(self.stream_timeout, 30.0))
            while not self.stop.is_set():
                idx, sep_len = head.find(b"\r\n\r\n"), 4
                if idx < 0: idx, sep_len = head.find(b"\n\n"), 2
                if idx >= 0:
                    parts = bytes(head[:idx]).decode("latin-1").replace("\r\n", "\n").split("\n")
                    sp = parts[0].split()
                    code = int(sp[1]) if len(sp) > 1 and sp[1].isdigit() else 0; hdrs = {}
                    for ln in parts[1:]:
                        k, sep, v = ln.partition(":")
                        if sep: hdrs[k.strip().lower()] = v.strip()
                    return sock, code, hdrs, bytes(head[idx + sep_len:])
                if len(head) > MAX_ERR_BODY or time.monotonic() > deadline:
                    raise OSError("bad sse response headers")
                try:
                    chunk = sock.recv(8192)
                except TimeoutError:
                    continue
                if not chunk: raise OSError("eof in sse headers")
                head.extend(chunk)
        except Exception:
            _quiet_close(sock)
            raise
        _quiet_close(sock)
        return None

    def _read_err_body(self, sock, hdrs: dict, leftover: bytes) -> bytes:
        try:
            cl = int(hdrs.get("content-length", "") or -1)
        except ValueError:
            cl = -1
        limit = min(max(0, cl), MAX_ERR_BODY) if cl >= 0 else MAX_ERR_BODY
        buf, deadline = bytearray(leftover[:limit]), time.monotonic() + 3.0
        while len(buf) < limit and not self.stop.is_set() and time.monotonic() < deadline:
            try:
                chunk = sock.recv(min(8192, limit - len(buf)))
            except TimeoutError:
                continue
            except OSError:
                break
            if not chunk:
                break
            buf.extend(chunk)
        return bytes(buf[:limit])

    def _read_sse_body(self, sock, lid: str, gen: int, leftover: bytes, chunked: bool) -> None:
        dec = _ChunkDecoder() if chunked else None; buf = bytearray(dec.feed(leftover) if dec else leftover)
        ev_name, sse_id, data_lines, fbytes = None, "", [], 0
        while not self.stop.is_set():
            with self.lock:
                if self._gen != gen:
                    return
            while (i := buf.find(b"\n")) >= 0:
                s = bytes(buf[:i]).decode("utf-8", "replace").rstrip("\r")
                del buf[:i + 1]
                fbytes += len(s) + 1
                if s == "":
                    try:
                        d = json.loads("\n".join(data_lines)) if data_lines else None
                    except ValueError:
                        d = None
                    ev = ev_name or "message"
                    if ev != "renamed":
                        eid = sse_id if _SSE_ID_RE.fullmatch(sse_id) else (str(d.get("event_id") or "") if isinstance(d, dict) else "")
                        if _SSE_ID_RE.fullmatch(eid):
                            with self.lock:
                                if self.lease_id == lid and self._gen == gen: self.last_event_id = eid
                    if isinstance(d, dict):
                        if ev == "ready": self.q.put(("ready", d, lid))
                        elif ev == "lease_lost": self.q.put(("lost", d, lid))
                        elif ev == "renamed": self.q.put(("renamed", d, lid, bool(sse_id)))
                        elif ev in ("message", "group_message") or (
                                d.get("kind") in ("message", "group_message") and ev not in ("ready", "lease_lost")):
                            self.q.put(("msg", ev, d, lid))
                    ev_name, sse_id, data_lines, fbytes = None, "", [], 0
                elif s.startswith(":"):
                    pass
                else:
                    k, sep, v = s.partition(":")
                    if k == "event":
                        ev_name = v[1:] if sep and v.startswith(" ") else (v if sep else "")
                    elif k == "id":
                        sse_id = v[1:] if sep and v.startswith(" ") else (v if sep else "")
                    elif k == "data": data_lines.append(v[1:] if sep and v.startswith(" ") else (v if sep else ""))
            if len(buf) > MAX_SSE_LINE or fbytes > MAX_SSE_FRAME_BYTES:
                buf.clear(); ev_name, sse_id, data_lines, fbytes = None, "", [], 0
            try:
                data = sock.recv(65536)
            except TimeoutError:
                continue
            except OSError:
                return
            if not data:
                return
            try:
                buf.extend(dec.feed(data) if dec else data)
            except OSError:
                return

    def _run(self) -> None:
        backoff = 0.25
        while not self.stop.is_set():
            with self.lock: lid, eid, gen = self.lease_id, self.last_event_id, self._gen
            if not lid:
                if self.stop.wait(0.1):
                    return
                continue
            sock = None
            try:
                res = self._connect_once(lid, eid)
                if res is None or self.stop.is_set():
                    return
                sock, status, hdrs, leftover = res
                if status == 200:
                    backoff = 0.25
                    self._read_sse_body(sock, lid, gen, leftover, "chunked" in hdrs.get("transfer-encoding", "").lower() )
                elif status > 0:
                    try:
                        obj = json.loads(self._read_err_body(sock, hdrs, leftover).decode("utf-8"))
                    except (UnicodeDecodeError, ValueError):
                        obj = None
                    self.q.put(("stream_http", status, _err_code(obj), obj, _retry_after_s(hdrs, obj, 1.0), lid))
                    if status in (401, 403):
                        return
                    if self.stop.wait(max(0.2, min(30.0, _retry_after_s(hdrs, obj, 1.0)))):
                        return
            except Exception:
                if self.stop.is_set():
                    return
            finally:
                _quiet_close(sock)
            if self.stop.is_set() or self.stop.wait(backoff):
                return
            backoff = min(5.0, backoff * 2)

class _WaitSession:
    def __init__(self, args, *, home=None, stdin=None, conn_factory=None):
        self.args, self.home, self.stdin, self.conn_factory = args, home, stdin, conn_factory
        self.target = getattr(args, "target", None) or getattr(args, "wake_target", None) or "zcode"
        self.as_json = bool(getattr(args, "as_json", False))
        self.no_ack = bool(getattr(args, "no_ack", False)); self.force = bool(getattr(args, "force", False))
        self.token = self.base_url = self.lease_id = self.epoch = ""; self.ns = self.seat = self.seat_wire = ""
        self.space_name = self.seat_name = ""
        self.timeout_s, self.deadline, self.req_timeout = DEFAULT_TIMEOUT_S, 0.0, 10.0
        self.http = self.reader = None; self.q: queue.Queue = queue.Queue()
        self.ttl_s, self.heartbeat_s, self.interval, self.next_renew = 120.0, 30.0, 24.0, 0.0
        self.last_reacquire = self.next_resync_at = 0.0; self.acquired, self.need_resync = False, False
        self.batch: list[dict] = []; self.seen: set = set()
        self.error: WakeWaitError | None = None; self.error_out = None

    def setup_params(self) -> None:
        raw_t = getattr(self.args, "timeout", None)
        try:
            t = float(DEFAULT_TIMEOUT_S if raw_t is None else raw_t)
        except (TypeError, ValueError):
            raise WakeParamError("--timeout 必须是数字秒数") from None
        if not math.isfinite(t) or t <= 0: raise WakeParamError("--timeout 必须为正的有限秒数")
        self.timeout_s = t; cfg = load_cloud_config(self.target, self.home, required=False)
        self.base_url = normalize_base_url(getattr(self.args, "url", None) or cfg.get("url"))
        if getattr(self.args, "token_stdin", False):
            tok = str((self.stdin if self.stdin is not None else sys.stdin).readline() or "").strip()
        else:
            tok = str(cfg.get("token") or "").strip()
        if not tok or any(ch.isspace() or ord(ch) < 32 for ch in tok):
            raise WakeParamError("未提供合法 token（用 --token-stdin 或云端配置 token；禁空白字符）")
        self.token = tok; self.ns, self.seat, self.seat_wire = resolve_seat(getattr(self.args, "seat", None), cfg)
        self.space_name, self.seat_name = self.ns, self.seat
        self.http = _HttpClient(self.base_url, self.token, conn_factory=self.conn_factory)
        self.req_timeout = min(15.0, max(1.0, min(self.timeout_s, 10.0)))
        self.reader = _SseReader(self.http, self.q, stream_timeout=max(30.0, self.req_timeout * 4))
        self.deadline = time.monotonic() + self.timeout_s

    def _lease_body(self, lease_id: str, force: bool) -> dict:
        return {"v": 1, "lease_id": lease_id, "seats": [self.seat_wire], "caps": ["ack", "group"], "force": bool(force) }

    def _apply_seats(self, seats) -> None:
        """从 `lease`/`ready` 响应四元组绑定不可变 `(ns, id)` 并缓存展示名。"""
        if not isinstance(seats, list): return
        valid = [it for it in seats if isinstance(it, dict)
                 and isinstance(it.get("ns"), str) and it.get("ns")
                 and isinstance(it.get("id"), str) and it.get("id")
                 and it.get("state") in (None, "active")]
        chosen = next((it for it in valid if (it["ns"], it["id"]) == (self.ns, self.seat)), None)
        if chosen is None and self.space_name and self.seat_name:
            chosen = next((it for it in valid
                           if it.get("space_name") == self.space_name
                           and it.get("seat_name") == self.seat_name), None)
        if chosen is None and len(valid) == 1: chosen = valid[0]
        if chosen is None: return
        self.ns, self.seat = str(chosen["ns"]), str(chosen["id"])
        self.seat_wire = f"{self.seat}@{self.ns}"
        self.space_name = str(chosen.get("space_name") or self.space_name or self.ns)
        self.seat_name = str(chosen.get("seat_name") or self.seat_name or self.seat)

    def _apply_renamed(self, data) -> None:
        """cursorless `renamed`：仅更新内存缓存展示名，不推进游标/不 ack/不返回事件。"""
        if not isinstance(data, dict): return
        if "event_id" in data or "id" in data or "kind" in data: return
        def _nonblank(v):
            return isinstance(v, str) and bool(v.strip())
        space_id, space_name = data.get("space_id"), data.get("space_name")
        if not _nonblank(space_id) or not _nonblank(space_name): return
        if space_id != self.ns: return
        has_sid, has_sname = "seat_id" in data, "seat_name" in data
        if has_sid != has_sname: return
        if has_sid:
            seat_id, seat_name = data.get("seat_id"), data.get("seat_name")
            if not _nonblank(seat_id) or not _nonblank(seat_name): return
            if seat_id != self.seat: return
            self.seat_name = seat_name
        self.space_name = space_name

    def _apply_lease_resp(self, resp: dict) -> None:
        self.lease_id = str(resp.get("lease_id") or self.lease_id or "")
        self.epoch = str(resp.get("epoch") or self.epoch or ""); self.ttl_s = _pos_float(resp.get("ttl_s"), 120.0)
        self.heartbeat_s = _pos_float(resp.get("heartbeat_s"), 30.0)
        self.interval = renew_interval_s(self.heartbeat_s, self.ttl_s)
        self.next_renew = time.monotonic() + self.interval
        self._apply_seats(resp.get("seats"))

    def _lease_error(self, status: int, code: str, obj) -> WakeWaitError:
        msg = {409: "租约冲突（lease_conflict）：目标席位已被其他租约持有（默认 force=false 不踢常驻插件）",
               401: "云端鉴权失败（401）：请检查机器 Token 是否有效/已轮换",
               403: "云端拒绝访问（403）：席位或来源凭据无权限"}.get(status, f"租约请求失败（HTTP {status}，{code}）")
        hint = str(obj["error"].get("hint") or "") if isinstance(obj, dict) and isinstance(obj.get("error"), dict) else ""
        rc = EXIT_CONFLICT if status == 409 or code == "lease_conflict" else (EXIT_PARAM if status == 400 else EXIT_ERR)
        return WakeWaitError(msg, rc=rc, code=code, hint=hint)

    @staticmethod
    def _lease_ok(status: int, obj) -> bool:
        return status == 200 and isinstance(obj, dict) and obj.get("ok", True) is not False

    def _acquire_initial(self) -> None:
        attempt = 0
        while True:
            attempt += 1
            try:
                status, hdrs, obj = self.http.request(
                    "POST", "/mcp/wake/lease", self._lease_body(secrets.token_hex(16), self.force), timeout=self.req_timeout)
            except WakeWaitError as exc:
                if exc.rc == EXIT_NET:
                    raise WakeWaitError("初始建租无法连接云端 HTTPS（网络不可达/超时）", rc=EXIT_NET, code="network_error") from exc
                raise
            if self._lease_ok(status, obj):
                self._apply_lease_resp(obj); self.acquired = True
                self.reader.set_lease(self.lease_id, str(obj.get("last_event_id") or "")); self.reader.start()
                return
            code = _err_code(obj) or f"http_{status}"
            if status == 429 and attempt <= 5 and time.monotonic() + 0.05 < self.deadline:
                delay = min(max(0.05, _retry_after_s(hdrs, obj, 1.0)), max(0.05, self.deadline - time.monotonic()))
                time.sleep(delay)
                continue
            raise self._lease_error(status, code, obj)

    def _renew_once(self) -> None:
        try:
            status, hdrs, obj = self.http.request(
                "POST", "/mcp/wake/lease", self._lease_body(self.lease_id, False), timeout=self.req_timeout)
        except WakeWaitError as exc:
            self.next_renew = time.monotonic() + min(2.0, max(0.1, self.ttl_s * 0.2))
            if exc.rc == EXIT_NET:
                return
            raise
        now = time.monotonic()
        if self._lease_ok(status, obj):
            old_epoch = self.epoch; self._apply_lease_resp(obj)
            if self.epoch and old_epoch and self.epoch != old_epoch:
                self.need_resync = True; self.reader.set_lease(self.lease_id, str(obj.get("last_event_id") or ""))
            return
        code = _err_code(obj)
        if status == 429:
            ra = _retry_after_s(hdrs, obj, 1.0)
            self.next_renew = now + min(max(0.05, ra), max(0.1, self.ttl_s * 0.5), max(0.05, self.deadline - now))
            return
        if status in (409, 401, 403): raise self._lease_error(status, code, obj)
        if status == 404:
            self._reacquire_fresh()
            return
        self.next_renew = now + min(2.0, max(0.1, self.ttl_s * 0.2))

    def _reacquire_fresh(self) -> None:
        now, backoff_s = time.monotonic(), max(0.5, min(2.0, self.ttl_s * 0.2))
        if now - self.last_reacquire < 0.5 or now >= self.deadline:
            self.next_renew = now + backoff_s
            return
        self.last_reacquire, self.next_renew = now, now + backoff_s
        try:
            status, _hdrs, obj = self.http.request(
                "POST", "/mcp/wake/lease", self._lease_body(secrets.token_hex(16), False), timeout=self.req_timeout)
        except WakeWaitError:
            self.next_renew = time.monotonic() + backoff_s
            return
        if self._lease_ok(status, obj):
            self._apply_lease_resp(obj); self.acquired = self.need_resync = True
            self.reader.set_lease(self.lease_id, str(obj.get("last_event_id") or ""))
            return
        self.next_renew = time.monotonic() + backoff_s; code = _err_code(obj)
        if status in (409, 401, 403) or code == "lease_conflict":
            raise self._lease_error(409 if status == 409 or code == "lease_conflict" else status, code, obj)

    def _do_backlog(self) -> bool:
        lid, cursor, last_hw, seen_cursors, pages = self.lease_id, None, "", set(), 0
        while pages < MAX_BACKLOG_PAGES and time.monotonic() < self.deadline:
            pages += 1; qs = f"/mcp/wake/backlog?lease_id={quote(lid, safe='')}&limit=50"
            if cursor: qs += f"&cursor={quote(str(cursor), safe='')}"
            try:
                status, hdrs, obj = self.http.request("GET", qs, None, timeout=self.req_timeout)
            except WakeWaitError:
                return False
            if status == 429:
                time.sleep(min(max(0.05, _retry_after_s(hdrs, obj, 1.0)), max(0.05, self.deadline - time.monotonic())))
                continue
            if status != 200 or not isinstance(obj, dict):
                return False
            hw = obj.get("last_event_id")
            if isinstance(hw, str) and hw: last_hw = hw
            for item in obj.get("items") or []:
                if isinstance(item, dict):
                    norm = self._normalize_msg(item, str(item.get("kind") or "message"))
                    if norm is not None: self.batch.append(norm)
            if not obj.get("has_more"):
                if last_hw and self.lease_id == lid: self.reader.reset_cursor(last_hw)
                return True
            nxt = obj.get("next_cursor")
            if not nxt or str(nxt) in seen_cursors:
                return False
            seen_cursors.add(str(nxt)); cursor = nxt
        return False

    def _normalize_msg(self, data: dict, event_name: str) -> dict | None:
        kind = str(data.get("kind") or ("group_message" if event_name == "group_message" else "message"))
        if kind not in ("message", "group_message"):
            kind = "group_message" if event_name == "group_message" else "message"
        mid = str(data.get("msg_id") or "")
        if mid:
            key = (kind, mid)
            if key in self.seen: return None
            self.seen.add(key)
        prompt = data.get("prompt")
        return {"msg_id": mid, "kind": kind,
                "ns": str(data.get("ns") or self.ns), "seat": str(data.get("seat") or self.seat),
                "from": redact_text(data.get("from") or "", self.token, strict=False),
                "prompt": redact_text("" if prompt is None else str(prompt), self.token, strict=False)}

    def _try_resync(self) -> bool:
        if self.need_resync and not self.batch and time.monotonic() >= self.next_resync_at:
            ok = self._do_backlog()
            self.need_resync = not ok; self.next_resync_at = time.monotonic() + (0.0 if ok else 0.3)
        return bool(self.batch)

    def _loop(self) -> int:
        while time.monotonic() < self.deadline:
            if self._try_resync(): return EXIT_OK
            now = time.monotonic()
            if now >= self.next_renew:
                self._renew_once()
                if self._try_resync(): return EXIT_OK
            now = time.monotonic()
            if now >= self.deadline:
                break
            try:
                item = self.q.get(timeout=min(0.25, max(0.0, min(self.next_renew, self.deadline) - now)))
            except queue.Empty:
                continue
            tag = item[0]
            if tag == "ready":
                _, data, lid = item
                if lid == self.lease_id:
                    self._apply_seats(data.get("seats"))
                    if data.get("resync_required") or self.need_resync:
                        self.need_resync = True
                        if self._try_resync(): return EXIT_OK
            elif tag == "renamed":
                _, data, lid, had_id = item
                if lid == self.lease_id and not had_id:
                    self._apply_renamed(data)
            elif tag == "msg":
                _, ev, data, lid = item
                if lid == self.lease_id:
                    norm = self._normalize_msg(data, ev)
                    if norm is not None: self.batch.append(norm)
            elif tag == "lost":
                _, data, lid = item
                if lid != self.lease_id:
                    continue
                reason = str(data.get("reason") or "")
                if reason == "holder_overwritten":
                    raise WakeWaitError("租约被其他持有者接管（holder_overwritten）；不自动反抢，退出", rc=EXIT_CONFLICT, code="holder_overwritten" )
                if reason in ("hidden_namespace", "seat_archived"):
                    raise WakeWaitError(f"席位租约被服务端终止（{reason}）", rc=EXIT_ERR, code=reason)
                if reason == "expired": self._reacquire_fresh()
            elif tag == "stream_http":
                _, status, code, _obj, _ra, lid = item
                if status in (401, 403):
                    raise WakeWaitError(f"唤醒流鉴权失败（HTTP {status}）", rc=EXIT_ERR, code=code or "unauthorized")
                if status == 404 and lid == self.lease_id: self._reacquire_fresh()
            if self.batch: return EXIT_OK
        return EXIT_TIMEOUT

    def _ack_events(self) -> None:
        for ev in self.batch:
            if ev.get("kind") != "message" or not ev.get("msg_id"):
                continue
            body = {"v": 1, "lease_id": self.lease_id, "seat": f"{self.seat}@{self.ns}",
                    "msg_id": ev["msg_id"], "kind": "message", "delivery": "queued"}
            try:
                status, _h, _obj = self.http.request("POST", "/mcp/wake/ack", body, timeout=min(5.0, max(0.5, self.req_timeout)) )
                if status != 200 and self.error_out is not None:
                    print(f"⚠ 唤醒 ack 返回 HTTP {status}（已保留未标读，继续退出）", file=self.error_out)
            except Exception as exc:
                if self.error_out is not None:
                    print(f"⚠ 唤醒 ack 异常（{type(exc).__name__}），继续释放租约", file=self.error_out)

    def _offline_best_effort(self) -> None:
        if not self.lease_id:
            return
        try:
            self.http.request("POST", "/mcp/wake/offline", {"v": 1, "lease_id": self.lease_id},
                              timeout=min(5.0, max(0.5, self.req_timeout)))
        except BaseException:  # noqa: BLE001  best-effort 绝不掩盖主结果
            pass

    def run(self, error_out=None) -> tuple[int, dict]:
        self.error_out, rc = error_out, EXIT_ERR
        try:
            self.setup_params()
            self._acquire_initial(); rc = self._loop()
        except WakeWaitError as exc:
            self.error, rc = exc, exc.rc
        except KeyboardInterrupt:
            self.error = WakeWaitError("收到 Ctrl-C/SIGINT 中断，已释放租约退出", rc=EXIT_SIGINT, code="interrupted")
            rc = EXIT_SIGINT
        except Exception as exc:
            self.error = WakeWaitError(f"未预期异常（{type(exc).__name__}）：{exc}", rc=EXIT_ERR, code="internal_error")
            rc = EXIT_ERR
        finally:
            if self.reader is not None:
                try:
                    self.reader.stop_and_join(timeout=2.0)
                except Exception:
                    pass
            if self.acquired and self.lease_id:
                # 严格顺序：停读线程后先 ack（queued 零标读）再 offline，全程主线程无续租并发。
                try:
                    if rc == EXIT_OK and self.batch and not self.no_ack: self._ack_events()
                except Exception:
                    pass
                self._offline_best_effort()
        if rc in (EXIT_OK, EXIT_TIMEOUT):
            timed_out = rc == EXIT_TIMEOUT
            return rc, {"ok": True, "timed_out": timed_out, "events": [] if timed_out else self.batch}
        err = self.error or WakeWaitError("执行失败", rc=rc)
        error = {"code": err.code or "error", "message": redact_text(err.message, self.token, strict=True) }
        if err.hint: error["hint"] = redact_text(err.hint, self.token, strict=True)
        return rc, {"ok": False, "timed_out": False, "events": [], "error": error}

def cmd_wake_wait(args, *, home=None, stdin=None, conn_factory=None, output=None, error_out=None) -> int:
    """`agentc wake wait` 入口（由 `agentc.main` 以 `args.func(args)` 免 `-c` 调用）。"""
    out_s = output if output is not None else sys.stdout
    err_s = error_out if error_out is not None else sys.stderr
    sess = _WaitSession(args, home=home, stdin=stdin, conn_factory=conn_factory)
    rc, payload = sess.run(error_out=err_s); as_json = bool(getattr(args, "as_json", False))
    if payload.get("ok") or as_json:
        if as_json:
            print(json.dumps(payload, ensure_ascii=False), file=out_s)
        else:
            for ev in payload.get("events") or []: print(str(ev.get("prompt") or ""), file=out_s)
    if not payload.get("ok") and not as_json:
        e = payload.get("error") or {}
        print(f"✗ [{e.get('code')}] {redact_text(e.get('message'), sess.token, strict=True)}", file=err_s)
        if e.get("hint"): print("  hint: " + redact_text(e.get("hint"), sess.token, strict=True), file=err_s)
    return int(rc)

def register_wake_wait_subparser(sub) -> None:
    """向 `agentc wake` 子命令注册器（wsub）挂 `wait`（独立模块控行预算）。"""
    sp = sub.add_parser("wait", help="阻塞等云端 SSE 唤醒（/mcp/wake/stream，纯 HTTPS 零本地库）"); sp.allow_abbrev = False
    sp.add_argument("--target", choices=TARGETS, default=None, help="云端配置目标插件（默认取 wake --target 或 zcode）")
    sp.add_argument("--seat", default=None, help="目标席位 <ns>/<seat> 或 <id>@<ns>（配置仅 1 席可省略自动推导）")
    sp.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_S, help="最长等待秒数（默认 1800；超时退出码 124）")
    sp.add_argument("--url", default=None, help="覆盖云端基地址（如 https://host/mqtt-agent）")
    sp.add_argument("--token-stdin", action="store_true", dest="token_stdin", help="从 stdin 读机器 Token（不入 argv/日志）")
    sp.add_argument("--json", action="store_true", dest="as_json", help="输出固定 JSON（ok/timed_out/events）")
    sp.add_argument("--no-ack", action="store_true", dest="no_ack", help="收到私信不发 /mcp/wake/ack（仍 best-effort offline）")
    sp.add_argument("--force", action="store_true", dest="force", help="首次建租显式 force=true 接管冲突租约（默认 False；续租恒不 force）")
    sp.set_defaults(func=cmd_wake_wait)

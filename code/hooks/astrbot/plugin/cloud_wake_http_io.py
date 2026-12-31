"""AstrBot 云端唤醒客户端 —— HTTP/1.1 与 SSE 传输层（批68 T2，自 cloud_wake_http.py 下沉）。

纯 Python stdlib asyncio；由 cloud_wake_http.py 按路径 importlib 加载并绑定宿主模块，
动态读取宿主模块的常量（MAX_HEADER/MAX_JSON/MAX_SSE_LINE 等）与异常类型，
保持旧属性兼容与测试对限额的可变覆盖。
"""
from __future__ import annotations

import asyncio, contextlib, json, ssl, sys
from urllib.parse import urlsplit

_HTTP = None


def _bind(mod):
    global _HTTP
    _HTTP = mod


def _http():
    global _HTTP
    if _HTTP is not None:
        return _HTTP
    name = "astrbot_cloud_wake_http"
    mod = sys.modules.get(name)
    if mod is None:
        import importlib.util
        from pathlib import Path
        path = Path(__file__).resolve().parent / "cloud_wake_http.py"
        spec = importlib.util.spec_from_file_location(name, path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
    _HTTP = mod
    return mod


def _parse_target(url):
    H = _http()
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError as exc:
        raise H.HttpError("bad_url") from exc
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise H.HttpError("bad_url")
    port = port or (443 if parsed.scheme == "https" else 80)
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    return parsed.scheme, parsed.hostname, port, path, parsed.netloc


async def _connect(url, ssl_ctx, timeout):
    H = _http()
    scheme, host, port, _path, _host_header = _parse_target(url)
    ctx = ssl_ctx
    if scheme == "https" and ctx is None:
        ctx = ssl.create_default_context()
        ctx.check_hostname = True
        ctx.verify_mode = ssl.CERT_REQUIRED
    return await asyncio.wait_for(
        asyncio.open_connection(host, port, ssl=ctx if scheme == "https" else None,
                                server_hostname=host if scheme == "https" else None,
                                limit=H.MAX_HEADER + 1), timeout)


def _request_bytes(method, path, headers, body=None):
    H = _http()
    lines = [f"{method} {path} HTTP/1.1"]
    for key, value in headers.items():
        if value is None:
            continue
        k, v = str(key), str(value)
        if H._CTRL_RE.search(k) or H._CTRL_RE.search(v) or ":" in k:
            raise H.HttpError("bad_header")
        lines.append(f"{k}: {v}")
    try:
        head = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")
    except UnicodeEncodeError as exc:
        raise H.HttpError("bad_header") from exc
    return head + (body or b"")


async def _read_headers(reader, timeout):
    H = _http()
    try:
        line = await asyncio.wait_for(reader.readline(), timeout)
    except ValueError as exc:
        raise H.HttpError("header_too_large") from exc
    if not line or len(line) > H.MAX_HEADER_LINE:
        raise H.HttpError("empty_response" if not line else "header_too_large")
    parts = line.decode("latin-1", "replace").strip().split(None, 2)
    if len(parts) < 2 or not parts[0].startswith("HTTP/"):
        raise H.HttpError("bad_status_line")
    try:
        status = int(parts[1])
    except ValueError as exc:
        raise H.HttpError("bad_status") from exc
    headers, total = {}, len(line)
    while True:
        try:
            hline = await asyncio.wait_for(reader.readline(), timeout)
        except ValueError as exc:
            raise H.HttpError("header_too_large") from exc
        if not hline:
            raise H.HttpError("truncated_headers")
        total += len(hline)
        if total > H.MAX_HEADER or len(hline) > H.MAX_HEADER_LINE:
            raise H.HttpError("header_too_large")
        if hline in (b"\r\n", b"\n"):
            break
        if b":" not in hline:
            raise H.HttpError("bad_header")
        key, value = hline.split(b":", 1)
        headers[key.decode("latin-1", "replace").strip().lower()] = value.decode("latin-1", "replace").strip()
    return status, headers


class _BodyReader:
    def __init__(self, reader, headers, timeout):
        H = _http()
        self.reader, self.timeout = reader, timeout
        self.chunked = "chunked" in str(headers.get("transfer-encoding") or "").lower()
        self.remaining = None
        self.chunk_remaining = 0
        self.done = False
        if not self.chunked:
            cl = headers.get("content-length")
            if cl is not None:
                try:
                    self.remaining = int(cl)
                except ValueError as exc:
                    raise H.HttpError("bad_content_length") from exc
                if self.remaining < 0:
                    raise H.HttpError("bad_content_length")

    async def read_some(self, limit=65536):
        if self.done:
            return b""
        if self.chunked:
            return await self._read_chunk(limit)
        if self.remaining is not None:
            if self.remaining <= 0:
                self.done = True
                return b""
            data = await asyncio.wait_for(self.reader.read(min(limit, self.remaining)), self.timeout)
            if not data:
                self.done = True
                return b""
            self.remaining -= len(data)
            return data
        data = await asyncio.wait_for(self.reader.read(limit), self.timeout)
        if not data:
            self.done = True
        return data

    async def _read_chunk(self, limit):
        H = _http()
        if self.chunk_remaining == 0:
            try:
                line = await asyncio.wait_for(self.reader.readline(), self.timeout)
            except ValueError as exc:
                raise H.HttpError("chunk_header_too_large") from exc
            if not line:
                self.done = True
                return b""
            if len(line) > H.MAX_HEADER_LINE:
                raise H.HttpError("chunk_header_too_large")
            try:
                size = int(line.split(b";", 1)[0].strip(), 16)
            except ValueError as exc:
                raise H.HttpError("bad_chunk_size") from exc
            if size == 0:
                while True:
                    trailer = await asyncio.wait_for(self.reader.readline(), self.timeout)
                    if not trailer or trailer in (b"\r\n", b"\n"):
                        break
                    if len(trailer) > H.MAX_HEADER_LINE:
                        raise H.HttpError("chunk_header_too_large")
                self.done = True
                return b""
            self.chunk_remaining = size
        data = await asyncio.wait_for(self.reader.read(min(limit, self.chunk_remaining)), self.timeout)
        if not data:
            raise H.HttpError("truncated_chunk")
        self.chunk_remaining -= len(data)
        if self.chunk_remaining == 0:
            tail = await asyncio.wait_for(self.reader.read(1), self.timeout)
            if tail == b"\r":
                await asyncio.wait_for(self.reader.read(1), self.timeout)
            elif tail not in (b"\n", b""):
                raise H.HttpError("bad_chunk_tail")
        return data


async def http_json(url, method="GET", headers=None, body=None, ssl_ctx=None,
                    timeout=None, max_bytes=None):
    H = _http()
    timeout = H.DEFAULT_REQUEST_TIMEOUT if timeout is None else timeout
    max_bytes = H.MAX_JSON if max_bytes is None else max_bytes
    payload = None
    hdrs = {"Accept": "application/json", "Connection": "close"}
    hdrs.update(headers or {})
    if body is not None:
        payload = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json; charset=utf-8")
        hdrs["Content-Length"] = str(len(payload))
    writer = None
    try:
        _scheme, _host, _port, path, host_header = _parse_target(url)
        reader, writer = await _connect(url, ssl_ctx, timeout)
        hdrs.setdefault("Host", host_header)
        writer.write(_request_bytes(method, path, hdrs, payload))
        await asyncio.wait_for(writer.drain(), timeout)
        status, resp_headers = await _read_headers(reader, timeout)
        body_reader = _BodyReader(reader, resp_headers, timeout)
        chunks, size = [], 0
        while True:
            chunk = await body_reader.read_some()
            if not chunk:
                break
            size += len(chunk)
            if size > max_bytes:
                return {"status": 0, "error": "response_too_large", "text": "", "json": None}
            chunks.append(chunk)
        text = b"".join(chunks).decode("utf-8", "replace")
        parsed = None
        if text:
            with contextlib.suppress(ValueError):
                parsed = json.loads(text)
        return {"status": status, "json": parsed, "text": text, "error": None, "headers": resp_headers}
    except asyncio.TimeoutError:
        return {"status": 0, "error": "timeout", "text": "", "json": None}
    except ssl.SSLError as exc:
        return {"status": 0, "error": f"tls_{getattr(exc, 'reason', None) or type(exc).__name__}",
                "text": "", "json": None}
    except H.HttpError as exc:
        return {"status": 0, "error": str(exc), "text": "", "json": None}
    except OSError as exc:
        return {"status": 0, "error": type(exc).__name__, "text": "", "json": None}
    finally:
        if writer is not None:
            writer.close()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await writer.wait_closed()


async def sse_events(url, headers=None, ssl_ctx=None, idle_timeout=None, warn=None):
    H = _http()
    hdrs = {"Accept": "text/event-stream", "Connection": "close"}
    hdrs.update(headers or {})
    wait_s = idle_timeout if isinstance(idle_timeout, (int, float)) and idle_timeout > 0 else H.DEFAULT_SSE_IDLE
    writer = None
    try:
        _scheme, _host, _port, path, host_header = _parse_target(url)
        reader, writer = await _connect(url, ssl_ctx, wait_s)
        hdrs.setdefault("Host", host_header)
        writer.write(_request_bytes("GET", path, hdrs))
        await asyncio.wait_for(writer.drain(), wait_s)
        status, resp_headers = await _read_headers(reader, wait_s)
        if status != 200:
            chunks, size = [], 0
            with contextlib.suppress(Exception):
                body_reader = _BodyReader(reader, resp_headers, wait_s)
                while size < 4096:
                    part = await body_reader.read_some(4096 - size)
                    if not part:
                        break
                    chunks.append(part)
                    size += len(part)
            raise H.SseStatusError(status, b"".join(chunks).decode("utf-8", "replace"), resp_headers)
        body_reader = _BodyReader(reader, resp_headers, wait_s)
        lines = H._LineReader(body_reader, H.MAX_SSE_LINE)
        event, ev_id, data, data_bytes = "message", None, [], 0
        skipping = False

        def salvage_id(raw):
            parts = raw if isinstance(raw, (list, tuple)) else [raw]
            vals = []
            for x in parts:
                s = x.decode("utf-8", "replace") if isinstance(x, (bytes, bytearray)) else str(x)
                if s.startswith("data:"):
                    s = s[5:]
                    if s.startswith(" "):
                        s = s[1:]
                vals.append(s)
            m = H._EVENT_ID_RE.match("\n".join(vals))
            return m.group(1) if m else None

        while True:
            try:
                raw = await lines.readline()
            except H.HttpError as exc:
                if str(exc) != "line_too_large":
                    raise
                found = None if ev_id else salvage_id(data + [lines.oversized])
                if found:
                    ev_id = found
                await lines.discard_line()
                if warn:
                    with contextlib.suppress(Exception):
                        warn(f"sse_line_too_large bytes>{H.MAX_SSE_LINE}")
                event, data, data_bytes = "message", [], 0
                skipping = True
                continue
            if not raw:
                if skipping and ev_id:
                    yield {"event": "oversized_skip", "id": ev_id, "data": ""}
                break
            if len(raw) > H.SSE_WARN_LINE and warn:
                with contextlib.suppress(Exception):
                    warn(f"sse_line_large bytes={len(raw)}")
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            if skipping:
                if line == "":
                    skipping = False
                    if ev_id:
                        yield {"event": "oversized_skip", "id": ev_id, "data": ""}
                    ev_id = None
                continue
            if line == "":
                if data or event != "message":
                    yield {"event": event, "id": ev_id, "data": "\n".join(data)}
                event, ev_id, data, data_bytes = "message", None, [], 0
                continue
            if line.startswith(":"):
                continue
            if ":" in line:
                field, value = line.split(":", 1)
                if value.startswith(" "):
                    value = value[1:]
            else:
                field, value = line, ""
            if field == "event":
                event = value or "message"
            elif field == "data":
                data_bytes += len(value.encode("utf-8")) + 1
                if data_bytes > H.MAX_JSON:
                    found = None if ev_id else salvage_id(data + [value])
                    if found:
                        ev_id = found
                    if warn:
                        with contextlib.suppress(Exception):
                            warn(f"sse_frame_too_large bytes>{H.MAX_JSON}")
                    event, data, data_bytes = "message", [], 0
                    skipping = True
                    continue
                data.append(value)
            elif field == "id":
                ev_id = value
    finally:
        if writer is not None:
            writer.close()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await writer.wait_closed()

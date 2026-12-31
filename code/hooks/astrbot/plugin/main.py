"""mqtt-agent 的 AstrBot 独立通用云端唤醒插件（2.1.0）。

纯 stdlib asyncio 云端 `/mcp/wake/*` 客户端 + 同 loop 只读状态面（仅绑
127.0.0.1:0）：仅保留 `GET /cloud/status`（Bearer 64-hex、Origin 403、
1 MiB/64 KiB 头限、非 GET/POST 405、no-store）；本地写路由与旧 daemon wrapper
已物理删除。缺/坏配置 fail-closed 到 `off`，`mode` 仅 `cloud|off`；桥文件 0600
原子写，同 PID+同 token 才删；群聊必须 At(self_id)（WakingCheckStage 不读
is_wake）。零私人硬编码。
"""
from __future__ import annotations

import asyncio, contextlib, hmac, importlib.util, json, os, re, secrets, sys, tempfile, time
from pathlib import Path
from urllib.parse import urlsplit

from astrbot.api.event import filter
from astrbot.api.message_components import At, Plain
from astrbot.api.platform import MessageMember
from astrbot.api.star import Star, StarTools


PLUGIN_VERSION, API_VERSION = "2.1.0", "1"
TOKEN_RE = re.compile(r"^[0-9a-f]{64}$")
MAX_BODY, MAX_HEADER = 1024 * 1024, 64 * 1024
IDEMPOTENCY_MAX, IDEMPOTENCY_TTL = 256, 600.0
_REASON = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden",
           404: "Not Found", 405: "Method Not Allowed", 409: "Conflict",
           413: "Payload Too Large", 500: "Internal Server Error", 503: "Service Unavailable"}

def _default_bridge_path() -> Path:
    home = os.environ.get("MQTT_AGENT_HOME")
    return (Path(home).expanduser() if home else Path.home() / ".mqtt-agent") / "astrbot-wake-bridge.json"

_CLOUD_LOAD_ERROR = ""

def _load_cloud_module():
    global _CLOUD_LOAD_ERROR
    path = Path(__file__).resolve().parent / "cloud_wake.py"
    if not path.is_file():
        _CLOUD_LOAD_ERROR = ""
        return None
    name = "astrbot_cloud_wake"
    try:
        spec = importlib.util.spec_from_file_location(name, path)
        if spec is None or spec.loader is None:
            raise ImportError("spec unavailable")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
        _CLOUD_LOAD_ERROR = ""
        return mod
    except Exception as exc:  # noqa: BLE001 - 损坏模块只降级，不崩 AstrBot
        _CLOUD_LOAD_ERROR = type(exc).__name__
        sys.modules.pop(name, None)
        return None

def _peek_mode() -> str:
    env_mode = str(os.environ.get("ASTRBOT_WAKE_MODE") or "").strip()
    if env_mode in ("cloud", "off"):
        return env_mode
    home = os.environ.get("MQTT_AGENT_HOME")
    base = Path(home).expanduser() if home else Path.home() / ".mqtt-agent"
    try:
        text = (base / "astrbot-wake-cloud.json").read_text(encoding="utf-8")
    except OSError:
        return "off"
    try:
        raw = json.loads(text)
    except ValueError:
        return "off"
    if not isinstance(raw, dict):
        return "off"
    mode = raw.get("mode")
    if mode in ("cloud", "off"):
        return mode
    if mode is None and raw.get("url") and raw.get("token"):
        return "cloud"
    return "off"

def _err_obj(code: str, message: str = "") -> dict:
    payload = {"ok": False, "code": code}
    if message:
        payload["message"] = message
    return payload

def _json_bytes(obj) -> bytes: return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
def _atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        os.chmod(path.parent, 0o700)
    fd, tmp = tempfile.mkstemp(prefix=".astrbot-wake-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False); fh.flush(); os.fsync(fh.fileno())
        with contextlib.suppress(OSError):
            os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    finally:
        with contextlib.suppress(OSError):
            os.unlink(tmp)

def _remove_bridge(path: Path, token: str) -> bool:
    try:
        disk = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(disk, dict) or disk.get("pid") != os.getpid() or disk.get("token") != token:
        return False
    with contextlib.suppress(OSError):
        path.unlink()
        return True
    return False


def _status_name(status) -> str:
    name = getattr(status, "name", None)
    if isinstance(name, str) and name:
        return name.upper()
    text = str(status or "").split(".")[-1]
    return text.upper() if text else ""

def _split_umo(umo) -> tuple[str, str, str]:
    parts = str(umo or "").split(":", 2)
    if len(parts) != 3 or not all(parts):
        raise ValueError("umo 必须是 platform_id:message_type:session_id 三段非空")
    return parts[0], parts[1], parts[2]

def _redact(text, token: str) -> str:
    out = str(text)
    return out.replace(token, "[REDACTED]") if token else out



class MqttAgentHookPlugin(Star):
    """AstrBot 常驻唤醒桥：本地 HTTP -> StarTools.create_event 非阻塞入队。"""

    name = "astrbot_plugin_mqtt_agent_hook"
    author = "mqtt-agent"

    def __init__(self, context):
        super().__init__(context)
        self._token = secrets.token_hex(32)
        self._bridge_path = _default_bridge_path()
        self._server = None
        self._port = 0
        self._seen, self._inflight, self._inbound = {}, {}, {}
        self._mode = "off"
        self._cloud = None
        self._cloud_mod = None
        self._cloud_error = None

    async def initialize(self):
        self._cloud_mod = _load_cloud_module()
        if self._cloud_mod is None and _CLOUD_LOAD_ERROR:
            self._cloud_error = f"cloud_module_unavailable:{_CLOUD_LOAD_ERROR}"
            self._log("warning", f"mqtt-agent 云端模块加载失败，已降级：{_CLOUD_LOAD_ERROR}")
        if self._cloud_mod is not None:
            try:
                home = self._cloud_mod.default_home(os.environ)
                cpath = self._cloud_mod.cloud_config_path(home, os.environ)
                self._mode = self._cloud_mod.resolve_mode(cpath, os.environ)
            except Exception:  # noqa: BLE001 - 与 _peek_mode 同口径 fail-closed
                self._mode = _peek_mode()
        else:
            self._mode = _peek_mode()
        if self._mode == "cloud":
            try:
                self._server = await asyncio.start_server(
                    self._handle_client, "127.0.0.1", 0, limit=MAX_HEADER + 1)
                self._port = self._server.sockets[0].getsockname()[1]
                _atomic_write_json(self._bridge_path, {
                    "pid": os.getpid(), "port": self._port, "token": self._token,
                    "api_version": API_VERSION, "plugin_version": PLUGIN_VERSION,
                    "mode": self._mode})
            except Exception as exc:  # noqa: BLE001 - 状态监听失败不崩 AstrBot
                await self._close_server()
                self._log("error", f"mqtt-agent 只读状态监听启动失败：{exc}")
            if self._cloud_mod is not None:
                try:
                    self._cloud = self._cloud_mod.CloudWakeClient(
                        env=os.environ, enqueue=self._enqueue_cloud,
                        log=lambda msg: self._log("warning", msg), bridge_token=self._token)
                    self._cloud.start()
                except Exception as exc:  # noqa: BLE001 - 云端失败不崩 AstrBot
                    self._cloud_error = f"cloud_start_failed:{type(exc).__name__}"
                    self._log("error", f"mqtt-agent 云端唤醒启动失败：{_redact(exc, self._token)}")
            self._log("info", f"mqtt-agent 只读状态监听 127.0.0.1:{self._port}（mode=cloud）")
        else:
            self._log("info", f"mqtt-agent 云端唤醒未启用（mode={self._mode}，无本地监听）")

    async def terminate(self):
        cloud, self._cloud = self._cloud, None
        if cloud is not None:
            with contextlib.suppress(Exception):
                await cloud.stop()
        await self._close_server()
        _remove_bridge(self._bridge_path, self._token)
        self._seen.clear()
        self._inbound.clear()

    async def _close_server(self):
        server, self._server = self._server, None
        if server is not None:
            server.close()
            with contextlib.suppress(Exception):
                await server.wait_closed()

    def _log(self, level: str, msg: str) -> None:
        logger = getattr(self, "logger", None)
        with contextlib.suppress(Exception):
            if logger is not None:
                getattr(logger, level, logger.info)(msg)
            else:
                print(f"[mqtt-agent-hook] {level}: {msg}", flush=True)

    async def _get_cid(self, umo):
        if not umo:
            return None
        try:
            return await self.context.conversation_manager.get_curr_conversation_id(str(umo))
        except Exception:  # noqa: BLE001
            return None

    @filter.event_message_type(filter.EventMessageType.ALL)
    async def _cache_inbound(self, event):
        """只读缓存最近入站 (umo -> group_id/self_id)，供 unique_session 补齐。"""
        try:
            umo = str(getattr(event, "unified_msg_origin", "") or "")
            if not umo:
                return
            self._inbound[umo] = {"group_id": str(event.get_group_id() or ""),
                                  "self_id": str(event.get_self_id() or "")}
            while len(self._inbound) > 256:
                self._inbound.pop(next(iter(self._inbound)))
        except Exception:  # noqa: BLE001
            return

    # ── HTTP 面 ───────────────────────────────────────────────────
    async def _err(self, writer, status, code, message=""):
        payload = {"ok": False, "code": code}
        if message:
            payload["message"] = message
        await self._send(writer, status, payload)

    async def _handle_client(self, reader, writer):
        async def bad(status, code, msg=""):
            await self._err(writer, status, code, msg)
        try:
            try:
                line = await asyncio.wait_for(reader.readline(), timeout=10.0)
            except ValueError:
                await bad(413, "too_large"); return
            if not line:
                return
            if len(line) > MAX_HEADER:
                await bad(413, "too_large"); return
            parts = line.decode("latin-1").strip().split()
            if len(parts) != 3:
                await bad(400, "invalid_input"); return
            method, target, _version = parts
            headers, total = {}, len(line)
            while True:
                try:
                    hline = await asyncio.wait_for(reader.readline(), timeout=10.0)
                except ValueError:
                    await bad(413, "too_large"); return
                if not hline or hline in (b"\r\n", b"\n"):
                    break
                total += len(hline)
                if total > MAX_HEADER:
                    await bad(413, "too_large"); return
                if b":" not in hline:
                    await bad(400, "invalid_input"); return
                key, value = hline.split(b":", 1)
                headers[key.decode("latin-1").strip().lower()] = value.decode("latin-1").strip()
            origin = headers.get("origin", "")
            if origin and origin.lower() != "null":
                await bad(403, "forbidden"); return
            if not self._auth_ok(headers):
                await bad(401, "unauthorized"); return
            path = urlsplit(target)
            try:
                clen = int(headers.get("content-length") or 0)
            except ValueError:
                await bad(400, "invalid_input"); return
            if clen < 0 or clen > MAX_BODY:
                await bad(413, "too_large"); return
            if clen:
                try:
                    await asyncio.wait_for(reader.readexactly(clen), timeout=10.0)
                except (asyncio.IncompleteReadError, asyncio.TimeoutError):
                    await bad(400, "invalid_input"); return
            if method not in ("GET", "POST"):
                await bad(405, "method_not_allowed"); return
            if path.path == "/cloud/status" and method == "GET":
                await self._cloud_status(writer); return
            if path.path == "/cloud/status":
                await bad(405, "method_not_allowed"); return
            await bad(404, "not_found")
        except Exception as exc:  # noqa: BLE001
            with contextlib.suppress(Exception):
                await bad(500, "internal_error", _redact(exc, self._token))
        finally:
            with contextlib.suppress(Exception):
                writer.close(); await writer.wait_closed()

    def _auth_ok(self, headers) -> bool:
        raw = str(headers.get("authorization") or "")
        if not raw.startswith("Bearer "):
            return False
        token = raw[7:].strip()
        return bool(TOKEN_RE.fullmatch(token)) and hmac.compare_digest(token, self._token)

    async def _send(self, writer, status: int, payload: dict):
        text = _json_bytes(payload).decode("utf-8")
        if self._token:
            text = text.replace(self._token, "[REDACTED]")
        data = text.encode("utf-8")
        head = (f"HTTP/1.1 {status} {_REASON.get(status, 'Error')}\r\n"
                "Content-Type: application/json; charset=utf-8\r\n"
                f"Content-Length: {len(data)}\r\n"
                "Cache-Control: no-store\r\nConnection: close\r\n\r\n")
        writer.write(head.encode("latin-1") + data)
        await writer.drain()

    async def _cloud_status(self, writer):
        if self._cloud is not None:
            payload = self._cloud.status()
        else:
            degraded = self._mode == "cloud"
            payload = {"ok": True, "mode": self._mode, "configured": False,
                       "connected": False, "state": "degraded" if degraded else "disabled",
                       "url": None, "token_id": None, "lease_id": None, "epoch": None,
                       "last_error": self._cloud_error if degraded else None,
                       "seats": {}, "warnings": []}
        await self._send(writer, 200, payload)

    def _platforms(self):
        try:
            return list(self.context.platform_manager.get_insts())
        except Exception:  # noqa: BLE001
            return []

    def _find_platform(self, platform_id: str):
        for inst in self._platforms():
            try:
                meta = inst.meta()
                if str(meta.id) == platform_id or str(meta.name) == platform_id:
                    return inst
            except Exception:  # noqa: BLE001
                continue
        return None

    async def _dispatch_wake(self, payload):
        request_id = str(payload.get("request_id") or "").strip()
        if not request_id or len(request_id) > 128:
            return 400, _err_obj("invalid_input", "request_id required")
        try:
            platform_id, message_type, session_id = _split_umo(payload.get("umo"))
        except ValueError as exc:
            return 400, _err_obj("invalid_input", str(exc))
        text = payload.get("text")
        if not isinstance(text, str) or not text.strip():
            return 400, _err_obj("invalid_input", "text required")
        strict = payload.get("strict_cid", True)
        if not isinstance(strict, bool):
            return 400, _err_obj("invalid_input", "strict_cid must be bool")
        cid = payload.get("cid")
        if cid is not None and not isinstance(cid, str):
            return 400, _err_obj("invalid_input", "cid must be string")
        if strict and not cid:
            return 400, _err_obj("cid_required", "strict_cid=true 需要非空 cid")
        lock = self._inflight.setdefault(request_id, asyncio.Lock())
        try:
            async with lock:
                return await self._wake_locked(payload, request_id,
                                               platform_id, message_type, session_id, text, strict, cid)
        finally:
            if not lock.locked() and self._inflight.get(request_id) is lock:
                self._inflight.pop(request_id, None)

    async def _enqueue_cloud(self, seat_key, payload):
        if self._mode != "cloud":
            return 503, _err_obj("cloud_not_active")
        return await self._dispatch_wake(payload)

    async def _wake_locked(self, payload, request_id,
                           platform_id, message_type, session_id, text, strict, cid):
        if self._seen_hit(request_id):
            return 200, {"ok": True, "code": "queued",
                "request_id": request_id, "duplicate": True,
                "platform": platform_id, "message_type": message_type}
        if strict:
            current = await self._get_cid(payload.get("umo"))
            if current != cid:
                return 409, {"ok": False, "code": "conversation_switched",
                    "message": "当前 umo 的激活对话已切换，拒绝串席",
                    "expected_cid": cid, "current_cid": current}
        inst = self._find_platform(platform_id)
        if inst is None or _status_name(getattr(inst, "status", None)) != "RUNNING":
            return 503, _err_obj("unavailable", "platform 不存在或未运行")
        meta = self._inbound.get(str(payload.get("umo"))) or {}
        self_id = str(payload.get("self_id") or meta.get("self_id") or "")
        group_id = str(payload.get("group_id") or meta.get("group_id") or "")
        if message_type == "GroupMessage" and (not group_id or not self_id):
            return 503, _err_obj("missing_group_meta",
                                 "GroupMessage 需要独立 group_id 与 self_id")
        if message_type != "GroupMessage":
            group_id, self_id = "", self_id or platform_id
        if not self_id:
            return 503, _err_obj("missing_group_meta", "self_id 不可解析")
        if getattr(StarTools, "_context", None) is None:
            return 503, _err_obj("unavailable", "StarTools 未初始化")
        sender_id = str(payload.get("sender_id") or session_id)
        sender_name = str(payload.get("sender_name") or "mqtt-agent")
        chain = [Plain(text)]
        if message_type == "GroupMessage":
            chain = [At(qq=self_id), Plain(text)]
        elif (message_type in ("FriendMessage", "OtherMessage")
              and str(getattr(inst.meta(), "name", "")) != "webchat"
              and self_id and self._friend_needs_wake(payload.get("umo"))):
            chain = [At(qq=self_id), Plain(text)]
        try:
            abm = await StarTools.create_message(
                type=message_type, self_id=self_id, session_id=session_id,
                sender=MessageMember(user_id=sender_id, nickname=sender_name),
                message=chain, message_str=text, group_id=group_id)
            result = await StarTools.create_event(abm, platform=platform_id, is_wake=True)
            if result is False:
                raise ValueError("create_event 返回 False")
        except Exception as exc:  # noqa: BLE001
            return 503, _err_obj("unavailable", _redact(exc, self._token))
        self._seen_hit(request_id, True)
        return 200, {"ok": True, "code": "queued",
            "request_id": request_id, "duplicate": False,
            "platform": platform_id, "message_type": message_type}

    def _friend_needs_wake(self, umo) -> bool:
        try:
            cfg = self.context.get_config(umo=str(umo))
            return bool((cfg.get("platform_settings") or {}).get(
                "friend_message_needs_wake_prefix", False))
        except Exception:  # noqa: BLE001
            return False

    def _seen_hit(self, request_id: str, remember: bool = False) -> bool:
        now = time.monotonic()
        for key in [k for k, ts in self._seen.items() if now - ts > IDEMPOTENCY_TTL]:
            self._seen.pop(key, None)
        hit = request_id in self._seen
        if remember:
            self._seen[request_id] = now
            while len(self._seen) > IDEMPOTENCY_MAX:
                self._seen.pop(next(iter(self._seen)))
        return hit

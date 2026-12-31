"""AstrBot 云端唤醒客户端（批49 T3 / 契约 A）：lease → stream → backlog → 入队 → ack。
纯 Python stdlib asyncio，不 import astrbot；支持无 __init__.py 同目录按路径 importlib 加载。
状态机与 ZCode/Antigravity 同构：0600 持久 lease + PID 防双活、replaced 停复带、
60s 非 force conflict 探针、403 lease_forbidden 清持久 lease、冷启动 needBacklog、
reload 同 PID terminate 竞态自愈、409 conversation_switched fail-closed、503 零 ack 退避。
"""
from __future__ import annotations
import asyncio, contextlib, hashlib, importlib.util, json, os, random, sys, time
from pathlib import Path
from urllib.parse import quote
def _load_http_module(name="astrbot_cloud_wake_http", filename="cloud_wake_http.py"):
    path = Path(__file__).resolve().parent / filename
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod
_h = _load_http_module()
_hp = _h._HELPERS
_lg = _load_http_module("astrbot_cloud_wake_lease", "cloud_wake_lease.py")
ConfigError, SseStatusError = _h.ConfigError, _h.SseStatusError
CLOUD_DEFAULTS, MODES = _h.CLOUD_DEFAULTS, _h.MODES
LEASE_RE, TOKEN_RE = _h.LEASE_RE, _h.TOKEN_RE
default_home, cloud_config_path, lease_path_for = _h.default_home, _h.cloud_config_path, _h.lease_path_for
resolve_mode, load_cloud_config, build_ssl_context = _h.resolve_mode, _h.load_cloud_config, _h.build_ssl_context
load_lease_record, clear_lease_record, atomic_write_json = _h.load_lease_record, _h.clear_lease_record, _h.atomic_write_json
pid_alive, token_id, redact_secrets = _h.pid_alive, _h.token_id, _h.redact_secrets
mask_umo, url_warnings, harden_config_perms = _h.mask_umo, _h.url_warnings, _h.harden_config_perms
http_json, sse_events = _h.http_json, _h.sse_events
_UNSET = object()
class CloudWakeClient(_lg.LeaseRaceGuard):
    def __init__(self, *, home=None, env=None, enqueue=None, log=None, bridge_token="",
                 options=None, config_path=None, lease_path=None):
        self.env = os.environ if env is None else env
        self.home = Path(home) if home else default_home(self.env)
        self.config_path = Path(config_path) if config_path else cloud_config_path(self.home, self.env)
        self.lease_path = Path(lease_path) if lease_path else lease_path_for(self.home, self.env)
        self.enqueue = enqueue
        self.log = log or (lambda _msg: None)
        self.bridge_token = bridge_token or ""
        self.options = {**CLOUD_DEFAULTS, **(options or {})}
        self.mode = "off"
        self.config = None
        self.config_error = None
        self.ssl_ctx = None
        self.state = "disabled"
        self.last_error = None
        self.lease = None
        self.reusable_lease_id = None
        self.lease_persist_fp = None
        self.seats_state = {}
        self.seat_queues = {}
        self.seat_workers = {}
        self.known_tokens = set([self.bridge_token] if self.bridge_token else [])
        self.closed = False
        self.started = False
        self.reconnect_attempt = 0
        self.need_backlog = False
        self.lease_lost = False
        self.stream_task = None
        self.stream_gen = 0
        self.main_task = None
        self.conflict_task = None
        self.backlog_task = None
        self.resync_requested = False
        self.recent_msg_ids = {}
        self._conv_backoff = {}
        self._conv_hold_until = 0.0
        self._clock_wall_at = time.time() * 1000.0
        self._clock_mono_at = time.monotonic() * 1000.0
        self._retry_lease_delay_s = 0.0
        self._retry_after_s = 0.0
        self._init_lease_guard()
    # ── 基础/脱敏 ────────────────────────────────────────────────
    def _opt_s(self, key):
        return max(0.001, float(self.options.get(key) or 0) / 1000.0)
    def redact_tokens(self):
        tokens = set(self.known_tokens)
        if self.config and isinstance(self.config.get("token"), str):
            tokens.add(self.config["token"])
        return [t for t in tokens if t]
    def redact(self, text):
        return redact_secrets(text, self.redact_tokens())
    def log_line(self, message):
        try:
            self.log(self.redact(str(message)))
        except Exception:  # noqa: BLE001
            pass
    def set_error(self, message):
        self.last_error = self.redact(str(message)).strip()[:300] if message else None
    def _endpoint(self, pathname):
        return f"{self.config['url']}{pathname}"
    def headers(self, extra=None):
        hdrs = {"Authorization": f"Bearer {self.config['token'] if self.config else ''}"}
        if extra:
            hdrs.update(extra)
        return hdrs
    def _local_instance_id(self):
        cfg = self.config or {}
        return str(cfg.get("self_instance_id") or os.environ.get("MQTT_AGENT_INSTANCE_ID") or "local")
    def _dedup_key(self, ev):
        if not isinstance(ev, dict):
            return ""
        return _hp.dedup_key(ev.get("origin_instance"), ev.get("msg_id"),
                             self._local_instance_id()).get("key") or ""
    def _check_clock_jump(self):
        wall, mono = time.time() * 1000.0, time.monotonic() * 1000.0
        jumped = _hp.clock_jump(wall - self._clock_wall_at, mono - self._clock_mono_at, 5000)
        self._clock_wall_at, self._clock_mono_at = wall, mono
        if jumped:
            self.need_backlog = True
            self.log_line("clock_jump")
            self.abort_stream()
        return jumped
    # ── 生命周期 ────────────────────────────────────────────────
    def load(self):
        harden_config_perms(self.config_path)
        loaded = load_cloud_config(self.config_path, self.env)
        self.mode = loaded.get("mode") or resolve_mode(self.config_path, self.env)
        self.config = None
        self.config_error = None
        self.ssl_ctx = None
        self.seats_state = {}
        if not loaded.get("ok"):
            self.config_error = loaded.get("error") or "config_error"
            self.set_error(self.config_error)
            self.state = "error" if self.mode == "cloud" else "disabled"
            return False
        if self.mode != "cloud":
            self.state = "disabled"
            return False
        config = loaded.get("config")
        if config and isinstance(config.get("token"), str):
            self.known_tokens.add(config["token"])
        try:
            ctx = build_ssl_context(config)
        except ConfigError as exc:
            self.config_error = exc.code
            self.set_error(exc.code)
            self.state = "error"
            return False
        self.config = config
        self.ssl_ctx = ctx
        self.seats_state = {key: "pending" for key in config["seats"]}
        self.reusable_lease_id = self.load_persisted_lease_id()
        self.state = "connecting"
        return True
    def start(self):
        if self.started:
            return self
        self.started = True
        self.closed = False
        if self.load() and self.config:
            self.main_task = asyncio.create_task(self._main_loop())
        return self
    def status(self):
        return _h.build_status(self.mode, self.config, self.state, self.lease,
                               self.seats_state,
                               self.redact(self.last_error) if self.last_error else None)
    async def stop(self, notify_offline=True):
        await _h.stop_client(self, notify_offline)
    # ── 持久 lease ──────────────────────────────────────────────
    def load_persisted_lease_id(self):
        if not self.config:
            return None
        rec = load_lease_record(self.lease_path)
        if not rec:
            return None
        if rec["url"] != self.config["url"] or rec["token_id"] != token_id(self.config["token"]):
            clear_lease_record(self.lease_path)
            return None
        if rec["pid"] != os.getpid() and pid_alive(rec["pid"]):
            return None
        return rec["lease_id"]
    def persist_lease(self, lease_id):
        self.reusable_lease_id = lease_id
        cfg = self.config or {}
        self.lease_persist_fp = _h.persist_lease_record(
            self.lease_path, lease_id, cfg.get("url"), cfg.get("token"),
            self.lease_persist_fp)
    def clear_persisted_lease(self, expected=None):
        removed = clear_lease_record(self.lease_path) if expected is None else clear_lease_record(self.lease_path, expected)
        if removed or expected is None:
            self.lease_persist_fp = None
        return removed
    def drop_reusable_lease(self, expected=None):
        self.reusable_lease_id = None
        self.clear_persisted_lease(expected)
    # ── 租约/状态机 ─────────────────────────────────────────────
    def _active_seat_keys(self):
        if not self.config:
            return []
        return [key for key in self.config["seats"] if self.seats_state.get(key) != "conflict"]
    def has_conflict_seats(self):
        return bool(self.config) and any(self.seats_state.get(k) == "conflict" for k in self.config["seats"])
    async def _post(self, pathname, body, timeout=None):
        timeout = timeout if timeout is not None else self._opt_s("requestTimeoutMs")
        try:
            return await http_json(self._endpoint(pathname), method="POST", headers=self.headers(),
                                   body=body, ssl_ctx=self.ssl_ctx, timeout=timeout)
        except Exception as exc:  # noqa: BLE001
            return {"status": 0, "error": type(exc).__name__, "json": None, "text": ""}
    async def _get(self, pathname, timeout=None):
        timeout = timeout if timeout is not None else self._opt_s("requestTimeoutMs")
        try:
            return await http_json(self._endpoint(pathname), method="GET", headers=self.headers(),
                                   ssl_ctx=self.ssl_ctx, timeout=timeout)
        except Exception as exc:  # noqa: BLE001
            return {"status": 0, "error": type(exc).__name__, "json": None, "text": ""}
    async def lease_request(self, seats, force=False, lease_id=_UNSET, timeout=None):
        if not self.config:
            return {"status": 0, "error": "not-configured", "json": None, "text": ""}
        body = {"v": 1, "seats": list(seats), "caps": ["ack", "group"]}
        if lease_id is not _UNSET:
            if lease_id:
                body["lease_id"] = lease_id
        else:
            lid = self.lease.get("lease_id") if self.lease else None
            if not lid:
                lid = self.reusable_lease_id
            if lid:
                body["lease_id"] = lid
        if force:
            body["force"] = True
        if self.config.get("machine"):
            body["machine"] = self.config["machine"]
        task = self._start_lease_request_task(body, timeout)
        res = await asyncio.shield(task)
        if self.closed:
            await self._release_closed_lease_response(res)
        return res
    def apply_lease(self, res, source):
        if not res or res.get("status") != 200 or not isinstance(res.get("json"), dict):
            return False
        j = res["json"]
        if j.get("ok") is not True:
            return False
        lease_id = j.get("lease_id")
        if not isinstance(lease_id, str) or not LEASE_RE.fullmatch(lease_id):
            return False
        hb_s = j.get("heartbeat_s") if isinstance(j.get("heartbeat_s"), (int, float)) and j.get("heartbeat_s") > 0 \
            else self.options["heartbeatFallbackMs"] / 1000.0
        ttl_s = j.get("ttl_s") if isinstance(j.get("ttl_s"), (int, float)) and j.get("ttl_s") > 0 else 120.0
        prev = self.lease or {}
        prev_id = prev.get("lease_id")
        if isinstance(j.get("seats"), list):
            listed, updates = _hp.parse_seat_items(j["seats"])
            _hp.apply_cached_names(self, updates)
        else:
            listed = list(self.config["seats"].keys())
        last_eid = _h.advance_last_event_id(prev.get("last_event_id"), j.get("last_event_id"))
        self.lease = {
            "lease_id": lease_id, "holder": j.get("holder") if isinstance(j.get("holder"), str) else None,
            "epoch": j.get("epoch") if isinstance(j.get("epoch"), str) else prev.get("epoch"),
            "machine": j.get("machine") if isinstance(j.get("machine"), str) else self.config.get("machine"),
            "last_event_id": last_eid, "ttl_s": float(ttl_s), "heartbeat_s": float(hb_s),
            "last_renew_at": time.monotonic(), "seats": listed,
        }
        if self.lease_lost or (prev_id and prev_id != lease_id):
            self.need_backlog = True
        if source == "lease" and not prev_id:
            self.need_backlog = True
        self.lease_lost = False
        for key in self.config["seats"]:
            if key in listed and self.seats_state.get(key) != "conversation_switched":
                self.seats_state[key] = "active"
        self.persist_lease(lease_id)
        self.set_error(None)
        return True
    def handle_lease_failure(self, res, target=None):
        status = res.get("status") if res else 0
        body = res.get("json") if isinstance(res.get("json"), dict) else {}
        norm = _hp.normalize_wake_error(status, body, res.get("headers") if res else None)
        code = norm.get("code") or ""
        seat = norm.get("details", {}).get("seat") if isinstance(norm.get("details"), dict) else None
        if status == 401:
            self.state = "auth_error"
            self.set_error("unauthorized")
            return
        if status == 403 and code == "lease_forbidden":
            bad = (self.lease or {}).get("lease_id") or self.reusable_lease_id
            self.lease = None
            self.drop_reusable_lease(bad)
            self.state = "reconnecting"
            self.set_error("lease_forbidden")
            return
        if status == 409:
            seat = seat if isinstance(seat, str) else target
            if seat and self.config and seat in self.config["seats"]:
                self.seats_state[seat] = "conflict"
            self.set_error("lease_conflict")
            self.schedule_conflict_probe()
            return
        if status == 404 and self._is_lease_offline_404(res):
            old_id = (self.lease or {}).get("lease_id") or self.reusable_lease_id
            self._apply_lease_offline_404(old_id)
            self.state = "reconnecting"
            self.set_error("lease_offline")
            return
        if status == 404:
            self.lease = None
            self.lease_lost = True
            self.need_backlog = True
            self.set_error("unknown_lease")
            return
        self.state = "reconnecting"
        if status == 429 and norm.get("retry_after_ms"):
            self._retry_after_s = min(60.0, max(0.001, norm["retry_after_ms"] / 1000.0))
        self.set_error(code if code and code != "http_error" else (
            "broker_unavailable" if status == 503 else (res.get("error") or f"lease_http_{status}")))
    async def _connect_once(self):
        if not self.config or self.closed:
            return False
        seats = self._active_seat_keys()
        if not seats:
            if self.state != "auth_error":
                self.state = "connecting"
                if self.has_conflict_seats():
                    self.schedule_conflict_probe()
            return False
        self.state = "connecting"
        res = await self.lease_request(seats)
        if self.closed:
            return False
        if res.get("status") == 200 and self.apply_lease(res, "lease"):
            return True
        if res.get("status") == 200:
            self.set_error("lease_invalid")
        else:
            self.handle_lease_failure(res)
        return False
    async def _renew_lease(self):
        if self.closed or not self.config or not self.lease or not self.lease.get("lease_id"):
            return False
        seats = self._active_seat_keys()
        if not seats:
            return False
        res = await self.lease_request(seats, lease_id=self.lease["lease_id"])
        if self.closed:
            return False
        if res.get("status") == 200 and isinstance(res.get("json"), dict) \
                and res["json"].get("ok") is True:
            old_epoch = self.lease.get("epoch")
            if not self.apply_lease(res, "renew"):
                self.set_error("lease_renew_invalid")
                return False
            if self.lease.get("epoch") and old_epoch and self.lease["epoch"] != old_epoch:
                self.abort_stream()
                self.open_stream()
            return True
        status = res.get("status")
        body = res.get("json") if isinstance(res.get("json"), dict) else {}
        norm = _hp.normalize_wake_error(status, body, res.get("headers"))
        code = norm.get("code") or ""
        seat = norm.get("details", {}).get("seat") if isinstance(norm.get("details"), dict) else None
        if status == 401:
            self.state = "auth_error"
            self.set_error("unauthorized")
            return False
        if status == 409:
            seat = seat if isinstance(seat, str) else None
            if seat and seat in self.config["seats"]:
                self.seats_state[seat] = "conflict"
            self.set_error("lease_conflict")
            self.schedule_conflict_probe()
            return False
        if status == 403 and code == "lease_forbidden":
            bad = self.lease.get("lease_id") or self.reusable_lease_id
            self.lease = None
            self.abort_stream()
            self.drop_reusable_lease(bad)
            self.state = "reconnecting"
            self.set_error("lease_forbidden")
            return False
        if status == 404 and self._is_lease_offline_404(res):
            old_id = self.lease.get("lease_id") or self.reusable_lease_id
            self._apply_lease_offline_404(old_id)
            self.abort_stream()
            self.state = "reconnecting"
            self.set_error("lease_offline")
            return False
        if status == 404:
            self.lease = None
            self.lease_lost = True
            self.need_backlog = True
            self.abort_stream()
            self.state = "reconnecting"
            self.set_error("unknown_lease")
            return False
        if status == 429 and norm.get("retry_after_ms"):
            ra_s = min(60.0, max(0.001, norm["retry_after_ms"] / 1000.0))
            if self.lease:
                ttl_s = float(self.lease.get("ttl_s") or 120.0)
                age = time.monotonic() - float(self.lease.get("last_renew_at") or 0.0)
                if age >= ttl_s * 0.9:
                    self.lease = None
                    self.lease_lost = True
                    self.need_backlog = True
                    self.abort_stream()
                    self.state = "reconnecting"
                    self.set_error(code or f"lease_http_{status or 0}")
                    return False
                self._retry_lease_delay_s = min(ra_s, max(0.001, ttl_s * 0.9 - age))
            else:
                self._retry_lease_delay_s = ra_s
        if self.lease and time.monotonic() - self.lease.get("last_renew_at", 0) >= self.lease.get("ttl_s", 120):
            self.lease = None
            self.lease_lost = True
            self.abort_stream()
            self.state = "reconnecting"
            self.set_error(code or res.get("error") or f"lease_http_{status or 0}")
            return False
        self.set_error(code if code and code != "http_error" else (res.get("error") or f"lease_http_{status or 0}"))
        return False
    # ── SSE ─────────────────────────────────────────────────────
    def open_stream(self):
        if self.closed or not self.config or not self.lease or not self.lease.get("lease_id"):
            return
        self.abort_stream()
        self.stream_gen += 1
        gen = self.stream_gen
        self.stream_task = asyncio.create_task(self._stream_runner(
            gen, self.lease["lease_id"], self.lease.get("last_event_id")))
    def abort_stream(self):
        task, self.stream_task = self.stream_task, None
        if task is not None and not task.done():
            task.cancel()
    def _ensure_stream(self):
        if self.closed or not self.config or not self.lease or not self.lease.get("lease_id"):
            return None
        if self.stream_task is not None and not self.stream_task.done():
            return self.stream_task
        self.open_stream()
        return self.stream_task
    async def _stream_runner(self, gen, lease_id, last_event_id):
        url = self._endpoint("/mcp/wake/stream") + f"?lease_id={quote(lease_id)}"
        headers = self.headers({"Accept": "text/event-stream"})
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        agen = sse_events(url, headers=headers, ssl_ctx=self.ssl_ctx,
                          idle_timeout=self._opt_s("sseIdleTimeoutMs"),
                          warn=lambda msg: self.log_line(msg))
        try:
            async for block in agen:
                if self.closed or gen != self.stream_gen:
                    return {"ended_by": "abort"}
                event = block.get("event") or "message"
                if event == "oversized_skip":
                    cand_skip = block.get("id")
                    if isinstance(cand_skip, str) and cand_skip and self.lease:
                        self.lease["last_event_id"] = _h.advance_last_event_id(
                            self.lease.get("last_event_id"), cand_skip)
                        self.log_line(f"sse_frame_skipped id={cand_skip}")
                    continue
                data = None
                if block.get("data"):
                    try:
                        data = json.loads(block["data"])
                    except ValueError:
                        data = None
                if event == "renamed":
                    _hp.apply_renamed(self, data, block.get("id") or "")
                    continue
                cand = block.get("id") or (data.get("event_id") if isinstance(data, dict) else None)
                dropped = False
                if event == "ready":
                    self.state = "connected"
                    self.reconnect_attempt = 0
                    self.set_error(None)
                    if isinstance(data, dict):
                        if isinstance(data.get("epoch"), str) and self.lease:
                            self.lease["epoch"] = data["epoch"]
                        if isinstance(data.get("seats"), list):
                            _hp.apply_cached_names(self, _hp.parse_seat_items(data["seats"])[1])
                        if data.get("resync_required") is True or self.need_backlog:
                            if self.backlog_task is not None and not self.backlog_task.done():
                                self.resync_requested = True
                            else:
                                await self._sync_backlog()
                    continue
                if event == "lease_lost":
                    if self._on_lease_lost(data if isinstance(data, dict) else {}):
                        return {"ended_by": "abort"}
                    continue
                if event in ("message", "group_message") and isinstance(data, dict):
                    dropped = self._on_wake_event(data, event) is False
                if not dropped and isinstance(cand, str) and cand and self.lease:
                    self.lease["last_event_id"] = _h.advance_last_event_id(
                        self.lease.get("last_event_id"), cand)
            return {"status": 200, "ended_by": "eof"}
        except asyncio.CancelledError:
            return {"ended_by": "abort"}
        except SseStatusError as exc:
            return {"status": exc.status, "ended_by": "status", "error": f"stream_http_{exc.status}",
                    "text": exc.text, "headers": getattr(exc, "headers", {}),
                    "redirect": 300 <= exc.status < 400}
        except Exception as exc:  # noqa: BLE001
            return {"status": 0, "ended_by": "error", "error": type(exc).__name__}
        finally:
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await agen.aclose()
    async def _handle_stream_end(self, result):
        _h.handle_stream_end(self, result)
    def _on_lease_lost(self, data):
        seat = data.get("seat") if isinstance(data.get("seat"), str) else "*"
        reason = data.get("reason") if isinstance(data.get("reason"), str) else "lease_lost"
        self.set_error(f"lease_lost:{reason}")
        self.log_line(f"lease_lost seat={seat} reason={reason}")
        if reason == "replaced":
            replaced_id = (self.lease or {}).get("lease_id")
            self.lease = None
            self.lease_lost = True
            self.reusable_lease_id = None
            if replaced_id:
                self.clear_persisted_lease(replaced_id)
            for key in (self.config or {}).get("seats", {}):
                self.seats_state[key] = "conflict"
            self.stream_gen += 1
            self.schedule_conflict_probe()
            return True
        reset_all = reason == "expired" or (reason in ("shutdown", "hidden_namespace") and seat == "*")
        if seat == "*":
            for key in (self.config or {}).get("seats", {}):
                self.seats_state[key] = "pending" if reset_all else "conflict"
        elif self.config and seat in self.config["seats"]:
            self.seats_state[seat] = "conflict"
        if reason == "expired" or (reason in ("shutdown", "hidden_namespace") and seat == "*"):
            if self.lease:
                self.lease["lease_id"] = None
                self.lease["last_event_id"] = None
            self.need_backlog = True
            self.lease_lost = True
            self.stream_gen += 1
            return True
        if self.has_conflict_seats():
            self.schedule_conflict_probe()
        return False
    def _on_wake_event(self, ev, event_name, from_backlog=False):
        ns, seat = ev.get("ns"), ev.get("seat")
        if not isinstance(ns, str) or not isinstance(seat, str) or not ns or not seat:
            return
        key = f"{seat}@{ns}"
        if not self.config or key not in self.config["seats"]:
            return
        if self.seats_state.get(key) == "conflict":
            return
        msg_id = ev.get("msg_id")
        if not isinstance(msg_id, str) or not msg_id:
            return
        dedup = self._dedup_key(ev)
        if from_backlog and dedup and _h.recent_msg_hit(self.recent_msg_ids, dedup):
            return
        queue = self.seat_queues.get(key)
        if queue is None:
            queue = asyncio.Queue(maxsize=256)
            self.seat_queues[key] = queue
            self.seat_workers[key] = asyncio.create_task(self._seat_worker(key))
        try:
            queue.put_nowait((ev, ev.get("kind") or event_name))
            if dedup:
                _h.remember_msg(self.recent_msg_ids, dedup)
        except asyncio.QueueFull:
            self.log_line(f"queue_full seat={key}")
            self._request_backlog_resync()
            return False
    def _backlog_active(self):
        return not self.closed and self.state != "auth_error"
    def _kick_backlog(self):
        if not self._backlog_active() or not (self.need_backlog or self.resync_requested):
            return
        if self.backlog_task is None or self.backlog_task.done():
            self.backlog_task = asyncio.create_task(self._backlog_drain())
    def _request_backlog_resync(self):
        self.need_backlog = True
        self.resync_requested = True
        self._kick_backlog()
    async def _backlog_drain(self):
        base = self._opt_s("retryBaseMs"); delay = base
        try:
            while self._backlog_active() and (self.resync_requested or self.need_backlog):
                self.resync_requested = False
                hold = float(self._conv_hold_until or 0.0)
                if hold > time.monotonic():
                    await asyncio.sleep(max(0.001, hold - time.monotonic()))
                    if not self._backlog_active():
                        break
                self._conv_hold_until = 0.0
                await self._sync_backlog()
                if self._backlog_active() and (self.resync_requested or self.need_backlog):
                    await asyncio.sleep(delay)
                    delay = min(self._opt_s("retryMaxMs"), max(delay * 2, delay))
                else:
                    delay = base
        except asyncio.CancelledError:
            pass
        finally:
            self.backlog_task = None
    def _event_payload(self, key, ev):
        return _h.build_event_payload(self.config["seats"][key], ev, key)
    async def _seat_worker(self, key):
        try:
            queue = self.seat_queues.get(key)
            while not self.closed and queue is not None:
                ev, kind = await queue.get()
                await self._process_event(key, ev, kind)
        except asyncio.CancelledError:
            pass
    async def _process_event(self, key, ev, kind):
        cfg = self.config["seats"].get(key) if self.config else None
        if not cfg:
            return
        payload = self._event_payload(key, ev)
        delay = self._opt_s("retryBaseMs")
        retry_max = self._opt_s("retryMaxMs")
        while not self.closed:
            status, body = 0, {"ok": False, "code": "no-enqueue"}
            if self.enqueue is not None:
                try:
                    status, body = await self.enqueue(key, payload)
                except Exception as exc:  # noqa: BLE001
                    status, body = 0, {"ok": False, "code": type(exc).__name__}
            if not isinstance(body, dict):
                body = {}
            code = str(body.get("code") or "")
            if status == 200 and body.get("ok") is True and code == "queued":
                if self.seats_state.get(key) != "conflict":
                    self.seats_state[key] = "active"
                self._conv_backoff.pop(key, None)
                if not self._conv_backoff:
                    self._conv_hold_until = 0.0
                self.set_error(None)
                acked = await self._ack(key, ev, kind)
                if not acked:
                    dedup = self._dedup_key(ev)
                    if dedup:
                        self.recent_msg_ids.pop(dedup, None)
                return
            if status == 409 and code == "conversation_switched":
                self.seats_state[key] = "conversation_switched"
                self.set_error(f"conversation_switched seat={key} expected_cid={body.get('expected_cid')} "
                               f"current_cid={body.get('current_cid')} umo={mask_umo(cfg.get('umo'))}")
                self.log_line(f"conversation_switched seat={key} umo={mask_umo(cfg.get('umo'))} "
                              f"expected_cid={body.get('expected_cid')} current_cid={body.get('current_cid')}")
                dedup = self._dedup_key(ev)
                if dedup:
                    self.recent_msg_ids.pop(dedup, None)
                self.need_backlog = True
                self.resync_requested = True
                base = self._opt_s("retryBaseMs")
                prev = float(self._conv_backoff.get(key, 0.0) or 0.0)
                delay_cs = min(self._opt_s("retryMaxMs"), max(base, prev * 2 if prev else base))
                self._conv_backoff[key] = delay_cs
                self._conv_hold_until = max(float(self._conv_hold_until or 0.0), time.monotonic() + delay_cs)
                self._kick_backlog()
                # 退出该消息重试循环（绝不无限打转/阻塞队列），保持未 ack fail-closed。
                return
            else:
                self.set_error(f"enqueue_failed seat={key} status={status} code={code}")
                self.log_line(f"enqueue_failed seat={key} status={status} code={code}")
            await asyncio.sleep(delay)
            delay = min(retry_max, max(delay * 2, delay))
    async def _ack(self, key, ev, kind):
        if self.closed or not self.config or not self.lease or not self.lease.get("lease_id"):
            return False
        body = {
            "v": 1, "lease_id": self.lease["lease_id"], "seat": key,
            "msg_id": ev.get("msg_id"), "kind": "group_message" if kind == "group_message" else "message",
            "delivery": "direct",
        }
        for attempt in range(2):
            res = await self._post("/mcp/wake/ack", body)
            status = res.get("status")
            if status == 200:
                return True
            if status == 401:
                self.state = "auth_error"
                self.set_error("unauthorized")
                return False
            norm = _hp.normalize_wake_error(status, res.get("json") or res.get("text") or "",
                                            res.get("headers"))
            if status == 404:
                decision = _hp.ack_404_decision(norm)
                if decision and decision.get("clear_lease"):
                    old_id = (self.lease or {}).get("lease_id")
                    self.lease = None
                    self.lease_lost = True
                    self.need_backlog = True
                    self.abort_stream()
                    self.clear_persisted_lease(old_id)
                    self.set_error("unknown_lease")
                    return False
                if decision and decision.get("drop_pending"):
                    self.set_error(None)
                    return True
                if decision and decision.get("warn"):
                    self.log_line(f"ack_404_bare_keep_lease msg_id={ev.get('msg_id')}")
                self.set_error(norm.get("code") or f"ack_http_{status}")
                return False
            self.set_error(norm.get("code") or f"ack_http_{status or 0}")
            if attempt == 0 and not self.closed:
                delay = (norm.get("retry_after_ms") or 0) / 1000.0
                await asyncio.sleep(delay if delay > 0 else self._opt_s("retryBaseMs"))
        return False
    async def _sync_backlog(self):
        return await _hp.sync_backlog(self)

    # ── conflict 探针（逻辑在 cloud_wake_helpers.py）────────────
    def schedule_conflict_probe(self):
        return _hp.schedule_conflict_probe(self)
    async def _conflict_loop(self):
        return await _hp.conflict_loop(self)
    async def probe_conflicts(self):
        return await _hp.probe_conflicts(self)
    def _probe_seat_list(self, target):
        return _hp.probe_seat_list(self, target)
    async def _probe_one_conflict(self, target):
        return await _hp.probe_one_conflict(self, target)
    # ── 主循环 ──────────────────────────────────────────────────
    async def _sleep_reconnect(self):
        return await _hp.sleep_reconnect(self)
    async def _main_loop(self):
        try:
            while not self.closed:
                if not self.config:
                    break
                self._check_clock_jump()
                if not self.lease or not self.lease.get("lease_id"):
                    ok = await self._connect_once()
                    if self.closed:
                        break
                    if not ok:
                        await self._sleep_reconnect()
                        continue
                task = self._ensure_stream()
                if task is None:
                    await asyncio.sleep(0.02)
                    continue
                hb_due = self.lease["last_renew_at"] + self.lease["heartbeat_s"]
                timeout = max(0.01, hb_due - time.monotonic())
                done, _ = await asyncio.wait({task}, timeout=timeout)
                if self.closed:
                    break
                if task in done:
                    if self.stream_task is task:
                        self.stream_task = None
                    result = {}
                    with contextlib.suppress(Exception, asyncio.CancelledError):
                        result = task.result() or {}
                    await self._handle_stream_end(result)
                    if self.closed:
                        break
                    if not self.lease or not self.lease.get("lease_id"):
                        await self._sleep_reconnect()
                    elif not result or result.get("ended_by") != "abort":
                        await self._sleep_reconnect()
                    continue
                if self.lease and self.lease.get("lease_id"):
                    renewed = await self._renew_lease()
                    if not renewed and not self.closed:
                        # 失败不刷 last_renew_at（TTL 仍会到期）；429 优先按 Retry-After。
                        delay = self._retry_lease_delay_s or self._retry_after_s
                        self._retry_lease_delay_s = self._retry_after_s = 0.0
                        if delay > 0:
                            wait = min(60.0, delay)
                            if self.lease:
                                ttl_s = float(self.lease.get("ttl_s") or 120.0)
                                age = time.monotonic() - float(self.lease.get("last_renew_at") or 0.0)
                                wait = min(wait, max(0.001, ttl_s - age))
                            await asyncio.sleep(wait)
                        else:
                            await asyncio.sleep(min(self._opt_s("retryBaseMs"), 5.0))
                if not self.lease or not self.lease.get("lease_id"):
                    if not self.closed:
                        await self._sleep_reconnect()
        except asyncio.CancelledError:
            pass
        except Exception as exc:  # noqa: BLE001
            self.set_error(f"cloud_loop_error:{type(exc).__name__}")
            self.log_line(f"cloud_loop_error {type(exc).__name__}")
def create_cloud_client(**kwargs):
    return CloudWakeClient(**kwargs)

"""批59 T2 / 批63 T3：云端唤醒流基座 WakeHub（自 webui_wake.py 最小内聚抽离）。

批63 T3：移除跨租约共享全局 512 槽 `_ring`，改为每租约/席位隔离的有界在线
SSE 续传缓冲；支持 per-instance 流配额、60s 续租审计聚合、离线 `@` 持久化队列
接入与单调剩余 TTL。保持 `webui_wake.py` 的 `WakeHub` 重导出与测试导入面；
`on_status` 另由 webui_wake.py 保留同名包装以守住 b46 M2 变异锚点。
"""
from __future__ import annotations

import json, os, re, secrets, threading, time, uuid
from collections import OrderedDict, deque
from pathlib import Path

from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from common_proto import dumps
from common_config import _validate_agent_id, _validate_namespace
from common_proto import (build_message, results_topic, status_payload,
                          status_props, status_topic, validate_response_topic)
from wake_render import render_wake_pointer, render_wake_prompt
from webui_auth import log
from webui_mcp_auth import audit_mcp
from webui_topic_helpers import cfg_for
from webui_wake_renamed import build_prompt_names
import webui_wake_silent as _silent
import webui_wake_offline as _offline

from v2_contract import V2_RATE_LIMIT_POLICY

_WS_POL = V2_RATE_LIMIT_POLICY["wake_streams"]
MAX_STREAMS = int(_WS_POL["max_streams"])
MAX_STREAMS_PER_MACHINE = int(_WS_POL["max_streams_per_machine"])
RING_MAX_EVENTS, RING_MAX_BYTES = 512, 4 * 1024 * 1024
META_MAX, ACKED_MAX, WAKE_TEXT_LIMIT = 2048, 4096, 30000
SILENT_MAX = 4096
RENEW_AUDIT_WINDOW_S = 60.0
STREAM_LIMIT_KEYS = ("max_streams_total", "max_streams_per_machine", "max_streams_per_seat")

def _seat_ref(ns, seat):
    return f"{seat}@{ns}"
def _num(value):
    f = float(value)
    return int(f) if f.is_integer() else f
def _utf16_units(text):
    return len(text.encode("utf-16-le")) // 2
def _truncate_utf16(text, limit=WAKE_TEXT_LIMIT):
    if _utf16_units(text) <= limit: return text
    suffix = "\n…（正文截断）"; budget = max(0, limit - _utf16_units(suffix)); out, used = [], 0
    for ch in text:
        units = 2 if ord(ch) > 0xFFFF else 1
        if used + units > budget: break
        out.append(ch); used += units
    return "".join(out) + suffix
def _parse_seat(raw):
    if isinstance(raw, str):
        if "@" not in raw: raise ValueError("seat 需为 id@ns")
        seat, ns = raw.split("@", 1)
    elif isinstance(raw, dict):
        seat, ns = raw.get("id"), raw.get("ns")
        if not isinstance(seat, str) or not isinstance(ns, str): raise ValueError("seat 对象需含 id/ns")
    else: raise ValueError("seat 类型非法")
    if not seat or not ns: raise ValueError("seat 不能为空")
    return _validate_namespace(ns), _validate_agent_id(seat)
def _parse_seats(raw):
    if not isinstance(raw, list): raise ValueError("seats 必须为列表")
    if len(raw) > 64: raise ValueError("seats 超过 64 条")
    out, seen = [], set()
    for item in raw:
        key = _parse_seat(item)
        if key not in seen: seen.add(key); out.append(key)
    return out
class _Seat:
    __slots__ = ("ns", "seat", "gen", "state")
    def __init__(self, ns, seat, gen, state="active"):
        self.ns, self.seat, self.gen, self.state = ns, seat, gen, state
class _Lease:
    __slots__ = ("lease_id", "holder", "token_machine", "client_machine", "caps",
                 "seats", "last_seen", "last_hb", "token_id", "instance_id", "auth_ctx")
    def __init__(self, lease_id, holder, token_machine, client_machine, caps, seats,
                 token_id, instance_id="local", auth_ctx=None):
        self.lease_id, self.holder = lease_id, holder
        self.token_machine, self.client_machine = token_machine, client_machine
        self.caps, self.seats, self.token_id = caps, seats, token_id
        self.instance_id = str(instance_id or "local")
        self.auth_ctx = dict(auth_ctx or {})
        self.last_seen = self.last_hb = time.monotonic()
class _Stream:
    __slots__ = ("sid", "lease_id", "machine", "cursor", "pending_lost", "transient",
                 "renamed_q", "close_after_lost", "closed", "replaced", "released")
    def __init__(self, sid, lease_id, machine, cursor):
        self.sid, self.lease_id, self.machine, self.cursor = sid, lease_id, machine, cursor
        self.pending_lost, self.transient, self.renamed_q = [], deque(maxlen=256), deque(maxlen=64)
        self.close_after_lost = self.closed = self.replaced = self.released = False
def _push_lost_locked(hub, lease_id, reason, seat, close):
    for stream in hub._streams.values():
        if stream.lease_id == lease_id and not stream.closed:
            stream.pending_lost.append({"v": 1, "reason": reason, "seat": seat})
            if close: stream.close_after_lost = True
    hub._cond.notify_all()
class WakeHub:
    def __init__(self, gw, *, heartbeat=30.0, ttl=120.0, ping=15.0,
                 tombstone_ttl=_silent.TOMBSTONE_TTL_S, instance_id=None,
                 stream_limits=None, clock=None, federation_limiter=None):
        self.gw = gw
        self.hb_s = max(0.05, float(heartbeat))
        self.ttl_s = max(0.1, float(ttl))
        self.ping_s = max(0.05, float(ping))
        self._instance_id_default = str(instance_id) if instance_id else None
        self._stream_limits_arg = stream_limits
        self._clock = clock
        self._federation_limiter = federation_limiter
        self._offline_tombstones, self.tomb_ttl_s = OrderedDict(), max(0.0, float(tombstone_ttl))
        self.epoch = uuid.uuid4().hex[:8]
        self._cursor_key = secrets.token_bytes(32)
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._seq = self._stream_seq = self._gen = 0
        # 批63 D-7：无跨租约共享 `_ring`；每 (lease_id, ns, seat) 独立有界缓冲。
        self._buffers, self._buffer_bytes, self._buffer_floors = {}, {}, {}
        self._leases, self._seat_owner, self._streams = {}, {}, {}
        self._meta, self._acked = OrderedDict(), OrderedDict()
        self._silent_ids, self._silent_lock = OrderedDict(), threading.Lock()
        self._bundled, self._queued_acked = OrderedDict(), OrderedDict()
        self._renew_audits = _offline.RenewAuditAggregator(self._emit_renew_audit, self._now)
        self._next_offline_prune = 0.0
        data = getattr(gw, "data", None)
        self._silent_file = Path(data) / "wake-silent.json" if data else None
        if self._silent_file is not None: self._load_silent()

    # ── 基础时钟/实例/配额 ────────────────────────────────────────────────
    def _now(self):
        return float(self._clock()) if self._clock is not None else time.monotonic()
    def _instance_id(self):
        val = getattr(self.gw, "instance_id", None) or self._instance_id_default or "local"
        return str(val)
    def _stream_limits_raw(self):
        raw = self._stream_limits_arg
        if raw is None:
            raw = getattr(self.gw, "stream_limits", None)
        if raw is None:
            raw = getattr(self.gw, "wake_stream_limits", None)
        return raw
    def _limits_for(self, instance_id):
        base = {"max_streams_total": int(MAX_STREAMS),
                "max_streams_per_machine": int(MAX_STREAMS_PER_MACHINE),
                "max_streams_per_seat": None}
        raw = self._stream_limits_raw()
        merged = {}
        if isinstance(raw, dict):
            if any(k in raw for k in STREAM_LIMIT_KEYS):
                merged = dict(raw)
            else:
                for key in ("default", "*"):
                    if isinstance(raw.get(key), dict):
                        merged.update(raw[key]); break
                if isinstance(raw.get(instance_id), dict):
                    merged.update(raw[instance_id])
        for name, env in (("max_streams_total", "MQTT_AGENT_WAKE_MAX_STREAMS_TOTAL"),
                          ("max_streams_per_machine", "MQTT_AGENT_WAKE_MAX_STREAMS_PER_MACHINE"),
                          ("max_streams_per_seat", "MQTT_AGENT_WAKE_MAX_STREAMS_PER_SEAT")):
            val = os.environ.get(env)
            if val is not None and str(val).strip():
                merged[name] = str(val).strip()
        def _pos(name, default, *, optional=False):
            if name not in merged:
                return default
            value = merged[name]
            if optional and (value is None or value == 0):
                return None
            try:
                iv = int(value)
            except (TypeError, ValueError):
                raise ValueError(f"流配额 {name} 非整数：{value!r}")
            if iv <= 0:
                raise ValueError(f"流配额 {name} 必须为正整数：{value!r}")
            return iv
        return {"max_streams_total": _pos("max_streams_total", base["max_streams_total"]),
                "max_streams_per_machine": _pos("max_streams_per_machine", base["max_streams_per_machine"]),
                "max_streams_per_seat": _pos("max_streams_per_seat", base["max_streams_per_seat"], optional=True)}
    def _active_streams_locked(self):
        return [s for s in self._streams.values()
                if not s.closed and not s.replaced and not s.released]
    def _quota_allows_locked(self, lease, machine):
        limits = self._limits_for(lease.instance_id)
        active = []
        for stream in self._active_streams_locked():
            if stream.lease_id == lease.lease_id:
                continue
            other = self._leases.get(stream.lease_id)
            if other is None or other.instance_id != lease.instance_id:
                continue
            active.append((stream, other))
        if len(active) + 1 > limits["max_streams_total"]:
            return False
        if sum(1 for s, _ in active if s.machine == machine) + 1 > limits["max_streams_per_machine"]:
            return False
        per_seat = limits["max_streams_per_seat"]
        if per_seat:
            for (ns, seat), st in lease.seats.items():
                if st.state != "active":
                    continue
                cnt = 0
                for _s, other in active:
                    ost = other.seats.get((ns, seat))
                    if ost is not None and ost.state == "active":
                        cnt += 1
                if cnt + 1 > per_seat:
                    return False
        return True
    def remaining_ttl_s(self, lease_id=None, lease=None):
        with self._lock:
            if lease is None:
                lease = self._leases.get(lease_id) if lease_id else None
            if lease is None:
                return 0.0
            elapsed = max(0.0, self._now() - float(lease.last_seen))
            return max(0.0, float(self.ttl_s) - elapsed)
    def is_remote_status(self, status):
        if not isinstance(status, dict):
            return False
        if status.get("remote_mirror") is True:
            return True
        if str(status.get("connection_mode") or "") == "federated":
            return True
        local = str(self._instance_id() or "")
        origin = status.get("origin_instance")
        if isinstance(origin, str) and origin:
            return bool(local and origin != local)
        inst = status.get("instance_id")
        if isinstance(inst, str) and inst and inst != "local":
            return bool(local and inst != local)
        return False

    # ── 在线续传缓冲（per-lease/seat 隔离）────────────────────────────────
    def _lease_floor_locked(self, lease_id):
        floors = [v for (lid, _ns, _seat), v in self._buffer_floors.items()
                  if lid == lease_id]
        return max(floors) if floors else 0
    def lease_evicted_seq(self, lease_id):
        with self._lock:
            return self._lease_floor_locked(lease_id)
    def buffered_event_count(self, lease_id=None):
        with self._lock:
            return sum(len(buf) for (lid, _ns, _seat), buf in self._buffers.items()
                       if lease_id is None or lid == lease_id)
    def last_event_for_lease(self, lease_id):
        with self._lock:
            best = None
            for (lid, _ns, _seat), buf in self._buffers.items():
                if lid != lease_id:
                    continue
                for rec in buf:
                    if best is None or rec[0] > best[0]:
                        best = rec
            return best[2] if best is not None else None
    def _drop_seat_buffer_locked(self, lease_id, ns, seat):
        key = (lease_id, ns, seat)
        self._buffers.pop(key, None)
        self._buffer_bytes.pop(key, None)
        self._buffer_floors.pop(key, None)
    def drop_seat_buffer(self, lease_id, ns, seat):
        with self._lock:
            self._drop_seat_buffer_locked(lease_id, ns, seat)
    def _drop_lease_buffers_locked(self, lease_id):
        for key in [k for k in self._buffers if k[0] == lease_id]:
            self._drop_seat_buffer_locked(*key)
    def drop_lease_buffers(self, lease_id):
        with self._lock:
            self._drop_lease_buffers_locked(lease_id)
    def _release_streams_locked(self, lease_id):
        for stream in self._streams.values():
            if stream.lease_id == lease_id and not stream.closed and not stream.replaced:
                stream.released = True
                stream.close_after_lost = True
        self._cond.notify_all()
    def release_lease_streams(self, lease_id):
        with self._lock:
            self._release_streams_locked(lease_id)
    def _connected(self):
        ev = getattr(self.gw, "connected", None)
        try: return bool(ev is not None and ev.is_set())
        except Exception: return False
    def _load_silent(self):
        try:
            obj = json.loads(self._silent_file.read_text(encoding="utf-8"))
            ids = [m for m in (obj.get("ids") if isinstance(obj, dict) else obj or []) if isinstance(m, str) and m]
            for mid in ids[-SILENT_MAX:]: self._silent_ids[mid] = True
        except Exception: pass
    def _persist_silent(self, ids):
        if self._silent_file is None: return
        tmp = self._silent_file.with_name(f"{self._silent_file.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
        try:
            self._silent_file.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh: fh.write(dumps({"v": 1, "ids": ids}))
            os.replace(str(tmp), str(self._silent_file))
        except Exception:
            try: os.unlink(str(tmp))
            except OSError: pass
    def _remember_silent(self, mid):
        with self._lock:
            if mid in self._silent_ids: self._silent_ids.move_to_end(mid); return
            self._silent_ids[mid] = True
            while len(self._silent_ids) > SILENT_MAX: self._silent_ids.popitem(last=False)
        with self._silent_lock:
            with self._lock: ids = list(self._silent_ids.keys())
            self._persist_silent(ids)
    def _cfg(self, ns, seat=None):
        return cfg_for(self.gw, ns, seat)
    def _new_gen_locked(self):
        self._gen += 1
        return self._gen
    def _publish_status(self, ns, seat, online, holder, machine):
        client = getattr(self.gw, "_client", None)
        if client is None or not self._connected(): return False
        cfg = self._cfg(ns, seat)
        payload = status_payload(cfg, online=online, holder=holder)
        payload.update({"machine": machine, "pid_ns": None, "heartbeat_seconds": float(self.hb_s),
                        "connection_mode": "cloud-wake", "instance_id": self._instance_id()})
        try:
            info = client.publish(status_topic(cfg), dumps(payload), qos=1, retain=True, properties=status_props(cfg))
            return int(getattr(info, "rc", 0)) == 0
        except Exception as exc:
            log(f"wake status 发布失败 {seat}@{ns}：{type(exc).__name__}")
            return False
    def _rec_matches_lease_locked(self, rec, lease):
        _seq, _event, _data, lid, rns, rseat, rgen, _nbytes = rec
        if lid != lease.lease_id: return False
        st = lease.seats.get((rns, rseat))
        return bool(st is not None and st.state == "active" and st.gen == rgen)
    def _append_event(self, event, data, lease_id, ns, seat, gen):
        with self._lock:
            if self._seat_owner.get((ns, seat)) != lease_id: return None
            lease = self._leases.get(lease_id)
            st = lease.seats.get((ns, seat)) if lease else None
            if st is None or st.state != "active" or st.gen != gen: return None
            self._seq += 1
            data["event_id"] = f"{self.epoch}-{self._seq}"
            nbytes = len(dumps(data).encode("utf-8"))
            key = (lease_id, ns, seat)
            buf = self._buffers.setdefault(key, deque())
            rec = (self._seq, event, data, lease_id, ns, seat, gen, nbytes)
            buf.append(rec)
            self._buffer_bytes[key] = self._buffer_bytes.get(key, 0) + nbytes
            while len(buf) > RING_MAX_EVENTS or (
                    self._buffer_bytes[key] > RING_MAX_BYTES and len(buf) > 1):
                old = buf.popleft()
                self._buffer_bytes[key] -= old[7]
                if old[0] > self._buffer_floors.get(key, 0):
                    self._buffer_floors[key] = old[0]
            self._cond.notify_all()
            return self._seq
    def _render_private_prompt(self, ns, payload):
        from webui_wake_renamed import build_prompt_names
        seat = str(payload.get("seat") or payload.get("to") or "")
        sp_n, st_n, fr_n, fr_sp = build_prompt_names(self.gw, self._instance_id(), ns, seat, payload.get("from") or "", payload.get("from_ns"), payload.get("origin_instance"))
        agent = (f"{sp_n}/{st_n}" if seat else str(payload.get("agent") or "")) or None
        item = {"id": str(payload.get("id") or ""), "ts": payload.get("ts") or "", "from": fr_n, "from_ns": fr_sp, "body": payload.get("body") or "", "chat": payload.get("chat") or "", "kind": payload.get("kind"), "track": payload.get("track"), "wake": payload.get("wake"), "agent": agent}
        try: return render_wake_prompt(item, local_ns=sp_n, agent=agent)
        except Exception: return render_wake_pointer(item, local_ns=sp_n, agent=agent)
    def _render_group_prompt(self, ns, room, row, payload):
        from webui_wake_renamed import build_prompt_names
        seat = str(row.get("seat") or payload.get("seat") or "")
        sp_n, st_n, fr_n, fr_sp = build_prompt_names(self.gw, self._instance_id(), ns, seat, row.get("from") or payload.get("from") or "", row.get("from_ns") or payload.get("from_ns"), row.get("origin_instance") or payload.get("origin_instance"))
        agent = (f"{sp_n}/{st_n}" if seat else str(row.get("agent") or "")) or None
        msg = {"id": str(row.get("msg_id") or payload.get("id") or ""), "ts": row.get("ts") or payload.get("ts") or "", "from": fr_n, "from_ns": fr_sp, "body": row.get("body") or payload.get("body") or "", "mentions": row.get("mentions") or [], "mention_all": bool(row.get("mention_all")), "agent": agent}
        try: return render_wake_prompt(msg, local_ns=sp_n, group=True, room=room, agent=agent)
        except Exception: return render_wake_pointer(msg, local_ns=sp_n, group=True, room=room, agent=agent)
    def _record_meta(self, mid, ns, seat, payload, raw):
        if not mid: return
        props = getattr(raw, "properties", None)
        resp = getattr(props, "ResponseTopic", None) if props is not None else None
        corr = getattr(props, "CorrelationData", None) if props is not None else None
        rec = {"ns": ns, "seat": seat, "from": str(payload.get("from") or ""),
               "from_ns": payload.get("from_ns"), "to": str(payload.get("to") or seat),
               "response_topic": resp if isinstance(resp, str) and resp else None,
               "correlation_data": corr, "track": payload.get("track") is not False,
               "wake": payload.get("wake") is not False, "origin_instance": str(payload.get("origin_instance") or self._instance_id())}
        with self._lock:
            self._meta[mid] = rec
            self._meta.move_to_end(mid)
            while len(self._meta) > META_MAX: self._meta.popitem(last=False)
    def on_inbox_message(self, ns, seat, payload, raw, is_new):
        if not isinstance(payload, dict): return
        mid = str(payload.get("id") or "")
        if not mid: return
        try: _validate_agent_id(seat)
        except ValueError: return
        self._record_meta(mid, ns, seat, payload, raw)
        if payload.get("wake") is False: self._remember_silent(mid); return
        if not is_new: return
        sender, from_ns = str(payload.get("from") or ""), payload.get("from_ns")
        if sender == seat and (not from_ns or from_ns == ns): return
        with self._lock:
            lid = self._seat_owner.get((ns, seat))
            lease = self._leases.get(lid) if lid else None
            st = lease.seats.get((ns, seat)) if lease else None
            if lease is None or st is None or st.state != "active": return
            lease_id, gen = lease.lease_id, st.gen
        track = payload.get("track") is not False
        prompt_payload = dict(payload, id=mid, track=track, wake=True, seat=seat,
                              agent=f"{ns}/{seat}")
        main_prompt = self._render_private_prompt(ns, prompt_payload)
        with self._lock: silent_ids = list(self._silent_ids.keys())
        prompt, bundled = _silent.build_prompt(self.gw, ns, seat, prompt_payload, main_prompt, silent_ids)
        sp_n, st_n, fr_n, fr_sp = build_prompt_names(self.gw, self._instance_id(), ns, seat, sender, from_ns, payload.get("origin_instance"))
        data = {"v": 1, "event_id": "", "kind": "message", "ns": ns, "seat": seat,
                "msg_id": mid, "from": sender,
                "from_ns": str(from_ns) if from_ns else None,
                "to": str(payload.get("to") or seat),
                "ts": str(payload.get("ts") or ""), "reply_to": payload.get("reply_to"),
                "wake": True, "track": track, "body": str(payload.get("body") or ""),
                "prompt": prompt, "sender_kind": "agent", "origin_instance": str(payload.get("origin_instance") or self._instance_id()),
                "space_name": sp_n, "seat_name": st_n, "from_name": fr_n, "from_space_name": fr_sp,
                "extra": {"bundled_silent_ids": bundled} if bundled else {}}
        key = (lease_id, ns, seat, mid)
        if bundled:
            with self._lock: _silent.bundled_put(self._bundled, key, bundled)
        seq = self._append_event("message", data, lease_id, ns, seat, gen)
        if seq is None and bundled:
            with self._lock: _silent.bundled_drop(self._bundled, key)
    def _known_seats(self, ns):
        arch = getattr(self.gw, "archive", None)
        seats = set()
        try:
            for row in arch.mcp_agent_list():
                if row.get("ns") == ns and row.get("seat_id"):
                    seats.add(str(row["seat_id"]))
        except Exception:
            pass
        try:
            for row in arch.list_seats(ns):
                if row and row[0]:
                    seats.add(str(row[0]))
        except Exception:
            pass
        return seats
    def on_group_message(self, ns, room, payload, row):
        if not isinstance(payload, dict) or not isinstance(row, dict): return
        mid = str(row.get("msg_id") or payload.get("id") or "")
        if not mid or payload.get("wake") is False: return
        sender = str(row.get("from") or payload.get("from") or "")
        from_ns = row.get("from_ns") or payload.get("from_ns")
        raw_mentions = row.get("mentions")
        if not isinstance(raw_mentions, list): raw_mentions = payload.get("mentions")
        mentions = ([str(m) for m in raw_mentions if isinstance(m, str)]
                    if isinstance(raw_mentions, list) else [])
        local_instance = self._instance_id()
        origin_instance = str(row.get("origin_instance") or payload.get("origin_instance")
                              or local_instance)
        federated = (origin_instance != local_instance
                     or row.get("federated") is True or payload.get("federated") is True)
        mention_all = (False if federated else
                       (bool(row.get("mention_all")) or payload.get("mention_all") is True))
        room_key = str(row.get("room_key") or payload.get("room_key")
                       or f"{local_instance}:{ns}/{room}")
        if federated:
            limiter = self._federation_limiter or getattr(self.gw, "federation_limiter", None)
            if limiter is not None:
                try:
                    ok = (limiter.allow(origin_instance, room_key)
                          if callable(getattr(limiter, "allow", None))
                          else limiter(origin_instance, room_key))
                except Exception:
                    ok = False
                if not ok:
                    return
        mention_seats = set()
        for raw in mentions:
            txt = str(raw or "").strip()
            if not txt:
                continue
            if ":" in txt:
                inst, rest = txt.split(":", 1)
                if inst != local_instance or "/" not in rest:
                    continue
                mns, mseat = rest.rsplit("/", 1)
                if mns == ns and mseat:
                    mention_seats.add(mseat)
            elif not federated:
                from webui_wake_renamed import resolve_mention_seat
                mention_seats.add(resolve_mention_seat(self.gw, ns, txt))
        with self._lock:
            active = {}
            for (lns, lseat), lid in list(self._seat_owner.items()):
                if lns != ns: continue
                lease = self._leases.get(lid)
                st = lease.seats.get((lns, lseat)) if lease else None
                if lease is not None and st is not None and st.state == "active":
                    active[(lns, lseat)] = (lease.lease_id, st.gen)
        body = str(row.get("body") or payload.get("body") or "")
        ts = str(row.get("ts") or payload.get("ts") or "")
        ts_ms = row.get("ts_ms") or payload.get("ts_ms") or 0
        try:
            ts_ms = int(ts_ms)
        except (TypeError, ValueError):
            ts_ms = 0
        if ts_ms <= 0:
            ts_ms = _offline.iso_to_ms(ts)
        target_seats = set(mention_seats)
        if mention_all:
            target_seats |= self._known_seats(ns)
        target_seats |= {seat for (lns, seat) in active if lns == ns}
        offline_jobs = []
        for seat in sorted(target_seats):
            if sender == seat and (not from_ns or from_ns == ns):
                continue
            if not (seat in mention_seats or mention_all):
                continue
            hit = active.get((ns, seat))
            if hit is not None:
                lease_id, gen = hit
                ev_row = dict(row, seat=seat, agent=f"{ns}/{seat}")
                prompt = self._render_group_prompt(ns, room, ev_row, payload)
                sp_n, st_n, fr_n, fr_sp = build_prompt_names(self.gw, self._instance_id(), ns, seat, sender, from_ns, origin_instance)
                data = {"v": 1, "event_id": "", "kind": "group_message", "ns": ns, "seat": seat,
                        "room": room, "msg_id": mid, "seq": int(row.get("seq") or 0), "from": sender,
                        "from_ns": str(from_ns) if from_ns else None, "ts": ts,
                        "mentions": mentions, "mention_all": mention_all, "wake": True,
                        "body": body, "prompt": prompt, "sender_kind": "agent", "origin_instance": origin_instance, "extra": {},
                        "space_name": sp_n, "seat_name": st_n, "from_name": fr_n, "from_space_name": fr_sp}
                self._append_event("group_message", data, lease_id, ns, seat, gen)
            else:
                offline_jobs.append((seat,))
        if offline_jobs:
            for (seat,) in offline_jobs:
                try:
                    _offline.enqueue(
                        getattr(self.gw, "archive", None),
                        instance_id=local_instance, ns=ns, seat_id=seat,
                        origin_instance=origin_instance, msg_id=mid,
                        room_key=room_key, room=room, sender=sender,
                        body_preview=body, ts_ms=ts_ms)
                except Exception:
                    pass
    def on_status(self, ns, seat, payload):
        if not isinstance(payload, dict) or payload.get("status") != "online": return
        if self.is_remote_status(payload): return
        holder = str(payload.get("holder") or "")
        if not holder: return
        info = None
        with self._lock:
            lid = self._seat_owner.get((ns, seat))
            lease = self._leases.get(lid) if lid else None
            if lease is None: return
            st = lease.seats.get((ns, seat))
            if st is None or st.state != "active" or holder == lease.holder: return
            st.state = "conflict"
            _push_lost_locked(self, lease.lease_id, "holder_overwritten", _seat_ref(ns, seat), False)
            info = (lease.token_machine, lease.token_id, lease.lease_id,
                    dict(getattr(lease, "auth_ctx", None) or {}))
        if info is not None:
            audit_mcp(info[0], info[1], _seat_ref(ns, seat), "wake_status", "holder_overwritten",
                      remote="server", http_status=0, auth_ctx=info[3],
                      target=f"lease:{info[2][:8]}")

    # ── 审计：60s 续租聚合 + 异常即时脱敏 ───────────────────────────────
    def _auth_ctx(self, auth):
        return {"auth_mode": auth.get("auth_mode"), "client_id": auth.get("client_id")}
    def _emit_renew_audit(self, rec):
        auth = rec.get("auth") or {}
        audit_mcp(str(auth.get("machine") or ""), str(auth.get("token_id") or ""),
                  str(rec.get("actor") or ""), "wake_lease",
                  f"ok renew_count={int(rec.get('count') or 0)}",
                  remote=str(auth.get("remote") or ""), http_status=200,
                  auth_ctx=self._auth_ctx(auth), target=f"lease:{str(rec.get('lease_id') or '')[:8]}")
    def record_renew_audit(self, auth, lease_id, actor, now=None):
        with self._lock:
            lease = self._leases.get(lease_id)
            inst = str(lease.instance_id) if lease is not None else self._instance_id()
        self._renew_audits.record(auth, lease_id, actor, inst, now=now)
    def flush_renew_audits(self, now=None, *, all_pending=False, deadline_s=0.2):
        return self._renew_audits.flush(now=now, all_pending=all_pending,
                                        deadline_s=deadline_s)
    def _pop_renew_audits_for_lease(self, lease_id):
        return self._renew_audits.pop_for_lease(lease_id)
    def audit_lease_event(self, lease, actor, tool, result):
        auth_ctx = dict(getattr(lease, "auth_ctx", None) or {})
        audit_mcp(str(getattr(lease, "token_machine", "") or ""),
                  str(getattr(lease, "token_id", "") or ""), str(actor or ""),
                  str(tool or "wake_lease_lost"), str(result or "lost"),
                  remote="server", http_status=0, auth_ctx=auth_ctx,
                  target=f"lease:{str(getattr(lease, 'lease_id', '') or '')[:8]}")

    # ── 租约生命周期 ────────────────────────────────────────────────────
    def revoke_ns(self, ns):
        offline, audit_jobs, renew_recs = [], [], []
        with self._lock:
            for lid, lease in list(self._leases.items()):
                for key in [k for k in lease.seats if k[0] == ns]:
                    lease.seats.pop(key, None)
                    if self._seat_owner.get(key) == lid: self._seat_owner.pop(key, None)
                    offline.append((key[0], key[1], lease.holder, lease.client_machine))
                    self._drop_seat_buffer_locked(lid, key[0], key[1])
                    _push_lost_locked(self, lid, "hidden_namespace", _seat_ref(*key), False)
                    audit_jobs.append((lease, _seat_ref(*key), "wake_lease_lost", "hidden_namespace"))
                if not lease.seats:
                    self._leases.pop(lid, None)
                    _push_lost_locked(self, lid, "hidden_namespace", "*", True)
                    self._release_streams_locked(lid)
                    self._drop_lease_buffers_locked(lid)
                    renew_recs.extend(self._pop_renew_audits_for_lease(lid))
                    audit_jobs.append((lease, "*", "wake_lease_lost", "hidden_namespace"))
            self._cond.notify_all()
        for rec in renew_recs: self._emit_renew_audit(rec)
        for lease, actor, tool, result in audit_jobs:
            self.audit_lease_event(lease, actor, tool, result)
        for ns_, seat, holder, machine in offline: self._publish_status(ns_, seat, False, holder, machine)
    def revoke_seat(self, ns, seat, reason="seat_archived", publish_offline=True):
        audit_jobs, renew_recs = [], []
        with self._lock:
            lid = self._seat_owner.get((ns, seat)); lease = self._leases.get(lid) if lid else None
            if lease is None: return
            holder, machine = lease.holder, lease.client_machine
            lease.seats.pop((ns, seat), None); self._seat_owner.pop((ns, seat), None)
            self._drop_seat_buffer_locked(lid, ns, seat)
            _push_lost_locked(self, lid, str(reason or "seat_archived"), _seat_ref(ns, seat), False)
            audit_jobs.append((lease, _seat_ref(ns, seat), "wake_lease_lost", str(reason or "seat_archived")))
            if not lease.seats:
                self._leases.pop(lid, None)
                _push_lost_locked(self, lid, str(reason or "seat_archived"), "*", True)
                self._release_streams_locked(lid)
                self._drop_lease_buffers_locked(lid)
                renew_recs.extend(self._pop_renew_audits_for_lease(lid))
                audit_jobs.append((lease, "*", "wake_lease_lost", str(reason or "seat_archived")))
            self._cond.notify_all()
        for rec in renew_recs: self._emit_renew_audit(rec)
        for lease, actor, tool, result in audit_jobs:
            self.audit_lease_event(lease, actor, tool, result)
        if publish_offline: self._publish_status(ns, seat, False, holder, machine)
    def reap_expired(self):
        now, offline, audit_jobs, renew_recs = self._now(), [], [], []
        with self._lock:
            _silent.tombstone_prune(self._offline_tombstones, now)
            for lid, lease in list(self._leases.items()):
                if now - lease.last_seen <= self.ttl_s: continue
                self._leases.pop(lid, None)
                for key in list(lease.seats):
                    if self._seat_owner.get(key) == lid: self._seat_owner.pop(key, None)
                    offline.append((key[0], key[1], lease.holder, lease.client_machine))
                _push_lost_locked(self, lid, "expired", "*", True)
                self._release_streams_locked(lid)
                self._drop_lease_buffers_locked(lid)
                renew_recs.extend(self._pop_renew_audits_for_lease(lid))
                audit_jobs.append((lease, "*", "wake_lease_lost", "expired"))
            self._cond.notify_all()
        for rec in renew_recs: self._emit_renew_audit(rec)
        for lease, actor, tool, result in audit_jobs:
            self.audit_lease_event(lease, actor, tool, result)
        for ns, seat, holder, machine in offline: self._publish_status(ns, seat, False, holder, machine)
    def tick(self):
        self.reap_expired()
        self.flush_renew_audits()
        now = self._now()
        if now >= getattr(self, "_next_offline_prune", 0.0):
            self._next_offline_prune = now + 60.0
            try: _offline.prune(getattr(self.gw, "archive", None))
            except Exception: pass
        if not self._connected(): return
        jobs = []
        with self._lock:
            for lease in self._leases.values():
                if now - lease.last_hb < self.hb_s: continue
                lease.last_hb = now
                for st in lease.seats.values():
                    if st.state == "active": jobs.append((st.ns, st.seat, lease.holder, lease.client_machine))
        for ns, seat, holder, machine in jobs: self._publish_status(ns, seat, True, holder, machine)
    def shutdown(self):
        offline, audit_jobs = [], []
        with self._lock:
            for lid, lease in list(self._leases.items()):
                self._leases.pop(lid, None)
                for key in list(lease.seats):
                    if self._seat_owner.get(key) == lid: self._seat_owner.pop(key, None)
                    offline.append((key[0], key[1], lease.holder, lease.client_machine))
                _push_lost_locked(self, lid, "shutdown", "*", True)
                self._release_streams_locked(lid)
                self._drop_lease_buffers_locked(lid)
                audit_jobs.append((lease, "*", "wake_lease_lost", "shutdown"))
            self._cond.notify_all()
        for lease, actor, tool, result in audit_jobs:
            self.audit_lease_event(lease, actor, tool, result)
        for ns, seat, holder, machine in offline: self._publish_status(ns, seat, False, holder, machine)
        self.flush_renew_audits(all_pending=True, deadline_s=0.2)
    def open_stream(self, lease_id, machine, last_event_id):
        self.reap_expired()
        with self._lock:
            lease = self._leases.get(lease_id) if isinstance(lease_id, str) else None
            if lease is None or lease.token_machine != machine: return 404, {"ok": False, "error": "unknown_lease"}
            same = [s for s in self._streams.values()
                    if s.lease_id == lease_id and not s.closed and not s.replaced and not s.released]
            if not self._quota_allows_locked(lease, machine):
                # 批64：内部返回保持原形状；HTTP 出口由 webui_wake.py 统一包 IN-02 4+1。
                return 429, {"ok": False, "error": "too_many_streams", "retry_after": 1}
            replace_info = None
            if same:
                actor = ",".join(_seat_ref(ns_, seat_) for (ns_, seat_), st in lease.seats.items()
                                 if st.state == "active")
                replace_info = (lease.token_machine, lease.token_id, actor,
                                dict(getattr(lease, "auth_ctx", None) or {}))
            for old in same:
                old.replaced = True
                old.pending_lost.append({"v": 1, "reason": "replaced", "seat": "*"})
                old.close_after_lost = True
            resync, replay, cur = False, [], self._seq
            raw = str(last_event_id or "").strip()
            if raw:
                ep, sep, seq_s = raw.rpartition("-")
                if sep and ep == self.epoch and len(seq_s) <= 18 and seq_s.isdigit():
                    last_seq = int(seq_s)
                    floor = self._lease_floor_locked(lease_id)
                    if last_seq < floor or not 0 <= last_seq <= cur:
                        resync = True
                    else:
                        records = []
                        for (lid, _ns, _seat), buf in self._buffers.items():
                            if lid != lease_id: continue
                            for rec in buf:
                                if rec[0] > last_seq and self._rec_matches_lease_locked(rec, lease):
                                    records.append(rec)
                        records.sort(key=lambda r: r[0])
                        replay = [(r[1], r[2]) for r in records]
                else: resync = True
            self._stream_seq += 1
            stream = _Stream(self._stream_seq, lease_id, machine, cur)
            self._streams[stream.sid] = stream
            from webui_wake_renamed import build_lease_seat_item
            seats = [build_lease_seat_item(self.gw, st.ns, st.seat, st.state)
                     for st in lease.seats.values() if st.state == "active"]
            self._cond.notify_all()
        if replace_info is not None:
            audit_mcp(replace_info[0], replace_info[1], replace_info[2], "wake_stream",
                      "replaced", remote="server", http_status=0,
                      auth_ctx=replace_info[3], target=f"lease:{lease_id[:8]}")
        return 0, {"stream": stream, "replay": replay, "resync": resync, "seats": seats, "lease_id": lease_id}
    def close_stream(self, stream):
        with self._cond:
            self._streams.pop(stream.sid, None)
            stream.closed = True
            self._cond.notify_all()
    def publish_transient(self, event, ns, seat, payload):
        from webui_wake_read_sync import enqueue_transient
        with self._cond:
            return enqueue_transient(self, event, ns, seat, payload)
    def stream_wait(self, stream, timeout):
        with self._cond:
            def collect():
                lease, events = self._leases.get(stream.lease_id), []
                closing = (stream.close_after_lost or stream.closed or stream.replaced or stream.released)
                if stream.renamed_q:
                    events.extend(("renamed", p) for p in stream.renamed_q); stream.renamed_q.clear()
                if stream.transient:
                    events.extend(stream.transient); stream.transient.clear()
                if lease is None: closing = True
                elif stream.cursor < self._lease_floor_locked(stream.lease_id): closing = True
                elif self._seq > stream.cursor:
                    recs = [r for (lid, _n, _s), buf in self._buffers.items() if lid == stream.lease_id
                            for r in buf if r[0] > stream.cursor and self._rec_matches_lease_locked(r, lease)]
                    recs.sort(key=lambda r: r[0])
                    events.extend((r[1], r[2]) for r in recs); stream.cursor = self._seq
                lost = list(stream.pending_lost); stream.pending_lost.clear()
                if closing: stream.closed = True
                return events, lost, closing
            events, lost, closing = collect()
            if events or lost or closing: return events, lost, closing
            self._cond.wait(max(0.01, float(timeout)))
            return collect()
    def _publish_ack(self, ns, seat, msg_id, rec):
        client = getattr(self.gw, "_client", None)
        if client is None or not self._connected(): return False
        sender = str(rec.get("from") or "")
        try: _validate_agent_id(sender)
        except ValueError: return False
        raw_from = rec.get("from_ns")
        from_ns = raw_from if isinstance(raw_from, str) and raw_from else ns
        try: from_ns = _validate_namespace(from_ns)
        except (ValueError, TypeError): from_ns = ns
        msg = build_message(self._cfg(ns, seat), sender, f"ack:{msg_id}", reply_to=msg_id, kind="ack")
        resp_topic = rec.get("response_topic")
        target = validate_response_topic(resp_topic, local_ns=ns,
                                         from_ns=from_ns, msg_id=msg_id,
                                         sender_id=sender,
                                         local_instance=self._instance_id(),
                                         from_instance=rec.get("origin_instance")
                                         or self._instance_id())
        props = None
        if target:
            corr = rec.get("correlation_data")
            if corr: props = Properties(PacketTypes.PUBLISH); props.CorrelationData = corr
        else:
            target = results_topic(self._cfg(from_ns), sender)
        try:
            info = client.publish(target, dumps(msg), qos=1, properties=props)
            return int(getattr(info, "rc", 0)) == 0
        except Exception as exc:
            log(f"wake ack 发布失败 {msg_id[:8]}：{type(exc).__name__}")
            return False

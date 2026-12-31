"""b49-astrbot-cloud-wake 共享 stub Hub 与场景小工具（非矩阵格）。"""
from __future__ import annotations

import asyncio
import json
import os
import random
import re
import time
from urllib.parse import parse_qs, urlsplit

TOKEN = "f" * 64
BRIDGE_TOKEN = "e" * 64
NS = "b49ns"
SEAT = f"s1@{NS}"
SEAT2 = f"s2@{NS}"
UMO = "weixin_personal:FriendMessage:sess1"
UMO_G = "weixin_personal:GroupMessage:group-sess"
FAST = {"requestTimeoutMs": 500, "sseIdleTimeoutMs": 800, "reconnectBaseMs": 20,
        "reconnectMaxMs": 80, "reconnectJitter": 0, "heartbeatFallbackMs": 5000,
        "backlogLimit": 50, "conflictProbeIntervalMs": 60, "retryBaseMs": 20,
        "retryMaxMs": 60}


class Hub:
    def __init__(self, token=TOKEN):
        self.token = token; self.epoch = "e49a0001"; self.leases = {}; self.streams = []
        self.lease_requests = []; self.acks = []; self.backlog_calls = []; self.offlines = []
        self.backlog_items = []; self.conflict_seats = set(); self.forbid_lease = False
        self.redirect_lease = False; self.redirect_hits = 0; self.force_401 = False
        self.next_resync = False; self.seq = 0; self.stream_status_once = 0
        self.heartbeat_s = 5; self.ttl_s = 5; self.server = None; self.port = 0
        self.acked = set(); self.backlog_status_once = 0
        self.backlog_eid_override = None; self.backlog_last_count = 0
        self.tombstones = set(); self.lease_delay_s = 0.0; self.lease_error_once = None

    async def start(self, tls=None):
        self.server = await asyncio.start_server(self._conn, "127.0.0.1", 0, ssl=tls)
        self.port = self.server.sockets[0].getsockname()[1]
        return self.port

    async def close(self):
        for s in self.streams:
            s["closed"] = True
            try: s["writer"].close()
            except Exception: pass
        self.streams = []
        if self.server is not None:
            self.server.close()
            try: await self.server.wait_closed()
            except Exception: pass
            self.server = None

    async def _send_json(self, writer, code, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        reason = {200: "OK", 302: "Found", 401: "Unauthorized", 403: "Forbidden",
                  404: "Not Found", 409: "Conflict", 429: "Too Many"}.get(code, "Err")
        head = (f"HTTP/1.1 {code} {reason}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(data)}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n")
        writer.write(head.encode("latin-1") + data); await writer.drain()

    async def _chunk(self, writer, data):
        if isinstance(data, str): data = data.encode("utf-8")
        writer.write(f"{len(data):x}\r\n".encode() + data + b"\r\n"); await writer.drain()

    async def _sse(self, stream, event, data, event_id=None):
        if stream["closed"]: return
        text = (f"id: {event_id}\n" if event_id else "") + f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
        try: await self._chunk(stream["writer"], text)
        except Exception: stream["closed"] = True

    async def push_event(self, event, data, lease_id=None):
        self.seq += 1; data = dict(data); data.setdefault("event_id", f"{self.epoch}-{self.seq}")
        for s in list(self.streams):
            if s["closed"] or (lease_id and s["lease_id"] != lease_id): continue
            await self._sse(s, event, data, data["event_id"])

    async def push_lease_lost(self, reason, seat="*", lease_id=None, close=True):
        for s in list(self.streams):
            if s["closed"] or (lease_id and s["lease_id"] != lease_id): continue
            await self._sse(s, "lease_lost", {"v": 1, "reason": reason, "seat": seat})
            if close: s["closed"] = True; s["writer"].close()

    async def _serve_stream(self, reader, writer, lease_id, headers):
        if self.stream_status_once:
            code = self.stream_status_once; self.stream_status_once = 0
            await self._send_json(writer, code, {"ok": False, "error": "forced"}); return
        if lease_id not in self.leases:
            await self._send_json(writer, 404, {"ok": False, "error": "unknown_lease"}); return
        old = [s for s in self.streams if s["lease_id"] == lease_id and not s["closed"]]
        for s in old:
            await self._sse(s, "lease_lost", {"v": 1, "reason": "replaced", "seat": "*"})
            s["closed"] = True
            try: s["writer"].close()
            except Exception: pass
        stream = {"lease_id": lease_id, "writer": writer, "closed": False}
        self.streams.append(stream)
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\n"
                     b"Transfer-Encoding: chunked\r\nCache-Control: no-store\r\n\r\n")
        await writer.drain()
        await self._chunk(writer, "retry: 3000\n\n")
        seats = [{"ns": k.split("@", 1)[1], "id": k.split("@", 1)[0], "state": "active"}
                 for k in sorted(self.leases[lease_id]["seats"])]
        await self._sse(stream, "ready", {"v": 1, "epoch": self.epoch, "lease_id": lease_id,
                                          "resync_required": self.next_resync, "seats": seats})
        self.next_resync = False
        try:
            while not stream["closed"]:
                await asyncio.sleep(0.02)
        finally:
            stream["closed"] = True
            try: writer.close()
            except Exception: pass

    async def _conn(self, reader, writer):
        try:
            try: head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            except Exception: return
            lines = head.decode("latin-1").split("\r\n")
            parts = lines[0].split()
            if len(parts) < 2: return
            method, target = parts[0], parts[1]
            headers = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1); headers[k.lower().strip()] = v.strip()
            sp = urlsplit(target); path, qs = sp.path, parse_qs(sp.query)
            n = int(headers.get("content-length") or 0)
            body = await reader.readexactly(n) if n else b""
            if headers.get("authorization") != f"Bearer {self.token}":
                await self._send_json(writer, 401, {"ok": False, "error": "unauthorized"}); return
            if path == "/redirected":
                self.redirect_hits += 1; await self._send_json(writer, 200, {"ok": True}); return
            if self.force_401:
                await self._send_json(writer, 401, {"ok": False, "error": "unauthorized"}); return
            if method == "POST" and path == "/mcp/wake/lease":
                obj = json.loads(body.decode("utf-8") or "{}") if body else {}
                obj["_ts"] = time.monotonic()
                self.lease_requests.append(obj)
                if self.redirect_lease:
                    await self._send_json(writer, 302, {"ok": False})
                    writer.write(b"Location: /redirected\r\n")
                    return
                seats = obj.get("seats") or []
                if self.forbid_lease:
                    await self._send_json(writer, 403, {"ok": False, "error": "lease_forbidden"}); return
                if self.lease_error_once is not None:
                    code, err = self.lease_error_once; self.lease_error_once = None
                    await self._send_json(writer, code, err); return
                lid = obj.get("lease_id") if re.fullmatch(r"[0-9a-f]{32}", str(obj.get("lease_id") or "")) else None
                if lid and lid in self.tombstones:
                    await self._send_json(writer, 404, {"ok": False, "error": "lease_offline"}); return
                if self.lease_delay_s > 0:
                    await asyncio.sleep(self.lease_delay_s)
                hit = [s for s in seats if s in self.conflict_seats]
                if hit and obj.get("force") is not True:
                    await self._send_json(writer, 409, {"ok": False, "error": "lease_conflict",
                        "seat": hit[0], "holder": "cloud-deadbeef", "machine": "other"}); return
                if not lid: lid = random.randbytes(16).hex()
                self.leases[lid] = {"seats": set(seats)}
                await self._send_json(writer, 200, {"ok": True, "v": 1, "lease_id": lid,
                    "holder": f"cloud-{lid[:8]}", "machine": obj.get("machine") or "test",
                    "ttl_s": self.ttl_s, "heartbeat_s": self.heartbeat_s, "epoch": self.epoch,
                    "last_event_id": f"{self.epoch}-{self.seq}",
                    "seats": [{"id": s.split("@", 1)[0], "ns": s.split("@", 1)[1], "state": "active"} for s in seats],
                    "warnings": [], "caps": ["ack", "group"]})
                return
            if method == "GET" and path == "/mcp/wake/stream":
                await self._serve_stream(reader, writer, (qs.get("lease_id") or [""])[0], headers); return
            if method == "GET" and path == "/mcp/wake/backlog":
                lidq = (qs.get("lease_id") or [""])[0]
                try: lim = int((qs.get("limit") or ["50"])[0])
                except ValueError: lim = 0
                self.backlog_calls.append({"lease_id": lidq, "limit": lim})
                if lim < 1 or lim > 50:
                    await self._send_json(writer, 400, {"ok": False, "error": "bad_limit"}); return
                if self.backlog_status_once:
                    code = self.backlog_status_once; self.backlog_status_once = 0
                    await self._send_json(writer, code, {"ok": False, "error": "forced"}); return
                items = [it for it in self.backlog_items
                         if it.get("msg_id") not in self.acked][:lim]
                self.backlog_last_count = len(items)
                eid = self.backlog_eid_override or f"{self.epoch}-{self.seq}"
                await self._send_json(writer, 200, {"ok": True, "v": 1, "epoch": self.epoch,
                    "last_event_id": eid, "items": items})
                return
            if method == "POST" and path == "/mcp/wake/ack":
                obj = json.loads(body.decode("utf-8") or "{}") if body else {}
                self.acks.append(obj)
                if obj.get("kind") == "group_message":
                    await self._send_json(writer, 200, {"ok": True, "v": 1, "acked": False, "reason": "group_no_ack"})
                else:
                    self.acked.add(obj.get("msg_id"))
                    await self._send_json(writer, 200, {"ok": True, "v": 1, "acked": True, "duplicate": False})
                return
            if method == "POST" and path == "/mcp/wake/offline":
                obj = json.loads(body.decode("utf-8") or "{}") if body else {}
                self.offlines.append(obj); lid = obj.get("lease_id")
                if lid in self.leases:
                    lease = self.leases[lid]
                    wanted = obj.get("seats")
                    if wanted is None:
                        self.leases.pop(lid, None); self.tombstones.add(lid)
                        await self.push_lease_lost("shutdown", "*", lease_id=lid, close=True)
                    else:
                        remaining = set(lease["seats"]) - set(wanted)
                        if remaining:
                            lease["seats"] = remaining
                            for s in wanted:
                                await self.push_lease_lost("shutdown", seat=s, lease_id=lid, close=False)
                        else:
                            self.leases.pop(lid, None); self.tombstones.add(lid)
                            await self.push_lease_lost("shutdown", "*", lease_id=lid, close=True)
                await self._send_json(writer, 200, {"ok": True, "v": 1, "released": []}); return
            await self._send_json(writer, 404, {"ok": False, "error": "not_found"})
        except Exception:
            pass
        finally:
            try: writer.close()
            except Exception: pass


async def wait_for(fn, timeout=6.0, label="wait"):
    deadline = time.monotonic() + timeout
    while True:
        v = fn()
        if asyncio.iscoroutine(v): v = await v
        if v: return v
        if time.monotonic() > deadline: raise AssertionError(f"timeout: {label}")
        await asyncio.sleep(0.015)


def ev_msg(seat, msg_id, text, kind="message"):
    bare = seat.split("@", 1)[0]
    return {"v": 1, "kind": kind, "ns": NS, "seat": bare, "msg_id": msg_id,
            "from": "peer", "from_ns": NS, "to": bare, "ts": "2026-12-20T15:00:00+08:00",
            "wake": True, "track": True, "body": text, "prompt": text,
            "sender_kind": "agent", "extra": {}}


def write_cfg(home, url, seats, **extra):
    cfg = {"mode": "cloud", "url": url, "token": TOKEN, "machine": "m1", "seats": seats}
    cfg.update(extra)
    home.mkdir(parents=True, exist_ok=True)
    p = home / "astrbot-wake-cloud.json"
    p.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
    if os.name != "nt": os.chmod(p, 0o600)
    return p


class Enq:
    def __init__(self): self.calls = []; self.behavior = None
    async def __call__(self, seat, payload):
        self.calls.append((seat, payload))
        if self.behavior: return self.behavior(seat, payload)
        return 200, {"ok": True, "code": "queued", "request_id": payload["request_id"],
                     "duplicate": False, "platform": "weixin_personal", "message_type": "FriendMessage"}


def make_client(cw, home, enq, logs, **opts):
    o = dict(FAST); o.update(opts)
    return cw.CloudWakeClient(home=home, env={}, enqueue=enq, log=logs.append,
                              bridge_token=BRIDGE_TOKEN, options=o)


def _check(cond, msg):
    if not cond:
        raise AssertionError(msg)


def _persisted(lf):
    if not lf.is_file(): return None
    return json.loads(lf.read_text(encoding="utf-8")).get("lease_id")


def _seed_client(cw, home, sub, base, H, lid):
    d = home / sub
    write_cfg(d, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
    lf = d / "astrbot-wake-lease.json"
    H.atomic_write_json(lf, {"v": 1, "lease_id": lid, "url": base,
                             "token_id": H.token_id(TOKEN), "pid": os.getpid(), "updated_at": "t"})
    c = make_client(cw, d, Enq(), [])
    _check(c.load() is True, f"{sub} load 失败")
    return c, lf


async def run_lease_offline_404_checks(cw, home, H):
    hub = Hub(); port = await hub.start(); base = f"http://127.0.0.1:{port}"
    try:
        old = "1" * 32
        c, lf = _seed_client(cw, home, "lo-handle", base, H, old)
        c.lease = {"lease_id": old, "last_renew_at": time.monotonic(), "ttl_s": 120}
        c.handle_lease_failure({"status": 404, "json": {"ok": False, "error": "lease_offline"}})
        _check(c.lease is None and c.lease_lost and c.need_backlog and c.reusable_lease_id is None,
               "handle lease_offline 未清租约/可复用状态")
        _check(not lf.exists() and c._retry_lease_now and c.last_error == "lease_offline",
               "handle lease_offline 未清持久 lease 或未置即时重租")
        old = "2" * 32
        c, lf = _seed_client(cw, home, "lo-handle-unknown", base, H, old)
        c.lease = {"lease_id": old}
        c.handle_lease_failure({"status": 404, "json": {"ok": False, "error": "unknown_seat"}})
        _check(c.reusable_lease_id == old and _persisted(lf) == old,
               "unknown_seat 404 不得清可复用/持久 lease（handle）")
        old = "3" * 32
        c, lf = _seed_client(cw, home, "lo-renew", base, H, old)
        hub.tombstones.add(old)
        c.lease = {"lease_id": old, "last_renew_at": time.monotonic(), "ttl_s": 120}
        await c._renew_lease()
        _check(c.lease is None and c.lease_lost and c.need_backlog and c.reusable_lease_id is None,
               "renew lease_offline 未清租约/可复用状态")
        _check(not lf.exists() and c._retry_lease_now and c.last_error == "lease_offline",
               "renew lease_offline 未清持久 lease 或未置即时重租")
        old = "4" * 32
        c, lf = _seed_client(cw, home, "lo-renew-unknown", base, H, old)
        hub.lease_error_once = (404, {"ok": False, "error": "unknown_seat"})
        c.lease = {"lease_id": old, "last_renew_at": time.monotonic(), "ttl_s": 120}
        await c._renew_lease()
        _check(c.reusable_lease_id == old and _persisted(lf) == old,
               "unknown_seat 404 不得清可复用/持久 lease（renew）")
        old = "5" * 32
        c, lf = _seed_client(cw, home, "lo-probe", base, H, old)
        hub.tombstones.add(old)
        c.lease = {"lease_id": old}; c.seats_state[SEAT] = "conflict"
        await c._probe_one_conflict(SEAT)
        _check(c.lease is None and c.lease_lost and c.need_backlog and c.reusable_lease_id is None,
               "probe lease_offline 未清租约/可复用状态")
        _check(not lf.exists() and c._retry_lease_now and c.last_error == "lease_offline",
               "probe lease_offline 未清持久 lease 或未置即时重租")
        old = "6" * 32
        c, lf = _seed_client(cw, home, "lo-probe-unknown", base, H, old)
        hub.lease_error_once = (404, {"ok": False, "error": "unknown_seat"})
        c.lease = {"lease_id": old}; c.seats_state[SEAT] = "conflict"
        await c._probe_one_conflict(SEAT)
        _check(c.reusable_lease_id == old and _persisted(lf) == old,
               "unknown_seat 404 不得清可复用/持久 lease（probe）")
    finally:
        await hub.close()


async def run_inflight_stop_stress(cw, home):
    hub = Hub(); port = await hub.start(); base = f"http://127.0.0.1:{port}"
    try:
        for i in range(10):
            d = home / f"stress-{i}"
            write_cfg(d, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
            before_req, before_tomb = len(hub.lease_requests), len(hub.tombstones)
            hub.lease_delay_s = 0.03
            c = make_client(cw, d, Enq(), []); c.start()
            await wait_for(lambda: len(hub.lease_requests) > before_req, timeout=3.0, label=f"stress req {i}")
            await c.stop()
            hub.lease_delay_s = 0
            await wait_for(lambda: not hub.leases, timeout=2.0, label=f"stress lease {i}")
            _check(len(hub.tombstones) > before_tomb, f"在途 lease 未补偿 offline：轮 {i}")
            _check(c._inflight_leases == 0 and not c._inflight_lease_ids, f"在途状态泄漏：轮 {i}")
        for j in range(3):
            delay = 0.56 + j * 0.02  # > STOP_INFLIGHT_WAIT_S；stop 取消 main_task 后迟到 200 必须后台补 offline
            d = home / f"stress-slow-{j}"
            write_cfg(d, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
            before_req = len(hub.lease_requests)
            before_tomb, before_off = len(hub.tombstones), len(hub.offlines)
            hub.lease_delay_s = delay
            c = make_client(cw, d, Enq(), [], requestTimeoutMs=2000); c.start()
            await wait_for(lambda: len(hub.lease_requests) > before_req, timeout=3.0, label=f"slow req {j}")
            t0 = time.monotonic()
            await c.stop()
            elapsed = time.monotonic() - t0
            hub.lease_delay_s = 0
            _check(elapsed < 1.5, f"慢响应 stop 超界：轮 {j} elapsed={elapsed:.2f}s")
            await wait_for(lambda: len(hub.tombstones) > before_tomb and not hub.leases
                           and c._inflight_leases == 0 and not c._inflight_lease_ids
                           and not c._lease_tasks,
                           timeout=3.0, label=f"slow cleanup {j}")
            off = [o.get("lease_id") for o in hub.offlines[before_off:]]
            _check(off and off[-1] in hub.tombstones and off[-1] not in hub.leases,
                   f"慢响应迟到 200 未补偿 offline：轮 {j} off={off} leases={list(hub.leases)}")
    finally:
        await hub.close()


async def run_d3a_checks(cw, home):
    hub = Hub(); port = await hub.start(); base = f"http://127.0.0.1:{port}"
    try:
        rhome = home / "reload-d3a"
        write_cfg(rhome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
        rlf = rhome / "astrbot-wake-lease.json"
        renq = Enq()
        ra = make_client(cw, rhome, Enq(), []); ra.start()
        await wait_for(lambda: ra.state == "connected" and ra.lease, label="reload A")
        lid = ra.lease["lease_id"]
        await wait_for(lambda: _persisted(rlf) == lid, label="reload persist")
        rb = make_client(cw, rhome, renq, []); rb.start()
        await wait_for(lambda: rb.state == "connected" and rb.lease, label="reload B")
        _check(rb.lease["lease_id"] == lid, "同 PID 活跃租约应复用持久 lease_id")
        _check(any(r.get("lease_id") == lid for r in hub.lease_requests[-6:]), "复用应携带 lease_id")
        await wait_for(lambda: ra.lease is None, label="replaced wait")
        await ra.stop()
        await wait_for(lambda: not rb.need_backlog, label="reload init backlog")
        mb = "d" * 32
        hub.backlog_items = [ev_msg(SEAT, mb, "reload-tomb")]
        rb.options["reconnectBaseMs"] = 250; rb.options["reconnectMaxMs"] = 250
        req_before = len(hub.lease_requests)
        res = await cw.http_json(base + "/mcp/wake/offline", method="POST",
            headers={"Authorization": f"Bearer {TOKEN}"}, body={"v": 1, "lease_id": lid})
        _check(res.get("status") == 200, f"旧实例迟到 offline 失败：{res}")
        await wait_for(lambda: rb.lease and rb.lease.get("lease_id")
                       and rb.lease["lease_id"] != lid and rb.state == "connected",
                       timeout=4.0, label="reload tombstone re-lease")
        new_lid = rb.lease["lease_id"]
        await wait_for(lambda: any(a.get("msg_id") == mb for a in hub.acks), timeout=4.0, label="reload backlog ack")
        await wait_for(lambda: _persisted(rlf) == new_lid, timeout=4.0, label="reload persist new")
        _check(lid in hub.tombstones and lid not in hub.leases, "旧 lease 应墓碑释放")
        calls = [p for _, p in renq.calls if p.get("text") == "reload-tomb"]
        _check(len(calls) == 1, f"reload backlog 丢失或重投：{len(calls)}")
        _check(sum(1 for a in hub.acks if a.get("msg_id") == mb) == 1, "reload ack 丢失或重投")
        old_req = next((r for r in hub.lease_requests[req_before:] if r.get("lease_id") == lid), None)
        _check(old_req is not None, "应携带旧 lease_id 重租并命中 lease_offline")
        old_i = hub.lease_requests.index(old_req)
        new_req = next((r for r in hub.lease_requests[old_i + 1:] if not r.get("lease_id")), None)
        _check(new_req is not None, "lease_offline 后应发无 lease_id 新租请求")
        gap = float(new_req.get("_ts") or 0) - float(old_req.get("_ts") or 0)
        _check(0 <= gap < 0.18, f"lease_offline 后应无退避立刻新租：gap={gap:.3f}s")
        await rb.stop()
    finally:
        await hub.close()
    hub = Hub(); base = f"http://127.0.0.1:{await hub.start()}"
    try:
        shome = home / "stoprestart-d3a"
        write_cfg(shome, base, {SEAT: {"umo": UMO, "cid": "cid-1"}})
        slf = shome / "astrbot-wake-lease.json"
        c1 = make_client(cw, shome, Enq(), []); c1.start()
        await wait_for(lambda: c1.state == "connected" and c1.lease, label="stop c1")
        lid1 = c1.lease["lease_id"]
        await wait_for(lambda: _persisted(slf) == lid1, label="stop c1 persist")
        await c1.stop()
        await wait_for(lambda: lid1 not in hub.leases, label="stop offline")
        _check(lid1 in hub.tombstones, "whole-lease offline 应立墓碑")
        _check(not slf.exists(), "正常 offline 成功应清持久 lease")
        c2 = make_client(cw, shome, Enq(), []); c2.start()
        await wait_for(lambda: c2.state == "connected" and c2.lease, label="stop c2")
        lid2 = c2.lease["lease_id"]
        _check(lid2 != lid1, "正常 stop 后重启必须换新 lease_id")
        await wait_for(lambda: _persisted(slf) == lid2, label="stop c2 persist")
        await c2.stop()
    finally:
        await hub.close()

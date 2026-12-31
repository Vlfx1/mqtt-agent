"""批59 T2：云端统一唤醒流基座（/mcp/wake/*，契约 A v:1）：WakeHub 抽至 webui_wake_hub.py；本文件保留 HTTP 入口与重导出。只发 status 绝不发 card，holder=cloud-<lease8>；machine=上报值、pid_ns=None、heartbeat=wake_hb；共享状态统一 _lock(RLock)+Condition、publish 一律锁外；ack 标读结算见 webui_wake_silent（批50 D-2=A1）；零第三方依赖。
"""
from __future__ import annotations
import base64, hashlib, hmac, json, re, secrets, socket, time
from datetime import datetime, timezone
from bus_ops import classify_peer_liveness
from common_proto import dumps
from common_proto import RAW_MACHINE_RE
from webui_auth import log
from webui_mcp_auth import audit_mcp, origin_allowed, verify_machine_token
import webui_wake_silent as _silent
import webui_wake_offline as _offline; import webui_wake_errors as _werr
from webui_wake_renamed import (build_lease_seat_item, format_renamed_sse,
                                resolve_wake_seat_input)
from webui_wake_hub import (WakeHub, _Lease, _Seat, _Stream, _push_lost_locked,
    _seat_ref, _num, _utf16_units, _truncate_utf16, _parse_seat, _parse_seats,
    MAX_STREAMS, MAX_STREAMS_PER_MACHINE, RING_MAX_EVENTS, RING_MAX_BYTES,
    META_MAX, ACKED_MAX, WAKE_TEXT_LIMIT, SILENT_MAX)
WAKE_PREFIX = "/mcp/wake/"
MAX_BODY = 1024 * 1024
_LEASE_RE = re.compile(r"[0-9a-f]{32}\Z")
_MSG_ID_RE = re.compile(r"[0-9a-f]{32}\Z")
_EVENT_ID_RE = re.compile(r"[0-9a-f]{8}-\d+\Z")
_RESERVED = frozenset({"webui-gateway", "human-user"})
_HINT = "请先停止旧 agentd/释放旧租约，或传 force=true 显式接管"
from v2_contract import V2_RATE_LIMIT_POLICY
_WAKE_CONTROL_PATHS = frozenset(V2_RATE_LIMIT_POLICY["wake_control"]["paths"])
def _wake_control_ok(handler, gw, auth, action, path):
    # D-7/V-2-2：仅 lease/ack/backlog/offline 计 per-token 桶（不按 seat 计）；stream 不进本桶。
    seg = path.rsplit("/", 1)[-1]
    limiter = getattr(gw, "v2_limiter", None)
    if seg not in _WAKE_CONTROL_PATHS or limiter is None:
        return True
    ok, retry = limiter.check("wake_control", f"tok:{auth['token_id']}")
    if ok:
        return True
    _drain(handler)
    _audit(auth, "", action, "rate_limited", 429)
    ra = max(1, min(2, int(retry)))
    _send_json(handler, 429, _werr.envelope("rate_limited", retry_after_ms=ra * 1000),
               {"Retry-After": str(ra)}, close=True)
    return False
def is_wake_path(path):
    return isinstance(path, str) and path.startswith(WAKE_PREFIX)
def _remote(handler):
    try: return str(handler._remote_real())
    except Exception: return "?"
def _send_json(handler, code, obj, extra=None, *, close=False):
    body = dumps(obj).encode("utf-8")
    headers = {"Content-Type": "application/json; charset=utf-8", "Content-Length": str(len(body)), "Cache-Control": "no-store"}
    headers.update(extra or {})
    if close: headers["Connection"] = "close"; handler.close_connection = True
    handler.send_response(code)
    for key, value in headers.items(): handler.send_header(key, value)
    handler.end_headers()
    try: handler.wfile.write(body)
    except (BrokenPipeError, ConnectionResetError, OSError): pass
def _drain(handler):
    if getattr(handler, "_body_consumed", False): return True
    handler._body_consumed = True
    te = (handler.headers.get("Transfer-Encoding") or "").lower()
    raw_cl = handler.headers.get("Content-Length")
    try: n = int(raw_cl) if raw_cl not in (None, "") else 0
    except (TypeError, ValueError): n = -1
    if "chunked" in te or n < 0 or n > MAX_BODY: handler.close_connection = True; return False
    if n:
        try: handler.rfile.read(n)
        except OSError: handler.close_connection = True; return False
    return True
def _read_json(handler):
    def fail(code, err):
        handler.close_connection = True
        return None, (code, err)
    if "chunked" in (handler.headers.get("Transfer-Encoding") or "").lower(): return fail(400, "bad_json")
    raw_cl = handler.headers.get("Content-Length")
    if raw_cl in (None, ""): return fail(400, "bad_json")
    try: n = int(raw_cl)
    except (TypeError, ValueError): return fail(400, "bad_json")
    if n < 0: return fail(400, "bad_json")
    if n > MAX_BODY: return fail(413, "payload_too_large")
    try: raw = handler.rfile.read(n) if n else b""
    except OSError: return fail(400, "bad_json")
    if not raw: return {}, None
    try: obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError): return None, (400, "bad_json")
    return (obj, None) if isinstance(obj, dict) else (None, (400, "bad_json"))
def _gate(handler, gw, action):
    remote, auth = _remote(handler), verify_machine_token(gw.data, handler.headers)
    is_get = getattr(handler, "command", "GET") == "GET"
    if auth is None:
        drained = True if is_get else _drain(handler)
        audit_mcp("", "", "", action, "unauthorized", remote=remote, http_status=401)
        _send_json(handler, 401, _werr.envelope("unauthorized"),
                   {"WWW-Authenticate": "Bearer"}, close=not drained)
        return None
    machine, token_id = str(auth.get("machine") or ""), str(auth.get("token_id") or "")
    origin = handler.headers.get("Origin") or ""
    if origin and not origin_allowed(origin):
        drained = True if is_get else _drain(handler)
        audit_mcp(machine, token_id, "", action, "origin_denied", remote=remote, http_status=403,
                  auth_ctx={"auth_mode": auth.get("auth_mode"), "client_id": auth.get("client_id")})
        _send_json(handler, 403, _werr.envelope("forbidden_origin"), close=not drained)
        return None
    return {"machine": machine, "token_id": token_id, "remote": remote,
            "auth_mode": auth.get("auth_mode"), "client_id": auth.get("client_id")}
def _audit(auth, actor, action, result, code):
    audit_mcp(auth["machine"], auth["token_id"], actor, action, result, remote=auth["remote"],
              http_status=code,
              auth_ctx={"auth_mode": auth.get("auth_mode"), "client_id": auth.get("client_id")})
def _bad(auth, handler, actor, action, code, err, fields=None, *, close=False):
    _audit(auth, actor, action, err, code)
    body = _werr.bad_payload(err, fields=fields)
    _send_json(handler, code, body, close=close)
def _q1(qs, name):
    return str((qs.get(name) or [""])[0] or "")
def _iso_from_ms(ms):
    try:
        val = int(ms)
        if val <= 0: return ""
        return datetime.fromtimestamp(val / 1000.0, tz=timezone.utc).astimezone().isoformat(timespec="seconds")
    except (TypeError, ValueError, OverflowError, OSError):
        return ""
def _sse_frame(event, data):
    return f"event: {event}\ndata: {dumps(data)}\n\n".encode("utf-8")
def _wake_hub_on_status(self, ns, seat, payload):
    # b46 M2 变异锚点必须留在 webui_wake.py（b46 不在 T2 白名单）；与 hub 实现同源。
    if not isinstance(payload, dict) or payload.get("status") != "online": return
    holder = str(payload.get("holder") or "")
    if not holder: return
    if self.is_remote_status(payload): return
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
WakeHub.on_status = _wake_hub_on_status
def _cursor_sig(key, lease_id, epoch, received_at, msg_id, high_water, origin=""):
    msg = "\x00".join((lease_id, epoch, received_at, msg_id, high_water, str(origin or ""))).encode("utf-8")
    return hmac.new(key, msg, hashlib.sha256).hexdigest()[:32]
def _cursor_sig_legacy(key, lease_id, epoch, received_at, msg_id, high_water):
    msg = "\x00".join((lease_id, epoch, received_at, msg_id, high_water)).encode("utf-8")
    return hmac.new(key, msg, hashlib.sha256).hexdigest()[:32]
def _encode_cursor(hub, lease_id, received_at, msg_id, high_water, origin=""):
    lease_id, epoch = str(lease_id), str(hub.epoch)
    recv, mid, high, orig = str(received_at), str(msg_id), str(high_water), str(origin or "")
    raw = json.dumps([lease_id, epoch, recv, mid, high, orig],
                     ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    body = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    return body + "." + _cursor_sig(getattr(hub, "_cursor_key", b""), lease_id, epoch, recv, mid, high, orig)
def _decode_cursor(hub, lease_id, raw):
    text = str(raw or "").strip()
    if not text or len(text) > 1024: return None
    body, dot, sig = text.partition(".")
    if not dot or not body or len(sig) != 32 or any(c not in "0123456789abcdef" for c in sig):
        return None
    try:
        pad = "=" * (-len(body) % 4)
        obj = json.loads(base64.urlsafe_b64decode(body + pad).decode("utf-8"))
    except Exception:
        return None
    if not isinstance(obj, list) or len(obj) not in (5, 6): return None
    if len(obj) == 5:
        cur_lease, epoch, recv, mid, high = obj
        origin = ""
        expected = _cursor_sig_legacy(getattr(hub, "_cursor_key", b""),
                                      cur_lease, epoch, recv, mid, high)
    else:
        cur_lease, epoch, recv, mid, high, origin = obj
        if not isinstance(origin, str): return None
        expected = _cursor_sig(getattr(hub, "_cursor_key", b""),
                               cur_lease, epoch, recv, mid, high, origin)
    if not all(isinstance(x, str) and x for x in obj[:5]): return None
    if cur_lease != str(lease_id or "") or epoch != hub.epoch: return None
    if not _EVENT_ID_RE.fullmatch(high): return None
    try:
        datetime.fromisoformat(recv.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    if not hmac.compare_digest(sig, expected):
        return None
    return recv, mid, high, origin
def _post_lease(handler, gw, hub, auth, obj, action):
    machine = auth["machine"]
    if obj.get("v", 1) not in (1, None): return _bad(auth, handler, "", action, 400, "bad_version")
    try:
        raw_seats = obj.get("seats")
        if not isinstance(raw_seats, list) or len(raw_seats) > 64:
            raise ValueError("seats 必须为不超过 64 条的列表")
        seats, seen = [], set()
        for item in raw_seats:
            if isinstance(item, dict):
                key = _parse_seat(item)
            else:
                key = resolve_wake_seat_input(gw, item)
                if key is None:
                    key = _parse_seat(item)
            if key not in seen: seen.add(key); seats.append(key)
    except ValueError: return _bad(auth, handler, "", action, 400, "bad_seats")
    if not seats: return _bad(auth, handler, "", action, 400, "bad_seats")
    lease_id = obj.get("lease_id")
    if lease_id is None: lease_id = secrets.token_hex(16)
    elif not (isinstance(lease_id, str) and _LEASE_RE.fullmatch(lease_id)): return _bad(auth, handler, "", action, 400, "bad_lease_id")
    force, caps_in, raw_machine = obj.get("force") is True, obj.get("caps"), obj.get("machine")
    if caps_in is not None and not (isinstance(caps_in, list) and len(caps_in) <= 32 and all(isinstance(x, str) and len(x) <= 64 for x in caps_in)): return _bad(auth, handler, "", action, 400, "bad_caps")
    if raw_machine is not None and not (isinstance(raw_machine, str) and RAW_MACHINE_RE.fullmatch(raw_machine)): return _bad(auth, handler, "", action, 400, "bad_machine")
    if not hub._connected(): return _bad(auth, handler, "", action, 503, "broker_unavailable")
    hub.reap_expired()
    target_holder = "cloud-" + lease_id[:8]
    hidden = set(getattr(gw, "_hidden_ns", set()) or ()) | set(getattr(gw, "_purged_ns", set()) or ())
    status_conflicts = {}
    for ns, seat in seats:
        ref = _seat_ref(ns, seat)
        if seat in _RESERVED: return _bad(auth, handler, ref, action, 403, "reserved_seat", {"seat": ref})
        if ns in hidden: return _bad(auth, handler, ref, action, 403, "hidden_namespace", {"seat": ref})
        if not gw.archive.mcp_seat_known(ns, seat): return _bad(auth, handler, ref, action, 404, "unknown_seat", {"seat": ref})
        if callable(getattr(gw.archive, "is_seat_archived", None)) and gw.archive.is_seat_archived(ns, seat): return _bad(auth, handler, ref, action, 403, "seat_archived", {"seat": ref})
        st = gw.archive.get_seat(ns, seat, "status")
        if st:
            if hub.is_remote_status(st):
                continue
            cls = classify_peer_liveness(st, hub._cfg(ns), card=gw.archive.get_seat(ns, seat, "card"))
            if (st.get("status") == "online" and cls.get("online") and cls.get("liveness") == "fresh" and str(st.get("holder") or "") != target_holder):
                status_conflicts[(ns, seat)] = {"holder": str(st.get("holder") or ""), "machine": str(st.get("machine") or ""), "heartbeat_age_s": cls.get("heartbeat_age_s")}
    conflict_payload, forbidden, offline_tomb = None, False, False
    warnings, offline_jobs, online_jobs = [], [], []
    client_machine = machine
    renew_candidate = False
    force_renew_recs, force_audit_jobs = [], []
    auth_ctx = hub._auth_ctx(auth)
    with hub._lock:
        existing = hub._leases.get(lease_id)
        if _silent.tombstone_hit(hub._offline_tombstones, lease_id): offline_tomb = True
        elif existing is not None and existing.token_machine != machine: forbidden = True
        else:
            renew_candidate = (existing is not None and not force
                               and set(seats) == set(existing.seats.keys()))
            fallback = existing.client_machine if existing is not None else machine
            cm = raw_machine.strip()[:128] if isinstance(raw_machine, str) and raw_machine.strip() else fallback
            client_machine = cm or machine
            conflicts = []
            for key in seats:
                ns, seat = key
                ref = _seat_ref(ns, seat)
                other_lid = hub._seat_owner.get(key)
                other = hub._leases.get(other_lid) if other_lid and other_lid != lease_id else None
                if other is not None:
                    conflicts.append((key, ref, other.holder, other.client_machine, None, other_lid)); continue
                sc = status_conflicts.get(key)
                if sc is not None: conflicts.append((key, ref, sc["holder"], sc["machine"], sc["heartbeat_age_s"], None))
            if conflicts and not force:
                _key, ref, holder, cm, age, _olid = conflicts[0]
                conflict_payload = {"ok": False, "error": "lease_conflict", "seat": ref, "holder": holder, "machine": cm, "heartbeat_age_s": age, "hint": _HINT}
            else:
                lease = existing
                if lease is None:
                    lease = _Lease(lease_id, target_holder, machine, client_machine,
                                   list(caps_in) if caps_in is not None else ["ack", "group"], {},
                                   auth["token_id"], instance_id=hub._instance_id(),
                                   auth_ctx=auth_ctx)
                    hub._leases[lease_id] = lease
                else:
                    lease.holder, lease.client_machine = target_holder, client_machine
                    lease.token_id = auth["token_id"]
                    lease.auth_ctx = auth_ctx
                    if caps_in is not None: lease.caps = list(caps_in)
                want = set(seats)
                for key in list(lease.seats):
                    if key not in want:
                        lease.seats.pop(key, None)
                        if hub._seat_owner.get(key) == lease_id: hub._seat_owner.pop(key, None)
                        hub._drop_seat_buffer_locked(lease_id, key[0], key[1])
                        offline_jobs.append((key[0], key[1], lease.holder, lease.client_machine))
                conflict_map = {c[0]: c for c in conflicts}
                for key in seats:
                    ns, seat = key
                    st, c = lease.seats.get(key), conflict_map.get(key)
                    if not (st is not None and st.state == "active" and c is None):
                        if c is not None:
                            if c[5] is not None:
                                other = hub._leases.get(c[5])
                                if other is not None and other.lease_id != lease_id:
                                    other.seats.pop(key, None)
                                    if hub._seat_owner.get(key) == other.lease_id: hub._seat_owner.pop(key, None)
                                    hub._drop_seat_buffer_locked(other.lease_id, ns, seat)
                                    _push_lost_locked(hub, other.lease_id, "holder_overwritten", _seat_ref(ns, seat), False)
                                    if not other.seats:
                                        hub._leases.pop(other.lease_id, None)
                                        _push_lost_locked(hub, other.lease_id, "holder_overwritten", "*", True)
                                        hub._release_streams_locked(other.lease_id)
                                        hub._drop_lease_buffers_locked(other.lease_id)
                                        force_renew_recs.extend(hub._pop_renew_audits_for_lease(other.lease_id))
                                        force_audit_jobs.append((other, "*", "wake_lease_lost", "holder_overwritten"))
                                    else:
                                        force_audit_jobs.append((other, _seat_ref(ns, seat), "wake_lease_lost", "holder_overwritten"))
                            warnings.append(f"force=true 已接管 {_seat_ref(ns, seat)}（原 holder={c[2] or '-'}）；请确认旧 agentd 已停止，否则仍可能双投")
                        lease.seats[key] = _Seat(ns, seat, hub._new_gen_locked(), "active")
                        hub._seat_owner[key] = lease_id
                    online_jobs.append((ns, seat, lease.holder, lease.client_machine))
                lease.last_seen = lease.last_hb = hub._now()
                hub._cond.notify_all()
    for rec in force_renew_recs: hub._emit_renew_audit(rec)
    for old_lease, actor, tool, result in force_audit_jobs:
        hub.audit_lease_event(old_lease, actor, tool, result)
    if offline_tomb: return _bad(auth, handler, "", action, 404, "lease_offline")
    if forbidden: return _bad(auth, handler, "", action, 403, "lease_forbidden")
    if conflict_payload is not None: return _bad(auth, handler, conflict_payload["seat"], action, 409, "lease_conflict", conflict_payload)
    for ns, seat, holder, cm in offline_jobs: hub._publish_status(ns, seat, False, holder, cm)
    if not all(hub._publish_status(ns, seat, True, holder, cm) for ns, seat, holder, cm in online_jobs): return _bad(auth, handler, "", action, 503, "broker_unavailable")
    with hub._lock:
        lease = hub._leases.get(lease_id)
        last_eid = f"{hub.epoch}-{hub._seq}"
        resp_seats = [build_lease_seat_item(gw, ns, seat, lease.seats[(ns, seat)].state)
                      for ns, seat in seats if (ns, seat) in lease.seats] if lease else []
        caps_out = list(lease.caps) if lease else []
        cm_out = lease.client_machine if lease else client_machine
        ttl_out = _num(hub.ttl_s)
    actor = ",".join(_seat_ref(*k) for k in seats)
    if renew_candidate and not warnings:
        hub.record_renew_audit(auth, lease_id, actor)
    else:
        _audit(auth, actor, action, "force_takeover" if warnings else "ok", 200)
    _send_json(handler, 200, {"ok": True, "v": 1, "lease_id": lease_id, "holder": target_holder,
        "machine": cm_out, "ttl_s": ttl_out, "heartbeat_s": _num(hub.hb_s), "epoch": hub.epoch,
        "last_event_id": last_eid, "seats": resp_seats, "warnings": warnings, "caps": caps_out})
def _post_offline(handler, gw, hub, auth, obj, action):
    machine = auth["machine"]
    if obj.get("v", 1) not in (1, None): return _bad(auth, handler, "", action, 400, "bad_version")
    lease_id = obj.get("lease_id")
    if not (isinstance(lease_id, str) and _LEASE_RE.fullmatch(lease_id)): return _bad(auth, handler, "", action, 400, "bad_lease_id")
    raw_seats, wanted = obj.get("seats"), None
    if raw_seats is not None:
        try: wanted = _parse_seats(raw_seats)
        except ValueError: return _bad(auth, handler, "", action, 400, "bad_seats")
    hub.reap_expired()
    err, released, offline_jobs = None, [], []
    lost_lease, lost_keys, renew_recs = None, [], []
    with hub._lock:
        lease = hub._leases.get(lease_id)
        if lease is None:
            err = (404, "unknown_lease")
            if wanted is None: _silent.tombstone_put(hub._offline_tombstones, lease_id, ttl=hub.tomb_ttl_s)
        elif lease.token_machine != machine: err = (404, "unknown_lease")
        else:
            lost_lease = lease
            keys = list(lease.seats.keys()) if wanted is None else [k for k in wanted if k in lease.seats]
            lost_keys = list(keys)
            for key in keys:
                lease.seats.pop(key, None)
                if hub._seat_owner.get(key) == lease_id: hub._seat_owner.pop(key, None)
                hub._drop_seat_buffer_locked(lease_id, key[0], key[1])
                released.append(_seat_ref(*key)); offline_jobs.append((key[0], key[1], lease.holder, lease.client_machine))
            whole = wanted is None or not lease.seats
            if not lease.seats: hub._leases.pop(lease_id, None)
            if whole:
                _silent.tombstone_put(hub._offline_tombstones, lease_id, ttl=hub.tomb_ttl_s)
                _push_lost_locked(hub, lease_id, "shutdown", "*", True)
                hub._release_streams_locked(lease_id)
                hub._drop_lease_buffers_locked(lease_id)
                renew_recs.extend(hub._pop_renew_audits_for_lease(lease_id))
            else:
                for key in keys: _push_lost_locked(hub, lease_id, "shutdown", _seat_ref(*key), False)
            hub._cond.notify_all()
    if err is not None: return _bad(auth, handler, "", action, err[0], err[1])
    for rec in renew_recs: hub._emit_renew_audit(rec)
    if lost_lease is not None:
        if len(lost_keys) == 1 and _seat_ref(*lost_keys[0]) == released[0] and len(released) == 1:
            hub.audit_lease_event(lost_lease, released[0], "wake_lease_lost", "offline")
        else:
            hub.audit_lease_event(lost_lease, ",".join(released), "wake_lease_lost", "offline")
    for ns, seat, holder, cm in offline_jobs: hub._publish_status(ns, seat, False, holder, cm)
    _audit(auth, ",".join(released), action, "ok", 200)
    _send_json(handler, 200, {"ok": True, "v": 1, "released": released})
def _post_ack(handler, gw, hub, auth, obj, action):
    machine = auth["machine"]
    if obj.get("v", 1) not in (1, None): return _bad(auth, handler, "", action, 400, "bad_version")
    lease_id = obj.get("lease_id")
    if not (isinstance(lease_id, str) and _LEASE_RE.fullmatch(lease_id)): return _bad(auth, handler, "", action, 400, "bad_lease_id")
    try: ns, seat = _parse_seat(obj.get("seat"))
    except ValueError: return _bad(auth, handler, "", action, 400, "bad_seat")
    msg_id = obj.get("msg_id")
    if not (isinstance(msg_id, str) and _MSG_ID_RE.fullmatch(msg_id)): return _bad(auth, handler, "", action, 400, "bad_msg_id")
    kind, delivery = obj.get("kind"), obj.get("delivery")
    if kind not in ("message", "group_message"): return _bad(auth, handler, "", action, 400, "bad_kind")
    if delivery not in ("direct", "queued"): return _bad(auth, handler, "", action, 400, "bad_delivery")
    hub.reap_expired()
    err, ref = None, _seat_ref(ns, seat)
    with hub._lock:
        lease = hub._leases.get(lease_id)
        st = lease.seats.get((ns, seat)) if lease else None
        if lease is None or lease.token_machine != machine: err = (404, "unknown_lease")
        elif st is None: err = (403, "seat_not_in_lease")
        elif st.state != "active": err = (403, "seat_not_active")
    if err is not None: return _bad(auth, handler, ref, action, err[0], err[1])
    if kind == "group_message":
        _audit(auth, ref, action, "group_no_ack", 200)
        return _send_json(handler, 200, {"ok": True, "v": 1, "acked": False, "reason": "group_no_ack"})
    with hub._lock: meta = hub._meta.get(msg_id)
    if meta is not None:
        if meta.get("ns") != ns or meta.get("seat") != seat: return _bad(auth, handler, ref, action, 404, "message_not_found")
        rec = dict(meta)
    else:
        row = gw.archive.get_message(msg_id, origin_instance=hub._instance_id())
        if not row or row.get("to") != seat or row.get("ns") != ns: return _bad(auth, handler, ref, action, 404, "message_not_found")
        rec = {"ns": ns, "seat": seat, "from": str(row.get("from") or ""), "from_ns": row.get("from_ns"), "to": row.get("to"), "response_topic": None, "correlation_data": None, "track": True, "wake": True}
    with hub._lock:
        bundled = _silent.bundled_get(hub._bundled, (lease_id, ns, seat, msg_id))
        claimed = msg_id not in hub._acked
        if claimed:
            hub._acked[msg_id] = True; hub._acked.move_to_end(msg_id)
            while len(hub._acked) > ACKED_MAX: hub._acked.popitem(last=False)
    if claimed and (not hub._connected() or not hub._publish_ack(ns, seat, msg_id, rec)):
        with hub._lock: hub._acked.pop(msg_id, None)
        return _bad(auth, handler, ref, action, 503, "broker_unavailable")
    _silent.settle_ack(hub, gw, lease_id, ns, seat, msg_id, bundled, delivery)
    if claimed: _audit(auth, ref, action, "ok", 200)
    _send_json(handler, 200, {"ok": True, "v": 1, "acked": True, "duplicate": not claimed})
def _serve_stream(handler, hub, opened):
    stream, lease_id = opened["stream"], opened["lease_id"]
    try: handler.close_connection = True; handler.connection.settimeout(60)
    except (OSError, AttributeError): pass
    try:
        s = handler.connection; s.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        for name, val in (("TCP_KEEPIDLE", 30), ("TCP_KEEPINTVL", 10), ("TCP_KEEPCNT", 3)):
            opt = getattr(socket, name, None)
            if opt is not None:
                try: s.setsockopt(socket.IPPROTO_TCP, opt, val)
                except OSError: pass
    except (OSError, AttributeError): pass
    handler.send_response(200)
    for key, value in (("Content-Type", "text/event-stream; charset=utf-8"),
                       ("Cache-Control", "no-store"), ("X-Accel-Buffering", "no")): handler.send_header(key, value)
    handler.end_headers()
    try:
        handler.wfile.write(b"retry: 3000\n\n")
        ready = {"v": 1, "epoch": hub.epoch, "lease_id": lease_id, "resync_required": bool(opened["resync"]), "seats": opened["seats"]}
        handler.wfile.write(_sse_frame("ready", ready))
        for event, data in opened["replay"]: handler.wfile.write(_sse_frame(event, data))
        handler.wfile.flush()
        last_ping = time.monotonic()
        while not hub.gw._stop.is_set():
            remain = hub.ping_s - (time.monotonic() - last_ping)
            events, lost, closing = hub.stream_wait(stream, max(0.05, min(1.0, remain)))
            wrote = bool(lost or events)
            for ev in lost: handler.wfile.write(_sse_frame("lease_lost", ev))
            for event, data in events:
                handler.wfile.write(format_renamed_sse(data) if event == "renamed" else _sse_frame(event, data))
            if closing: handler.wfile.flush(); break
            if wrote: handler.wfile.flush(); last_ping = time.monotonic()
            elif time.monotonic() - last_ping >= hub.ping_s:
                handler.wfile.write(b": ping\n\n"); handler.wfile.flush(); last_ping = time.monotonic()
    except (BrokenPipeError, ConnectionResetError, OSError, ValueError): pass
    finally: hub.close_stream(stream)
def _handle_backlog(handler, gw, hub, auth, qs, action):
    lease_id, since_raw, limit_raw = _q1(qs, "lease_id"), _q1(qs, "since").strip(), _q1(qs, "limit").strip()
    cursor_raw = _q1(qs, "cursor").strip()
    since = None
    if since_raw:
        try:
            dt = datetime.fromisoformat(since_raw.replace("Z", "+00:00"))
            if dt.tzinfo is None: dt = dt.replace(tzinfo=datetime.now().astimezone().tzinfo)
            dt = dt.astimezone()
            since = dt.isoformat(timespec="seconds")
        except (ValueError, TypeError): return _bad(auth, handler, "", action, 400, "bad_since")
    if limit_raw:
        try: limit = int(limit_raw)
        except ValueError: limit = 0
        if limit < 1 or limit > 50: return _bad(auth, handler, "", action, 400, "bad_limit")
    else: limit = 50
    cursor = _decode_cursor(hub, lease_id, cursor_raw) if cursor_raw else None
    if cursor_raw and cursor is None: return _bad(auth, handler, "", action, 400, "bad_cursor")
    hub.reap_expired()
    err, seats, high_water = False, [], None
    with hub._lock:
        lease = hub._leases.get(lease_id)
        if lease is None or lease.token_machine != auth["machine"]: err = True
        else:
            seats = [(st.ns, st.seat) for st in lease.seats.values() if st.state == "active"]
            high_water = cursor[2] if cursor is not None else f"{hub.epoch}-{hub._seq}"
    if err: return _bad(auth, handler, "", action, 404, "unknown_lease")
    after = (cursor[0], cursor[1]) if cursor is not None else None
    after_offline = (cursor[0], cursor[1], cursor[3]) if cursor is not None else None
    raw = []
    # 批64：私信 backlog 顶层 origin_instance 取归档/meta 真值，缺失兜底本地实例。
    for ns, seat in seats:
        for row in _silent.backlog_rows(gw, ns, seat, since, limit + 1, after=after):
            raw.append((row, ns, seat, "private"))
        for orow in _offline.pending_rows(gw.archive, instance_id=hub._instance_id(),
                                          ns=ns, seat_id=seat, limit=limit + 1,
                                          after=after_offline, since=since):
            ts = _iso_from_ms(orow.get("ts_ms")) or str(orow.get("created_at") or "")
            raw.append(({"id": orow.get("msg_id") or "", "ts": ts,
                         "sender": orow.get("sender") or "", "from_ns": None,
                         "reply_to": None, "body": orow.get("body_preview") or "",
                         "received_at": str(orow.get("created_at") or ""),
                         "_offline": orow}, ns, seat, "offline"))
    raw.sort(key=lambda ent: (str(ent[0].get("received_at") or ""), str(ent[0].get("id") or ""), ent[3]))
    has_more = len(raw) > limit
    page = raw[:limit]
    items, delivered_offline = [], []
    for row, ns, seat, source in page:
        mid = str(row.get("id") or "")
        if not mid: continue
        sender, from_ns = str(row.get("sender") or ""), row.get("from_ns")
        if source == "offline":
            orow = row.get("_offline") or {}
            if sender == seat:
                delivered_offline.append(orow)
                continue
            with hub._lock:
                if mid in hub._acked or mid in hub._silent_ids:
                    delivered_offline.append(orow)
                    continue
            room = str(orow.get("room") or "default")
            body = str(orow.get("body_preview") or "")
            ts = str(row.get("ts") or "")
            try:
                _gfn = getattr(gw.archive, "mcp_get_group", None)
                _gmsg = _gfn(ns, mid, room=room) if callable(_gfn) else None
            except Exception:
                _gmsg = None
            if isinstance(_gmsg, dict):
                body = str(_gmsg.get("body") or body)
                ts = str(_gmsg.get("ts") or ts)
            prompt = hub._render_group_prompt(
                ns, room, {"msg_id": mid, "ts": ts, "from": sender, "from_ns": None,
                           "body": body, "mentions": [], "mention_all": False,
                           "seat": seat, "agent": f"{ns}/{seat}",
                           "origin_instance": orow.get("origin_instance") or hub._instance_id()},
                {"id": mid, "ts": ts, "from": sender, "body": body,
                 "seat": seat, "agent": f"{ns}/{seat}",
                 "origin_instance": orow.get("origin_instance") or hub._instance_id()})
            items.append({"v": 1, "event_id": "", "kind": "group_message", "ns": ns,
                          "seat": seat, "room": room, "msg_id": mid, "from": sender,
                          "from_ns": None, "to": seat, "ts": ts, "mentions": [],
                          "mention_all": False, "wake": True, "track": True, "body": body,
                          "prompt": prompt, "sender_kind": "agent", "origin_instance": orow.get("origin_instance") or hub._instance_id(),
                          "extra": {"offline_mention": True,
                                    "origin_instance": orow.get("origin_instance"),
                                    "room_key": orow.get("room_key")}})
            delivered_offline.append(orow)
            continue
        if sender == seat and (not from_ns or from_ns == ns): continue
        with hub._lock:
            if mid in hub._acked: continue
            meta, silent = hub._meta.get(mid), mid in hub._silent_ids
        if silent or (meta is not None and meta.get("wake") is False): continue
        track = meta.get("track") if meta is not None else True
        origin_instance = str(row.get("origin_instance") or (meta or {}).get("origin_instance") or hub._instance_id())
        payload = {"id": mid, "ts": row.get("ts") or "", "from": sender, "from_ns": from_ns, "body": row.get("body") or "", "reply_to": row.get("reply_to"), "track": track, "wake": True, "seat": seat, "agent": f"{ns}/{seat}", "origin_instance": origin_instance}
        items.append({"v": 1, "event_id": "", "kind": "message", "ns": ns, "seat": seat, "msg_id": mid,
                      "from": sender, "from_ns": from_ns, "to": seat, "ts": str(row.get("ts") or ""),
                      "reply_to": row.get("reply_to"), "wake": True, "track": track, "body": str(row.get("body") or ""),
                      "prompt": hub._render_private_prompt(ns, payload), "sender_kind": "agent",
                      "origin_instance": origin_instance, "extra": {}})
    if delivered_offline:
        _offline.mark_delivered(gw.archive, delivered_offline)
    next_cursor = None
    if has_more and page:
        last_row = page[-1][0]
        recv, mid = str(last_row.get("received_at") or ""), str(last_row.get("id") or "")
        if recv and mid:
            orig = ((last_row.get("_offline") or {}).get("origin_instance") or ""
                    if page[-1][3] == "offline" else "")
            next_cursor = _encode_cursor(hub, lease_id, recv, mid, high_water, orig)
    for item in items: item["event_id"] = high_water
    _audit(auth, "", action, "ok", 200)
    _send_json(handler, 200, {"ok": True, "v": 1, "epoch": hub.epoch, "last_event_id": high_water,
                              "items": items, "has_more": has_more, "next_cursor": next_cursor})
def handle_wake_get(handler, gw, path, qs):
    hub = getattr(gw, "wake", None)
    action = "wake_" + (path.rsplit("/", 1)[-1] or "get")
    auth = _gate(handler, gw, action)
    if auth is None: return
    if hub is None: return _bad(auth, handler, "", action, 503, "wake_unavailable")
    if path == "/mcp/wake/stream":
        code, res = hub.open_stream(_q1(qs, "lease_id"), auth["machine"], handler.headers.get("Last-Event-ID") or "")
        if code:
            err = str(res.get("error") or "error")
            if code == 429:
                _audit(auth, "", action, err, 429)
                ra = max(1, int(res.get("retry_after", 1) or 1))
                _send_json(handler, 429, _werr.envelope(err, retry_after_ms=ra * 1000),
                           {"Retry-After": str(ra)}, close=True)
                return
            return _bad(auth, handler, "", action, code, err, close=True)
        _audit(auth, "", action, "ok", 200)
        return _serve_stream(handler, hub, res)
    if path == "/mcp/wake/backlog":
        if not _wake_control_ok(handler, gw, auth, action, path): return
        return _handle_backlog(handler, gw, hub, auth, qs, action)
    _drain(handler); return _bad(auth, handler, "", action, 404, "not_found")
def handle_wake_post(handler, gw, path):
    hub = getattr(gw, "wake", None)
    action = "wake_" + (path.rsplit("/", 1)[-1] or "post")
    auth = _gate(handler, gw, action)
    if auth is None: return
    if hub is None: _drain(handler); return _bad(auth, handler, "", action, 503, "wake_unavailable", close=True)
    if not _wake_control_ok(handler, gw, auth, action, path): return
    if path not in ("/mcp/wake/lease", "/mcp/wake/offline", "/mcp/wake/ack"):
        _drain(handler); return _bad(auth, handler, "", action, 404, "not_found")
    obj, err = _read_json(handler)
    if err is not None: return _bad(auth, handler, "", action, err[0], err[1], close=True)
    if path == "/mcp/wake/lease": return _post_lease(handler, gw, hub, auth, obj, action)
    if path == "/mcp/wake/offline": return _post_offline(handler, gw, hub, auth, obj, action)
    return _post_ack(handler, gw, hub, auth, obj, action)
def handle_wake_delete(handler, gw, path):
    action = "wake_" + (path.rsplit("/", 1)[-1] or "delete")
    auth = _gate(handler, gw, action)
    if auth is None: return
    _drain(handler); _audit(auth, "", action, "method_not_allowed", 405)
    _send_json(handler, 405, _werr.envelope("method_not_allowed"),
               {"Allow": "GET, POST"}, close=True)

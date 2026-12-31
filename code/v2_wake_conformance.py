"""批61 T3: Wake v2 跨端 Conformance 纯函数参考校验器（仅 Python stdlib）。
输入 `tests/conformance/v2/wake_v2_vectors.json` 解析后的 dict；`run_conformance`
逐组校验 12 组结构并实跑全部向量，返回 `(passed_cases, failures)`。
不 import 任何业务模块，不触 1.17.x 运行路径。
"""
from __future__ import annotations
import math
import re
from urllib.parse import urlsplit
V2_WAKE_GROUP_IDS = (
    "lease_acquire_and_response", "lease_persist_restart", "lease_renew_and_ttl",
    "lease_conflict_and_probe", "http_error_classification",
    "sse_frame_cursor_and_envelope", "sse_idle_and_clock_jump", "oversize_handling",
    "dedup_and_ack", "credentials_and_host_readiness", "lease_lost_and_offline",
    "multi_seat_config_and_security")
LEASE_RE = re.compile(r"^[0-9a-f]{32}\Z")
MSG_ID_RE = LEASE_RE
EVENT_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9]+\Z")
TOKEN_RE = re.compile(r"^[0-9a-f]{64}\Z")
INSTANCE_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,62}\Z")
NS_SEG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}\Z")
SEAT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}\Z")
MACHINE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
SECRET_64_RE = re.compile(r"[0-9a-fA-F]{64}")
RESERVED_SEATS = frozenset({"webui-gateway", "human-user", "humanuser", "all", "self"})
UTF16_SUFFIX = "\n…（正文截断）"
WAKE_BODY_POINTER_UNITS = 28000
WAKE_PROMPT_LIMIT_UNITS = 30000
POINTER_MAX_UNITS = 512
ACK_NEVER_CODES = frozenset({"credentials_not_ready", "window_unavailable", "chat_not_found",
                             "conversation_switched", "platform_unsupported", "payload_too_large"})
OPS = frozenset({"lease_response", "lease_persist", "lease_renew", "probe_policy",
                 "probe_request", "probe_result", "http_error", "sse_frame", "clock_jump",
                 "stream_stale", "sse_idle", "oversize", "truncate_utf16", "wake_pointer",
                 "dedup_key", "ack_policy", "credentials_ready", "host_error", "secret_leak",
                 "lease_lost", "offline", "wake_config", "seat_isolation", "lease_seat_item"})

def validate_lease_response(resp, requested_lease_id=None, local_cursor=""):
    base = {"ok": False, "code": None, "lease_id": None, "ttl_s": 0, "heartbeat_s": 0,
            "last_event_id": "", "actions": []}
    if not isinstance(resp, dict):
        return {**base, "code": "invalid_lease_response"}
    status, body = resp.get("status"), resp.get("body")
    if status != 200:
        return {**base, "code": f"http_{status if status is not None else 0}"}
    if not isinstance(body, dict) or body.get("ok") is not True:
        return {**base, "code": "invalid_lease_response"}
    lid = body.get("lease_id")
    if not (isinstance(lid, str) and LEASE_RE.match(lid)):
        return {**base, "code": "invalid_lease_response"}
    if requested_lease_id is not None and lid != requested_lease_id:
        return {**base, "code": "lease_id_mismatch"}
    hb, ttl = body.get("heartbeat_s"), body.get("ttl_s")
    hb = hb if not isinstance(hb, bool) and isinstance(hb, (int, float)) and hb > 0 else 30
    ttl = ttl if not isinstance(ttl, bool) and isinstance(ttl, (int, float)) and ttl > 0 else 120
    last, raw = str(local_cursor or ""), body.get("last_event_id")
    if not last and isinstance(raw, str) and EVENT_ID_RE.match(raw):
        last = raw
    return {"ok": True, "code": None, "lease_id": lid, "ttl_s": ttl, "heartbeat_s": hb,
            "last_event_id": last,
            "actions": ["persist_lease_0600", "schedule_heartbeat", "open_stream"]}
def evaluate_lease_persist(record, config, *, current_pid=0, other_pid_alive=False,
                           endpoint_changed=False, no_seats=False):
    if endpoint_changed or no_seats:
        return {"reuse": False, "clear": True, "mode": "0600"}
    if record is None:
        return {"reuse": False, "clear": False, "mode": "0600"}
    cfg = config or {}
    bad = (not isinstance(record, dict) or record.get("v") != 1
           or not LEASE_RE.match(str(record.get("lease_id") or "")))
    if bad or record.get("url") != cfg.get("url") or record.get("token_id") != cfg.get("token_id"):
        return {"reuse": False, "clear": True, "mode": "0600"}
    if record.get("pid") != current_pid and other_pid_alive:
        return {"reuse": False, "clear": False, "mode": "0600"}
    return {"reuse": True, "clear": False, "mode": "0600"}
def evaluate_lease_renew(inp):
    status, body = inp.get("status"), inp.get("body")
    elapsed, ttl = float(inp.get("elapsed_ms") or 0), float(inp.get("ttl_ms") or 120000)
    hb, fails = float(inp.get("heartbeat_ms") or 30000), int(inp.get("renew_fails") or 0)
    err = inp.get("error") or f"lease_http_{status if status is not None else 0}"
    if status == 401:
        return {"action": "auth_error", "keep_lease": False, "need_backlog": False,
                "next_renew_ms": 0, "error": "unauthorized"}
    valid = (status == 200 and isinstance(body, dict) and body.get("ok") is True
             and isinstance(body.get("lease_id"), str) and LEASE_RE.match(body["lease_id"]))
    if valid and (inp.get("requested_lease_id") is None or inp.get("requested_lease_id") == body["lease_id"]):
        nxt = max(1, int(min(hb, math.floor(ttl * 0.4))))
        rebuild = inp.get("epoch_changed") is True or inp.get("stream_stale") is True
        return {"action": "rebuild_stream" if rebuild else "renew_ok", "keep_lease": True,
                "need_backlog": rebuild, "next_renew_ms": nxt, "error": None}
    if status == 200:
        return {"action": "renew_invalid", "keep_lease": True, "need_backlog": False,
                "next_renew_ms": int(hb), "error": "lease_renew_invalid"}
    if elapsed >= ttl:
        return {"action": "expire_reconnect", "keep_lease": False, "need_backlog": True,
                "next_renew_ms": 0, "error": err}
    remaining = max(1, int(ttl - elapsed))
    return {"action": "keep_lease_backoff", "keep_lease": True, "need_backlog": False,
            "next_renew_ms": int(min(500 * (2 ** min(fails, 5)), remaining)), "error": err}
def evaluate_probe_policy(inp):
    source, force = inp.get("source"), inp.get("force") is True
    allowed = source == "manual_bind"
    if force and not allowed:
        return {"ok": False, "code": "invalid_args", "actions": ["reject_force"], "force_allowed": False}
    if inp.get("auth_state") == "auth_error":
        return {"ok": False, "code": "auth_error", "actions": ["stop_probe"], "force_allowed": allowed}
    if source == "conflict_probe":
        act = ["noop"] if not inp.get("has_conflict", True) else ["lease_request", "schedule_next_probe_60s"]
        return {"ok": True, "code": None, "actions": act, "force_allowed": False}
    if source == "auto_bind":
        return {"ok": True, "code": None, "actions": ["lease_request"], "force_allowed": False}
    if source == "manual_bind":
        return {"ok": True, "code": None, "force_allowed": True,
                "actions": ["lease_request_force" if force else "lease_request"]}
    return {"ok": False, "code": "invalid_source", "actions": [], "force_allowed": False}
def evaluate_probe_request(inp):
    states, stale = inp.get("states") or {}, set(inp.get("stale") or [])
    target = inp.get("target") or ""
    if target in stale or states.get(target) == "stale" or (target and target not in states):
        return {"seat_list": [], "force": False, "error": "stale_target", "includes_stale": False}
    chosen = {k for k, v in states.items() if k not in stale and v not in ("conflict", "stale")}
    if target:
        chosen.add(target)
    seats = sorted(chosen)
    return {"seat_list": seats, "force": False, "error": None,
            "includes_stale": any(s in stale for s in seats)}
def evaluate_probe_result(inp):
    status, seat = inp.get("status"), inp.get("seat") or ""
    if status == 200 and inp.get("ok", True) is True:
        actions = ["rebuild_stream"] if (inp.get("lease_changed") or inp.get("epoch_changed")
                                         or not inp.get("stream_healthy", True)) else []
        actions.append("sync_backlog")
        has_conflict = bool(inp.get("has_conflict"))
        if has_conflict:
            actions.append("schedule_next_probe_60s")
        return {"actions": actions, "need_backlog": True, "probe_scheduled": has_conflict, "marked_conflict": []}
    if status == 401:
        return {"actions": ["stop_probe", "auth_error"], "need_backlog": False, "probe_scheduled": False, "marked_conflict": []}
    if status == 409:
        return {"actions": ["mark_conflict", "schedule_next_probe_60s"], "need_backlog": False,
                "probe_scheduled": True, "marked_conflict": [seat] if seat else []}
    if status == 404 and inp.get("error") == "lease_offline":
        return {"actions": ["drop_persisted_lease", "reconnect_now"], "need_backlog": True, "probe_scheduled": False, "marked_conflict": []}
    if status == 403 and inp.get("error") == "lease_forbidden":
        return {"actions": ["drop_reusable_lease", "clear_lease", "reconnect"], "need_backlog": False, "probe_scheduled": False, "marked_conflict": []}
    return {"actions": ["backoff"], "need_backlog": False, "probe_scheduled": False, "marked_conflict": []}
def classify_wake_http_error(status, error=None, *, context="lease"):
    err = str(error or "")
    def row(cls, code, retry, act):
        return {"class": cls, "code": code, "retryable": retry, "action": act, "context": context}
    if status == 401:
        return row("auth_error", "unauthorized", False, "set_auth_error_no_tight_retry")
    if status == 403 and err == "lease_forbidden":
        return row("lease_forbidden", "lease_forbidden", True, "drop_lease_reusable_reconnect")
    if status == 403 and err in ("reserved_seat", "seat_archived", "hidden_namespace"):
        return row("seat_rejected", err, False, "disable_seat_fail_closed")
    table404 = {"lease_offline": ("lease_offline", True, "drop_persisted_reconnect_now"),
                "unknown_seat": ("unknown_seat", False, "disable_seat_keep_others"),
                "unknown_lease": ("unknown_lease", True, "clear_lease_reconnect_backoff")}
    if status == 404 and err in table404:
        cls, retry, act = table404[err]
        return row(cls, err, retry, act)
    if status == 409 and err in ("lease_conflict", ""):
        return row("lease_conflict", "lease_conflict", True, "mark_conflict_probe_60s_no_force")
    if status == 429:
        return row("rate_limited", err or "rate_limited", True, "backoff_retry")
    if status == 503:
        return row("broker_unavailable", err or "broker_unavailable", True, "retry_keep_lease_backoff")
    if status == 400:
        return row("bad_request", err or "bad_request", False, "no_retry")
    if isinstance(status, int) and status >= 500:
        return row("internal_error", err or f"http_{status}", True, "backoff_retry")
    return row("http_error", err or f"http_{status}", False, "no_retry")
def validate_renamed_frame(frame):
    """批68：校验 cursorless `renamed` 载荷；畸形一律返回 code `invalid_renamed`。"""
    if isinstance(frame, dict) and "event" in frame:
        if str(frame.get("frame_id") or "").strip():
            return {"valid": False, "code": "invalid_renamed"}
        frame = frame.get("data")
    if not isinstance(frame, dict):
        return {"valid": False, "code": "invalid_renamed"}
    if any(k in frame for k in ("id", "event_id", "kind")):
        return {"valid": False, "code": "invalid_renamed"}
    sid, sname = frame.get("space_id"), frame.get("space_name")
    if not (isinstance(sid, str) and sid.strip()
            and isinstance(sname, str) and sname.strip()):
        return {"valid": False, "code": "invalid_renamed"}
    has_sid, has_sname = "seat_id" in frame, "seat_name" in frame
    if has_sid != has_sname:
        return {"valid": False, "code": "invalid_renamed"}
    if has_sid:
        aid, aname = frame.get("seat_id"), frame.get("seat_name")
        if not (isinstance(aid, str) and aid.strip()
                and isinstance(aname, str) and aname.strip()):
            return {"valid": False, "code": "invalid_renamed"}
    return {"valid": True, "code": None}
def evaluate_sse_frame(inp):
    event, data = inp.get("event") or "message", inp.get("data")
    candidate = inp.get("frame_id") or (data.get("event_id") if isinstance(data, dict) else "")
    candidate = candidate if isinstance(candidate, str) else ""
    cand_ok = bool(EVENT_ID_RE.match(candidate))
    out = {"valid": False, "advance": False, "deliver": False, "code": None,
           "candidate": candidate, "blocking": False}
    if isinstance(data, str):
        return {**out, "code": "bad_json"}
    if event in ("message", "group_message"):
        if not isinstance(data, dict):
            return {**out, "code": "missing_data"}
        if any(not isinstance(data.get(k), str) or not data.get(k) for k in ("ns", "seat", "msg_id")):
            return {**out, "code": "missing_field"}
        if not MSG_ID_RE.match(data["msg_id"]):
            return {**out, "code": "bad_msg_id"}
        out.update(valid=True, deliver=True, advance=cand_ok)
        if not cand_ok:
            out["code"] = "invalid_event_id"
        return out
    if event == "read_sync":
        if (not isinstance(data, dict)
                or any(not isinstance(data.get(k), str) or not data.get(k) for k in ("ns", "seat"))
                or not isinstance(data.get("items"), list)):
            return {**out, "code": "invalid_read_sync"}
        return {**out, "valid": True, "deliver": False, "advance": False, "code": None, "blocking": False}
    if event == "renamed":
        if str(inp.get("frame_id") or "").strip() or not validate_renamed_frame(data)["valid"]:
            return {**out, "code": "invalid_renamed"}
        return {**out, "valid": True, "deliver": False, "advance": False, "code": None, "blocking": False}
    if event in ("ready", "lease_lost"):
        if data is not None and not isinstance(data, dict):
            return {**out, "code": "bad_json"}
        if event == "lease_lost" and not isinstance(data, dict):
            return {**out, "code": "missing_field"}
        out.update(valid=True, deliver=False, advance=cand_ok)
        if not cand_ok:
            out["code"] = "invalid_event_id" if candidate else "missing_event_id"
        return out
    return {**out, "code": "unknown_event"}
def should_advance_cursor(event_name, payload, frame_id="", event_id=""):
    res = evaluate_sse_frame({"event": event_name, "data": payload, "frame_id": frame_id or event_id or ""})
    return bool(res["advance"])
def evaluate_clock_jump(wall_delta_ms, mono_delta_ms, threshold_ms=5000):
    try:
        return abs(float(wall_delta_ms) - float(mono_delta_ms)) > float(threshold_ms)
    except (TypeError, ValueError):
        return False
def evaluate_stream_stale(inp):
    idle, explicit = float(inp.get("sse_idle_timeout_ms") or 45000), float(inp.get("stream_stale_ms") or 0)
    limit = int(explicit) if explicit > 0 else int(max(idle, 45000))
    stale = (inp.get("state") != "connected" or not inp.get("has_abort")
             or float(inp.get("idle_elapsed_ms") or 0) > limit)
    return {"stale": bool(stale), "limit_ms": limit}
def evaluate_sse_idle(inp):
    rc = float(inp.get("last_activity_age_ms") or 0) > float(inp.get("sse_idle_timeout_ms") or 45000)
    return {"reconnect": bool(rc), "code": "idle_timeout" if rc else None}
def evaluate_oversize(inp):
    size, limit = int(inp.get("frame_bytes") or 0), int(inp.get("limit_bytes") or 2 * 1024 * 1024)
    salvage, consecutive = inp.get("salvage_event_id"), int(inp.get("consecutive") or 0)
    if size <= limit:
        return {"accept": True, "advance_cursor": False, "ack": False, "action": "accept", "code": None, "loop_guard": False}
    if isinstance(salvage, str) and EVENT_ID_RE.match(salvage):
        return {"accept": False, "advance_cursor": True, "ack": False, "action": "oversized_skip_advance", "code": "oversized_skip", "loop_guard": False}
    if consecutive >= 3:
        return {"accept": False, "advance_cursor": False, "ack": False, "action": "circuit_open", "code": "oversize_loop", "loop_guard": True}
    return {"accept": False, "advance_cursor": False, "ack": False, "action": "reconnect_backoff", "code": "sse-buffer-too-large", "loop_guard": False}
def utf16_units(text):
    return len(str(text).encode("utf-16-le")) // 2
def should_wake_pointer(body_units, prompt_units=None):
    """批66 R-2：正文>28000 或渲染后 prompt>30000 UTF-16 单元时改极简指针。"""
    try:
        b = int(body_units)
    except (TypeError, ValueError):
        b = 0
    if b > WAKE_BODY_POINTER_UNITS:
        return True
    if prompt_units is None:
        return False
    try:
        p = int(prompt_units)
    except (TypeError, ValueError):
        p = 0
    return p > WAKE_PROMPT_LIMIT_UNITS
def wake_pointer_fits(text):
    return utf16_units(text) <= POINTER_MAX_UNITS
def truncate_utf16(text, limit_units=30000):
    text = str(text)
    units = utf16_units(text)
    if units <= limit_units:
        return {"text": text, "truncated": False, "out_units": units, "suffix": False}
    suffix_units = utf16_units(UTF16_SUFFIX)
    budget, out, used = max(0, limit_units - suffix_units), [], 0
    for ch in text:
        u = 2 if ord(ch) > 0xFFFF else 1
        if used + u > budget:
            break
        out.append(ch)
        used += u
    suffix = UTF16_SUFFIX if limit_units >= suffix_units else ""
    result = "".join(out) + suffix
    return {"text": result, "truncated": True, "out_units": utf16_units(result), "suffix": bool(suffix)}
def dedup_key(origin_instance, msg_id):
    oi, mid = str(origin_instance or ""), str(msg_id or "")
    return {"valid": True, "key": f"{oi}:{mid}"} if oi and MSG_ID_RE.match(mid) else {"valid": False, "key": ""}
def should_ack_delivery(delivered, kind="message", result_code=None):
    return bool(delivered and kind == "message" and str(result_code or "") not in ACK_NEVER_CODES)
def evaluate_ack(inp):
    kind, result_code = inp.get("kind") or "message", str(inp.get("result_code") or "")
    ack_status, ack_body = inp.get("ack_status"), inp.get("ack_body")
    ack_body = ack_body if isinstance(ack_body, dict) else {}
    base = {"deliver": False, "ack": False, "action": "fail_closed", "dedup_remember": False,
            "clear_lease": False, "release_seen": False}
    if inp.get("dedup_hit") is True:
        return {**base, "deliver": False, "ack": kind == "message", "action": "dedup_skip_ack_only", "dedup_remember": True}
    if inp.get("delivered") is not True:
        acts = {"window_unavailable": "recovery_schedule", "chat_not_found": "recovery_schedule",
                "credentials_not_ready": "wait_credentials_retry",
                "conversation_switched": "hold_fail_closed_resync", "deliver_failed": "deliver_backoff"}
        return {**base, "action": acts.get(result_code, "fail_closed"), "release_seen": True}
    if kind == "group_message":
        return {**base, "deliver": True, "ack": False, "action": "no_ack_group", "dedup_remember": True}
    if ack_status == 404:
        err = ack_body.get("error")
        drop = isinstance(err, dict) and err.get("code") == "message_not_found"
        return {**base, "deliver": True, "ack": True, "dedup_remember": True,
                "action": "ack_404_drop_pending" if drop else "ack_404_clear_lease",
                "clear_lease": not drop}
    if ack_status == 401:
        return {**base, "deliver": True, "ack": True, "action": "ack_auth_error", "dedup_remember": True}
    if (ack_status == 200 and ack_body.get("ok") is True
            and (ack_body.get("acked") is True or ack_body.get("reason") in ("duplicate", "group_no_ack"))):
        return {**base, "deliver": True, "ack": True, "action": "ack_ok", "dedup_remember": True}
    return {**base, "deliver": True, "ack": True, "action": "ack_retry_only", "dedup_remember": True}
def evaluate_host_error(inp):
    acts = {"window_unavailable": (True, "recovery_schedule"), "chat_not_found": (True, "recovery_schedule"),
            "credentials_not_ready": (True, "wait_credentials_retry"),
            "conversation_switched": (True, "hold_fail_closed_resync"),
            "deliver_failed": (True, "deliver_backoff"), "platform_unsupported": (False, "fail_closed")}
    retry, act = acts.get(str(inp.get("code") or ""), (False, "fail_closed"))
    return {"ack": False, "retryable": retry, "action": act}
def evaluate_credentials_ready(inp):
    return {"ready": bool(inp.get("has_ls") is True and inp.get("has_csrf") is True and inp.get("exe_resolvable") is True)}
def check_no_secret_leak(text, secrets=()):
    body = str(text or "")
    leaks = ["64hex"] if SECRET_64_RE.search(body) else []
    if any(isinstance(s, str) and len(s) >= 8 and s in body for s in (secrets or ())):
        leaks.append("secret")
    return leaks
def evaluate_lease_lost(inp):
    states = dict(inp.get("current_states") or {})
    reason, seat = str(inp.get("reason") or "lease_lost"), inp.get("seat") or "*"
    non_stale = [k for k, v in states.items() if v != "stale"]
    out = {"clear_lease": False, "clear_persisted": False, "seat_states": states, "need_backlog": False,
           "abort_stream": False, "probe": False, "reconnect": False, "error": f"lease_lost:{reason}"}
    if reason == "replaced":
        states.update({k: "conflict" for k in non_stale})
        return {**out, "clear_lease": True, "clear_persisted": True, "need_backlog": True, "abort_stream": True, "probe": True}
    if reason == "expired" or (reason in ("shutdown", "hidden_namespace") and seat == "*"):
        states.update({k: "pending" for k in non_stale})
        return {**out, "clear_lease": True, "clear_persisted": True, "need_backlog": True, "abort_stream": True, "reconnect": True}
    if seat in states and states[seat] != "stale":
        states[seat] = "conflict"
        return {**out, "probe": True}
    return out
def evaluate_offline(inp):
    out = {"offline_ids": [], "dedupe": True, "idempotent": True, "bounded": True}
    if inp.get("closed") is not True:
        return out
    ids = {v for k in ("known_lease_id", "inflight_lease_id") for v in [inp.get(k)]
           if isinstance(v, str) and LEASE_RE.match(v)}
    ids.update(v for v in (inp.get("inflight_lease_ids") or []) if isinstance(v, str) and LEASE_RE.match(v))
    return {**out, "offline_ids": sorted(ids)}
def _valid_v2_seat(raw):
    seat = str(raw or "")
    if not seat or any(ch.isspace() or ord(ch) < 0x20 for ch in seat) or "@" in seat or "://" in seat:
        return False, "invalid_seat"
    rest = seat
    if ":" in seat:
        inst, rest = seat.split(":", 1)
        if not INSTANCE_RE.match(inst) or ":" in rest:
            return False, "invalid_seat"
    parts = rest.split("/")
    if len(parts) < 2 or len(parts) - 1 > 8:
        return False, "invalid_seat"
    ns_parts, seat_id = parts[:-1], parts[-1]
    if sum(len(p) for p in ns_parts) + len(ns_parts) - 1 > 128:
        return False, "invalid_seat"
    if any(not NS_SEG_RE.match(seg) or seg in (".", "..") for seg in ns_parts):
        return False, "invalid_seat"
    if ns_parts[0].isdigit(): return False, "invalid_seat"
    if not SEAT_ID_RE.match(seat_id):
        return False, "invalid_seat"
    return (False, "reserved_seat") if seat_id in RESERVED_SEATS else (True, None)
def validate_wake_config(inp):
    url, token = str(inp.get("url") or ""), str(inp.get("token") or "")
    machine, seat = str(inp.get("machine") or ""), str(inp.get("seat") or "")
    try:
        parts = urlsplit(url)
    except ValueError:
        return {"ok": False, "code": "invalid_url"}
    bad_url = (parts.scheme not in ("http", "https") or not parts.netloc or parts.username is not None
               or parts.password is not None or parts.query or parts.fragment
               or any(ch.isspace() or ord(ch) < 0x20 for ch in url))
    if bad_url:
        return {"ok": False, "code": "invalid_url"}
    if not TOKEN_RE.match(token):
        return {"ok": False, "code": "invalid_token"}
    if machine and not MACHINE_RE.match(machine):
        return {"ok": False, "code": "invalid_machine"}
    ok, code = _valid_v2_seat(seat)
    return {"ok": True, "code": None} if ok else {"ok": False, "code": code}
def seat_isolation(inp):
    states, stale_list = inp.get("states") or {}, set(inp.get("stale") or [])
    stale = {k for k, v in states.items() if v == "stale"} | stale_list
    return {"eligible": sorted(k for k, v in states.items() if k not in stale and v != "conflict"),
            "conflict": sorted(k for k, v in states.items() if k not in stale and v == "conflict"),
            "stale": sorted(stale)}
def _clock_jump_out(inp):
    jump = evaluate_clock_jump(inp.get("wall_delta_ms"), inp.get("mono_delta_ms"), inp.get("threshold_ms", 5000))
    return {"jump": jump, "actions": ["need_backlog", "abort_stream", "reopen_stream"] if jump else []}
def _truncate_out(inp):
    res = truncate_utf16(str(inp.get("unit_char") or "a") * int(inp.get("count") or 0),
                         int(inp.get("limit_units") or 30000))
    return {k: v for k, v in res.items() if k != "text"}
def _wake_pointer_out(inp):
    if inp.get("mode") == "fits":
        text = str(inp.get("unit_char") or "a") * int(inp.get("count") or 0)
        return {"fits": wake_pointer_fits(text)}
    return {"pointer": should_wake_pointer(inp.get("body_units", 0), inp.get("prompt_units"))}
def _lease_response_out(inp):
    return validate_lease_response(inp, inp.get("requested_lease_id"), inp.get("local_cursor", ""))
def _lease_persist_out(inp):
    return evaluate_lease_persist(inp.get("record"), inp.get("config"),
        current_pid=inp.get("current_pid", 0), other_pid_alive=inp.get("other_pid_alive") is True,
        endpoint_changed=inp.get("endpoint_changed") is True, no_seats=inp.get("no_seats") is True)
def _http_error_out(inp):
    return classify_wake_http_error(inp.get("status"), inp.get("error"))
def _dedup_key_out(inp):
    return dedup_key(inp.get("origin_instance"), inp.get("msg_id"))
def _evaluate_lease_seat_item(inp):
    if not isinstance(inp, dict):
        return {"ok": False, "code": "invalid_lease_seat", "seat": None}
    keys = ("id", "ns", "seat_name", "space_name", "state")
    if any(k not in inp or not isinstance(inp[k], str) or not inp[k].strip() for k in keys):
        return {"ok": False, "code": "invalid_lease_seat", "seat": None}
    return {"ok": True, "code": None, "seat": {k: inp[k] for k in keys}}
def _secret_leak_out(inp):
    return {"leaks": check_no_secret_leak(inp.get("text", ""), inp.get("secrets") or [])}
_OPS = {
    "lease_response": _lease_response_out, "lease_persist": _lease_persist_out,
    "lease_renew": evaluate_lease_renew, "probe_policy": evaluate_probe_policy,
    "probe_request": evaluate_probe_request, "probe_result": evaluate_probe_result,
    "http_error": _http_error_out, "sse_frame": evaluate_sse_frame,
    "clock_jump": _clock_jump_out, "stream_stale": evaluate_stream_stale,
    "sse_idle": evaluate_sse_idle, "oversize": evaluate_oversize,
    "truncate_utf16": _truncate_out, "wake_pointer": _wake_pointer_out,
    "dedup_key": _dedup_key_out,
    "ack_policy": evaluate_ack, "credentials_ready": evaluate_credentials_ready,
    "host_error": evaluate_host_error, "secret_leak": _secret_leak_out,
    "lease_lost": evaluate_lease_lost, "offline": evaluate_offline,
    "wake_config": validate_wake_config, "seat_isolation": seat_isolation,
    "lease_seat_item": _evaluate_lease_seat_item,
}
def _dispatch(op, inp):
    fn = _OPS.get(op)
    return fn(inp) if fn else {"_unknown_op": op}
def validate_structure(data):
    if not isinstance(data, dict):
        return ["顶层必须是 JSON object"]
    fails = []
    if data.get("schema_version") != 1: fails.append("schema_version 必须为 1")
    if data.get("contract") != "wake-v2-conformance": fails.append("contract 必须为 wake-v2-conformance")
    groups = data.get("groups")
    if not isinstance(groups, list): return fails + ["groups 必须是数组"]
    ids = [g.get("group_id") for g in groups if isinstance(g, dict)]
    if tuple(ids) != V2_WAKE_GROUP_IDS: fails.append(f"group_id 必须精确覆盖 12 组且顺序固定：{ids!r}")
    seen = set()
    for idx, group in enumerate(groups):
        if not isinstance(group, dict): fails.append(f"groups[{idx}] 非对象"); continue
        gid, rule, cases = group.get("group_id"), group.get("rule"), group.get("cases")
        if not isinstance(rule, str) or len(rule.strip()) < 8: fails.append(f"{gid}: rule 缺失/过短")
        if not isinstance(cases, list) or not cases: fails.append(f"{gid}: cases 必须非空数组"); continue
        kinds = set()
        for cidx, case in enumerate(cases):
            if not isinstance(case, dict): fails.append(f"{gid}[{cidx}] 非对象"); continue
            cid = case.get("id")
            if not isinstance(cid, str) or not cid: fails.append(f"{gid}[{cidx}] 缺 id")
            elif cid in seen: fails.append(f"重复 case id：{cid}")
            else: seen.add(cid)
            kind = case.get("kind")
            if kind not in ("positive", "negative"): fails.append(f"{cid}: kind 非法 {kind!r}")
            else: kinds.add(kind)
            if case.get("op") not in OPS: fails.append(f"{cid}: op 非法 {case.get('op')!r}")
            if not isinstance(case.get("input"), dict): fails.append(f"{cid}: input 必须为对象")
            if not isinstance(case.get("expect"), dict) or not case["expect"]: fails.append(f"{cid}: expect 必须为非空对象")
        if not {"positive", "negative"} <= kinds: fails.append(f"{gid}: 必须同时含 positive 与 negative 用例")
    return fails
def run_conformance(data):
    failures = validate_structure(data)
    if failures:
        return 0, failures
    passed = 0
    for group in data["groups"]:
        for case in group["cases"]:
            actual, bad = _dispatch(case["op"], case["input"]), False
            for key, want in case["expect"].items():
                got = actual.get(key, "<missing>")
                if got != want:
                    failures.append(f"{case['id']}: {key} 期望 {want!r} 实得 {got!r}")
                    bad = True
            if not bad:
                passed += 1
    return passed, failures
if __name__ == "__main__":
    import json
    from pathlib import Path
    p = Path(__file__).resolve().parent.parent / "tests" / "conformance" / "v2" / "wake_v2_vectors.json"
    res = run_conformance(json.loads(p.read_text(encoding="utf-8")))
    print(res)
    raise SystemExit(0 if not res[1] else 1)

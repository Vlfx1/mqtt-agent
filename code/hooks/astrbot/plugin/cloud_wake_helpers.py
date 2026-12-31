"""AstrBot 云端唤醒辅助（批59 T3 / 2.1.0）：从 cloud_wake_http.py 与 cloud_wake.py 下沉。

纯 Python stdlib；由 cloud_wake_http/cloud_wake 按路径 importlib 加载，避免贴顶文件超 800 行。
包含状态/事件辅助、优雅停机、流结束处理、冲突探针与重连退避。
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import re
import importlib.util
import os
import random
import sys
import time
from urllib.parse import quote
from pathlib import Path


def _load_http():
    name = "astrbot_cloud_wake_http"
    mod = sys.modules.get(name)
    if mod is not None:
        return mod
    path = Path(__file__).resolve().parent / "cloud_wake_http.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_HTTP = None


def _http():
    global _HTTP
    if _HTTP is None:
        _HTTP = _load_http()
    return _HTTP




class _LineReader:
    def __init__(self, body, max_line=65536):
        self.body, self.max_line, self.buf = body, max_line, bytearray()
        self.oversized = b""
        self.oversized_complete = False

    async def readline(self):
        while True:
            idx = self.buf.find(b"\n")
            if idx >= 0:
                line = bytes(self.buf[:idx + 1])
                del self.buf[:idx + 1]
                if len(line) > self.max_line:
                    self.oversized = line
                    self.oversized_complete = True
                    raise _http().HttpError("line_too_large")
                return line
            if len(self.buf) > self.max_line:
                self.oversized = bytes(self.buf)
                self.oversized_complete = False
                raise _http().HttpError("line_too_large")
            chunk = await self.body.read_some()
            if not chunk:
                if self.buf:
                    line = bytes(self.buf)
                    self.buf.clear()
                    if len(line) > self.max_line:
                        self.oversized = line
                        self.oversized_complete = True
                        raise _http().HttpError("line_too_large")
                    return line
                return b""
            self.buf.extend(chunk)

    async def discard_line(self):
        """丢弃当前超限行剩余字节（含换行），防毒丸行卡死/累积内存。"""
        if self.oversized_complete:
            self.oversized = b""
            self.oversized_complete = False
            return
        self.buf.clear()
        while True:
            chunk = await self.body.read_some()
            if not chunk:
                self.oversized = b""
                return
            idx = chunk.find(b"\n")
            if idx >= 0:
                self.buf.extend(chunk[idx + 1:])
                self.oversized = b""
                return


def _clean_cached_id(value):
    if not isinstance(value, str) or not value or len(value) > 128:
        return ""
    if _http()._CTRL_RE.search(value) or any(ch.isspace() for ch in value):
        return ""
    return value


def parse_seat_items(items):
    """解析 lease/renew/ready 的 seats：兼容字符串、旧 {id,ns,state} 与新四元组。"""
    listed, updates = [], {}
    if not isinstance(items, list):
        return listed, updates
    for item in items:
        if isinstance(item, str) and item:
            listed.append(item)
            continue
        if not isinstance(item, dict):
            continue
        sid = item.get("id") if item.get("id") is not None else item.get("seat_id")
        ns = item.get("ns") if item.get("ns") is not None else item.get("space_id")
        if not isinstance(sid, str) or not sid or not isinstance(ns, str) or not ns:
            continue
        key = f"{sid}@{ns}"
        listed.append(key)
        names = {}
        seat_name = _http().clean_cached_name(item.get("seat_name"))
        space_name = _http().clean_cached_name(item.get("space_name"))
        if seat_name:
            names["seat_name"] = seat_name
        if space_name:
            names["space_name"] = space_name
        if names:
            updates[key] = names
    return listed, updates


def apply_cached_names(client, updates):
    """静默刷新内存配置缓存名并原子写回配置；不改 key、不断流、不重置状态。"""
    if not isinstance(updates, dict) or not updates or not client.config:
        return {}
    seats = client.config.get("seats")
    if not isinstance(seats, dict):
        return {}
    changed = {}
    for key, names in updates.items():
        entry = seats.get(key)
        if not isinstance(entry, dict) or not isinstance(names, dict):
            continue
        for field in ("space_name", "seat_name"):
            value = _http().clean_cached_name(names.get(field))
            if value and entry.get(field) != value:
                entry[field] = value
                changed.setdefault(key, {})[field] = value
    if not changed:
        return {}
    path = getattr(client, "config_path", None)
    if path is not None:
        try:
            _http().update_config_seat_names(path, changed)
        except Exception:  # noqa: BLE001 - 写回失败不得断流/重置状态
            client.log_line("config_cache_write_failed")
    return changed


def apply_renamed(client, data, frame_id=""):
    """处理 cursorless renamed 帧：仅刷新缓存名；调用方负责不推进游标。"""
    if frame_id is not None and str(frame_id) != "":
        return False
    if not isinstance(data, dict):
        return False
    if "event_id" in data or "kind" in data or "id" in data:
        return False
    space_id = _clean_cached_id(data.get("space_id"))
    space_name = _http().clean_cached_name(data.get("space_name"))
    if not space_id or not space_name:
        return False
    has_seat_id = "seat_id" in data and data.get("seat_id") is not None
    seat_id = _clean_cached_id(data.get("seat_id")) if has_seat_id else ""
    if has_seat_id and not seat_id:
        return False
    has_seat_name = "seat_name" in data and data.get("seat_name") is not None
    seat_name = _http().clean_cached_name(data.get("seat_name")) if has_seat_name else ""
    if has_seat_name and not seat_name:
        return False
    if not client.config:
        return False
    seats = client.config.get("seats") or {}
    updates = {}
    if seat_id:
        key = f"{seat_id}@{space_id}"
        if key in seats:
            names = {"space_name": space_name}
            if seat_name:
                names["seat_name"] = seat_name
            updates[key] = names
    else:
        for key in seats:
            if isinstance(key, str) and "@" in key and key.split("@", 1)[1] == space_id:
                updates[key] = {"space_name": space_name}
    if updates:
        apply_cached_names(client, updates)
    return True


def build_status(mode, config, state, lease, seats_state, last_error):
    cfg = config or {}
    seats = {}
    for key, entry in (cfg.get("seats") or {}).items():
        seats[key] = {"leaseState": seats_state.get(key, "pending"),
                      "strictCid": bool(entry.get("strict_cid", True)),
                      "umo": _http().mask_umo(entry.get("umo", "")),
                      "space_name": entry.get("space_name") or "",
                      "seat_name": entry.get("seat_name") or ""}
    return {
        "ok": True, "mode": mode, "configured": bool(config),
        "connected": state == "connected", "state": state,
        "url": cfg.get("url"),
        "token_id": _http().token_id(cfg.get("token")) if cfg.get("token") else None,
        "lease_id": lease.get("lease_id") if lease else None,
        "epoch": lease.get("epoch") if lease else None,
        "last_error": last_error, "seats": seats,
        "warnings": _http().url_warnings(cfg.get("url") or ""),
    }


def advance_last_event_id(current, candidate):
    if not isinstance(candidate, str) or not candidate:
        return current
    if isinstance(current, str) and current:
        try:
            cur_epoch, cur_seq = current.rsplit("-", 1)
            new_epoch, new_seq = candidate.rsplit("-", 1)
            if cur_epoch == new_epoch and int(cur_seq) >= int(new_seq):
                return current
        except (ValueError, AttributeError):
            pass
    return candidate


_WAKE_RETRYABLE = frozenset((
    "lease_forbidden", "lease_offline", "unknown_lease", "lease_conflict",
    "rate_limited", "too_many_streams", "broker_unavailable", "wake_unavailable",
))
_WAKE_NON_RETRYABLE = frozenset((
    "bad_json", "bad_version", "bad_seats", "bad_lease_id", "bad_caps", "bad_machine",
    "bad_seat", "bad_msg_id", "bad_kind", "bad_delivery", "bad_since", "bad_limit",
    "bad_cursor", "unauthorized", "forbidden_origin", "reserved_seat",
    "hidden_namespace", "seat_archived", "seat_not_in_lease", "seat_not_active",
    "unknown_seat", "not_found", "message_not_found", "method_not_allowed",
    "payload_too_large",
))


def retry_after_ms(headers=None, details=None):
    headers = headers if isinstance(headers, dict) else {}
    details = details if isinstance(details, dict) else {}
    raw = ""
    for key, value in headers.items():
        if str(key).lower() == "retry-after":
            raw = str(value or "").strip()
            break
    hdr_ms = 0
    if raw:
        try:
            hdr_ms = max(0, int(round(float(raw) * 1000)))
        except ValueError:
            hdr_ms = 0
    try:
        det_ms = max(0, int(details.get("retry_after_ms") or 0))
    except (TypeError, ValueError):
        det_ms = 0
    return min(60000, max(hdr_ms, det_ms))


def normalize_wake_error(status, raw_body, headers=None):
    """平铺/嵌套/非 JSON 错误归一化；绝不因 502 HTML/空体抛 TypeError。"""
    st = int(status or 0)
    body = raw_body if isinstance(raw_body, dict) else None
    if body is None and isinstance(raw_body, str) and raw_body.strip():
        try:
            parsed = json.loads(raw_body)
            body = parsed if isinstance(parsed, dict) else None
        except ValueError:
            body = None
    code, message, retryable, hint, details = None, "", None, "", {}
    if body and isinstance(body.get("error"), dict):
        e = body["error"]
        code = e.get("code") if isinstance(e.get("code"), str) and e.get("code") else None
        message = e.get("message") if isinstance(e.get("message"), str) else ""
        retryable = e.get("retryable") if isinstance(e.get("retryable"), bool) else None
        hint = e.get("hint") if isinstance(e.get("hint"), str) else ""
        if isinstance(e.get("details"), dict):
            details = dict(e["details"])
    elif body and isinstance(body.get("error"), str) and body.get("error"):
        code = body["error"]
        message = body.get("message") if isinstance(body.get("message"), str) else code
        hint = body.get("hint") if isinstance(body.get("hint"), str) else ""
    elif body and isinstance(body.get("code"), str) and body.get("code"):
        code = body["code"]
        message = body.get("message") if isinstance(body.get("message"), str) else ""
    if body and isinstance(body.get("seat"), str) and body.get("seat") and "seat" not in details:
        details["seat"] = body["seat"]
    if body and isinstance(body.get("retry_after_ms"), (int, float)):
        details["retry_after_ms"] = max(0, int(body["retry_after_ms"]))
    if retryable is None:
        if code in _WAKE_RETRYABLE:
            retryable = True
        elif code in _WAKE_NON_RETRYABLE:
            retryable = False
        else:
            retryable = st == 429 or st == 503 or st >= 500
    if not message:
        message = code or (f"HTTP {st}" if st else "network error")
    return {"status": st, "code": code, "message": message,
            "retryable": bool(retryable), "hint": hint,
            "retry_after_ms": retry_after_ms(headers, details),
            "details": details}


def ack_404_decision(status, raw_body=None, headers=None):
    if isinstance(status, dict) and "code" in status and "status" in status and raw_body is None:
        norm = status
    elif isinstance(raw_body, dict) and "code" in raw_body and "status" in raw_body:
        norm = raw_body
    else:
        norm = normalize_wake_error(status, raw_body, headers)
    if int(norm.get("status") or 0) != 404:
        return None
    code = norm.get("code") or ""
    if code == "message_not_found":
        return {"action": "ack_404_drop_pending", "clear_lease": False,
                "drop_pending": True, "warn": False}
    if code in ("unknown_lease", "lease_offline"):
        return {"action": "ack_404_clear_lease", "clear_lease": True,
                "drop_pending": False, "warn": False}
    return {"action": "ack_404_warn_keep_lease", "clear_lease": False,
            "drop_pending": False, "warn": True}


def dedup_key(origin_instance, msg_id, local_instance=""):
    origin = str(origin_instance or local_instance or "")
    mid = str(msg_id or "")
    if not origin or not mid or not re.fullmatch(r"[0-9a-f]{32}", mid):
        return {"valid": False, "key": ""}
    return {"valid": True, "key": f"{origin}:{mid}"}


def clock_jump(wall_delta_ms, mono_delta_ms, threshold_ms=5000):
    return abs(float(wall_delta_ms) - float(mono_delta_ms)) > float(threshold_ms)


def remember_msg(store, msg_id):
    now = time.monotonic()
    store[msg_id] = now
    if len(store) > 512:
        for old in list(store)[:len(store) - 512]:
            store.pop(old, None)
    if len(store) % 64 == 0:
        for old, ts in list(store.items()):
            if now - ts > 60.0:
                store.pop(old, None)


def recent_msg_hit(store, msg_id):
    ts = store.get(msg_id)
    if ts is None:
        return False
    if time.monotonic() - ts > 60.0:
        store.pop(msg_id, None)
        return False
    return True


def persist_lease_record(lease_path, lease_id, url, token, previous_fp):
    tid = _http().token_id(token) if token else None
    if not tid or not _http().LEASE_RE.fullmatch(lease_id or ""):
        return previous_fp
    fp = f"{lease_id}\n{url}\n{tid}\n{os.getpid()}"
    if previous_fp == fp and lease_path.is_file():
        return fp
    try:
        _http().atomic_write_json(lease_path, {
            "v": 1, "lease_id": lease_id, "url": url, "token_id": tid,
            "pid": os.getpid(),
            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        })
        return fp
    except OSError:
        return previous_fp


def build_event_payload(cfg, ev, key):
    text = ev.get("prompt") if isinstance(ev.get("prompt"), str) and ev.get("prompt") \
        else str(ev.get("body") or "")
    msg_id = str(ev.get("msg_id") or "")
    payload = {
        "request_id": hashlib.sha256(f"{key}:{msg_id}".encode("utf-8")).hexdigest()[:32],
        "umo": cfg["umo"], "text": text,
        "strict_cid": bool(cfg.get("strict_cid", True)),
        "sender_id": cfg.get("sender_id") or str(ev.get("from") or ""),
        "sender_name": "mqtt-agent",
    }
    if cfg.get("cid"):
        payload["cid"] = cfg["cid"]
    if cfg.get("group_id"):
        payload["group_id"] = cfg["group_id"]
    if cfg.get("self_id"):
        payload["self_id"] = cfg["self_id"]
    return payload


async def stop_client(client, notify_offline=True):
    if client.closed:
        return
    client.closed = True
    with contextlib.suppress(Exception):
        await client._wait_inflight()
    if notify_offline:
        with contextlib.suppress(Exception):
            await client._stop_offline_release()
    client.abort_stream()
    tasks = []
    for task in [client.main_task, client.conflict_task, client.backlog_task,
                 *client.seat_workers.values()]:
        if task is not None and not task.done():
            task.cancel()
            tasks.append(task)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    client.main_task = None
    client.conflict_task = None
    client.backlog_task = None
    client.seat_workers.clear()
    client.seat_queues.clear()
    client.state = "disabled"


def handle_stream_end(client, result):
    if not result or result.get("ended_by") == "abort":
        return
    status = result.get("status") or 0
    norm = normalize_wake_error(status, result.get("text") or result.get("body") or "",
                                result.get("headers"))
    code = norm.get("code") or ""
    if status == 401:
        client.state = "auth_error"
        client.set_error("unauthorized")
        return
    if status == 404:
        client.lease = None
        client.lease_lost = True
        client.need_backlog = True
        client.state = "reconnecting"
        client.set_error(code or "unknown_lease")
        return
    if status == 429:
        if norm.get("retry_after_ms"):
            client._retry_after_s = min(60.0, max(0.001, norm["retry_after_ms"] / 1000.0))
        client.state = "reconnecting"
        client.set_error(code or "too_many_streams")
        return
    if result.get("redirect") or 300 <= status < 400:
        client.state = "reconnecting"
        client.set_error("redirect_rejected")
        return
    client.state = "reconnecting"
    client.set_error(code if code and code != "http_error" else (result.get("error") or f"stream_http_{status}"))


# ── 批59 T3：冲突探针与重连退避（由 CloudWakeClient 方法薄委托）──
def schedule_conflict_probe(client):
    if client.closed or not client.config or client.state == "auth_error" \
            or not client.has_conflict_seats():
        return
    if client.conflict_task is not None and not client.conflict_task.done():
        return
    client.conflict_task = asyncio.create_task(conflict_loop(client))


async def conflict_loop(client):
    try:
        await asyncio.sleep(max(0.001, float(client.options.get("conflictProbeIntervalMs") or 60000) / 1000.0))
        if client.closed:
            return
        await probe_conflicts(client)
    finally:
        client.conflict_task = None
        if not client.closed and client.has_conflict_seats() and client.state != "auth_error":
            schedule_conflict_probe(client)


async def probe_conflicts(client):
    if client.closed or not client.config or client.state == "auth_error":
        return
    targets = [key for key in client.config["seats"]
               if client.seats_state.get(key) == "conflict"]
    for target in targets:
        if client.closed or client.state == "auth_error":
            break
        if client.seats_state.get(target) != "conflict":
            continue
        await probe_one_conflict(client, target)


def probe_seat_list(client, target):
    seats = {key for key in client.config["seats"]
             if client.seats_state.get(key) not in ("conflict", "stale")}
    seats.add(target)
    return sorted(seats)


async def probe_one_conflict(client, target):
    if not client.config or target not in client.config["seats"] \
            or client.seats_state.get(target) != "conflict":
        return
    seats = probe_seat_list(client, target)
    prev_id = (client.lease or {}).get("lease_id")
    prev_epoch = (client.lease or {}).get("epoch")
    res = await client.lease_request(seats, force=False)
    if client.closed:
        return
    if res.get("status") == 200 and isinstance(res.get("json"), dict) and res["json"].get("ok") is True:
        if not client.apply_lease(res, "probe"):
            client.log_line(f"conflict_probe_invalid seat={target}")
            return
        changed = prev_id != client.lease["lease_id"] or (prev_epoch and client.lease.get("epoch")
                                                          and prev_epoch != client.lease.get("epoch"))
        if changed:
            client.need_backlog = True
        if changed or client.stream_task is None or client.stream_task.done() \
                or client.state != "connected":
            client.abort_stream()
            client.open_stream()
        client.log_line(f"conflict_probe_ok seat={target} lease={client.lease['lease_id'][:8]}")
        return
    status = res.get("status")
    body = res.get("json") if isinstance(res.get("json"), dict) else {}
    norm = normalize_wake_error(status, body, res.get("headers"))
    code = norm.get("code") or ""
    if status == 401:
        client.state = "auth_error"
        client.set_error("unauthorized")
        return
    if status == 403 and code == "lease_forbidden":
        client.drop_reusable_lease(prev_id or client.reusable_lease_id)
        client.lease = None
        client.set_error("lease_forbidden")
        return
    if status == 404 and client._is_lease_offline_404(res):
        client._apply_lease_offline_404(prev_id or client.reusable_lease_id)
        client.abort_stream()
        client.state = "reconnecting"
        client.set_error("lease_offline")
        return
    if status == 404:
        client.lease = None
        client.lease_lost = True
        client.need_backlog = True
        client.set_error(code or "unknown_lease")
        return
    if status == 409:
        seat = norm.get("details", {}).get("seat") if isinstance(norm.get("details"), dict) else None
        seat = seat if isinstance(seat, str) else target
        if seat in client.config["seats"]:
            client.seats_state[seat] = "conflict"
        client.set_error("lease_conflict")
        client.log_line(f"conflict_probe_blocked seat={seat}")
        return
    client.set_error(code if code and code != "http_error" else (res.get("error") or f"lease_http_{status or 0}"))


async def sleep_reconnect(client):
    retry_after = float(getattr(client, "_retry_after_s", 0.0) or 0.0)
    if retry_after > 0:
        client._retry_after_s = 0.0
        await asyncio.sleep(min(60.0, max(0.001, retry_after)))
        return
    if client._retry_lease_immediately():
        return
    base = client._opt_s("reconnectBaseMs")
    cap = client._opt_s("reconnectMaxMs")
    attempt = min(client.reconnect_attempt, 8)
    client.reconnect_attempt += 1
    backoff = min(cap, base * (2 ** attempt))
    jitter = backoff * float(client.options.get("reconnectJitter") or 0) * random.random()
    delay = min(cap, backoff + jitter)
    if client.closed:
        return
    await asyncio.sleep(max(0.001, delay))


async def sync_backlog(client):
    """分页补拉 /backlog：首页锁定 high_water_event_id，全页成功后才推游标。"""
    if client.closed or not client.config or not client.lease or not client.lease.get("lease_id"):
        return
    limit = max(1, min(50, int(client.options.get("backlogLimit") or 50)))
    base_path = "/mcp/wake/backlog" + \
        f"?lease_id={quote(client.lease['lease_id'])}&limit={limit}"
    next_cursor = ""
    high_water = ""
    pages = 0
    seen_cursors = set()
    while True:
        pathname = base_path + (f"&cursor={quote(next_cursor)}" if next_cursor else "")
        res = await client._get(pathname)
        if client.closed:
            return
        if res.get("status") == 401:
            client.state = "auth_error"
            client.set_error("unauthorized")
            return
        if res.get("status") != 200 or not isinstance(res.get("json"), dict) \
                or res["json"].get("ok") is not True:
            client.need_backlog = True
            client.set_error(f"backlog_http_{res.get('status') or 0}")
            client._kick_backlog()
            return
        j = res["json"]
        if pages == 0:
            if isinstance(j.get("epoch"), str) and client.lease:
                client.lease["epoch"] = j["epoch"]
            high_water = j.get("high_water_event_id") if isinstance(
                j.get("high_water_event_id"), str) and j.get("high_water_event_id") \
                else (j.get("last_event_id") if isinstance(j.get("last_event_id"), str) else "")
        items = j.get("items") if isinstance(j.get("items"), list) else []
        for item in items:
            if isinstance(item, dict):
                if client._on_wake_event(item, item.get("kind") or "message",
                                          from_backlog=True) is False:
                    client.need_backlog = True
                    client._kick_backlog()
                    return
        pages += 1
        has_more = j.get("has_more") is True
        if not has_more:
            break
        nxt = j.get("next_cursor")
        if not isinstance(nxt, str) or not nxt or nxt == next_cursor or nxt in seen_cursors:
            client.need_backlog = True
            client.set_error("backlog_bad_cursor")
            client._kick_backlog()
            return
        seen_cursors.add(nxt)
        next_cursor = nxt
        continue
    client.need_backlog = False
    if high_water and client.lease:
        client.lease["last_event_id"] = advance_last_event_id(
            client.lease.get("last_event_id"), high_water)

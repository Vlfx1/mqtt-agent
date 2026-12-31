"""webui 消息面：on_message/ack/confirm/send/seat/stats（Gateway DeliveryMixin）。"""
from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from urllib.parse import unquote_to_bytes

from common_config import machine_id, now_iso
from common_proto import build_message, dumps, inbox_topic
from common_config import _validate_agent_id, _validate_namespace
from v2_addressing import (MSG_ID_RE, ROOM_RE, SEAT_ID_RE,
                           validate_instance_id as _v2_validate_instance,
                           validate_ns as _v2_validate_ns)
from bus_receiver import publish_reply
from bus_ops import classify_peer_liveness
# 批63 T1：IN-08 显式 kind/ack_for 判据（kind 缺失回落 1.x 兼容）与 mcp_outbox 三元组入站核销
from msg_semantics import (confirmed_ids_for_payload, is_self_sender,
                           replied_ids_for_payload, v2_confirm_sender_matches)
from common_proto import PersistError
from webui_auth import log
from webui_pool import (GATEWAY_ID, HUMAN_ID, _same_ns)
from webui_seat_view import (_seat_is_live, seat_view as _seat_view,
                             _seat_on as _seat_on_fn, ns_stats as _ns_stats,
                             archive_stale_seats as _archive_stale_seats,
                             message_name_fields as _msg_name_fields)
import webui_topic_helpers as _topic_helpers
from webui_topic_helpers import cfg_for, local_instance_of


# 批26 R-3（T3）：群聊协议单一真源（T1 已合流，垫片清零）。
from common_proto import (build_group_message as _build_group_message,
                          extract_mentions as _extract_mentions,
                          group_topic_ns as _group_topic_ns,
                          validate_room as _validate_room)


def in_backup_window(now: float | None = None) -> bool:
    """批 60 T2：每日 03:00–03:20 本地备份窗（主循环此时避让 prune）。"""
    from datetime import datetime
    t = datetime.fromtimestamp(time.time() if now is None else now)
    return t.hour == 3 and t.minute < 20


_EVENT_KINDS = frozenset({"send", "receive", "ack", "pending_timeout",
                          "reconcile", "online", "offline", "sample", "admin",
                          "space_create", "space_revive", "space_hide",
                          "space_purge", "space_rename", "seat_rename",
                          "card_delete", "group_send",
                          "seat_archived", "seat_archive", "seat_restore",
                          "seat_archive_delete"})


@dataclass(frozen=True)
class TargetResolution:
    """发信目标解析结果：error 为空即可投递，否则由 send() 映射 HTTP 错误。"""
    ns: str | None
    target_id: str
    error: str | None = None
    detail: str | None = None
    candidates: tuple[str, ...] = ()


def _split_v2_topic_immutable(topic):
    """严格 v2 6 段解析（兼容历史大写 Space 名）；非法返 (None, None)。"""
    if (not isinstance(topic, str) or not topic
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in topic)
            or "+" in topic or "#" in topic):
        return None, None
    segs = topic.split("/")
    if len(segs) != 6 or segs[0] != "v2":
        return None, None
    if any(not s or s in (".", "..") for s in segs):
        return None, None
    enc = segs[2]
    if re.search(r"%(?![0-9A-F]{2})", enc):
        return None, None
    try:
        _v2_validate_instance(segs[1])
        ns = unquote_to_bytes(enc).decode("utf-8")
        if ns.replace("/", "%2F") != enc:
            return None, None
        _v2_validate_ns(ns.lower())
    except Exception:
        return None, None
    a, b, c = segs[3], segs[4], segs[5]
    seat_ok = bool(SEAT_ID_RE.fullmatch(b)) and b not in ("all", "self")
    ok = ((a == "agents" and c in ("card", "status") and seat_ok)
          or (a == "tasks" and c in ("inbox", "results") and seat_ok)
          or (a == "tasks" and c == "result" and bool(MSG_ID_RE.fullmatch(b)))
          or (a == "groups" and c == "messages" and bool(ROOM_RE.fullmatch(b))))
    return (ns, "/".join(segs[3:])) if ok else (None, None)


def _map_lookup_target(owner, raw: str, view_ns: str):
    """名称/名称@Space名 → 不可变 (space_id, seat_id)；无可解析返回 None。"""
    arc = getattr(owner, "archive", None)
    if arc is None:
        return None
    try:
        has = getattr(arc, "has_name_map_tables", None)
        if not (callable(has) and has()):
            return None
        raw = str(raw or "").strip()
        if not raw or raw.startswith("@"):
            return None
        if "@" in raw:
            seat_ref, space_ref = raw.split("@", 1)
            if not seat_ref or not space_ref:
                return None
            sp = arc.resolve_space(space_ref, prefer_id=True)
            if not isinstance(sp, dict):
                return None
            sid = str(sp.get("space_id") or "")
            st = arc.resolve_seat_in_space(sid, seat_ref, prefer_id=True)
            if not isinstance(st, dict):
                return None
            return sid, str(st.get("seat_id") or "")
        sp = arc.resolve_space(str(view_ns or ""), prefer_id=True)
        if isinstance(sp, dict):
            sid = str(sp.get("space_id") or "")
            st = arc.resolve_seat_in_space(sid, raw, prefer_id=True)
            if isinstance(st, dict):
                return sid, str(st.get("seat_id") or "")
        hits = []
        lister = getattr(arc, "list_spaces", None)
        for row in (lister() if callable(lister) else []) or []:
            sid = str(row.get("space_id") or "") if isinstance(row, dict) else ""
            if not sid or sid == str((sp or {}).get("space_id") or ""):
                continue
            st = arc.resolve_seat_in_space(sid, raw, prefer_id=True)
            if isinstance(st, dict):
                hits.append((sid, str(st.get("seat_id") or "")))
        return hits[0] if len(hits) == 1 else None
    except Exception:
        return None


def _parse_explicit_target(to: str) -> tuple[str, str] | None:
    """`id@namespace` 首 `@` 切分（D-16 不变量；id 词表无 `@`，ns 允许 `@`/`/`）。"""
    if "@" not in to:
        return None
    target_id, target_ns = to.split("@", 1)
    if not target_id:
        raise ValueError("id 不能为空（格式 id@namespace）")
    if not target_ns:
        raise ValueError("namespace 不能为空（格式 id@namespace）")
    return (_validate_agent_id(target_id), _v2_validate_ns(_validate_namespace(target_ns)))


def _archive_lookup(owner, mid, *, origin_hint="") -> dict | None:
    """按 msg_id 查归档并优先用 origin_instance 消歧；旧 fake 无 kw 时退回裸查。"""
    arc = getattr(owner, "archive", None)
    getter = getattr(arc, "get_message", None)
    if not callable(getter) or not mid:
        return None
    local = local_instance_of(owner)
    candidates = list(dict.fromkeys(c for c in (
        str(origin_hint or ""), local,
        str(getattr(arc, "instance_id", None) or "")) if c))
    supports_kw = True
    for cand in candidates:
        try:
            row = getter(str(mid), origin_instance=cand)
        except TypeError:
            supports_kw = False
            break
        except Exception:                   # noqa: BLE001 — 查询失败回落调用方缺省
            return None
        if isinstance(row, dict):
            return row
    if not supports_kw:
        try:
            row = getter(str(mid))
        except Exception:                   # noqa: BLE001
            return None
        return row if isinstance(row, dict) else None
    return None

def _sse_event_meta(owner, *, payload=None, row=None, mid=None,
                    origin_instance=None) -> dict:
    """SSE 事件统一附 `(instance_id, origin_instance)`；支持任意 fake/宿主对象。"""
    local = local_instance_of(owner)
    origin = str(origin_instance or "")
    if not origin and isinstance(row, dict):
        origin = str(row.get("origin_instance") or "")
    if not origin and isinstance(payload, dict):
        origin = str(payload.get("origin_instance") or "")
    if not origin and mid:
        got = _archive_lookup(owner, str(mid))
        origin = str(got.get("origin_instance") or "") if isinstance(got, dict) else ""
    return {"instance_id": local, "origin_instance": origin or local}


class DeliveryMixin:
    """批12 R-5b 拆分；方法只搬不改。"""
    def _split_topic(self, topic: str) -> tuple[str | None, str | None]:
        """严格 v2 6 段业务主题解析，返回 (ns, 资源后缀)。"""
        fn = getattr(_topic_helpers, "split_v2_topic_immutable", None)
        if callable(fn):
            try:
                res = fn(topic)
                return res if isinstance(res, tuple) and len(res) == 2 else (None, None)
            except Exception:
                return None, None
        return _split_v2_topic_immutable(topic)
    def _sse_meta(self, *, payload=None, row=None, mid=None, origin_instance=None) -> dict:
        """SSE 事件统一附 `(instance_id, origin_instance)`（不写进群行本身）。"""
        return _sse_event_meta(self, payload=payload, row=row, mid=mid, origin_instance=origin_instance)
    def _maybe_ack_inbox(self, client, ns: str, raw, payload: dict,
                         direction: str) -> None:
        """网关收信自动 ack（仅 to==GATEWAY_ID、非自发、非 ack 环；先落盘再回执）。"""
        if direction != "inbox":
            return
        if payload.get("to") != GATEWAY_ID:
            return
        if payload.get("from") == GATEWAY_ID:
            return
        mid = payload.get("id")
        if not isinstance(mid, str) or not mid.strip():
            return
        body = str(payload.get("body") or "")
        if payload.get("kind") == "ack" or body.startswith("ack:"):
            return
        member = self.pool.get(ns)
        if member is None:
            return
        try:
            publish_reply(client, member.agent_cfg, raw, payload,
                          f"ack:{mid}")
        except Exception as exc:  # noqa: BLE001 — 回执失败不阻塞收信
            log(f"自动回执失败（msg_id={mid}）：{type(exc).__name__}")
    def _on_message(self, client, userdata, m):
        try:
            self._on_message_inner(client, userdata, m)
        except PersistError:
            raise
        except Exception as exc:  # noqa: BLE001 — 单条坏消息不终止收件线程
            log(f"webui on_message 异常（topic={getattr(m, 'topic', '?')}）："
                f"{type(exc).__name__}")
    def _on_message_inner(self, client, userdata, m):
        ns, rest = self._split_topic(m.topic)
        if ns is None or not rest:
            return
        parts = rest.split("/")
        if len(parts) < 3 or parts[0] not in ("tasks", "agents", "groups"):
            return
        # 空 payload=retained 清除：仅记 offline 事件，不伪造 status upsert。
        if not m.payload:
            if parts[0] == "agents" and parts[2] == "status":
                if self._seat_on(ns, parts[1]):
                    self._log_event("offline", ns, {"id": parts[1],
                                                    "via": "retained-clear"})
            return
        try:
            payload = json.loads(m.payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return
        if not isinstance(payload, dict):
            return
        self.last_update = now_iso()     # V8：任何归档活动都刷新「最后更新」
        if parts[0] == "groups":
            # 群聊观测：幂等落 archive.group_messages + 独立 SSE group_message。
            if len(parts) == 3 and parts[2] == "messages":
                try:
                    room = _validate_room(parts[1])
                except ValueError:
                    return
                is_new, row = self.archive.add_group_message(
                    payload, ns=ns, room=room)
                if is_new is not False:
                    self._settle_mcp_outbox_inbound(payload)
                if is_new and row is not None:
                    self.hub.publish("group_message",
                                     {**_sse_event_meta(self, payload=payload, row=row),
                                      "ns": ns, "room": room, "msg": row})
                    self._settle_group_reply(payload)
                    wake = getattr(self, "wake", None)
                    if wake is not None:
                        wake.on_group_message(ns, room, payload, row)
            return
        if parts[0] == "agents" and parts[2] in ("card", "status"):
            # tombstone 屏蔽旧 retained；已归档席仅 fresh online status 可自动复活。
            suppress = getattr(self, "_seat_suppress_blocks", None)
            if callable(suppress) and suppress(ns, parts[1], parts[2], payload):
                return
            is_arch = getattr(self.archive, "is_seat_archived", None)
            if callable(is_arch) and is_arch(ns, parts[1]):
                if parts[2] != "status" or payload.get("status") != "online":
                    return
                cls = classify_peer_liveness(
                    payload, cfg_for(self, ns),
                    card=self.archive.get_seat(ns, parts[1], "card"),
                    local_mid=machine_id(), local_pid_ns=self._local_pid_ns)
                if not (cls.get("online") and not cls.get("ghost")
                        and cls.get("liveness") == "fresh"):
                    return
            prev_on = self._seat_on(ns, parts[1]) if parts[2] == "status" else None
            self.archive.upsert_seat(ns, parts[1], parts[2],
                                     json.dumps(payload, ensure_ascii=False))
            if parts[2] == "card" and hasattr(self.archive, "ensure_seat_if_absent"):
                lock = getattr(self, "_hidden_lock", None)
                blocked = True
                try:
                    if lock is None:
                        blocked = (ns in (getattr(self, "_hidden_ns", set()) or ())
                                   or ns in (getattr(self, "_purged_ns", set()) or ()))
                    else:
                        with lock:
                            blocked = (ns in getattr(self, "_hidden_ns", set())
                                       or ns in getattr(self, "_purged_ns", set()))
                except Exception:
                    blocked = True
                if not blocked:
                    try:
                        if self.archive.has_name_map_tables():
                            if self.archive.ensure_seat_if_absent(ns, parts[1]):
                                self._sample_needed = True
                    except Exception: pass
            v = self.seat_view(ns, parts[1])
            if parts[2] == "status":
                now_on = bool(v.get("online") and not v.get("ghost"))
                if now_on and not prev_on:
                    self._log_event("online", ns, {"id": parts[1], "holder": v.get("holder")})
                elif prev_on and not now_on:
                    self._log_event("offline", ns, {"id": parts[1], "holder": v.get("holder")})
                wake = getattr(self, "wake", None)
                if wake is not None:
                    wake.on_status(ns, parts[1], payload)
            self.hub.publish("seat", {
                "ns": ns, "space_id": ns, "space": v.get("space", ns),
                "id": parts[1], "name": v.get("name", parts[1]),
                "kind": v.get("kind", "ai"), "residual": v.get("residual", False),
                "record": parts[2], "liveness": v.get("liveness"),
                "status": v.get("status"), "heartbeat_age_s": v.get("heartbeat_age_s"),
                "holder": v.get("holder"), "machine": v.get("machine"),
                "machine_local": v.get("machine_local"), "ghost": v.get("ghost", False),
                "broadcast": bool(v.get("broadcast", False)), "card": v.get("card")})
            return
        if parts[0] != "tasks":
            return
        kind = parts[2]
        if kind == "inbox":
            # 收件分流：from==webui-gateway→send；to==human-user→只读镜像。
            direction = "send" if payload.get("from") == GATEWAY_ID else "inbox"
            store_id = GATEWAY_ID
            new = self.archive.add_message(payload, ns=ns, topic=m.topic,
                                           direction=direction,
                                           from_ns=payload.get("from_ns"))
            if new is not False:
                self._settle_mcp_outbox_inbound(payload)
            # 批10 T3：先落盘再回执（D-11/P-3），边界见 _maybe_ack_inbox。
            self._maybe_ack_inbox(client, ns, m, payload, direction)
            wake = getattr(self, "wake", None)
            if wake is not None:
                wake.on_inbox_message(ns, parts[1], payload, m, new)
            to_id = payload.get("to")
            if to_id == store_id and ns in self.pool:
                self.pool[ns].store.add(payload, via="inbox")
                ids = confirmed_ids_for_payload(payload)
                if ids:
                    # inbox 真实业务回信写两阶段状态（state=replied）。
                    self._confirm(ns, ids, "replied",
                                  replied_ids=replied_ids_for_payload(payload),
                                  reply_msg_id=str(payload.get("id") or ""),
                                  payload=payload)
            # to_id == HUMAN_ID：镜像路只落 archive，不写网关池 store。
            if new and direction == "inbox":
                self._log_event("receive", ns,
                                {"from": payload.get("from"),
                                 "to": payload.get("to"),
                                 "msg_id": payload.get("id")})
            if new:
                self.hub.publish("message", {**_sse_event_meta(self, payload=payload),
                                             "ns": ns,
                                             "msg": self._msg_view(ns, payload,
                                                                    direction,
                                                                    m.topic)})
        elif kind in ("results", "result"):
            direction = "result" if kind == "results" else "sync-result"
            # ack 行落被回执信所在 ns（reply_to 精确反查原信行）。
            archive_ns = ns
            ack_body = str(payload.get("body") or "")
            if payload.get("kind") == "ack" or (not payload.get("kind") and ack_body.startswith("ack:")):
                target = payload.get("reply_to")
                if isinstance(target, str) and target.strip():
                    row = self.archive.get_message(target.strip())
                    if row and row.get("ns"):
                        archive_ns = row["ns"]
            new = self.archive.add_message(payload, ns=archive_ns,
                                           topic=m.topic, direction=direction)
            if new is not False:
                self._settle_mcp_outbox_inbound(payload)
            ids = confirmed_ids_for_payload(payload)
            if ids:
                # 核销统一用 public 池（见 _confirm）
                self._confirm(ns, ids, "delivered", payload=payload)
            if new:
                self.hub.publish("message", {**_sse_event_meta(self, payload=payload),
                                             "ns": archive_ns,
                                             "msg": self._msg_view(archive_ns,
                                                                    payload,
                                                                    direction,
                                                                    m.topic)})
    def _msg_view(self, ns: str, payload: dict, via: str, topic: str) -> dict:
        """契约增补 7：SSE message 的 msg 对象用 msg_id 键名 + 补 via/received_at。"""
        origin = str(payload.get("origin_instance")
                     or getattr(self, "instance_id", None) or local_instance_of(self))
        out = {"msg_id": payload.get("id"), "ns": ns, "topic": topic,
               "via": via, "from": payload.get("from"), "to": payload.get("to"),
               "body": payload.get("body"), "reply_to": payload.get("reply_to"),
               "ts": payload.get("ts"), "received_at": now_iso(),
               "from_ns": payload.get("from_ns"),
               "origin_instance": origin}
        return _msg_name_fields(self, ns, out)
    def _log_event(self, kind: str, ns: str | None, detail: dict) -> None:
        """events 落库 + SSE log 推送（契约增补 8：log 是必需流不是可选）。"""
        eid = self.archive.add_event(kind, ns, detail)
        self.hub.publish("log", {"id": eid, "kind": kind, "ns": ns,
                                 "at": now_iso(), "detail": detail})
    def _pending_info(self, mid: str) -> tuple[str, str, dict | None]:
        row = _archive_lookup(self, str(mid))
        return (str((row or {}).get("ns") or self.public_ns),
                str((row or {}).get("origin_instance")
                    or getattr(self, "instance_id", None) or local_instance_of(self)),
                row)
    def _pending_ns(self, mid: str) -> str:
        return self._pending_info(mid)[0]
    def _confirm(self, _ns: str, ids: list[str], state: str,
                 *, replied_ids: list[str] | None = None,
                 reply_msg_id: str | None = None,
                 payload: dict | None = None) -> None:
        # 跨 ns 回执落在目标 ns 的 results 主题；pending 账在 public 池库
        # ⇒ 统一用 public 池确认（否则面板 send 的 pending 永悬）。
        m = self.pool.get(self.public_ns)
        out_ns = self.public_ns
        if not m:
            return
        local_inst = local_instance_of(self)
        info_cache: dict[str, tuple[str, str, dict | None]] = {}
        use_lookup = getattr(getattr(self, "_pending_ns", None), "__func__", None) is DeliveryMixin._pending_ns
        def _info(mid):
            key = str(mid)
            if key not in info_cache:
                if use_lookup:
                    info_cache[key] = self._pending_info(key)
                else:
                    info_cache[key] = (self._pending_ns(key), local_inst, None)
            return info_cache[key]
        if isinstance(payload, dict) and (payload.get("kind") or payload.get("origin_instance")):
            want = list(dict.fromkeys(list(ids or []) + [r for r in (replied_ids or [])]))
            with m.store._lock:
                rec_map = ({str(r[0]): str(r[1] or "") for r in m.store.db.execute(
                    "SELECT msg_id, recipient FROM pending_outbox WHERE msg_id IN ("
                    + ",".join("?" * len(want)) + ")", tuple(want)).fetchall()} if want else {})

            def _ok(mid):
                rec = rec_map.get(str(mid), "")
                return v2_confirm_sender_matches(
                    payload, recipient=rec, target_ns=_info(str(mid))[0],
                    local_instance=local_inst)
            ids = [x for x in (ids or []) if _ok(x)]
            replied_ids = ([x for x in replied_ids if _ok(x)]
                           if replied_ids is not None else None)
        n = m.store.confirm_pending(ids)
        # 业务回票两阶段写口（仅 inbox 支传 replied_ids）。
        if replied_ids:
            m.store.mark_replied([(rid, reply_msg_id or "")
                                  for rid in replied_ids])
        if n or replied_ids:
            pairs = [(mid, _info(mid)[0], _info(mid)[1]) for mid in ids]
            grouped: dict[str, list[str]] = {}
            for mid, gns, _orig in pairs:
                grouped.setdefault(gns, []).append(mid)
            if not grouped:
                grouped[out_ns] = []
            for gns, gids in grouped.items():
                self._log_event("ack", gns, {"ids": gids, "state": state})
            for mid, gns, orig in pairs:
                self.hub.publish("pending", {
                    **_sse_event_meta(self, mid=mid, origin_instance=orig),
                    "ns": gns, "msg_id": mid, "state": state})
    def _resolve_target_ns(self, view_ns: str, to: str,
                           reply_to: str | None) -> TargetResolution:
        """面板发信目标 ns 解析：reply_to 优先 → 显式/名称映射 → 裸 id 唯一猜步。"""
        if reply_to:
            row = self.archive.get_message(reply_to)
            if row:
                # reply 分支的 to 也必须过 id 词表，防复合串拼出非法 topic；跨实例绝不走本地表。
                orig_ns = row.get("from_ns") or row.get("ns") or view_ns
                row_orig = row.get("origin_instance")
                local_inst = str(getattr(self, "instance_id", None) or "local")
                is_local = (not row_orig) or row_orig in ("local", local_inst)
                if to:
                    mapped_to = _map_lookup_target(self, to, orig_ns) if is_local else None
                    if mapped_to is not None:
                        to = mapped_to[1]
                    else:
                        try:
                            _validate_agent_id(to)
                        except ValueError as exc:
                            return TargetResolution(None, to, "bad-format",
                                                    str(exc))
                return TargetResolution(row.get("from_ns") or row.get("ns"),
                                        to or row.get("from") or "")
        to_raw = str(to or "")
        if not to_raw:
            return TargetResolution(None, "", "bad-format", "收件人不能为空")
        mapped = _map_lookup_target(self, to_raw, view_ns)
        parse_raw = f"{mapped[1]}@{mapped[0]}" if mapped else to_raw
        try:
            explicit = _parse_explicit_target(parse_raw)
            target_id = (_validate_agent_id(to_raw)
                         if explicit is None else explicit[0])
        except ValueError as exc:
            return TargetResolution(None, to_raw, "bad-format", str(exc))
        if explicit is not None:
            target_ns = explicit[1]
            if self.archive.get_seat(target_ns, target_id, "card") is None:
                # 已知边界与下方裸 id 搜索域同源：_known_ns | pool。
                if target_ns not in (self._known_ns | set(self.pool)):
                    return TargetResolution(None, target_id, "ns-unknown",
                                            None, (target_ns,))
                return TargetResolution(None, target_id, "no-card",
                                        None, (target_ns,))
            return TargetResolution(target_ns, target_id)
        if self.archive.get_seat(view_ns, target_id, "card") is not None:
            return TargetResolution(view_ns, target_id)
        matches = sorted(n for n in (self._known_ns | set(self.pool))
                         if self.archive.get_seat(n, target_id, "card") is not None)
        if len(matches) == 1:
            return TargetResolution(matches[0], target_id)
        if len(matches) > 1:
            return TargetResolution(None, target_id, "ambiguous",
                                    None, tuple(matches))
        return TargetResolution(None, target_id, "no-card")

    def send(self, ns: str, to: str, body: str,
             reply_to: str | None, *, wake: bool = True,
             track: bool = True) -> tuple[int, dict]:
        if self.public_ns not in self.pool:
            return 404, {"error": "ns-not-in-pool", "ns": self.public_ns}
        if not to or not str(body or "").strip():
            return 400, {"error": "to/body required"}
        if not self.connected.is_set():
            return 409, {"error": "broker-disconnected"}
        res = self._resolve_target_ns(ns or self.public_ns, to, reply_to)
        if res.error == "bad-format":
            return 400, {"error": "bad-format", "to": to,
                         "detail": res.detail or "收件人格式不合法"}
        if res.error == "ambiguous":
            return 409, {"error": "ambiguous", "to": res.target_id,
                         "candidates": list(res.candidates),
                         "detail": "该 id 在多个 Space 存在，请用 id@namespace 指定"}
        # ns-unknown 属 409 家族，必须在 no-card 兜底之前判。
        if res.error == "ns-unknown":
            return 409, {"error": "ns-unknown", "to": res.target_id,
                         "ns": res.candidates[0] if res.candidates else "",
                         "detail": "namespace not found or not yet synced"}
        target_ns, target_id = res.ns, res.target_id
        if target_ns is None:
            no_card_ns = res.candidates[0] if res.candidates else (ns or "")
            return 409, {"error": "no-card", "to": res.target_id,
                         "ns": no_card_ns}
        if self.archive.get_seat(target_ns, target_id, "card") is None:
            return 409, {"error": "no-card", "to": target_id, "ns": target_ns}
        m = self.pool[self.public_ns]
        msg = build_message(m.agent_cfg, target_id, body, reply_to=reply_to)
        # 只落非默认键，默认信封逐字节不变。
        if wake is False:
            msg["wake"] = False
        if track is False:
            msg["track"] = False
        target_cfg = cfg_for(self, target_ns)
        topic = inbox_topic(target_cfg, target_id)
        try:
            info = self._client.publish(topic, dumps(msg), qos=1)
            info.wait_for_publish(timeout=5)
        except Exception:
            return 500, {"error": "publish-failed"}
        try:
            # track=False ⇒ 台账 kind='fyi'（免催办）。
            m.store.record_pending(msg["id"], target_id, body,
                                   kind="fyi" if track is False else "notice")
        except Exception as exc:
            # 信已发出、记账失败 ⇒ 明确报 500。
            log(f"record_pending 失败（信已发 msg_id={msg['id']}）：{type(exc).__name__}")
            return 500, {"error": "pending-record-failed",
                         "msg_id": msg["id"]}
        # 批9：显式落库 ns=**目标 topic ns**（与回声回调同 ns，PK 去重幂等）。
        self.archive.add_message(msg, ns=target_ns, topic=topic,
                                 direction="send", from_ns=msg.get("from_ns"))
        self._log_event("send", target_ns, {"to": target_id,
                                           "msg_id": msg["id"],
                                           "from": msg["from"]})
        self.hub.publish("message", {**_sse_event_meta(self, payload=msg),
                                     "ns": target_ns,
                                     "msg": self._msg_view(target_ns, msg, "send",
                                                           topic)})
        self.hub.publish("pending", {**_sse_event_meta(self, payload=msg),
                                     "ns": target_ns, "msg_id": msg["id"],
                                     "state": "sent"})
        return 200, {"msg_id": msg["id"], "ns": target_ns}

    # ---------------------------------------------------------------- 群聊（批26 R-3/T3）
    def send_group(self, ns: str, body: str, *, room: str = "default",
                   mentions=None, reply_to: str | None = None,
                   wake: bool = True, track: bool = False) -> tuple[int, dict]:
        """面板进群发言：固定 `webui-gateway@public`，QoS1 + retain=False。

        安全/隔离红线：
          · 只发往白名单 ns（`_known_ns | pool`），非法 ns/room/空正文 400；
          · 绝不写 `pending_outbox`、绝不进私信 archive/池库；
          · 本地先落 `archive.group_messages` 并推独立 SSE `group_message`，
            broker 回环由 `INSERT OR IGNORE` 去重（不重复 SSE）。
        """
        if self.public_ns not in self.pool:
            return 404, {"error": "ns-not-in-pool", "ns": self.public_ns}
        if not str(body or "").strip():
            return 400, {"error": "empty-body"}
        if not self.connected.is_set():
            return 409, {"error": "broker-disconnected"}
        ns = str(ns or "")
        if ns not in (self._known_ns | set(self.pool)):
            return 400, {"error": "ns-unknown", "ns": ns}
        # 畸形 retained ns 合法化失败 ⇒ fail-closed 400，零 publish。
        try:
            ns = _validate_namespace(ns)
        except ValueError:
            return 400, {"error": "bad-namespace", "ns": ns}
        try:
            room = _validate_room(room)
        except ValueError:
            return 400, {"error": "bad-room", "room": str(room)}
        extra = [str(x) for x in (mentions or []) if isinstance(x, str)]
        try:
            mentions_out, mention_all, _trunc = _extract_mentions(
                body, extra=extra)
        except ValueError:
            return 400, {"error": "bad-mention", "detail": "非法 @ 提及"}
        # 静默群发强制清空 @，防旧收端仍被唤醒。
        if wake is False:
            mentions_out, mention_all = [], False
        m = self.pool[self.public_ns]
        msg = _build_group_message(m.agent_cfg, room, body, reply_to=reply_to,
                                   mentions=mentions_out,
                                   mention_all=mention_all,
                                   from_ns=self.public_ns)
        if wake is False:
            msg["wake"] = False
        if track is True:
            msg["track"] = True
        topic = _group_topic_ns(
            ns, room, instance_id=getattr(self, "instance_id", None) or None)
        try:
            info = self._client.publish(topic, dumps(msg), qos=1, retain=False)
            info.wait_for_publish(timeout=5)
        except Exception:
            return 500, {"error": "publish-failed"}
        is_new, row = self.archive.add_group_message(msg, ns=ns, room=room)
        if is_new and row is not None:
            self.hub.publish("group_message",
                             {**_sse_event_meta(self, payload=msg, row=row),
                              "ns": ns, "room": room, "msg": row})
            self._log_event("group_send", ns, {"room": room,
                                               "msg_id": msg["id"],
                                               "from": msg["from"]})
        if track is True:
            try:
                m.store.record_pending(msg["id"], f"group:{room}", body,
                                       kind="notice")
            except Exception as exc:        # noqa: BLE001 — 记账失败不挡已发布事实
                log(f"群聊 track 记账失败（已发布 msg_id={msg['id']}）：{type(exc).__name__}")
        return 200, {"ok": True, "msg_id": msg["id"], "ns": ns, "room": room,
                     "mentions": mentions_out, "mention_all": mention_all}

    def _settle_group_reply(self, payload: dict) -> None:
        """群聊 track 回票本地核销：只写池库 replied_at，只核销 group: 账。"""
        try:
            reply_to = payload.get("reply_to")
            if not reply_to or not isinstance(reply_to, str):
                return
            sender = str(payload.get("from") or "")
            from_ns = str(payload.get("from_ns") or "")
            v2_explicit = bool(payload.get("kind")) or bool(payload.get("origin_instance"))
            if v2_explicit:
                # IN-08 v2 路径：显式 ack/notice 不写群回票；缺 from_ns 不按伪自发核销
                if payload.get("kind") in ("ack", "notice") or not from_ns or not sender:
                    return
                if is_self_sender(payload, self_id=GATEWAY_ID, self_ns=self.public_ns,
                                  self_instance=getattr(self, "instance_id", None)):
                    return
            elif sender == GATEWAY_ID and (not from_ns or from_ns == self.public_ns):
                return                      # 旧 1.x 路径兼容（kind 缺失才保留旧默认）
            with self._pool_lock:
                m = self.pool.get(self.public_ns)
            if m is None:
                return
            row = m.store.pending_row(reply_to)
            if row is None or not str(row[0]).startswith("group:"):
                return                      # 4d：私信账/无账绝不核销
            m.store.mark_replied([(reply_to, str(payload.get("id") or ""))])
        except Exception as exc:            # noqa: BLE001 — 核销失败绝不弄死收信链
            log(f"群聊 reply_to 核销失败（不影响落库/SSE）：{type(exc).__name__}")

    def _settle_mcp_outbox_inbound(self, payload: dict) -> None:
        """`mcp_outbox` 入站三元组核销挂点（storage 层严格验三元组；兼容无此方法的测试桩）。"""
        arc = getattr(self, "archive", None)
        fn = getattr(arc, "mcp_outbox_settle_inbound", None) if arc is not None else None
        if not callable(fn):
            return
        try:
            fn(payload)
        except Exception as exc:            # noqa: BLE001 — 台账核销失败不阻断收信主链
            log(f"mcp_outbox 入站核销失败（不影响收信）：{type(exc).__name__}")

    def mark_ns_read(self, ns: str) -> tuple[int, dict]:
        """浏览即读：gateway 池库标读；非 public 视图只做镜像独立标读。"""
        with self._pool_lock:
            m = self.pool.get(self.public_ns)
        if m is None:
            return 404, {"error": "ns-not-in-pool", "ns": self.public_ns}
        # 子代理 P2：非 public 视图的「浏览即读」不得清 public gateway 未读。
        if not _same_ns(ns, self.public_ns):
            return 200, {"marked": 0, "mirror_marked": 0}
        marked = m.store.mark_all_read()
        mirror_marked = self.archive.mark_mirror_read(ns)
        marked_at = now_iso()
        self.hub.publish("read", {"ns": ns, "marked_at": marked_at})
        return 200, {"marked": marked, "mirror_marked": mirror_marked}
    def _residual_seat(self, ns: str, seat_id: str) -> bool:
        """residual 墓碑判据单点：非 public 的旧 gateway 残留行。"""
        return seat_id == GATEWAY_ID and ns != self.public_ns

    def sample(self) -> None:
        """按周期写席位快照（空 Space 跳过写入，经 resolve_space 归一）。"""
        from webui_archive_clean import sample_spaces
        sample_spaces(self, is_live=_seat_is_live)
    def prune_daily(self) -> tuple[int, int, int]:
        """每日定时 prune 执行体（100d 业务 + 独立 sample 裁剪），顺带软归档。"""
        from webui_archive_clean import run_prune_daily
        res = run_prune_daily(self, log_fn=log)
        # 就绪闸是「时刻」不是「开关」：须校验 monotonic 已过 due（保留 b40 m6 锚）。
        due = getattr(self, "_seat_archive_due", None)
        if due is not None and time.monotonic() >= due:
            self.archive_stale_seats()
        return res
    def _seat_live_gate(self, ns: str, seat_id: str) -> bool:
        if _seat_is_live(self.seat_view(ns, seat_id)):
            return True
        return False
    def archive_stale_seats(self, max_age_days: float | None = None) -> int:
        return _archive_stale_seats(self, max_age_days,
                                    is_live=self._seat_live_gate)
    def seat_view(self, ns: str, seat_id: str, *, mcp_map=None) -> dict:
        if mcp_map is None:
            return _seat_view(self, ns, seat_id)
        return _seat_view(self, ns, seat_id, mcp_map=mcp_map)
    def _seat_on(self, ns: str, seat_id: str) -> bool:
        return _seat_on_fn(self, ns, seat_id)
    def ns_stats(self, ns: str) -> dict:
        return _ns_stats(self, ns)
    def pending_open(self) -> int:
        n = 0
        with self._pool_lock:
            members = list(self.pool.values())
        for m in members:
            with m.store._lock:
                # v0.3.3：settle_at IS NULL——人工凭证核销的账与机器闭同等视为已闭
                # 批32 T2（V-3-1 WebUI 消费点）：FYI（kind='fyi'）不催办、不计徽标；
                # outbox --all 另留审计（T3 侧）。
                n += m.store.db.execute(
                    "SELECT COUNT(*) FROM pending_outbox"
                    " WHERE confirmed_at IS NULL AND settle_at IS NULL"
                    " AND COALESCE(kind, '') != 'fyi'").fetchone()[0]
        return n

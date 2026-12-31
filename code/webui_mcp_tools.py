"""批38 T2 / 批39 T2 / 批62 T2：云端 Remote MCP 4 正交工具（archive.db 统一信箱后端）。
边界（spec §3.2 T2 / IN-04 / D-2b / D-9 / D-10）：
  · 导出 `CLOUD_TOOLS`（= `v2_contract.V2_MCP_TOOLS` 深拷贝）/ `CLOUD_TOOL_NAMES` /
    `dispatch_cloud_tool` / `cli_mcp_seat` / `audit_context`；
  · 全 4 工具 `agent` 必填 `<ns>/<seat>`（`v2_addressing` 严格校验，拒 `@`/裸 id/异实例）；
  · `bus_send` 收敛 send/reply/group_send；`bus_query` 4 枚举严格纯 SELECT 零写入；
    `mcp_outbox` 发信台账 + `mcp_idempotency` 24h 幂等（纯增量表，见 webui_mcp_archive）；
  · 本地 `mcp_stdio*.py` / `mcp_tool_common.TOOLS` 7 工具与 `_peer_view` 8 键零改动。
"""
from __future__ import annotations
import copy
import hashlib
import inspect
import json
from types import SimpleNamespace
from common_config import now_iso
from common_proto import (build_group_message, build_message,
                          extract_mentions, group_topic_ns, inbox_topic)
from mcp_tool_common import ToolError, _peer_view, brief_payload
from webui_archive import McpStoreError
from webui_auth import log
from webui_topic_helpers import (cfg_for, immutable_group_topic,
                                 immutable_inbox_topic)
from v2_addressing import AddressError, validate_instance_id
from v2_contract import (ContractError, V2_MCP_TOOLS, make_multi_send_result,
                         validate_bus_query_args, validate_bus_send_args,
                         validate_strict_mcp_schema)
from webui_mcp_actor import (_ToolErr, _actor_addr, _agent_row, _hidden,
                             _resolve_actor, cli_mcp_seat, local_instance,
                             parse_target_addr)  # noqa: F401 re-export
from webui_mcp_archive import _iso_before
from federation_crypto import FederationCryptoError
from federation_router import (FederationRouteError, build_federated_private_inner,
                               federation_doctor_view)
from webui_mcp_helpers import (_CLIENT_MSG_ID_RE, _DEFAULT_HINTS, _NODE_KEYS,
    _TOOL_LAYER_CODES, _archive_group, _archive_private, _bool,
    _broker_ok, _check_unknown, _cloud_hint, _dumps, _fail_item,
    _federation_bridge_of, _federation_config_of, _federation_enabled,
    _federation_router_of, _flush_outbox, _instance_for, _int, _map_code,
    _map_store_code, _node_fields, _overlay_compact_peers, _peer_ns, _publish,
    _require_broker, _room, _seat_liveness, _self_view, _since_ts, _sse_message,
    _store_hint, _store_tool_err, _tool_error, audit_context,
    format_missing_card_warning, local_resolved_addr,
    emit_read_sync, first_result_msg_id, project_query_seats,
    query_self_view, resolve_peer_ns_arg, set_tool_props, translate_brief_payload,
    translate_doctor_payload, translate_query_group, translate_query_messages,
    translate_query_outbox, translate_send_payload)
__all__ = ["CLOUD_TOOLS", "CLOUD_TOOL_NAMES", "dispatch_cloud_tool", "audit_context", "cli_mcp_seat", "_resolve_actor"]
CLOUD_TOOLS = copy.deepcopy(V2_MCP_TOOLS)
CLOUD_TOOL_NAMES = {t["name"] for t in CLOUD_TOOLS}
class _IdemFlowAbort(Exception):
    def __init__(self, payload):
        super().__init__("idempotency failure")
        self.payload = payload
validate_strict_mcp_schema(CLOUD_TOOLS)
set_tool_props({t["name"]: tuple(t["inputSchema"]["properties"]) for t in CLOUD_TOOLS})
def _peers(gw, ns: str, peer_ns) -> list[dict]:
    targets = (sorted(gw.archive.mcp_known_ns()) if peer_ns == "*"
               else [peer_ns or ns])
    hidden = _hidden(gw)
    snap: dict = {}
    for tns in targets:
        if tns in hidden:
            continue
        for seat, kind, payload in gw.archive.mcp_peer_rows(tns):
            if kind not in ("card", "status"):
                continue
            try:
                obj = json.loads(payload)
            except (TypeError, ValueError):
                obj = None
            snap.setdefault((tns, seat), {"card": None, "status": None})[kind] = obj
    out = []
    for key in sorted(snap):
        cfg = cfg_for(gw, key[0])
        ent = snap[key]
        if ent["card"] is None and ent["status"] is None:
            continue
        p = _peer_view(cfg, key, ent["card"], ent["status"])
        p.update(_node_fields(gw, key[0], key[1]))
        out.append(p)
    return out
def _cross_ok(gw, actor_ns: str, seat: str, target_ns: str) -> bool:
    if target_ns == actor_ns:
        return True
    row = _agent_row(gw, actor_ns, seat)
    if row is not None:
        return bool(row["broadcast"])
    actor_card = gw.archive.get_seat(actor_ns, seat, "card") or {}
    return (actor_card.get("space_attrs") or {}).get("broadcast") is True
def _cross_ok_target(gw, actor_ns: str, seat: str, target_ns: str,
                     target_card, target_id: str | None = None) -> bool:
    if target_ns == actor_ns:
        return True
    row = _agent_row(gw, target_ns, target_id) if target_id else None
    if row is not None:
        target_ok = bool(row["broadcast"])
    else:
        target_ok = ((target_card or {}).get("space_attrs") or {}).get("broadcast") is True
    return target_ok or _cross_ok(gw, actor_ns, seat, target_ns)
def _multi_payload(results: list, *, warnings: str | None = None,
                   extra: dict | None = None) -> dict:
    out = make_multi_send_result(results)
    if warnings:
        out["warnings"] = warnings
    if extra:
        out.update(extra)
    return out
# ---------------------------------------------------------------- bus_brief
def _brief(gw, auth_ctx, args) -> dict:
    _check_unknown("bus_brief", args)
    actor = _actor_addr(gw, args, write=False)
    ns, seat = actor.ns, actor.seat
    limit = _int(args, "limit", 20, 0, 2000)
    window = float(getattr(gw, "mcp_coldstart_window", 3600.0))
    since, w_new = gw.archive.mcp_ensure_watermark(ns, seat, window)
    gcur, g_unread = gw.archive.mcp_consume_group_unread(ns, seat, "default", window_s=window)
    items, total = gw.archive.mcp_unread_private(ns, seat, since_ts=since, limit=limit)
    origins_by_id: dict[str, list] = {}
    for it in items:
        if it.get("id") is not None:
            origins_by_id.setdefault(str(it["id"]), []).append(it.get("origin_instance"))
    online, state, detail, _lv, _age = _seat_liveness(gw, ns, seat)
    peers = _peers(gw, ns, None)
    extra = ({"watermark": {"private_since": since, "group_cursor": int(gcur),
                            "source": "cloud"}} if w_new else {})
    self_view = _self_view(gw, ns, seat)
    payload = brief_payload(
        args, namespace=ns, self_view=self_view,
        daemon_view={"online": online, "state": state, "detail": detail, "source": "cloud"},
        peers=peers,
        unread={"count": total, "omitted": max(0, total - len(items)), "items": items},
        group={"room": "default", "cursor": int(gcur), "omitted": int(g_unread)},
        broker_ok=_broker_ok(gw), hint=_cloud_hint(gw), extra=extra)
    payload = translate_brief_payload(gw, ns, seat, payload, peers, _federation_enabled(gw))
    if limit > 0:
        surviving = (payload.get("unread") or {}).get("items") or []
        pairs = []
        for it in surviving:
            q = origins_by_id.get(str(it.get("id")))
            if q:
                pairs.append((q.pop(0), str(it["id"])))
        if pairs:
            try:
                newly = gw.archive.mcp_mark_read_batch(ns, seat, pairs)
            except Exception as exc:  # noqa: BLE001 — DB 异常留未读不吞 payload
                log(f"bus_brief auto mark_read failed: {type(exc).__name__}")
                newly = []
            if newly:
                emit_read_sync(gw, ns, seat, newly)
    return payload
# ---------------------------------------------------------------- bus_send
def _send_remote_target(gw, actor, target, body, *, kind: str, reply_to: str | None,
                        wake: bool, track: bool, fanout: bool,
                        msg_id_sink: list, outbox: list,
                        reply_to_origin_instance: str | None = None):
    """跨实例私聊：经 federation bridge 签名/路由投递，保留 origin_instance。"""
    if not _federation_enabled(gw):
        raise _ToolErr("invalid_args", f"单实例阶段不支持跨实例目标：{target.instance}",
                       hint="开启 federation.enabled 并配置对端白名单后重试")
    bridge = _federation_bridge_of(gw)
    if bridge is None or not callable(getattr(bridge, "forward_outbound", None)):
        raise _ToolErr("broker_unavailable", "联邦桥未就绪",
                       hint="请确认 federation bridge 已启动且 federation.enabled=true")
    inner = build_federated_private_inner(
        actor, target, body, kind=kind, reply_to=reply_to, wake=wake,
        track=track, fanout=fanout)
    if reply_to_origin_instance:
        inner["reply_to_origin_instance"] = reply_to_origin_instance
    try:
        res = bridge.forward_outbound(target.instance, "private", inner)
    except FederationRouteError as exc:
        raise _ToolErr(_map_code(exc.code), exc.message, hint=exc.hint) from exc
    except FederationCryptoError as exc:
        raise _ToolErr("forbidden", exc.message, hint=exc.hint) from exc
    except _ToolErr:
        raise
    except Exception as exc:                  # noqa: BLE001
        raise _ToolErr("broker_unavailable", f"联邦投递失败（{type(exc).__name__}）",
                       hint="请稍后重试") from exc
    if isinstance(res, dict) and res.get("ok") is False:
        err = res.get("error") if isinstance(res.get("error"), dict) else {}
        code = str(err.get("code") or "broker_unavailable")
        raise _ToolErr(_map_code(code), str(err.get("message") or "联邦投递失败"),
                       hint=str(err.get("hint") or ""))
    msg = inner
    if outbox is not None and track:
        outbox.append({"msg_id": msg["id"], "instance": actor.instance, "ns": actor.ns,
                       "seat_id": actor.seat,
                       "recipient": f"{target.instance}:{target.ns}/{target.seat}",
                       "kind": kind, "room": None,
                       "sent_at": msg.get("ts") or now_iso()})
    msg_id_sink.append(msg["id"])
    return ({"to": target.as_dict(), "ok": True, "msg_id": msg["id"]},
            {"ts": msg.get("ts"), "warns": [], "msg": msg})


def _send_target_private(gw, actor, target, body, *, kind: str, reply_to: str | None,
                         wake: bool, track: bool, no_check: bool, fanout: bool,
                         msg_id_sink: list, outbox: list,
                         reply_to_origin_instance: str | None = None):
    """向单个私聊目标发送；成功返回 (result_item, info)；跨 ns 无权限返回失败项。"""
    ns, seat = actor.ns, actor.seat
    tns, tseat = target.ns, target.seat
    card = gw.archive.get_seat(tns, tseat, "card")
    if tns != ns and not _cross_ok_target(gw, ns, seat, tns, card, tseat):
        return _fail_item(target.as_dict(), "forbidden",
                          f"跨 ns 发送需要 broadcast：{tns}",
                          "联系管理员为该席位登记 broadcast=true 后重试"), None
    if target.instance != actor.instance:
        return _send_remote_target(
            gw, actor, target, body, kind=kind, reply_to=reply_to, wake=wake,
            track=track, fanout=fanout, msg_id_sink=msg_id_sink, outbox=outbox,
            reply_to_origin_instance=reply_to_origin_instance)
    warns = []
    if card is None and not no_check:
        warns.append(format_missing_card_warning(gw, tns, tseat))
    cfg = SimpleNamespace(agent_id=seat, namespace=ns, instance_id=actor.instance)
    msg = build_message(cfg, tseat, body, reply_to=reply_to, wake=wake,
                        track=None if track else False, kind=kind,
                        chat="broadcast" if fanout else None)
    if reply_to_origin_instance and reply_to_origin_instance != actor.instance:
        msg["reply_to_origin_instance"] = reply_to_origin_instance
    topic = immutable_inbox_topic(actor.instance, tns, tseat)
    _publish(gw, topic, msg)
    _archive_private(gw, msg, tns, topic)
    if outbox is not None and track:
        outbox.append({"msg_id": msg["id"], "instance": actor.instance, "ns": ns,
                       "seat_id": seat, "recipient": f"{tns}/{tseat}",
                       "kind": kind, "room": None, "sent_at": msg["ts"]})
    msg_id_sink.append(msg["id"])
    return ({"to": target.as_dict(), "ok": True, "msg_id": msg["id"]},
            {"ts": msg.get("ts"), "warns": warns, "msg": msg})
def _record_origin(gw, rec) -> str:
    if isinstance(rec, dict):
        if "origin_instance" in rec:
            oi = rec.get("origin_instance")
            if isinstance(oi, str) and oi:
                if oi == "local":
                    return _instance_for(gw)
                try:
                    return validate_instance_id(oi)
                except AddressError as exc:
                    raise _ToolErr("invalid_args", f"非法 origin_instance：{exc.message}") from exc
            if oi not in (None, ""):
                raise _ToolErr("invalid_args", "origin_instance 必须是字符串")
        # b44 单机假 dict / 本地旧行兼容：仅在未启用联邦或本地行回落本实例。
        local = _instance_for(gw)
        declared = rec.get("instance_id") or rec.get("instance")
        if isinstance(declared, str) and declared and declared not in ("local",):
            try:
                return validate_instance_id(declared)
            except AddressError:
                pass
        if not _federation_enabled(gw) or rec.get("local") is True or not rec.get("remote"):
            return local
    return _instance_for(gw)


def _reply_lookup(gw, ns: str, seat: str, raw: str, origin_instance: str | None = None):
    def _call(fn, args):
        if origin_instance:
            try:
                if "origin_instance" in inspect.signature(fn).parameters:
                    return fn(*args, origin_instance=origin_instance)
            except (TypeError, ValueError):
                pass
        return fn(*args)
    try:
        dm = _call(gw.archive.mcp_lookup_private_prefix, (ns, seat, raw))
        grp = _call(gw.archive.mcp_lookup_group_prefix, (ns, raw))
    except McpStoreError as exc:
        raise _store_tool_err(exc) from exc
    if origin_instance is not None:
        if dm is not None and _record_origin(gw, dm) != origin_instance:
            dm = None
        if grp is not None and _record_origin(gw, grp) != origin_instance:
            grp = None
    if dm and grp:
        dm_origin, grp_origin = _record_origin(gw, dm), _record_origin(gw, grp)
        if dm["msg_id"] == raw and grp["msg_id"] == raw:
            if dm_origin != grp_origin:
                raise _ToolErr("ambiguous_target", "私信与群聊同 id 且来源实例不同",
                               hint="请传 reply_to_origin_instance 指定来源实例",
                               candidates=[
                                   {"origin_instance": dm_origin, "msg_id": dm["msg_id"], "channel": "private"},
                                   {"origin_instance": grp_origin, "msg_id": grp["msg_id"], "channel": "group"}])
            grp = None
        elif dm["msg_id"] == raw:
            grp = None
        elif grp["msg_id"] == raw:
            dm = None
        else:
            raise _ToolErr("ambiguous_target", "私信与群聊同时命中，请改用完整 msg_id",
                           hint="给完整 32 位小写 hex msg_id",
                           candidates=[
                               {"origin_instance": dm_origin, "msg_id": dm["msg_id"], "channel": "private"},
                               {"origin_instance": grp_origin, "msg_id": grp["msg_id"], "channel": "group"}])
    if dm is None and grp is None:
        raise _ToolErr("not_found", "原信不存在或前缀未命中",
                       hint="检查 reply_to；可先用 bus_query 检索 msg_id")
    return dm, grp
def _parse_targets(gw, actor, raw_to) -> tuple[list, list[str]]:
    uniq, seen, warns = [], set(), []
    for raw in raw_to:
        t = parse_target_addr(gw, actor, raw)
        rs = raw.strip()
        if (rs.lower() != "self" and "/" not in rs
                and t.instance == actor.instance and t.ns == actor.ns and t.seat == actor.seat):
            w = "resolved bare seat to self; use <ns>/<seat> for cross-space"
            if w not in warns:
                warns.append(w)
        key = (t.instance, t.ns, t.seat)
        if key not in seen:
            seen.add(key)
            uniq.append(t)
    return uniq, warns
def _send_with_reply(gw, actor, norm, body, wake, track_arg):
    ns, seat = actor.ns, actor.seat
    raw_reply = norm.get("reply_to")
    roi = norm.get("reply_to_origin_instance")
    roi_s = roi if isinstance(roi, str) and roi else None
    dm, grp = _reply_lookup(gw, ns, seat, raw_reply, origin_instance=roi_s)
    raw_to = norm.get("to")
    targets, warns = _parse_targets(gw, actor, raw_to) if raw_to is not None else ([], [])
    room_raw = norm.get("room")
    room = _room(room_raw) if room_raw is not None else None
    track = True if track_arg is None else track_arg
    _require_broker(gw)
    msg_ids: list = []
    outbox: list = []
    if dm is not None:
        if room is not None:
            raise ContractError("semantic_conflict",
                                "私→群回复禁止：原信为私信，reply_to 不可配 room",
                                hint="回复原信请省略 room，或改用 to 私聊其他席位")
        origin_instance = _record_origin(gw, dm) or roi_s or actor.instance
        origin_ns = dm.get("from_ns") or dm["ns"]
        origin_seat = dm["from_id"]
        if targets:
            if len(targets) != 1:
                raise ContractError("semantic_conflict",
                                    "私→私回复 to 须恰为 1 个原发件人目标",
                                    hint=f"原发件人：{origin_ns}/{origin_seat}；多目标请省略 reply_to 另发新信")
            tgt = targets[0]
            if origin_instance != actor.instance:
                if not (tgt.instance == origin_instance and tgt.ns == origin_ns
                        and tgt.seat == origin_seat):
                    raise ContractError("semantic_conflict",
                                        "私→私回复 to 与原信发件人不一致（防串改收件人）",
                                        hint=f"原发件人：{origin_instance}:{origin_ns}/{origin_seat}；to 须逐字一致或省略以默认回原发件人")
            if not (tgt.instance == actor.instance and tgt.ns == origin_ns
                    and tgt.seat == origin_seat):
                if origin_instance == actor.instance:
                    raise ContractError("semantic_conflict",
                                        "私→私回复 to 与原信发件人不一致（防串改收件人）",
                                        hint=f"原发件人：{origin_ns}/{origin_seat}；to 须逐字一致或省略以默认回原发件人")
        else:
            tgt = (local_resolved_addr(actor, origin_ns, origin_seat)
                   if origin_instance == actor.instance else parse_target_addr(
                       gw, actor, f"{origin_instance}:{origin_ns}/{origin_seat}"))
        item, info = _send_target_private(
            gw, actor, tgt, body, kind="reply", reply_to=dm["msg_id"], wake=wake,
            track=track, no_check=False, fanout=False,
            msg_id_sink=msg_ids, outbox=outbox,
            reply_to_origin_instance=origin_instance)
        _flush_outbox(gw, outbox)
        if info is None:
            return _multi_payload([item])
        warns.extend(info["warns"])
        raw_dm_orig = dm.get("origin_instance") or origin_instance
        newly = gw.archive.mcp_mark_read_batch(ns, seat, [(raw_dm_orig, dm["msg_id"])])
        if newly:
            emit_read_sync(gw, ns, seat, newly)
        try:
            gw.archive.mcp_outbox_mark_replied(dm["msg_id"], info["msg"].get("id", ""))
        except Exception:                    # noqa: BLE001 — 账本回填不影响发送结果
            pass
        extra = {"replied_to": dm["msg_id"], "marked_read": bool(newly)}
        warnings = " / ".join(warns) if warns else None
        return _multi_payload([item], warnings=warnings, extra=extra)
    # origin group
    origin_ns, origin_room = grp["ns"], grp["room"]
    origin_inst = _record_origin(gw, grp) or roi_s or actor.instance
    if targets:
        if room is not None and room != origin_room:
            raise ContractError("semantic_conflict",
                                "群原信带 to 转私聊时 room 必须与原群一致或省略",
                                hint=f"原群 room：{origin_room}")
        results = []
        for tgt in targets:
            try:
                item, info = _send_target_private(
                    gw, actor, tgt, body, kind="reply", reply_to=grp["msg_id"],
                    wake=wake, track=track, no_check=False, fanout=len(targets) > 1,
                    msg_id_sink=msg_ids, outbox=outbox,
                    reply_to_origin_instance=origin_inst)
            except _ToolErr as exc:
                results.append(_fail_item(tgt.as_dict(), _map_code(exc.code),
                                          exc.message, exc.hint))
                continue
            results.append(item)
            if info:
                warns.extend(info["warns"])
        _flush_outbox(gw, outbox)
        try:
            if msg_ids:
                gw.archive.mcp_outbox_mark_replied(grp["msg_id"], msg_ids[-1])
        except Exception:                    # noqa: BLE001
            pass
        extra = {"replied_to": grp["msg_id"], "marked_read": False}
        warnings = " / ".join(warns) if warns else None
        return _multi_payload(results, warnings=warnings, extra=extra)
    # group → group reply
    if room is not None and room != origin_room:
        raise ContractError("semantic_conflict",
                            "群→群回复 room 必须与原群一致或省略",
                            hint=f"原群 room：{origin_room}")
    if origin_ns != ns and not _cross_ok(gw, ns, seat, origin_ns):
        raise _ToolErr("forbidden", f"跨 ns 群回复需要 broadcast：{origin_ns}",
                       hint="联系管理员登记 broadcast=true 后重试")
    mentions, mention_all, _ = extract_mentions(body, auto=True)
    if not wake:
        mentions, mention_all = [], False
    track = False if track_arg is None else track_arg
    cfg = SimpleNamespace(agent_id=seat, namespace=ns)
    msg = build_group_message(cfg, origin_room, body, reply_to=grp["msg_id"],
                              from_ns=ns, mentions=mentions, mention_all=mention_all,
                              wake=wake, track=track)
    if origin_inst != actor.instance:
        if not _federation_enabled(gw):
            raise _ToolErr("invalid_args", f"单实例阶段不支持远端群回复：{origin_inst}",
                           hint="开启 federation.enabled 并配置对端白名单后重试")
        bridge = _federation_bridge_of(gw)
        if bridge is None or not callable(getattr(bridge, "forward_outbound", None)):
            raise _ToolErr("broker_unavailable", "联邦桥未就绪，无法远端群回复",
                           hint="请确认 federation bridge 已启动且 federation.enabled=true")
        msg.update({"v": 2, "origin_instance": actor.instance,
                    "from_instance": actor.instance, "to_instance": origin_inst,
                    "ns": origin_ns, "to_ns": origin_ns,
                    "reply_to_origin_instance": origin_inst,
                    "room_key": f"{origin_inst}:{origin_ns}/{origin_room}"})
        try:
            res = bridge.forward_outbound(origin_inst, "group", msg)
        except FederationRouteError as exc:
            raise _ToolErr(_map_code(exc.code), exc.message, hint=exc.hint) from exc
        except FederationCryptoError as exc:
            raise _ToolErr("forbidden", exc.message, hint=exc.hint) from exc
        except _ToolErr:
            raise
        except Exception as exc:             # noqa: BLE001
            raise _ToolErr("broker_unavailable", f"联邦群回复失败（{type(exc).__name__}）",
                           hint="请稍后重试") from exc
        if isinstance(res, dict) and res.get("ok") is False:
            err = res.get("error") if isinstance(res.get("error"), dict) else {}
            code = str(err.get("code") or "broker_unavailable")
            raise _ToolErr(_map_code(code), str(err.get("message") or "联邦群回复失败"),
                           hint=str(err.get("hint") or ""))
        if track:
            gw.archive.mcp_outbox_add(msg["id"], instance=actor.instance, ns=ns,
                                      seat_id=seat, recipient=f"group:{origin_room}",
                                      kind="reply", room=origin_room, sent_at=msg["ts"])
        try:
            gw.archive.mcp_outbox_mark_replied(grp["msg_id"], msg["id"])
        except Exception:                    # noqa: BLE001
            pass
        out = {"ok": True, "msg_id": msg["id"], "room": origin_room, "wake": wake,
               "track": bool(track), "replied_to": grp["msg_id"], "marked_read": False,
               "origin_instance": origin_inst}
        if mentions:
            out["mentions"] = mentions
        if mention_all:
            out["mention_all"] = True
        return out
    topic = immutable_group_topic(actor.instance, origin_ns, origin_room)
    _publish(gw, topic, msg)
    _archive_group(gw, msg, origin_ns, origin_room)
    if track:
        gw.archive.mcp_outbox_add(msg["id"], instance=actor.instance, ns=ns,
                                  seat_id=seat, recipient=f"group:{origin_room}",
                                  kind="reply", room=origin_room, sent_at=msg["ts"])
    try:
        gw.archive.mcp_outbox_mark_replied(grp["msg_id"], msg["id"])
    except Exception:                        # noqa: BLE001
        pass
    out = {"ok": True, "msg_id": msg["id"], "room": origin_room, "wake": wake,
           "track": bool(track), "replied_to": grp["msg_id"], "marked_read": False}
    if mentions:
        out["mentions"] = mentions
    if mention_all:
        out["mention_all"] = True
    return out
def _send_impl(gw, actor, norm) -> dict:
    ns, seat = actor.ns, actor.seat
    body = norm.get("body")
    wake = _bool(norm, "wake", True)
    track_arg = norm.get("track")
    if track_arg is not None and not isinstance(track_arg, bool):
        raise ContractError("invalid_args", "track 必须是布尔值", hint="track 只接受 true/false")
    roi = norm.get("reply_to_origin_instance")
    if roi is not None:
        if not isinstance(roi, str) or not roi:
            raise ContractError("invalid_args", "reply_to_origin_instance 必须是非空字符串")
        try:
            roi = validate_instance_id(roi)
        except AddressError as exc:
            raise ContractError("invalid_args",
                                f"非法 reply_to_origin_instance：{exc.message}") from exc
        if roi != _instance_for(gw) and not _federation_enabled(gw):
            raise ContractError("invalid_args", "单机阶段不支持跨实例回复来源",
                                hint=f"省略 reply_to_origin_instance 或使用本实例 {_instance_for(gw)}")
        norm["reply_to_origin_instance"] = roi
    raw_reply = norm.get("reply_to")
    if raw_reply is not None:
        return _send_with_reply(gw, actor, norm, body, wake, track_arg)
    raw_to = norm.get("to")
    raw_room = norm.get("room")
    if raw_to is not None:
        uniq, warns = _parse_targets(gw, actor, raw_to)
        _require_broker(gw)
        track = True if track_arg is None else track_arg
        fanout = len(uniq) > 1 and all(t != actor for t in uniq)
        results, msg_ids = [], []
        outbox: list = []
        for tgt in uniq:
            try:
                item, info = _send_target_private(
                    gw, actor, tgt, body, kind="notice", reply_to=None,
                    wake=wake, track=track, no_check=False, fanout=fanout,
                    msg_id_sink=msg_ids, outbox=outbox)
            except _ToolErr as exc:
                results.append(_fail_item(tgt.as_dict(), _map_code(exc.code),
                                          exc.message, exc.hint))
                continue
            results.append(item)
            if info:
                warns.extend(info["warns"])
        _flush_outbox(gw, outbox)
        warnings = " / ".join(warns) if warns else None
        return _multi_payload(results, warnings=warnings)
    if raw_room is None:
        raise ContractError("semantic_conflict", "缺少目标：to / room / reply_to 至少其一",
                            hint='私聊传 to:["ns/seat"]；群聊传 room；回复传 reply_to')
    room = _room(raw_room)
    _require_broker(gw)
    track = False if track_arg is None else track_arg
    try:
        mentions, mention_all, _ = extract_mentions(body, auto=True)
    except ValueError as exc:
        raise _ToolErr("invalid_args", f"非法 @：{exc}",
                       hint="@ 提及须为 @seat 或 @ns/seat 形式") from exc
    if not wake:
        mentions, mention_all = [], False
    cfg = SimpleNamespace(agent_id=seat, namespace=ns, instance_id=actor.instance)
    msg = build_group_message(cfg, room, body, reply_to=None, from_ns=ns,
                              mentions=mentions, mention_all=mention_all,
                              wake=wake, track=track)
    topic = immutable_group_topic(actor.instance, ns, room)
    _publish(gw, topic, msg)
    _archive_group(gw, msg, ns, room)
    if track:
        gw.archive.mcp_outbox_add(msg["id"], instance=actor.instance, ns=ns,
                                  seat_id=seat, recipient=f"group:{room}",
                                  kind="notice", room=room, sent_at=msg["ts"])
    out = {"ok": True, "msg_id": msg["id"], "room": room, "wake": wake,
           "track": bool(track)}
    if mentions:
        out["mentions"] = mentions
    if mention_all:
        out["mention_all"] = True
    return out
def _send(gw, auth_ctx, args) -> dict:
    _check_unknown("bus_send", args)
    norm = dict(args)
    if norm.get("to") == [] and (norm.get("room") not in (None, "")
                                 or norm.get("reply_to") not in (None, "")):
        norm.pop("to", None)
    actor = _actor_addr(gw, norm, write=True)
    try:
        validate_bus_send_args(norm, has_origin_kind=None)
    except ContractError as exc:
        raise _ToolErr(exc.code, exc.message, hint=exc.hint) from exc
    cmid = norm.get("client_msg_id")
    if cmid is not None:
        if not isinstance(cmid, str) or not _CLIENT_MSG_ID_RE.fullmatch(cmid):
            raise _ToolErr("invalid_args", "client_msg_id 非法",
                           hint="client_msg_id 须为 1..128 位 [A-Za-z0-9._-]")
        run_once = getattr(gw.archive, "mcp_idempotency_run_once", None)
        if callable(run_once):
            def _produce():
                res = _send_impl(gw, actor, norm)
                if isinstance(res, dict) and res.get("ok") is False:
                    raise _IdemFlowAbort(res)
                return first_result_msg_id(res), res
            try:
                return translate_send_payload(
                    gw, run_once(actor.instance, actor.ns, actor.seat, cmid, _produce))
            except _IdemFlowAbort as exc:
                return translate_send_payload(gw, exc.payload)
        cached = gw.archive.mcp_idempotency_get(
            instance=actor.instance, ns=actor.ns, seat_id=actor.seat,
            client_msg_id=cmid)
        if isinstance(cached, dict):
            return translate_send_payload(gw, cached)
    payload = _send_impl(gw, actor, norm)
    if cmid is not None and not (isinstance(payload, dict) and payload.get("ok") is False):
        first_mid = first_result_msg_id(payload)
        try:
            gw.archive.mcp_idempotency_put(
                instance=actor.instance, ns=actor.ns, seat_id=actor.seat,
                client_msg_id=cmid, msg_id=first_mid, result=payload)
        except Exception:                    # noqa: BLE001 — 幂等写失败不吞发送结果
            pass
    return translate_send_payload(gw, payload)
# ---------------------------------------------------------------- bus_query
def _query(gw, auth_ctx, args) -> dict:
    actor = _actor_addr(gw, args, write=False)
    ns, seat = actor.ns, actor.seat
    try:
        q = validate_bus_query_args(dict(args))
    except ContractError as exc:
        raise _ToolErr(exc.code, exc.message, hint=exc.hint) from exc
    scope = q["scope"]
    limit = 50 if args.get("limit") is None else int(args["limit"])
    since_raw = args.get("since")
    since_ts = _since_ts(since_raw) if since_raw is not None else None
    self_view = query_self_view(gw, ns, seat)
    window = float(getattr(gw, "mcp_coldstart_window", 3600.0))
    if scope == "messages":
        msg_id = args.get("msg_id")
        if msg_id is not None:
            try:
                item = gw.archive.mcp_get_private(ns, seat, msg_id)
            except McpStoreError as exc:
                raise _store_tool_err(exc) from exc
            items = translate_query_messages(gw, ns, [dict(item, to=seat, direction="inbox")]) if item is not None else []
            return {"ok": True, "scope": scope, "self": self_view,
                    "single": True, "items": items, "count": len(items),
                    "omitted": 0}
        include_read = True if args.get("include_read") is None else bool(args["include_read"])
        since = since_ts or gw.archive.mcp_peek_watermark(ns, seat) or _iso_before(window)
        items, total = gw.archive.mcp_query_messages(
            ns, seat, since_ts=since, include_read=include_read, limit=limit)
        return {"ok": True, "scope": scope, "self": self_view, "since": since,
                "items": translate_query_messages(gw, ns, items), "count": total,
                "omitted": max(0, total - len(items))}
    if scope == "group":
        msg_id = args.get("msg_id")
        if msg_id is not None:
            room_raw = args.get("room")
            room = _room(room_raw) if room_raw is not None else None
            try:
                item = gw.archive.mcp_get_group(ns, msg_id, room=room)
            except McpStoreError as exc:
                raise _store_tool_err(exc) from exc
            items = translate_query_group(gw, ns, [item]) if item is not None else []
            return {"ok": True, "scope": scope, "self": self_view,
                    "room": room or (item or {}).get("room"), "single": True,
                    "items": items, "count": len(items), "omitted": 0}
        room = _room(args.get("room"))
        since = since_ts or _iso_before(window)
        items, total = gw.archive.mcp_group_history(
            ns, room, limit=limit, since_ts=since)
        return {"ok": True, "scope": scope, "self": self_view, "room": room,
                "since": since, "items": translate_query_group(gw, ns, items), "count": total,
                "omitted": max(0, total - len(items))}
    if scope == "seats":
        peer_ns = resolve_peer_ns_arg(gw, args.get("peer_ns"))
        peers = project_query_seats(gw, ns, _peers(gw, ns, peer_ns), _federation_enabled(gw))
        return {"ok": True, "scope": scope, "self": self_view,
                "items": peers, "count": len(peers), "omitted": 0}
    room_raw = args.get("room")
    room_filter = None if room_raw in (None, "default") else _room(room_raw)
    unreplied = False if args.get("unreplied_only") is None else bool(args["unreplied_only"])
    items, total = gw.archive.mcp_outbox_query(
        instance=actor.instance, ns=ns, seat_id=seat, room=room_filter,
        unreplied_only=unreplied, since=since_ts, limit=limit)
    return {"ok": True, "scope": scope, "self": self_view,
            "items": translate_query_outbox(gw, items),
            "count": total, "omitted": max(0, total - len(items))}
# ---------------------------------------------------------------- bus_doctor
def _doctor(gw, auth_ctx, args) -> dict:
    _check_unknown("bus_doctor", args)
    actor = _actor_addr(gw, args, write=False)
    ns, seat = actor.ns, actor.seat
    online, state, detail, lv, age = _seat_liveness(gw, ns, seat)
    ctx = auth_ctx if isinstance(auth_ctx, dict) else {}
    mode = ctx.get("auth_mode") or (
        "oauth" if ctx.get("oauth") else
        ("machine-token" if (ctx.get("machine") or ctx.get("token_id")) else "unknown"))
    counts_fn = getattr(gw.archive, "counts", None)
    counts = counts_fn() if callable(counts_fn) else {}
    known_fn = getattr(gw.archive, "mcp_seat_known", None)
    known = bool(known_fn(ns, seat)) if callable(known_fn) else False
    out = {"ok": True, "mode": "cloud",
           "self": {"id": seat, "namespace": ns},
           "broker": {"connected": _broker_ok(gw),
                      "host": gw.args.broker_host,
                      "port": gw.args.broker_port},
           "archive": {"rows": counts,
                       "last_update": getattr(gw, "last_update", None)},
           "machine": {"name": ctx.get("machine"),
                       "node_name": ctx.get("node_name") or ctx.get("machine") or "",
                       "token_id": ctx.get("token_id")},
           "seat": {"agent": f"{ns}/{seat}", "known": known, "online": online,
                    "state": state, "liveness": lv, "heartbeat_age_s": age,
                    "detail": detail},
           "auth": {"mode": mode, "client_id": ctx.get("client_id"),
                    "token_id": ctx.get("token_id"),
                    "machine": ctx.get("machine")}}
    if _federation_enabled(gw):
        fed_cfg = _federation_config_of(gw)
        fed_router = _federation_router_of(gw, fed_cfg)
        out["federation"] = federation_doctor_view(fed_cfg, fed_router,
                                                   _instance_for(gw))
    return translate_doctor_payload(gw, ns, seat, out)
_HANDLERS = {
    "bus_send": _send, "bus_brief": _brief,
    "bus_query": _query, "bus_doctor": _doctor,
}
def dispatch_cloud_tool(gw, auth_ctx: dict, name: str,
                        arguments: dict) -> tuple[dict, bool]:
    """冻结接口：业务错误一律 `({ok:False,error:{...}}, True)`，绝不抛到 HTTP 层。"""
    if name not in CLOUD_TOOL_NAMES or not isinstance(arguments, dict):
        code = "unknown_tool" if name not in CLOUD_TOOL_NAMES else "invalid_args"
        return _tool_error(code, f"未知工具或 arguments 非对象：{name}")
    try:
        payload = _HANDLERS[name](gw, auth_ctx or {}, dict(arguments))
        if not isinstance(payload, dict):
            raise TypeError("handler payload 必须是 dict")
        return payload, bool(payload.get("ok") is False or payload.get("error"))
    except _ToolErr as exc:
        return _tool_error(_map_code(exc.code), exc.message, hint=exc.hint,
                           details=exc.extra or None)
    except ContractError as exc:
        code = exc.code if exc.code in _TOOL_LAYER_CODES else "invalid_args"
        return _tool_error(code, exc.message, hint=exc.hint, details=exc.details)
    except McpStoreError as exc:
        err = _store_tool_err(exc)
        return _tool_error(err.code, err.message, hint=err.hint,
                           details=err.extra or None)
    except ToolError as exc:
        code = _map_code(getattr(exc, "code", "invalid_args"))
        msg = getattr(exc, "message", None) or (str(exc.args[0]) if exc.args else "bad request")
        return _tool_error(code, str(msg))
    except Exception as exc:                  # noqa: BLE001
        summary = hashlib.sha256(str(exc).encode("utf-8")).hexdigest()[:8]
        log(f"mcp tool {name} internal error: {type(exc).__name__}:{summary}")
        return _tool_error("internal_error", "internal error")

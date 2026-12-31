"""批 65 T2：v2 6 段业务主题与通配/响应主题唯一构造解析 helper。

仅依赖 stdlib 语义的 `v2_addressing` 与 `node_identity.resolve_instance_id`；
供 `common_proto` / WebUI / CLI / bus_ops / federation_bridge 复用，杜绝 1.x 模板硬编码。
"""
from __future__ import annotations

import re
from urllib.parse import unquote_to_bytes

from v2_addressing import (AddressError, TOPIC_MAX_BYTES, build_v2_business_topic,
                           encode_ns_topic, parse_v2_business_topic,
                           validate_instance_id, validate_ns, validate_room)

DEFAULT_GROUP_ROOM = "default"
_IMMUTABLE_SEG_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*\Z")
_IMMUTABLE_PART_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_MSG_ID_HEX_RE = re.compile(r"[0-9a-f]{32}\Z")
_FORBIDDEN_SEATS = frozenset({"all", "self"})


def validate_immutable_ns(ns: str) -> str:
    """校验本机不可变 namespace ID（允许存量 ASCII 大小写，不经小写 validate_ns）。"""
    if not isinstance(ns, str) or not ns or ns != ns.strip():
        raise AddressError(f"非法 namespace（空串、非字符串或含首尾空白）：{ns!r}")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in ns):
        raise AddressError("namespace 含控制字符")
    if len(ns.encode("utf-8")) > 256:
        raise AddressError(f"namespace 超长（>256B）：{ns!r}")
    if ns.startswith("/") or ns.endswith("/") or "//" in ns:
        raise AddressError(f"namespace 含空段或首尾斜杠：{ns!r}")
    if any(ch in ns for ch in "+#\\") or any(ch.isspace() for ch in ns):
        raise AddressError(f"namespace 含非法通配/空白/反斜杠字符：{ns!r}")
    for seg in ns.split("/"):
        if seg in (".", "..") or not _IMMUTABLE_SEG_RE.fullmatch(seg):
            raise AddressError(f"namespace 段非法：{seg!r}（来自 {ns!r}）")
    return ns


def encode_immutable_ns(ns: str) -> str:
    """与 v2_addressing.encode_ns_topic 同源规则：仅 '/' -> 大写 '%2F'。"""
    return validate_immutable_ns(ns).replace("/", "%2F")


def _immutable_part(value: str, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise AddressError(f"非法 {label}：{value!r}")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise AddressError(f"{label} 含控制字符")
    if any(ch in value for ch in "/\\+#") or any(ch.isspace() for ch in value):
        raise AddressError(f"非法 {label}：{value!r}")
    if value in (".", "..") or not _IMMUTABLE_PART_RE.fullmatch(value):
        raise AddressError(f"非法 {label}：{value!r}")
    return value


def _check_immutable_topic(topic: str) -> str:
    if len(topic.encode("utf-8")) > TOPIC_MAX_BYTES:
        raise AddressError(f"v2 业务主题超过 {TOPIC_MAX_BYTES}B（256B）上限")
    return topic


def immutable_inbox_topic(instance_id: str, ns: str, seat_id: str) -> str:
    """本机不可变 ID 私信 inbox 主题（支持含大写存量 ns）。"""
    inst = validate_instance_id(instance_id)
    enc = encode_immutable_ns(ns)
    seat = _immutable_part(seat_id, "seat_id")
    return _check_immutable_topic(f"v2/{inst}/{enc}/tasks/{seat}/inbox")


def immutable_group_topic(instance_id: str, ns: str, room: str) -> str:
    """本机不可变 ID 群聊 messages 主题（支持含大写存量 ns）。"""
    inst = validate_instance_id(instance_id)
    enc = encode_immutable_ns(ns)
    rm = _immutable_part(room, "room")
    return _check_immutable_topic(f"v2/{inst}/{enc}/groups/{rm}/messages")


def _valid_immutable_seat(value: str) -> bool:
    try:
        _immutable_part(value, "seat_id")
    except AddressError:
        return False
    return value.casefold() not in _FORBIDDEN_SEATS


def split_v2_topic_immutable(topic: str) -> tuple[str, str] | None:
    """严格 6 段 v2 业务主题解析，返回 `(ns, suffix)` 2 元组（兼容存量含大写 ns/seat）。"""
    try:
        if (not isinstance(topic, str) or not topic
                or len(topic.encode("utf-8")) > TOPIC_MAX_BYTES
                or any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in topic)):
            return None
        segs = topic.split("/")
        if len(segs) != 6 or segs[0] != "v2":
            return None
        inst = validate_instance_id(segs[1])
        enc = segs[2]
        if (not enc or "/" in enc or "+" in enc or "#" in enc
                or enc.startswith("$")):
            return None
        ns = unquote_to_bytes(enc).decode("utf-8", errors="strict")
        validate_immutable_ns(ns)
        if encode_immutable_ns(ns) != enc:
            return None
        a, b, c = segs[3], segs[4], segs[5]
        if a == "agents" and c in ("card", "status") and _valid_immutable_seat(b):
            pass
        elif a == "tasks" and c in ("inbox", "results") and _valid_immutable_seat(b):
            pass
        elif a == "tasks" and c == "result" and _MSG_ID_HEX_RE.fullmatch(b):
            pass
        elif a == "groups" and c == "messages":
            validate_room(b)
        else:
            return None
        suffix = f"{a}/{b}/{c}"
        if f"v2/{inst}/{enc}/{suffix}" != topic:
            return None
        return ns, suffix
    except (AddressError, ValueError, TypeError):
        return None


def instance_id_of(cfg=None, instance_id=None) -> str:
    if instance_id is not None:
        return validate_instance_id(str(instance_id))
    return resolve_instance_id_safe(cfg)


def resolve_instance_id_safe(cfg=None) -> str:
    from node_identity import resolve_instance_id
    return resolve_instance_id(cfg)


def cfg_namespace(cfg) -> str:
    return validate_ns(getattr(cfg, "namespace", None))


def build_topic(cfg, *parts, instance_id=None) -> str:
    return build_v2_business_topic(instance_id_of(cfg, instance_id),
                                   cfg_namespace(cfg), *parts)


def card_topic(cfg, agent_id=None, *, instance_id=None) -> str:
    return build_topic(cfg, "agents", str(agent_id or cfg.agent_id), "card",
                       instance_id=instance_id)


def status_topic(cfg, agent_id=None, *, instance_id=None) -> str:
    return build_topic(cfg, "agents", str(agent_id or cfg.agent_id), "status",
                       instance_id=instance_id)


def inbox_topic(cfg, agent_id=None, *, instance_id=None) -> str:
    return build_topic(cfg, "tasks", str(agent_id or cfg.agent_id), "inbox",
                       instance_id=instance_id)


def results_topic(cfg, agent_id=None, *, instance_id=None) -> str:
    return build_topic(cfg, "tasks", str(agent_id or cfg.agent_id), "results",
                       instance_id=instance_id)


def task_result_topic(cfg, msg_id: str, *, instance_id=None) -> str:
    return build_topic(cfg, "tasks", str(msg_id), "result", instance_id=instance_id)


def any_ns_wildcard(instance_id: str, suffix: str) -> str:
    """跨全部 namespace 的本地实例通配主题 `v2/<iid>/+/<suffix>`。"""
    topic = f"v2/{validate_instance_id(str(instance_id))}/+/{suffix}"
    if len(topic.encode("utf-8")) > TOPIC_MAX_BYTES:
        raise AddressError(f"v2 通配主题超过 {TOPIC_MAX_BYTES}B 上限：{len(topic)}")
    return topic


def wildcard_topic(instance_id: str, ns: str, suffix: str) -> str:
    topic = f"v2/{validate_instance_id(str(instance_id))}/{encode_ns_topic(ns)}/{suffix}"
    if len(topic.encode("utf-8")) > TOPIC_MAX_BYTES:
        raise AddressError(f"v2 通配主题超过 {TOPIC_MAX_BYTES}B 上限：{len(topic)}")
    return topic


def cards_wildcard(cfg, *, instance_id=None) -> str:
    return wildcard_topic(instance_id_of(cfg, instance_id), cfg_namespace(cfg),
                          "agents/+/card")


def status_wildcard(cfg, *, instance_id=None) -> str:
    return wildcard_topic(instance_id_of(cfg, instance_id), cfg_namespace(cfg),
                          "agents/+/status")


def inbox_wildcard(cfg, *, instance_id=None) -> str:
    return wildcard_topic(instance_id_of(cfg, instance_id), cfg_namespace(cfg),
                          "tasks/+/inbox")


def results_wildcard(cfg, *, instance_id=None) -> str:
    return wildcard_topic(instance_id_of(cfg, instance_id), cfg_namespace(cfg),
                          "tasks/+/results")


def task_result_wildcard(cfg, *, instance_id=None) -> str:
    return wildcard_topic(instance_id_of(cfg, instance_id), cfg_namespace(cfg),
                          "tasks/+/result")


def group_topic_ns(ns: str, room: str = DEFAULT_GROUP_ROOM, *, instance_id=None) -> str:
    return build_v2_business_topic(instance_id_of(None, instance_id), validate_ns(ns),
                                   "groups", validate_room(room), "messages")


def group_topic(cfg, room: str = DEFAULT_GROUP_ROOM) -> str:
    return group_topic_ns(cfg.namespace, room, instance_id=instance_id_of(cfg))


def groups_wildcard_ns(ns: str, *, instance_id=None) -> str:
    return wildcard_topic(instance_id_of(None, instance_id), ns, "groups/+/messages")


def groups_wildcard(cfg, *, instance_id=None) -> str:
    return groups_wildcard_ns(cfg.namespace,
                              instance_id=instance_id_of(cfg, instance_id))


def parse_group_topic(topic: str, ns, *, instance_id=None) -> str | None:
    try:
        if not isinstance(ns, str) and hasattr(ns, "namespace"):
            if instance_id is None:
                instance_id = instance_id_of(ns)
            ns = ns.namespace
        inst, tns, parts = parse_v2_business_topic(topic)
        if inst != instance_id_of(None, instance_id):
            return None
        if tns != validate_ns(ns):
            return None
        if parts[0] != "groups" or parts[2] != "messages":
            return None
        return parts[1]
    except (AddressError, ValueError, TypeError):
        return None


def local_instance_of(owner) -> str:
    val = getattr(owner, "instance_id", None)
    return str(val) if val else instance_id_of(None)


def cfg_for(owner, ns: str, seat=None):
    from webui_pool import _cfg_template
    args = getattr(owner, "args", None)
    cfg = _cfg_template(
        ns, getattr(args, "broker_host", "127.0.0.1"),
        getattr(args, "broker_port", 1883),
        instance_id=getattr(owner, "instance_id", None),
        broker_username=getattr(owner, "broker_username", "")
        or getattr(args, "broker_username", ""),
        broker_password_file=getattr(owner, "broker_password_file", "")
        or getattr(args, "broker_password_file", ""))
    if seat is not None:
        cfg.agent_id = seat
    return cfg


def split_business_topic(topic: str):
    parsed = parse_business_topic(topic)
    if parsed is None:
        return None, None
    _inst, ns, parts = parsed
    return ns, "/".join(parts)


def parse_business_topic(topic):
    try:
        return parse_v2_business_topic(topic)
    except (AddressError, ValueError, TypeError):
        return None


def validate_response_topic(
    resp_topic,
    *,
    local_ns: str,
    from_ns: str | None,
    msg_id: str,
    sender_id: str,
    local_instance: str | None = None,
    from_instance: str | None = None,
    instance_id: str | None = None,
) -> str | None:
    """校验入站 MQTT5 ResponseTopic：仅允许本/来源实例 6 段业务主题精确匹配。"""
    if local_instance is None and instance_id is not None:
        local_instance = instance_id
    if not isinstance(resp_topic, str):
        return None
    rt = resp_topic.strip()
    if (not rt or len(rt) > TOPIC_MAX_BYTES or rt.startswith("$")
            or "+" in rt or "#" in rt
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in rt)):
        return None
    try:
        local_iid = instance_id_of(None, local_instance)
        from_iid = instance_id_of(None, from_instance) if from_instance else local_iid
    except (AddressError, ValueError, TypeError):
        return None
    pairs: list[tuple[str, str]] = []
    for inst, raw_ns in ((local_iid, local_ns), (from_iid, from_ns)):
        if not isinstance(raw_ns, str) or not raw_ns:
            continue
        try:
            ns = validate_ns(raw_ns)
        except (AddressError, ValueError):
            continue
        if (inst, ns) not in pairs:
            pairs.append((inst, ns))
    mid = str(msg_id or "").strip()
    sid = str(sender_id or "").strip()
    allowed: set[str] = set()
    for inst, ns in pairs:
        for parts in (("tasks", mid, "result"), ("tasks", sid, "results")):
            try:
                allowed.add(build_v2_business_topic(inst, ns, *parts))
            except (AddressError, ValueError, TypeError):
                pass
    return rt if rt in allowed else None

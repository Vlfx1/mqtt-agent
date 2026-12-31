"""批 60 唤醒极简 IM 渲染共享核（T1 落地）：纯 stdlib 实现，供 hooks 与云端共用。"""
from __future__ import annotations

from datetime import datetime

WAKE_BODY_POINTER_UNITS = 28000
WAKE_PROMPT_LIMIT_UNITS = 30000
POINTER_MAX_UNITS = 512


def utf16_units(text: str) -> int:
    return len(str(text or "").encode("utf-16-le")) // 2


def _stamp_for(ts, now_local: datetime) -> str:
    local = _parse_ts(ts)
    if local is None:
        return now_local.strftime("%H:%M")
    local = local.astimezone()
    if local.date() != now_local.date():
        return f"{local.month:02d}-{local.day:02d} {local.strftime('%H:%M')}"
    return local.strftime("%H:%M")


def _parse_ts(raw) -> datetime | None:
    """宽松解析发信方 ts；失败返回 None（调用方回落本机时刻）。"""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        dt = None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
            try:
                dt = datetime.strptime(s, fmt)
                break
            except ValueError:
                continue
        if dt is None:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.now().astimezone().tzinfo)
    return dt


def _im_label(chat: str, room: str) -> str:
    """方式标签三态——私聊 / 多目标私信 / 群聊（非默认房间带房间名）。"""
    if chat == "group":
        return "(群聊)" if room == "default" else f"(群聊:{room})"
    if chat == "broadcast":
        return "(多目标私信)"
    return "(私聊)"


def _im_source(m: dict, local_ns: str | None) -> str:
    """跨 ns 来源消歧——仅当 from_ns 与本席 ns 不同才带 @ns。"""
    sender = str(m.get("from") or "?")
    from_ns = str(m.get("from_ns") or "")
    if local_ns and from_ns and from_ns != local_ns:
        return f"{sender}@{from_ns}"
    return sender


def render_im_items(batch: list[dict], *,
                    now_local: datetime | None = None,
                    local_ns: str | None = None) -> tuple[list[dict], str]:
    """把一批消息渲染成极简 IM items[] 与整批 im_text（五要素 + FYI/静默标记）。"""
    now_local = now_local or datetime.now().astimezone()
    items: list[dict] = []
    chunks: list[str] = []
    total = len(batch)
    for index, m in enumerate(batch, 1):
        mid = str(m.get("id") or "")
        id8 = mid[:8] or "?"
        body = str(m.get("body") or "")
        chat = str(m.get("chat") or "")
        room = str(m.get("room") or "default") if chat == "group" else ""
        sender = _im_source(m, local_ns)
        stamp = _stamp_for(m.get("ts"), now_local)
        header = f"[{stamp}] {sender} {_im_label(chat, room)} #{id8}"
        if total >= 2:
            header += f" ({index}/{total})"
        if m.get("track") is False:
            header += " [FYI/无需回复]"
        if m.get("wake") is False:
            header += " [静默]"
        one = f"{header}\n{body}"
        chunks.append(one)
        item = {
            "id": mid,
            "id8": id8,
            "ts": str(m.get("ts") or ""),
            "from": sender,
            "chat": chat or "private",
            "kind": m.get("kind"),
            "im_text": one,
        }
        if chat == "group":
            item["room"] = room
        items.append(item)
    sep = "\n\n---\n\n" if total >= 2 else "\n\n"
    return items, sep.join(chunks)


def render_group_wake_block(
    room: str,
    rows: list[dict],
    *,
    truncated_count: int = 0,
    truncated_body_ids: set[str] | None = None,
    now_local: datetime | None = None,
    local_ns: str | None = None,
) -> tuple[list[dict], str]:
    """把某个 room 的增量群聊消息渲染成唤醒注入块（省略提示 + 截断尾标）。"""
    enriched: list[dict] = []
    truncated_body_ids = truncated_body_ids or set()
    for row in rows:
        item = dict(row)
        item["chat"] = "group"
        item["room"] = room
        if str(item.get("id") or "") in truncated_body_ids:
            body = str(item.get("body") or "")
            item["body"] = body + "\n…（正文截断）"
        enriched.append(item)
    items, text = render_im_items(
        enriched, now_local=now_local, local_ns=local_ns
    )
    if truncated_count > 0:
        notice = (
            f"… 已省略更早 {truncated_count} 条群聊消息，"
            f'完整上下文请调用 bus_query(scope="group", room="{room}")'
        )
        text = notice + "\n\n" + text
    return items, text


def is_wake_pointer(text: str) -> bool:
    s = str(text or "")
    return s.startswith("[") and "正文过长（" in s and "bus_query(" in s


def _pointer_agent(item: dict, local_ns: str | None, agent: str | None = None) -> str:
    if agent:
        return str(agent)
    raw = str(item.get("agent") or "")
    if raw:
        return raw
    ns = str(item.get("ns") or local_ns or "")
    seat = str(item.get("seat") or item.get("to") or "")
    return f"{ns}/{seat}" if ns and seat else "<ns>/<seat>"


def _clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:max(0, limit - 1)] + "…"


def render_wake_pointer(item: dict, *, local_ns: str | None = None,
                        now_local: datetime | None = None,
                        group: bool | None = None,
                        room: str | None = None,
                        agent: str | None = None) -> str:
    """单条超长消息的极简指针（≤512 UTF-16 单元，不含任何正文切片）。"""
    now_local = now_local or datetime.now().astimezone()
    mid = str(item.get("id") or item.get("msg_id") or "")
    id8 = mid[:8] or "?"
    body = str(item.get("body") or "")
    chars, units = len(body), utf16_units(body)
    sender = _im_source(item, local_ns)
    stamp = _stamp_for(item.get("ts"), now_local)
    who = _pointer_agent(item, local_ns, agent)
    is_group = group if group is not None else (str(item.get("chat") or "") == "group")
    rm = str(room or item.get("room") or "default")
    def compose(sender_text: str, room_text: str) -> str:
        if is_group:
            head = f"[{stamp}] {sender_text} (群:{room_text}) #{id8}"
            guide = (f'bus_query(agent="{who}", scope="group", room="{room_text}", '
                     f'msg_id="{mid}")')
        else:
            head = f"[{stamp}] {sender_text} (私聊) #{id8}"
            guide = f'bus_query(agent="{who}", scope="messages", msg_id="{mid}")'
        return f"{head}\n正文过长（{chars} 字符 / {units} UTF-16 单元），完整内容请调用 {guide}"
    text = compose(sender, rm)
    if utf16_units(text) <= POINTER_MAX_UNITS:
        return text
    for sender_cap, room_cap in ((48, 24), (24, 12), (12, 8)):
        text = compose(_clip(sender, sender_cap), _clip(rm, room_cap))
        if utf16_units(text) <= POINTER_MAX_UNITS:
            break
    return text


def render_wake_prompt(item: dict, *, local_ns: str | None = None,
                       now_local: datetime | None = None,
                       group: bool | None = None,
                       room: str | None = None,
                       agent: str | None = None,
                       limit: int = WAKE_PROMPT_LIMIT_UNITS) -> str:
    """单条唤醒 prompt：正文超 28000 或渲染后超 30000 UTF-16 单元 → 指针。"""
    now_local = now_local or datetime.now().astimezone()
    body = str(item.get("body") or "")
    is_group = group if group is not None else (str(item.get("chat") or "") == "group")
    if utf16_units(body) > WAKE_BODY_POINTER_UNITS:
        return render_wake_pointer(item, local_ns=local_ns, now_local=now_local,
                                   group=is_group, room=room, agent=agent)
    if is_group:
        rm = str(room or item.get("room") or "default")
        msg = dict(item, chat="group", room=rm)
        _items, text = render_group_wake_block(rm, [msg], local_ns=local_ns,
                                               now_local=now_local)
    else:
        _items, text = render_im_items([item], local_ns=local_ns, now_local=now_local)
    if utf16_units(text) > limit:
        return render_wake_pointer(item, local_ns=local_ns, now_local=now_local,
                                   group=is_group, room=room, agent=agent)
    return text


__all__ = [
    "POINTER_MAX_UNITS",
    "WAKE_BODY_POINTER_UNITS",
    "WAKE_PROMPT_LIMIT_UNITS",
    "_im_label",
    "_im_source",
    "_parse_ts",
    "is_wake_pointer",
    "render_group_wake_block",
    "render_im_items",
    "render_wake_pointer",
    "render_wake_prompt",
    "utf16_units",
]

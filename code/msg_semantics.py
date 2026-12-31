"""批63 T1：IN-08 显式 kind/ack_for、三元组核销与向量游标纯函数底座（spec §3.2 T1）。

仅依赖 stdlib + `v2_addressing`（已在 b61 `_V2_ALLOWED_IMPORTERS` 白名单）；零 I/O、零全局可变状态。
边界：信封 `kind`（`notice/reply/ack`）与旧台账列 `pending_outbox.kind`（含 `fyi`）互不混同；
`kind` 缺失的旧消息保留 1.x 判据兼容，显式 `kind` 一律走结构化字段不解析正文 `ack:`。
"""
from __future__ import annotations

import json
from datetime import datetime

from v2_addressing import (
    AddressError,
    MSG_ID_RE,
    advance_vector_cursor,
    normalize_msg_id_ref,
    normalize_origin_ts_ms,
    validate_instance_id,
)

MSG_KINDS = frozenset({"notice", "reply", "ack"})


def normalize_msg_ref(raw: str) -> tuple[str, str]:
    """短码/全 id 引用校验（直接复用 `normalize_msg_id_ref`，8..32 位小写 hex）。"""
    return normalize_msg_id_ref(raw)


def prefix_bounds(prefix: str) -> tuple[str, str | None]:
    """返回 B-Tree 半开区间 `[lo, hi)`（`hi=None` 表示无上界；剥离尾部 U+10FFFF 防 `chr()` 溢出）。"""
    p = str(prefix or "")
    if not p:
        raise ValueError("prefix 不得为空")
    q = p
    while q and ord(q[-1]) >= 0x10FFFF:
        q = q[:-1]
    return (p, None) if not q else (p, q[:-1] + chr(ord(q[-1]) + 1))


def checked_msg_id_prefix(raw, *, max_legacy_len: int = 64) -> str:
    """数据层前缀入口：hex 引用复用 `normalize_msg_id_ref` 严拒 7 位短码/大写/>32 位；非 hex 旧串兼容但拒控制字符/超长。"""
    p = str(raw or "").strip()
    if not p:
        return ""
    try:
        normalize_msg_id_ref(p)
        return p
    except AddressError:
        if all(ch in "0123456789abcdefABCDEF" for ch in p):
            raise ValueError(f"非法 msg_id 短码（须 8..32 位小写 hex，禁 7 位短码/大写）：{p!r}")
        if len(p) > max_legacy_len or any(ord(ch) < 32 for ch in p):
            raise ValueError("非法 msg_id 前缀字符串（含控制字符或超长）")
        return p


def ack_for_list(value) -> list[str]:
    """从 `ack_for` 字段提取合法 32 位小写 hex id（去重保序；非数组返回空表）。"""
    if not isinstance(value, (list, tuple)):
        return []
    out: list[str] = []
    for item in value:
        if isinstance(item, str) and MSG_ID_RE.fullmatch(item) and item not in out:
            out.append(item)
    return out


def ack_for_json(value) -> str:
    return json.dumps(ack_for_list(value), ensure_ascii=False, separators=(",", ":"))


def _non_empty_str(v) -> str:
    return v if isinstance(v, str) and v else ""


def confirmed_ids_for_payload(payload: dict) -> list[str]:
    """入站传输确认 id 判据：显式 `kind` 只读 `ack_for`/`reply_to`，正文 `ack:` 在 `notice` 下不生效。"""
    p = payload if isinstance(payload, dict) else {}
    kind = p.get("kind")
    out: list[str] = []

    def _add(v):
        if isinstance(v, str) and v and v not in out:
            out.append(v)

    if kind == "ack":
        for mid in ack_for_list(p.get("ack_for")):
            _add(mid)
        _add(p.get("reply_to"))
        return out
    if kind in MSG_KINDS:
        if kind == "reply":
            _add(p.get("reply_to"))
        return out
    # 无显式 kind 的旧 1.x 信封：保持既有兼容判据
    body = str(p.get("body") or "")
    if body.startswith("ack:") and body[4:].strip():
        _add(body[4:].strip())
    _add(p.get("reply_to"))
    return out


def replied_ids_for_payload(payload: dict) -> list[str]:
    """业务回票 id 判据：显式 `ack`/`notice` 不写 `replied_at`；`kind` 缺失回落 1.x 非 `ack:` 判据。"""
    p = payload if isinstance(payload, dict) else {}
    kind = p.get("kind")
    rt = p.get("reply_to")
    if kind == "ack" or kind == "notice":
        return []
    if kind == "reply":
        return [rt] if isinstance(rt, str) and rt.strip() else []
    body = str(p.get("body") or "")
    if body.startswith("ack:"):
        return []
    return [rt.strip()] if isinstance(rt, str) and rt.strip() else []


def is_self_sender(payload: dict, *, self_id: str, self_ns: str | None,
                   self_instance: str | None = None) -> bool:
    """自发三元组判定：v2 显式路径必须 `from_ns` 非空且相等，废除 `not from_ns` 伪自发默认。"""
    p = payload if isinstance(payload, dict) else {}
    if str(p.get("from") or "") != str(self_id or ""):
        return False
    from_ns = str(p.get("from_ns") or "")
    v2_explicit = bool(p.get("kind")) or bool(p.get("origin_instance"))
    if v2_explicit:
        if not from_ns or from_ns != (self_ns or ""):
            return False
        o_inst = p.get("origin_instance")
        if o_inst and self_instance and str(o_inst) != str(self_instance):
            return False
        return True
    return (not from_ns) or from_ns == (self_ns or "")


def outbox_target_triple(row: dict) -> tuple[str, str, str, bool]:
    """从 `mcp_outbox` 行解出目标三元组 `(instance, ns, seat, is_group)`。"""
    recip = str(row.get("recipient") or "")
    r_room = str(row.get("room") or "")
    is_group = recip.startswith("group:") or (not recip and bool(r_room))
    inst = str(row.get("recipient_instance") or row.get("instance") or "local")
    ns = str(row.get("recipient_ns") or "")
    seat = str(row.get("recipient_seat") or "")
    if not is_group and (not ns or not seat) and "/" in recip:
        pns, _, pseat = recip.rpartition("/")
        if ":" in pns:
            pinst, _, pns = pns.partition(":")
            if pinst:
                inst = pinst
        ns = ns or pns
        seat = seat or pseat
    return inst, ns, seat, is_group


def outbox_settlement_action(payload: dict, row: dict, *,
                             local_instance: str = "local") -> tuple[str, str] | None:
    """`mcp_outbox` 入站核销判定（纯函数）：返回 `(kind_of_action, reply_or_ack_msg_id)` 或 `None`。

    私信目标三元组非空强制 `(s_inst, s_ns, s_seat) == (t_inst, t_ns, t_seat)`；群分支严格校验
    同实例 `origin_instance`、非自发身份边界与精确 `room`（缺 room 不放行）。第三方冒充/缺 `from_ns`/正文 `ack:` 一律不核销。
    """
    p = payload if isinstance(payload, dict) else {}
    if not isinstance(row, dict):
        return None
    mid = str(row.get("msg_id") or "")
    if not mid:
        return None
    s_inst = str(p.get("origin_instance") or local_instance or "local")
    s_ns = str(p.get("from_ns") or "")
    s_seat = str(p.get("from") or "")
    if not s_ns or not s_seat:
        return None
    t_inst, t_ns, t_seat, is_group = outbox_target_triple(row)
    if is_group:
        kind = p.get("kind")
        rt = p.get("reply_to")
        if kind == "ack" or kind == "notice":
            return None
        body = str(p.get("body") or "")
        if not kind and body.startswith("ack:"):
            return None
        if not isinstance(rt, str) or rt != mid:
            return None
        row_inst = str(row.get("instance") or local_instance or "local")
        row_room = str(row.get("room") or "")
        prow = p.get("room")
        if s_inst != row_inst:
            return None
        if t_ns and s_ns != t_ns:
            return None
        if s_seat == str(row.get("seat_id") or ""):
            return None
        if not row_room or not isinstance(prow, str) or prow != row_room:
            return None
        rid = str(p.get("id") or "")
        return ("reply", rid) if rid else None
    if (s_inst, s_ns, s_seat) != (t_inst, t_ns, t_seat):
        return None
    kind = p.get("kind")
    ack_id = str(p.get("id") or "")
    if kind == "ack":
        targets = ack_for_list(p.get("ack_for"))
        rt = p.get("reply_to")
        if not targets and isinstance(rt, str) and MSG_ID_RE.fullmatch(rt):
            targets = [rt]
        if mid in targets:
            return ("ack", ack_id or mid)
        return None
    if kind in ("notice", "silent"):
        return None
    if kind == "reply":
        rt = p.get("reply_to")
        if isinstance(rt, str) and rt == mid and ack_id:
            return ("reply", ack_id)
        return None
    body = str(p.get("body") or "")
    if body.startswith("ack:") and body[4:].strip() == mid:
        return ("ack", ack_id or mid)
    rt = p.get("reply_to")
    if isinstance(rt, str) and rt == mid and ack_id:
        return ("reply", ack_id)
    return None


def v2_confirm_sender_matches(payload: dict, *, recipient: str, target_ns: str,
                              local_instance: str) -> bool:
    """`pending_outbox` v2 核销发送方三元组校验：目标非空须 `(s_inst, s_ns, s_seat) == (t_inst, t_ns, t_seat)`。

    群 `recipient`（`group:<room>`）严格校验本实例 `origin_instance`、`room` 非空一致与发送方身份非空。
    """
    p = payload if isinstance(payload, dict) else {}
    s_inst = str(p.get("origin_instance") or local_instance or "local")
    s_ns, s_seat = str(p.get("from_ns") or ""), str(p.get("from") or "")
    rec = str(recipient or "")
    if rec.startswith("group:"):
        prow = p.get("room")
        return bool(s_ns and s_seat and s_inst == (local_instance or "local")
                    and isinstance(prow, str) and prow == rec.split(":", 1)[1])
    t_seat, t_ns = rec, str(target_ns or "")
    t_inst = str(local_instance or "local")
    if "/" in rec:
        pns, _, t_seat = rec.rpartition("/")
        if ":" in pns:
            t_inst, _, pns = pns.partition(":")
        t_ns = pns
    return bool(s_ns and s_seat and t_ns and t_seat
                and (s_inst, s_ns, s_seat) == (t_inst, t_ns, t_seat))


def validate_vec(vec, *, label: str = "vec") -> dict[str, int]:
    """严格校验 `{origin_instance: 非负 int}` 向量结构（拒 bool/浮点/字符串/负数/非法实例键）。"""
    if not isinstance(vec, dict):
        raise ValueError(f"{label} 必须是对象")
    out: dict[str, int] = {}
    for k, v in vec.items():
        try:
            ik = validate_instance_id(k)
        except ValueError as exc:
            raise ValueError(f"{label} 键非法 origin_instance：{k!r}") from exc
        if isinstance(v, bool) or not isinstance(v, int) or v < 0:
            raise ValueError(f"{label}[{k!r}] 必须为非负整数（拒 bool/浮点/字符串/负数）")
        out[ik] = v
    return out


def norm_group_ts_ms(sender_ts_ms, arrival_ms: int, prev_origin_ts_ms=None) -> int:
    """薄包装 `normalize_origin_ts_ms`（非负整数校验）。"""
    return normalize_origin_ts_ms(sender_ts_ms, arrival_ms, prev_origin_ts_ms)


def advance_vec(vec: dict, origin_instance: str, seq: int) -> dict:
    """薄包装 `advance_vector_cursor`（纯函数返回新 dict 不修改入参）。"""
    return advance_vector_cursor(vec, origin_instance, seq)


def parse_iso_ts_ms(ts_str, default_ms: int) -> int:
    """把 ISO `ts` 转毫秒整数；失败/缺失回落 `default_ms`（保持非负整数）。"""
    if isinstance(ts_str, (int, float)) and not isinstance(ts_str, bool) and ts_str >= 0:
        v = int(ts_str)
        return v if v > 10_000_000_000 else v * 1000
    s = str(ts_str or "").strip()
    if s:
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            return max(0, int(dt.timestamp() * 1000))
        except ValueError:
            pass
    return max(0, int(default_ms))


def make_address_error(message: str, hint: str = "") -> AddressError:
    return AddressError(message, hint=hint or "请按 IN-08 契约传入合法 msg_id / 向量游标")

"""v2.0 统一三元组寻址、主题编码、CLI -c 判定与联邦游标纯函数底座（批 61 T1）。

零副作用、仅依赖 Python 标准库：不读环境变量/文件、不触网络、不 import 1.17.x 模块。
规范真源：`docs/guides/v2.0-protocol-and-api-contract.md`（`IN-01`/`IN-06`/`IN-07`/`IN-08`）。
"""
from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from urllib.parse import unquote_to_bytes

__all__ = [
    "INSTANCE_ID_RE", "NS_SEG_RE", "SEAT_ID_RE", "ROOM_RE", "MSG_ID_RE",
    "MSG_PREFIX_RE", "RESERVED_SEATS", "RESERVED_NS", "NS_MAX_SEGMENTS",
    "NS_MAX_BYTES", "TOPIC_MAX_BYTES", "MAX_CLOCK_SKEW_MS", "DEFAULT_MAX_HOPS",
    "AddressError", "Address", "validate_instance_id", "validate_ns",
    "validate_seat_id", "validate_room", "parse_address", "parse_agent_arg",
    "parse_to_arg", "format_address", "encode_ns_topic", "decode_ns_topic",
    "build_v2_topic", "parse_v2_topic", "build_v2_business_topic",
    "parse_v2_business_topic", "classify_cli_config_arg",
    "validate_federation_hop", "group_sort_key", "advance_vector_cursor",
    "normalize_msg_id_ref", "normalize_origin_ts_ms",
]

INSTANCE_ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,62}$")
NS_SEG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}$")
SEAT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
ROOM_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,31}$")
MSG_ID_RE = re.compile(r"^[0-9a-f]{32}$")
MSG_PREFIX_RE = re.compile(r"^[0-9a-f]{8,32}$")

RESERVED_SEATS = frozenset({"webui-gateway", "human-user", "humanuser", "all", "self"})
RESERVED_NS = frozenset({"public"})

NS_MAX_SEGMENTS = 8
NS_MAX_BYTES = 128
TOPIC_MAX_BYTES = 256
MAX_CLOCK_SKEW_MS = 30000
DEFAULT_MAX_HOPS = 4

_NON_ROUTABLE_SEATS = frozenset({"all", "self"})
_BAD_PERCENT_RE = re.compile(r"%(?![0-9A-F]{2})")
_TOPIC_PART_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_WIN_DRIVE_ABS_RE = re.compile(r"^[A-Za-z]:[\\/]")
_FILE_PREFIXES = ("./", "../", ".\\", "..\\", "~/", "~\\", "/")
_DEPRECATED_AT_MSG = "v2 已弃用 @，请用 <ns>/<seat> 或 <instance_id>:<ns>/<seat>"
_HOST_HINT = (
    "instance_id 非主机/网络地址：须匹配 ^[a-z0-9][a-z0-9-]{1,62}$，"
    "禁止 ://、host:port、域名、IPv4/IPv6 与端口形态"
)


class AddressError(ValueError):
    """v2 寻址/游标纯函数统一异常（继承 ValueError，携带 code/message/hint）。"""

    def __init__(self, message: str, *, hint: str = "", code: str = "invalid_args"):
        super().__init__(message)
        self.code = code
        self.message = str(message)
        self.hint = str(hint) if hint else (
            "请按 v2 契约检查字符集与结构（[instance_id:]<ns>/<seat>，详见 IN-01）"
        )


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _check_text(raw, label: str) -> str:
    if not isinstance(raw, str):
        raise AddressError(f"{label} 必须是字符串，实得 {type(raw).__name__}")
    if not raw or raw != raw.strip() or any(ch.isspace() for ch in raw):
        raise AddressError(f"{label} 为空或含空白字符/首尾空白：{raw!r}",
                           hint="地址、msg_id 与 -c 参数均不得为空或包含任何空白字符")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        raise AddressError(f"{label} 含控制字符", hint="禁止控制字符与 NUL")
    return raw


def validate_instance_id(value: str) -> str:
    """校验持久实例标识 instance_id（长度 2..63，禁单字符防 Windows 盘符）。"""
    if not isinstance(value, str) or not INSTANCE_ID_RE.fullmatch(value):
        raise AddressError(f"非法 instance_id：{value!r}",
                           hint="instance_id 须匹配 ^[a-z0-9][a-z0-9-]{1,62}$（≥2 字符，禁 . : / 大写）")
    return value


def validate_ns(ns: str) -> str:
    """校验 v2 namespace：小写多段 slug、≤8 段、总长 ≤128B、首段非纯数字端口形态。

    `public` 属于 `RESERVED_NS`（系统空间保留名，禁止普通建空间占用），但作为路由空间合法。
    """
    if not isinstance(ns, str) or not ns or ns != ns.strip():
        raise AddressError(f"非法 namespace（空串、非字符串或含首尾空白）：{ns!r}")
    if len(ns.encode("utf-8")) > NS_MAX_BYTES:
        raise AddressError(f"namespace 超长（>{NS_MAX_BYTES}B）：{ns!r}", hint="ns 总 UTF-8 长度须 ≤128B")
    if ns.startswith("/") or ns.endswith("/") or "//" in ns:
        raise AddressError(f"namespace 含空段或首尾斜杠：{ns!r}")
    segs = ns.split("/")
    if len(segs) > NS_MAX_SEGMENTS:
        raise AddressError(f"namespace 段数超限（>{NS_MAX_SEGMENTS}）：{ns!r}", hint="ns 最多 8 段")
    for seg in segs:
        if seg in (".", "..") or not NS_SEG_RE.fullmatch(seg):
            raise AddressError(f"namespace 段非法：{seg!r}（来自 {ns!r}）",
                               hint="ns 每段须匹配 ^[a-z0-9][a-z0-9._-]{0,62}$，禁 . .. 段及 : @ % $ 空白 大写 通配符")
    if segs[0].isdigit():
        raise AddressError(f"namespace 首段不得为纯数字（疑似 host:port 端口形态）：{ns!r}",
                           hint="ns 首段须含至少一个字母（端口/纯数字首段会与 instance: 分隔混淆）")
    return ns


def _validate_seat_segment(seat: str) -> str:
    if not isinstance(seat, str) or not SEAT_ID_RE.fullmatch(seat):
        raise AddressError(f"非法 seat id：{seat!r}",
                           hint="seat 须匹配 ^[a-z0-9][a-z0-9._-]{0,63}$（小写字母/数字开头，≤64 字符）")
    if seat in _NON_ROUTABLE_SEATS:
        raise AddressError(f"保留 token 不能作为字面 seat 段：{seat!r}",
                           hint="`all` 为群广播保留字，`self` 仅为 to 整串别名，均非具体席位 id")
    return seat


def validate_seat_id(seat: str, *, allow_reserved: bool = False) -> str:
    """校验 seat 语法；`allow_reserved=False` 时连保留注册名一并拒绝（用于普通注册）。"""
    _validate_seat_segment(seat)
    if not allow_reserved and seat in RESERVED_SEATS:
        raise AddressError(f"保留席位名禁止普通注册/认领：{seat!r}",
                           hint=f"保留名单：{sorted(RESERVED_SEATS)}")
    return seat


def validate_room(room: str) -> str:
    """校验群房间名（1..32 字符，小写 slug，禁 . .. / : 空白）。"""
    if not isinstance(room, str) or not ROOM_RE.fullmatch(room):
        raise AddressError(f"非法 room：{room!r}",
                           hint="room 须匹配 ^[a-z0-9][a-z0-9._-]{0,31}$（禁 . .. / 空白，≤32 字符）")
    return room


@dataclass(frozen=True)
class Address:
    """v2 结构化三元组寻址真源 `{instance, ns, seat}`（instance 恒为完整 instance_id）。"""

    instance: str
    ns: str
    seat: str

    def __post_init__(self) -> None:
        validate_instance_id(self.instance)
        validate_ns(self.ns)
        _validate_seat_segment(self.seat)

    def as_dict(self) -> dict:
        return {"instance": self.instance, "ns": self.ns, "seat": self.seat}


def _parse_parts(
    raw, local_instance: str | None, allow_bare_seat: bool, default_ns: str | None
) -> tuple[str | None, str, str]:
    """内部解析核：`local_instance=None` 时无 instance 前缀返回 `inst=None`（纯语法判定用）。"""
    _check_text(raw, "地址")
    if "@" in raw:
        raise AddressError(f"{_DEPRECATED_AT_MSG}（原串 {raw!r}）", hint=_DEPRECATED_AT_MSG)
    if "://" in raw or raw.count(":") > 1:
        raise AddressError(f"地址含多个 ':' 或 '://'（疑似 URL/IPv6/host:port）：{raw!r}", hint=_HOST_HINT)
    if ":" in raw:
        inst_part, ns_seat = raw.split(":", 1)
        if "/" in inst_part:
            raise AddressError(f"':' 分隔符位置错误（须位于首个 '/' 之前）：{raw!r}",
                               hint="instance_id 不得含 '/'，ns 段内禁止出现 ':'")
        if "/" not in ns_seat:
            raise AddressError(f"冒号后缺少 '/<seat>'（疑似 host:port）：{raw!r}",
                               hint="跨实例格式为 <instance_id>:<ns>/<seat>，须含 '/'；instance_id 非主机端口")
        inst = validate_instance_id(inst_part)
    else:
        inst = validate_instance_id(local_instance) if local_instance is not None else None
        ns_seat = raw
    if "/" in ns_seat:
        ns_part, seat_part = ns_seat.rsplit("/", 1)
        return inst, validate_ns(ns_part), _validate_seat_segment(seat_part)
    if not allow_bare_seat:
        raise AddressError(f"地址缺少 space（<ns>/）段，得到裸 id：{ns_seat!r}",
                           hint="v2 显式地址/agent 禁裸 id，请用 <ns>/<seat> 或 <instance_id>:<ns>/<seat>")
    if default_ns is None:
        raise AddressError("裸 seat 解析未提供 default_ns",
                           hint="请提供合法 default_ns 或改用 <ns>/<seat> 完整写法")
    return inst, validate_ns(default_ns), _validate_seat_segment(ns_seat)


def parse_address(
    raw: str, *, local_instance: str, allow_bare_seat: bool = False, default_ns: str | None = None
) -> Address:
    """解析 `[instance_id:]<ns>/<seat>`（多段 ns 用 rsplit 切 seat；可选显式裸 seat 继承）。

    省略 instance 前缀时归到 `local_instance`；裸 seat 仅在 `allow_bare_seat=True`
    且给出合法 `default_ns` 时放行。全部错误抛 `AddressError`（code/hint 齐全）。
    """
    validate_instance_id(local_instance)
    inst, ns_part, seat_part = _parse_parts(raw, local_instance, allow_bare_seat, default_ns)
    assert inst is not None
    return Address(instance=inst, ns=ns_part, seat=seat_part)


def parse_agent_arg(raw: str, *, local_instance: str) -> Address:
    """解析 MCP/CLI 显式 `agent` 参数：凡显式传入必带 space，裸 id 必拒（invalid_args + hint）。"""
    addr = parse_address(raw, local_instance=local_instance, allow_bare_seat=False)
    if addr.seat == "webui-gateway":
        raise AddressError("webui-gateway 为保留网关身份，不可作 actor",
                           hint="请改用实际业务席位全称作 agent；向网关投递请通过 to 指定收件人",
                           code="forbidden")
    return addr


def parse_to_arg(
    raw: str, *, local_instance: str, actor_ns: str, actor_seat: str
) -> Address:
    """解析 `to` 目标：`self` 归一到 actor；省 space 继承 `actor_ns`；支持远端三元组。"""
    if isinstance(raw, str) and raw == "self":
        validate_instance_id(local_instance)
        validate_ns(actor_ns)
        _validate_seat_segment(actor_seat)
        return Address(instance=local_instance, ns=actor_ns, seat=actor_seat)
    return parse_address(raw, local_instance=local_instance, allow_bare_seat=True, default_ns=actor_ns)


def format_address(addr: Address, *, local_instance: str | None = None) -> str:
    """序列化为唯一规范字符串：同实例给 `local_instance` 输出 `<ns>/<seat>`，否则全限定。"""
    if not isinstance(addr, Address):
        raise AddressError(f"format_address 需要 Address 实例，实得 {type(addr).__name__}")
    if local_instance is not None:
        validate_instance_id(local_instance)
        if addr.instance == local_instance:
            return f"{addr.ns}/{addr.seat}"
    return f"{addr.instance}:{addr.ns}/{addr.seat}"


def encode_ns_topic(ns: str) -> str:
    """把 v2 `ns` 编码成单个 MQTT 主题 level（'/' → 大写 '%2F'，其余合法字符原样）。"""
    validate_ns(ns)
    return ns.replace("/", "%2F")


def decode_ns_topic(encoded: str) -> str:
    """解码 `<ns_encoded>` 并强制 `encode(decode(s)) == s` 唯一规范往返校验。"""
    _check_text(encoded, "<ns_encoded>")
    if "/" in encoded or "+" in encoded or "#" in encoded or encoded.startswith("$"):
        raise AddressError(f"<ns_encoded> 必须是单个非通配主题 level（不含 / + #，不以 $ 开头）：{encoded!r}")
    if _BAD_PERCENT_RE.search(encoded):
        raise AddressError(f"<ns_encoded> 含非规范 percent 转义（须两位大写 hex）：{encoded!r}",
                           hint="'/' 必须编码为大写 %2F，禁止小写 %2f 或裸 %")
    try:
        ns = unquote_to_bytes(encoded).decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise AddressError(f"<ns_encoded> percent 解码非合法 UTF-8：{encoded!r}") from exc
    validate_ns(ns)
    if encode_ns_topic(ns) != encoded:
        raise AddressError(f"<ns_encoded> 非唯一规范编码（往返不一致）：{encoded!r} -> {ns!r}",
                           hint="禁止对 unreserved 字符做非必要转义（如 %6F），须满足 encode(decode(s)) == s")
    return ns


def build_v2_topic(instance_id: str, ns: str, *parts: str) -> str:
    """构造 `v2/<instance_id>/<ns_encoded>/<parts...>` 主题并校验固定 level 与 256B 上限。"""
    validate_instance_id(instance_id)
    enc = encode_ns_topic(ns)
    clean_parts = []
    for part in parts:
        if not isinstance(part, str) or not _TOPIC_PART_RE.fullmatch(part):
            raise AddressError(f"v2 主题后缀段非法：{part!r}",
                               hint="后缀段须匹配 ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$（禁 / + # $ 空白与控制符）")
        clean_parts.append(part)
    topic = f"v2/{instance_id}/{enc}" + ("/" + "/".join(clean_parts) if clean_parts else "")
    if len(topic.encode("utf-8")) > TOPIC_MAX_BYTES:
        raise AddressError(f"v2 主题超过 {TOPIC_MAX_BYTES}B 上限：{len(topic.encode('utf-8'))}B",
                           hint="缩短 ns 或后缀参数，确保完整主题 UTF-8 字节数 ≤256B")
    return topic


def parse_v2_topic(topic: str) -> tuple[str, str, tuple[str, ...]]:
    """解析并校验 v2 固定层级主题为 `(instance_id, ns, parts_tuple)`（非规范编码拒收）。"""
    _check_text(topic, "v2 主题")
    segs = topic.split("/")
    if len(segs) < 3 or segs[0] != "v2":
        raise AddressError(f"非 v2 主题树（须以 'v2/' 开头且至少 3 段）：{topic!r}")
    inst = validate_instance_id(segs[1])
    ns = decode_ns_topic(segs[2])
    parts = segs[3:]
    rebuilt = build_v2_topic(inst, ns, *parts)
    if rebuilt != topic:
        raise AddressError(f"v2 主题非规范形：{topic!r} != {rebuilt!r}")
    return inst, ns, tuple(parts)


def _check_business_suffix(parts) -> tuple[str, str, str]:
    """校验业务主题后缀 3 段恰为 IN-06 §6.3 六套模板之一（seat/room/msg_id 按专用正则）。"""
    if isinstance(parts, (str, bytes)) or len(parts) != 3 or not all(isinstance(p, str) for p in parts):
        raise AddressError("v2 业务主题后缀必须恰为 3 段字符串（agents/tasks/groups 固定模板）",
                           hint="后缀形如 agents/<seat>/card、tasks/<seat>/inbox、tasks/<32hex>/result、groups/<room>/messages")
    a, b, c = parts
    ok = False
    if a == "agents" and c in ("card", "status"):
        ok = bool(SEAT_ID_RE.fullmatch(b)) and b not in _NON_ROUTABLE_SEATS
    elif a == "tasks" and c in ("inbox", "results"):
        ok = bool(SEAT_ID_RE.fullmatch(b)) and b not in _NON_ROUTABLE_SEATS
    elif a == "tasks" and c == "result":
        ok = bool(MSG_ID_RE.fullmatch(b))
    elif a == "groups" and c == "messages":
        ok = bool(ROOM_RE.fullmatch(b))
    if not ok:
        raise AddressError(f"非法 v2 业务主题模板/标识段：{(a, b, c)!r}",
                           hint="须为 6 套固定业务模板之一，且 seat 匹配 SEAT_ID_RE、room 匹配 ROOM_RE、result 的 msg_id 为完整 32 位小写 hex")
    return (a, b, c)


def build_v2_business_topic(instance_id: str, ns: str, *parts: str) -> str:
    """构造严格 6 段 v2 业务主题 `v2/<iid>/<ns_enc>/<资源类>/<标识>/<动作>`（≤256B）。

    与 `build_v2_topic`（通用拼接，兼容 v1 旧向量）分工：联邦/新业务路径一律用本函数。
    """
    validate_instance_id(instance_id)
    enc = encode_ns_topic(ns)
    a, b, c = _check_business_suffix(parts)
    topic = f"v2/{instance_id}/{enc}/{a}/{b}/{c}"
    n = len(topic.encode("utf-8"))
    if n > TOPIC_MAX_BYTES:
        raise AddressError(f"v2 业务主题超过 {TOPIC_MAX_BYTES}B（256B）上限：{n}B",
                           hint="缩短 ns 或 seat/room，确保完整主题 UTF-8 字节数 ≤256B")
    return topic


def parse_v2_business_topic(topic: str) -> tuple[str, str, tuple[str, ...]]:
    """按固定索引解析严格 6 段 v2 业务主题，返回 `(instance_id, ns, (资源类, 标识, 动作))`。"""
    _check_text(topic, "v2 业务主题")
    segs = topic.split("/")
    if len(segs) != 6 or segs[0] != "v2":
        raise AddressError(f"v2 业务主题须恰为 6 段且以 'v2' 开头：{topic!r}",
                           hint="固定层级 v2/<instance_id>/<ns_encoded>/<资源类>/<标识>/<动作>，禁按最长前缀猜切")
    inst = validate_instance_id(segs[1])
    ns = decode_ns_topic(segs[2])
    parts = _check_business_suffix(tuple(segs[3:]))
    if build_v2_business_topic(inst, ns, *parts) != topic:
        raise AddressError(f"v2 业务主题非规范形：{topic!r}")
    return inst, ns, tuple(parts)


def classify_cli_config_arg(raw: str) -> str:
    """CLI `-c` 确定性分类纯函数：返回 `"file"` / `"address"` / `"bare_seat"`（不触文件系统）。

    真值表顺序：显式文件特征（`.toml`/`./`/`../`/`~`/反斜杠/绝对路径/盘符绝对路径）→ `"file"`；
    其余含 `@` 一律拒绝；含 `/` 或 `:` 必须为合法 `[instance_id:]<ns>/<seat>` → `"address"`
    （非法则 fail-closed 抛错，绝不回落当相对文件路径）；无 `/` 无 `:` 合法非保留 seat → `"bare_seat"`。
    """
    _check_text(raw, "-c 参数")
    low = raw.lower()
    if low.endswith(".toml") or raw.startswith(_FILE_PREFIXES) or "\\" in raw or _WIN_DRIVE_ABS_RE.match(raw):
        return "file"
    if "@" in raw:
        raise AddressError(f"{_DEPRECATED_AT_MSG}（-c 参数 {raw!r}）", hint=_DEPRECATED_AT_MSG)
    if "/" in raw or ":" in raw:
        _parse_parts(raw, None, False, None)
        return "address"
    if SEAT_ID_RE.fullmatch(raw) and raw not in RESERVED_SEATS:
        return "bare_seat"
    raise AddressError(f"-c 裸短名非法或为保留名：{raw!r}",
                       hint="裸短名须为非保留 seat id（多命中 fail-closed），或用 <ns>/<seat> / 显式 .toml 路径")


def validate_federation_hop(hops, max_hops, seen_instances, current_instance) -> bool:
    """联邦入站防环纯校验：跳数在 `[0, max_hops]` 内、seen 元素合法且 current 未途经。"""
    if not _is_int(hops) or not _is_int(max_hops) or max_hops < 0:
        raise AddressError("hops 与 max_hops 必须为非负整数（不接受布尔值）")
    if hops < 0:
        raise AddressError(f"hops 不得为负整数：{hops}", hint="hops 为非负整数，origin 首发为 0")
    if hops > max_hops:
        raise AddressError(f"联邦路由跳数超限：hops={hops} max_hops={max_hops}",
                           hint="hops 超过 max_hops 硬上限，防环策略要求丢弃并记录降噪审计", code="forbidden")
    cur = validate_instance_id(current_instance)
    if isinstance(seen_instances, (str, bytes)) or not isinstance(seen_instances, Iterable):
        raise AddressError("seen_instances 必须是 instance_id 列表/集合，不能是字符串")
    seen = [validate_instance_id(item) for item in seen_instances]
    if cur in seen:
        raise AddressError(f"联邦路由环：current_instance={cur} 已在 seen_instances 中",
                           hint="途经实例重复出现说明出现环路，拒绝转发并丢弃", code="forbidden")
    return True


def group_sort_key(ts_ms, origin_instance, msg_id) -> tuple[int, str, str]:
    """群展示排序键 `(ts_ms, origin_instance, msg_id)`（ts_ms 为非负 int 毫秒，msg_id 全 32hex）。"""
    if not _is_int(ts_ms) or ts_ms < 0:
        raise AddressError(f"group_sort_key 的 ts_ms 必须为非负整数：{ts_ms!r}")
    inst = validate_instance_id(origin_instance)
    if not isinstance(msg_id, str) or not MSG_ID_RE.fullmatch(msg_id):
        raise AddressError(f"group_sort_key 的 msg_id 必须为完整 32 位小写 hex：{msg_id!r}",
                           hint="排序与主键用完整 msg_id，短码前缀仅用于查询定位")
    return (ts_ms, inst, msg_id)


def advance_vector_cursor(vec, origin_instance, seq) -> dict:
    """每 origin 向量完整性游标单调推进（返回新 dict，不改入参，乱序小 seq 不回退）。"""
    if not isinstance(vec, Mapping):
        raise AddressError(f"向量游标必须是 mapping，实得 {type(vec).__name__}")
    out: dict[str, int] = {}
    for k, v in vec.items():
        inst_k = validate_instance_id(k)
        if not _is_int(v) or v < 0:
            raise AddressError(f"向量游标值必须为非负整数：{k}={v!r}")
        out[inst_k] = v
    inst = validate_instance_id(origin_instance)
    if not _is_int(seq) or seq < 0:
        raise AddressError(f"向量游标 seq 必须为非负整数：{seq!r}")
    old = out.get(inst)
    out[inst] = seq if old is None else max(old, seq)
    return out


def normalize_msg_id_ref(raw) -> tuple[str, str]:
    """归一化 `msg_id` 引用：仅接受 8..32 位小写 hex，返回 `("full"|"prefix", val)`。"""
    if not isinstance(raw, str) or raw != raw.strip() or not MSG_PREFIX_RE.fullmatch(raw):
        raise AddressError(f"非法 msg_id 或短码引用：{raw!r}",
                           hint="仅接受 8..32 位小写十六进制 [0-9a-f]（禁大写、短于 8 位或带 ack: 前缀）")
    return ("full", raw) if len(raw) == 32 else ("prefix", raw)


def normalize_origin_ts_ms(
    sender_ts_ms, arrival_ms, prev_origin_ts_ms=None, *, max_skew_ms=MAX_CLOCK_SKEW_MS
) -> int:
    """按时钟偏移上限与每 origin 单调性归一排序 ts_ms（公式见契约 IN-08）。"""
    if not _is_int(sender_ts_ms) or sender_ts_ms < 0 or not _is_int(arrival_ms) or arrival_ms < 0:
        raise AddressError("sender_ts_ms 与 arrival_ms 必须为非负整数")
    if not _is_int(max_skew_ms) or max_skew_ms < 0:
        raise AddressError("max_skew_ms 必须为非负整数")
    if prev_origin_ts_ms is not None and (not _is_int(prev_origin_ts_ms) or prev_origin_ts_ms < 0):
        raise AddressError("prev_origin_ts_ms 必须为 None 或非负整数")
    t = min(max(sender_ts_ms, arrival_ms - max_skew_ms), arrival_ms + max_skew_ms)
    if prev_origin_ts_ms is not None and prev_origin_ts_ms > t:
        t = prev_origin_ts_ms
    return t

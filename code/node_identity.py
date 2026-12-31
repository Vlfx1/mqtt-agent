"""批62 T1：节点身份模型纯函数底座（IN-05 / spec §二.2 契约 D）。

仅依赖 stdlib + `v2_addressing.validate_instance_id`；不读 MQTT/文件、不 import
`common_*`（保持零循环依赖，供 `common_proto`/WebUI/CLI 共同调用）。

职责分离：
  - `machine_id`：同机内部机器指纹（仅用于同机 PID 判活守卫）；
  - `instance_id`：所属实例标识（单机批 62 默认 `"local"`，env `MQTT_AGENT_INSTANCE_ID`
    非空时须通过 `validate_instance_id`，非法 fail-closed 抛 `ValueError`）；
  - `node_name`：人类可读托管节点名（非空）；
  - `connection_mode`：`local` / `cloud-wake` / `federated`；
  - `machine_local`：三态 `True`/`False`/`None`（未知不塌缩为 False）。
"""
from __future__ import annotations

import os
import re
import socket
from pathlib import Path

from v2_addressing import validate_instance_id

CONNECTION_MODES = frozenset({"local", "cloud-wake", "federated"})
_HEX8_RE = re.compile(r"^[0-9a-f]{8}$", re.IGNORECASE)


def local_instance_id() -> str:
    """运行时读 `MQTT_AGENT_INSTANCE_ID`；仅未设或空串 `""` 返 `"local"`，非空非法（含首尾空白）抛 `ValueError`。"""
    raw = os.environ.get("MQTT_AGENT_INSTANCE_ID")
    if raw is None or raw == "":
        return "local"
    try:
        return validate_instance_id(raw)
    except ValueError as exc:
        raise ValueError(f"MQTT_AGENT_INSTANCE_ID 非法（fail-closed）：{raw!r}") from exc


def _instance_dirs(cfg=None, data_dir=None) -> list:
    """待探测 `instance-id` 的持久目录（显式 data_dir > cfg.home > MQTT_AGENT_HOME + 同级 webui-data）。"""
    out = []
    homes = []
    if data_dir is not None:
        out.append(data_dir)
    cfg_home = getattr(cfg, "home", None) if cfg is not None else None
    if cfg_home not in (None, ""):
        out.append(cfg_home)
        homes.append(cfg_home)
        try:
            root = getattr(cfg, "home_root", None)
            if root is not None and root not in out:
                out.append(root)
                homes.append(root)
        except Exception:  # noqa: BLE001 — 非 Config 宿主无 home_root 时忽略
            pass
    env_home = os.environ.get("MQTT_AGENT_HOME")
    if env_home:
        out.append(env_home)
        homes.append(env_home)
    for home in homes:
        try:
            sibling = Path(home).expanduser().parent / "webui-data"
        except (TypeError, ValueError, OSError):
            continue
        out.append(sibling)
    uniq = []
    seen = set()
    for item in out:
        try:
            key = str(item)
        except Exception:  # noqa: BLE001
            continue
        if key not in seen:
            seen.add(key)
            uniq.append(item)
    return uniq


def resolve_instance_id(cfg=None, data_dir=None) -> str:
    """统一 instance_id 解析：cfg.instance_id > env > 持久 instance-id（data_dir/cfg.home/MQTT_AGENT_HOME）> "local"。

    空串视为未设置并继续回落；非空非法值 fail-closed 抛 ValueError。
    """
    if cfg is not None:
        raw = getattr(cfg, "instance_id", None)
        if raw is not None and not isinstance(raw, str):
            raise ValueError(f"cfg.instance_id 非法（fail-closed）：{raw!r}")
        if raw not in (None, ""):
            try:
                return validate_instance_id(raw)
            except ValueError as exc:
                raise ValueError(f"cfg.instance_id 非法（fail-closed）：{raw!r}") from exc
    raw_env = os.environ.get("MQTT_AGENT_INSTANCE_ID")
    if raw_env is not None and raw_env != "":
        return local_instance_id()
    dirs = _instance_dirs(cfg, data_dir)
    if dirs:
        from instance_store import read_instance_id
        for d in dirs:
            got = read_instance_id(d)
            if got is not None:
                return got
    return "local"


def local_node_name() -> str:
    """`MQTT_AGENT_NODE_NAME` → 系统 hostname → `"local-node"`，恒非空字符串。"""
    env = os.environ.get("MQTT_AGENT_NODE_NAME")
    if isinstance(env, str) and env.strip():
        return env.strip()
    try:
        host = socket.gethostname()
    except OSError:
        host = ""
    if isinstance(host, str) and host.strip():
        return host.strip()
    return "local-node"


def _valid_mode(value) -> str | None:
    return value if isinstance(value, str) and value in CONNECTION_MODES else None


def _clean_str(value) -> str | None:
    if not isinstance(value, str):
        return None
    s = value.strip()
    return s or None


def infer_connection_mode(card, status) -> str:
    """显式合法 `connection_mode`（status 优先于 card）→ `holder` 以 `cloud-` 开头判 `cloud-wake` → `"local"`。"""
    st = status if isinstance(status, dict) else {}
    cd = card if isinstance(card, dict) else {}
    for src in (st, cd):
        m = _valid_mode(src.get("connection_mode"))
        if m is not None:
            return m
    holder = _clean_str(st.get("holder")) or _clean_str(cd.get("holder")) or ""
    if holder.startswith("cloud-"):
        return "cloud-wake"
    return "local"


def infer_machine_local(card, status, *, my_machine_id, my_instance_id,
                        connection_mode) -> bool | None:
    """三态 `machine_local`：非 local 连接或异实例恒 False；缺 machine/不可比返 None。"""
    if connection_mode != "local":
        return False
    st = status if isinstance(status, dict) else {}
    cd = card if isinstance(card, dict) else {}
    iid = _clean_str(st.get("instance_id")) or _clean_str(cd.get("instance_id"))
    want_iid = str(my_instance_id or "local")
    if iid is not None and iid != want_iid:
        return False
    m = _clean_str(st.get("machine")) or _clean_str(cd.get("machine"))
    if m is None:
        return None
    mid = _clean_str(my_machine_id)
    if mid is None:
        return None
    m_hex, l_hex = bool(_HEX8_RE.fullmatch(m)), bool(_HEX8_RE.fullmatch(mid))
    if m_hex and l_hex:
        return m.lower() == mid.lower()
    if l_hex and not m_hex:
        # 8-hex 本地 machine_id 与人类可读主机名标签跨空间不可比（同 resolve_machine）。
        return None
    return m.lower() == mid.lower()


def can_probe_local_pid(connection_mode, machine_local) -> bool:
    """仅 `connection_mode == "local"` 且 `machine_local is True` 才允许本机 PID 判活。"""
    return connection_mode == "local" and machine_local is True


def seat_node_fields(card, status, *, my_machine_id, my_instance_id) -> dict:
    """席位投影 4 字段（对端 `instance_id` 非法投影 `None` 不抛错，缺省回落本实例合法 id）。"""
    st = status if isinstance(status, dict) else {}
    cd = card if isinstance(card, dict) else {}
    conn = infer_connection_mode(cd, st)
    m_local = infer_machine_local(
        cd, st, my_machine_id=my_machine_id, my_instance_id=my_instance_id,
        connection_mode=conn)
    raw_v = st.get("instance_id") if st.get("instance_id") is not None else cd.get("instance_id")
    cand = raw_v if isinstance(raw_v, str) and raw_v and raw_v == raw_v.strip() else None
    try:
        if raw_v is None:
            iid = validate_instance_id(str(my_instance_id or "local"))
        else:
            iid = validate_instance_id(cand) if cand is not None else None
    except ValueError:
        iid = None
    node_name = (_clean_str(st.get("node_name")) or _clean_str(cd.get("node_name"))
                 or _clean_str(st.get("machine")) or _clean_str(cd.get("machine"))
                 or local_node_name())
    return {"instance_id": iid, "node_name": node_name,
            "connection_mode": conn, "machine_local": m_local}

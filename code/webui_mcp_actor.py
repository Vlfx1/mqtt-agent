"""批39 T2 / 批62 T2：云端 MCP actor 门控 + 席位登记 CLI（从 webui_mcp_tools.py 下沉）。

边界（spec §3.2 T2 / 契约 A / D-2b / D-9）：
  · `webui_mcp_tools` re-export `_ToolErr`/`_resolve_actor`/`cli_mcp_seat`；
  · 云端 `/mcp` 的 `agent`/`to` 一律走 `v2_addressing` 严格校验 `<ns>/<seat>`：
    拒 `@`、拒裸 id、拒单机阶段异实例前缀；错误走 `_ToolErr`（code 为 v2 码）；
  · `cli_mcp_seat` 兼容 `<ns>/<seat>` 与旧 `<id>@<ns>`（仅运维 CLI 兼容，工具面不双读）；
  · 本模块只依赖 `webui_archive.Archive`，绝不 import `webui_mcp_tools`（防循环依赖）。
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from common_config import _validate_agent_id, _validate_namespace
from v2_addressing import (Address, AddressError, parse_address,
                           parse_agent_arg, validate_instance_id)
from webui_archive import Archive
import webui_name_map as _nm


class _ToolErr(Exception):
    def __init__(self, code: str, message: str, *, hint: str | None = None, **extra):
        super().__init__(message)
        self.code, self.message, self.hint = code, message, hint
        self.extra = extra


@dataclass(frozen=True)
class _ResolvedAddr:
    """本机归档表已解析的不可变地址（允许存量含大写 ns/seat，免 validate_ns 小写限制）。"""

    instance: str
    ns: str
    seat: str

    def as_dict(self) -> dict:
        return {"instance": self.instance, "ns": self.ns, "seat": self.seat}

    def canonical(self, local_instance: str | None = None) -> str:
        if local_instance is not None and self.instance == local_instance:
            return f"{self.ns}/{self.seat}"
        return f"{self.instance}:{self.ns}/{self.seat}"

    @property
    def is_local(self) -> bool:
        try:
            return self.instance == local_instance()
        except _ToolErr:
            return True


_RESERVED_HARD = {"webui-gateway"}
_RESERVED_SOFT = {"human-user"}
_AGENT_HINT = "agent 必填 <ns>/<seat>（同实例），例：demo/alice；禁裸 id 与旧 <id>@<ns>"
_TO_HINT = "to 元素须为 <ns>/<seat>（同 space 可省 <ns>/）或 self；禁 @"


def local_instance() -> str:
    """本实例 instance_id：优先 T1 `node_identity.local_instance_id()`，未合流时同口径回落。"""
    try:
        import node_identity
    except ImportError:
        raw = os.environ.get("MQTT_AGENT_INSTANCE_ID")
        if raw is None or not raw.strip():
            return "local"
        try:
            return validate_instance_id(raw.strip())
        except AddressError as exc:
            raise _ToolErr("internal_error", f"MQTT_AGENT_INSTANCE_ID 非法：{exc}",
                           hint="须匹配 ^[a-z0-9][a-z0-9-]{1,62}$") from exc
    try:
        return node_identity.local_instance_id()
    except ValueError as exc:
        raise _ToolErr("internal_error", f"MQTT_AGENT_INSTANCE_ID 非法：{exc}",
                       hint="须匹配 ^[a-z0-9][a-z0-9-]{1,62}$") from exc


def _agent_row(gw, ns: str, seat: str):
    for row in gw.archive.mcp_agent_list():
        if row["ns"] == ns and row["seat_id"] == seat:
            return row
    return None


def _hidden(gw) -> set:
    return set(getattr(gw, "_hidden_ns", set()) or ())


def _federation_cfg(gw):
    cfg = getattr(gw, "federation_config", None)
    if cfg is None:
        cfg = getattr(gw, "federation_cfg", None)
    if cfg is None:
        fed = getattr(gw, "federation", None)
        if fed is not None and not isinstance(fed, (str, bytes)):
            cfg = getattr(fed, "config", None) or getattr(fed, "cfg", None)
    return cfg


def _federation_enabled(gw) -> bool:
    cfg = _federation_cfg(gw)
    if isinstance(cfg, dict):
        return bool(cfg.get("enabled", False))
    return bool(getattr(cfg, "enabled", False)) if cfg is not None else False


def instance_for(gw=None) -> str:
    """本实例 id：联邦配置/gw.instance_id 优先，回落 `local_instance()`。"""
    if gw is not None:
        cfg = _federation_cfg(gw)
        if isinstance(cfg, dict):
            if cfg.get("enabled") and cfg.get("instance_id"):
                try:
                    return validate_instance_id(str(cfg["instance_id"]))
                except AddressError:
                    pass
        elif cfg is not None and getattr(cfg, "enabled", False):
            iid = getattr(cfg, "instance_id", None)
            if isinstance(iid, str) and iid:
                try:
                    return validate_instance_id(iid)
                except AddressError:
                    pass
        iid = getattr(gw, "instance_id", None)
        if isinstance(iid, str) and iid:
            try:
                return validate_instance_id(iid)
            except AddressError:
                pass
    return local_instance()


def _check_common_target(gw, addr: Address, raw: str, *,
                         allow_remote: bool = False) -> Address:
    loc = instance_for(gw)
    if addr.instance != loc:
        if not allow_remote or not _federation_enabled(gw):
            raise _ToolErr("invalid_args", f"单机阶段不支持跨实例地址：{raw!r}",
                           hint="请用同实例 <ns>/<seat>（例：demo/alice）；跨实例待联邦开启")
    if addr.ns in _hidden(gw):
        raise _ToolErr("forbidden", f"namespace 不可见：{addr.ns}",
                       hint="请改用可见 space；隐藏 space 不接受云端工具访问")
    return addr


def _use_name_map(gw) -> bool:
    arch = getattr(gw, "archive", None)
    fn = getattr(arch, "has_name_map_tables", None)
    if not callable(fn):
        return False
    try:
        return bool(fn())
    except Exception:                         # noqa: BLE001
        return False


def _actor_addr(gw, args: dict, *, write: bool) -> Address:
    raw = args.get("agent")
    if not isinstance(raw, str) or not raw.strip():
        raise _ToolErr("invalid_args", "agent 必填（<ns>/<seat>）", hint=_AGENT_HINT)
    s = raw.strip()
    if _use_name_map(gw) and "@" not in s and ":" not in s and "/" in s:
        sp_ref, seat_ref = s.rsplit("/", 1)
        sp_ref, seat_ref = sp_ref.strip(), seat_ref.strip()
        if not sp_ref or not seat_ref:
            raise _ToolErr("invalid_args", f"非法 agent：{raw!r}", hint=_AGENT_HINT)
        if _nm.normalize_name_ci(seat_ref) in _RESERVED_HARD:
            raise _ToolErr("forbidden", f"保留席位不可作 actor：{seat_ref}",
                           hint="webui-gateway 为系统网关身份，不可由外部工具冒充")
        loc = instance_for(gw)
        sp_row = gw.archive.resolve_space(sp_ref, prefer_id=False)
        if sp_row is None:
            raise _ToolErr("not_found", f"Space 不存在：{sp_ref}", hint=_nm.NOT_FOUND_HINT)
        if (_nm.normalize_name_ci(seat_ref) in _RESERVED_SOFT
                and _agent_row(gw, sp_row["space_id"], seat_ref) is None):
            raise _ToolErr("forbidden", f"{seat_ref} 默认禁用（需先显式登记）",
                           hint="管理员先执行 --mcp-seat allow 登记后再调用")
        ag_row = gw.archive.resolve_seat_in_space(sp_row["space_id"], seat_ref, prefer_id=False)
        if ag_row is None:
            raise _ToolErr("not_found", f"席位不存在：{sp_ref}/{seat_ref}", hint=_nm.NOT_FOUND_HINT)
        addr = _ResolvedAddr(loc, sp_row["space_id"], ag_row["seat_id"])
    else:
        try:
            addr = parse_agent_arg(s, local_instance=instance_for(gw))
        except AddressError as exc:
            code = exc.code if exc.code in ("invalid_args", "forbidden") else "invalid_args"
            raise _ToolErr(code, exc.message, hint=exc.hint or _AGENT_HINT) from exc
    _check_common_target(gw, addr, raw)
    if addr.seat in _RESERVED_HARD or _nm.normalize_name_ci(addr.seat) in _RESERVED_HARD:
        raise _ToolErr("forbidden", f"保留席位不可作 actor：{addr.seat}",
                       hint="webui-gateway 为系统网关身份，不可由外部工具冒充")
    if (_nm.normalize_name_ci(addr.seat) in _RESERVED_SOFT
            and _agent_row(gw, addr.ns, addr.seat) is None):
        raise _ToolErr("forbidden", f"{addr.seat} 默认禁用（需先显式登记）",
                       hint="管理员先执行 --mcp-seat allow 登记后再调用")
    if write and not gw.archive.mcp_seat_known(addr.ns, addr.seat):
        raise _ToolErr("not_found", f"写操作要求已知席位：{addr.ns}/{addr.seat}",
                       hint="先 --mcp-seat allow 登记或上线发布 card 后再调用")
    return addr


def _resolve_actor(gw, args: dict, *, write: bool = False) -> tuple[str, str]:
    """D-2b 严格 actor 解析：返回 `(ns, seat)`；旧 `<id>@<ns>`/裸 id 一律拒。"""
    addr = _actor_addr(gw, args, write=write)
    return addr.ns, addr.seat


def parse_target_addr(gw, actor: Address, raw, *, allow_bare_seat: bool = True) -> Address:
    """解析 `to` 单元素：`self` 指本席；同 space 支持裸 name；跨实例不查本地表。"""
    if not isinstance(raw, str) or not raw.strip():
        raise _ToolErr("invalid_args", f"to 含非法收件人 {raw!r}", hint=_TO_HINT)
    s = raw.strip()
    if s.casefold() == "self":
        return actor
    if "@" in s:
        raise _ToolErr("invalid_args", f"收件人 {raw!r} 含 @",
                       hint="v2 已弃用 @，请用 <ns>/<seat>（跨实例 <instance_id>:<ns>/<seat>）")
    loc = instance_for(gw)
    if _use_name_map(gw):
        if ":" in s:
            inst_part, rest = s.split(":", 1)
            if inst_part != loc:
                try:
                    addr = parse_address(s, local_instance=loc,
                                         allow_bare_seat=False, default_ns=actor.ns)
                except AddressError as exc:
                    code = exc.code if exc.code in ("invalid_args", "forbidden") else "invalid_args"
                    raise _ToolErr(code, exc.message, hint=exc.hint or _TO_HINT) from exc
                return _check_common_target(gw, addr, raw, allow_remote=True)
            s = rest
        if "/" in s:
            sp_ref, seat_ref = s.rsplit("/", 1)
            sp_ref, seat_ref = sp_ref.strip(), seat_ref.strip()
            if not sp_ref or not seat_ref:
                raise _ToolErr("invalid_args", f"非法收件人：{raw!r}", hint=_TO_HINT)
            sp_row = gw.archive.resolve_space(sp_ref, prefer_id=False)
            if sp_row is None:
                raise _ToolErr("not_found", f"Space 不存在：{sp_ref}", hint=_nm.NOT_FOUND_HINT)
            ag_row = gw.archive.resolve_seat_in_space(sp_row["space_id"], seat_ref, prefer_id=False)
            if ag_row is None:
                raise _ToolErr("not_found", f"席位不存在：{sp_ref}/{seat_ref}", hint=_nm.NOT_FOUND_HINT)
            return _check_common_target(
                gw, _ResolvedAddr(loc, sp_row["space_id"], ag_row["seat_id"]), raw)
        if not allow_bare_seat:
            raise _ToolErr("invalid_args", f"收件人缺少 space：{raw!r}", hint=_TO_HINT)
        ag_row = gw.archive.resolve_seat_in_space(actor.ns, s, prefer_id=False)
        if ag_row is None:
            raise _ToolErr("not_found", f"席位不存在：{s}", hint=_nm.NOT_FOUND_HINT)
        return _check_common_target(
            gw, _ResolvedAddr(loc, actor.ns, ag_row["seat_id"]), raw)
    try:
        addr = parse_address(s, local_instance=loc,
                             allow_bare_seat=allow_bare_seat, default_ns=actor.ns)
    except AddressError as exc:
        code = exc.code if exc.code in ("invalid_args", "forbidden") else "invalid_args"
        raise _ToolErr(code, exc.message, hint=exc.hint or _TO_HINT) from exc
    return _check_common_target(gw, addr, raw, allow_remote=True)


def _seat_pair(raw: str) -> tuple[str, str]:
    """运维 CLI 解析：兼容 `<ns>/<seat>` 与旧 `<id>@<ns>`（工具面不兼容旧格式）。"""
    name = str(raw or "").strip()
    if "/" in name and "@" not in name:
        ns, aid = name.rsplit("/", 1)
    else:
        aid, at, ns = name.partition("@")
        if not at:
            raise _ToolErr("invalid_args", "--seat 必须是 <ns>/<seat> 或 <id>@<ns>",
                           hint="例：--seat demo/alice")
    if not aid or not ns:
        raise _ToolErr("invalid_args", "--seat 必须是 <ns>/<seat> 或 <id>@<ns>",
                       hint="例：--seat demo/alice")
    try:
        _validate_agent_id(aid)
        _validate_namespace(ns)
    except ValueError as exc:
        raise _ToolErr("invalid_args", f"非法 --seat：{exc}") from exc
    if aid == "webui-gateway":
        raise _ToolErr("forbidden", "webui-gateway 为保留席位，不可登记")
    return ns, aid


def cli_mcp_seat(data_dir, action: str, seat: str | None = None, *,
                 broadcast: bool = False) -> int:
    """`--mcp-seat allow|list|revoke`：登记表唯一运维入口（返回 0/2）。"""
    archive = Archive(Path(str(data_dir)) / "archive.db")
    try:
        if action == "list":
            rows = archive.mcp_agent_list()
            if not rows:
                print("（mcp_agents 为空）")
            for r in rows:
                print(f"{r['seat_id']}@{r['ns']}  broadcast={int(r['broadcast'])}"
                      f"  created={r['created_at']}")
            return 0
        if action not in ("allow", "revoke"):
            print(f"✗ 未知 action：{action}（allow|list|revoke）")
            return 2
        try:
            ns, aid = _seat_pair(seat or "")
        except _ToolErr as exc:
            print(f"✗ {exc.message}")
            return 2
        if action == "allow":
            archive.mcp_agent_allow(ns, aid, broadcast=bool(broadcast))
            print(f"✓ 已登记 {aid}@{ns}（broadcast={int(bool(broadcast))}）")
            return 0
        n = archive.mcp_agent_revoke(ns, aid)
        print(f"✓ 已撤销 {aid}@{ns}（删除 {n} 行）" if n
              else f"（未登记：{aid}@{ns}）")
        return 0
    finally:
        try:
            archive.db.close()
        except Exception:                     # noqa: BLE001
            pass

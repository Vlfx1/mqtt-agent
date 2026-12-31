"""批63 T1：持久化实例标识 instance-id 文件读写与原子首启（IN-06 §6.1 / spec §3.0.1）。

纯 stdlib + `v2_addressing.validate_instance_id`；`node_identity.local_instance_id()` 保持纯 env 零耦合。
安全不变量：
  · 首次生成固定 `inst-<12hex>`（`secrets.token_hex(6)`），同目录临时文件 fsync + `chmod 0600`
    后用 `os.link` 原子排他落盘（硬链失败即并发败者，读回胜者 id，绝不落双 id、绝不读到半截文件）；
  · 文件已存在但为空/含空白/非规范 `inst-<12hex>` 一律抛 `InstanceIdError`（含路径与恢复指引），绝不静默重生；
  · `read_only=True` 时缺文件直接 fail-closed，不建目录、不写盘。
"""
from __future__ import annotations

import os
import re
import secrets
import time
from pathlib import Path

from v2_addressing import validate_instance_id

INSTANCE_ID_FILENAME = "instance-id"
INSTANCE_ID_FILE_RE = re.compile(r"^inst-[0-9a-f]{12}$")
_RECOVER_HINT = "请从备份恢复该文件，严禁删除重生成"


class InstanceIdError(ValueError):
    """实例标识缺失（只读态）、损坏或非法 fail-closed 异常（携带 `.hint` 与文件路径）。"""

    def __init__(self, message: str, *, hint: str = _RECOVER_HINT):
        self.message = str(message)
        self.hint = str(hint or _RECOVER_HINT)
        super().__init__(self.message)


def _file_path(data_dir: str | Path) -> Path:
    return Path(data_dir) / INSTANCE_ID_FILENAME


def _read_file_checked(p: Path) -> str:
    try:
        text = p.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise InstanceIdError(f"实例标识文件不可读或损坏：{p}（{type(exc).__name__}）") from exc
    if not text or any(ch.isspace() for ch in text) or not INSTANCE_ID_FILE_RE.fullmatch(text):
        raise InstanceIdError(f"实例标识文件为空、含空白或格式非法：{p}（实得 {text[:48]!r}）")
    return text


def read_instance_id(data_dir: str | Path) -> str | None:
    """读取持久 instance-id；不存在返回 `None`，存在但非法/损坏抛 `InstanceIdError`。"""
    p = _file_path(data_dir)
    if not os.path.lexists(str(p)):
        return None
    return _read_file_checked(p)


def _validate_env_value(raw: str, env_var: str) -> str:
    try:
        return validate_instance_id(raw)
    except ValueError as exc:
        raise InstanceIdError(f"环境变量 {env_var} 指定的 instance_id 非法：{raw!r}（fail-closed）") from exc


def _write_temp_instance_file(d: Path, iid: str) -> Path:
    tmp = d / f".instance-id.{os.getpid()}.{secrets.token_hex(4)}.tmp"
    fd = os.open(str(tmp), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(iid.encode("utf-8"))
            fh.flush()
            os.fsync(fh.fileno())
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    os.chmod(tmp, 0o600)
    return tmp


def _publish_exclusive(d: Path, tmp: Path, iid: str, target: Path) -> None:
    """把已写完整的 tmp 原子排他落位到 target；并发败者静默让位给胜者。"""
    try:
        os.link(str(tmp), str(target))
        return
    except FileExistsError:
        return
    except (AttributeError, NotImplementedError, OSError) as exc:
        if isinstance(exc, OSError) and getattr(exc, "winerror", None) in (17, 183):
            return
        # 极特殊文件系统不支持硬链时的兜底：排他创建（仅非 Windows/POSIX 常规卷触发）
        try:
            fd = os.open(str(target), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            return
        with os.fdopen(fd, "wb") as fh:
            fh.write(iid.encode("utf-8"))
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(target, 0o600)


def ensure_instance_id(
    data_dir: str | Path, *,
    env_var: str = "MQTT_AGENT_INSTANCE_ID",
    read_only: bool = False,
) -> str:
    """按 env（最高优，fail-closed）→ 持久文件 → 原子首建顺序解析实例 `instance_id`。"""
    raw_env = os.environ.get(env_var)
    if raw_env is not None and raw_env != "":
        return _validate_env_value(raw_env, env_var)
    p = _file_path(data_dir)
    if os.path.lexists(str(p)):
        return _read_file_checked(p)
    if read_only:
        raise InstanceIdError(
            f"只读模式缺少持久实例标识文件：{p}",
            hint=f"{_RECOVER_HINT}（或先由可写初始化流程执行 ensure_instance_id）")
    d = Path(data_dir)
    d.mkdir(parents=True, exist_ok=True)
    iid = "inst-" + secrets.token_hex(6)
    tmp = _write_temp_instance_file(d, iid)
    try:
        _publish_exclusive(d, tmp, iid, p)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
    for _ in range(40):
        got = read_instance_id(data_dir)
        if got is not None:
            return got
        time.sleep(0.005)
    raise InstanceIdError(f"并发初始化后实例标识文件仍不可读：{p}")


def require_federation_instance_id(instance_id: str) -> str:
    """联邦开启态实例 id 强校验：禁止 `"local"` 及任何非法 `validate_instance_id` 值。"""
    if not isinstance(instance_id, str) or instance_id == "local":
        raise InstanceIdError(f"联邦模式禁止 instance_id 为 {instance_id!r}（不允许缺省 'local'）")
    try:
        return validate_instance_id(instance_id)
    except ValueError as exc:
        raise InstanceIdError(f"联邦模式 instance_id 非法：{instance_id!r}") from exc

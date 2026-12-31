"""批38 T1 / 批39 T1：云端 Remote MCP 机器级 Bearer Token（落盘/热读/CLI/审计）。

设计边界（spec 批38 §三 T1 / 批39 §三 T1）：
  · Token 定位=**机器信任**：一机一 Token，只存加盐 sha256，绝不存明文；
  · 文件 `<data>/mcp-tokens.json`（0600 + 目录 0700 + tempfile/fsync/replace 原子写）；
  · 校验**每请求热读**，缺失/损坏/重复 machine/空表一律 fail-closed（返回 None）；
  · 只认 `Authorization: Bearer <64hex>`；不读 cookie、不读 query token；
  · 与 WebUI `admin-token` / `mqtt_admin` cookie **双域隔离**：本模块绝不调用
    `webui_auth._auth_ok` / `_presented_tokens`；
  · 审计只走 `webui_auth.log()` 单行输出（不写 archive.events），零明文。
  · 批39：所有读-改-写经独立 `.mcp-tokens.lock`（POSIX flock / Windows msvcrt）
    + 进程内 RLock 包住 load→check→modify→save 全事务；热读保持无锁。
"""
from __future__ import annotations

import contextlib
import hashlib
import hmac
import json
import os
import re
import secrets
import sys
import tempfile
import threading
import time
from pathlib import Path

from common_config import now_iso
from node_identity import local_node_name
from webui_auth import _token_id, log

MCP_TOKENS_FILE = "mcp-tokens.json"
MCP_TOKENS_LOCK = ".mcp-tokens.lock"
MCP_ALLOWED_ORIGINS_ENV = "MCP_ALLOWED_ORIGINS"
_LOCK_TIMEOUT_S = 5.0
_REPLACE_DELAYS = (0.02, 0.04, 0.08, 0.12, 0.16)

_TOKEN_HEX_RE = re.compile(r"[0-9a-f]{64}\Z")
_SALT_HEX_RE = re.compile(r"[0-9a-f]{32}\Z")
_HASH_HEX_RE = re.compile(r"[0-9a-f]{64}\Z")
_MACHINE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_TOKEN_ID_RE = re.compile(r"[0-9a-f]{8}\Z")

_TOKENS_RLOCK = threading.RLock()


class McpAuthError(ValueError):
    """凭据表业务错误：code 供 HTTP 层映射，message 可直接展示（零明文）。"""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def tokens_path(data_dir: Path) -> Path:
    return Path(data_dir) / MCP_TOKENS_FILE


def lock_path(data_dir: Path) -> Path:
    return Path(data_dir) / MCP_TOKENS_LOCK


def _empty() -> dict:
    return {"version": 1, "tokens": []}


def _load_tokens(data_dir: Path) -> dict | None:
    """严格读取凭据表：缺失 ⇒ 空表；损坏/形状非法/重复 machine ⇒ None。"""
    path = tokens_path(data_dir)
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return _empty()
    except OSError:
        return None
    try:
        obj = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(obj, dict) or not isinstance(obj.get("tokens"), list):
        return None
    out = []
    seen: set[str] = set()
    seen_digest: set[str] = set()         # 批40 R-3：同一凭据绑了两台机 ⇒ 整表拒读
    for rec in obj["tokens"]:
        if not isinstance(rec, dict):
            return None
        machine = rec.get("machine")
        salt = rec.get("salt")
        digest = rec.get("sha256")
        tid = rec.get("token_id")
        created = rec.get("created_at")
        if not (isinstance(machine, str) and _MACHINE_RE.fullmatch(machine)
                and isinstance(salt, str) and _SALT_HEX_RE.fullmatch(salt)
                and isinstance(digest, str) and _HASH_HEX_RE.fullmatch(digest)
                and isinstance(tid, str) and _TOKEN_ID_RE.fullmatch(tid)
                and isinstance(created, str) and created):
            return None
        lowered = machine.lower()
        if lowered in seen:                    # 批39：大小写不敏感重复 ⇒ fail-closed
            return None
        if digest in seen_digest:              # 批40：跨机重复 sha256 ⇒ fail-closed
            return None
        seen.add(lowered)
        seen_digest.add(digest)
        out.append({"machine": machine, "salt": salt, "sha256": digest,
                    "token_id": tid, "created_at": created})
    return {"version": 1, "tokens": out}


def _replace_with_retry(tmp: str, path: Path) -> None:
    """Windows 热读并发下 os.replace 可能共享违例；短退避重试后仍失败才抛。"""
    for idx in range(len(_REPLACE_DELAYS) + 1):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if idx >= len(_REPLACE_DELAYS):
                raise
            time.sleep(_REPLACE_DELAYS[idx])


def _save_tokens(data_dir: Path, data: dict) -> None:
    """原子写：同目录 tempfile → fsync → os.replace → chmod 0600。"""
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(data_dir, 0o700)
    except OSError:
        pass
    path = tokens_path(data_dir)
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n"
    fd, tmp = tempfile.mkstemp(prefix=".mcp-tokens-", dir=str(data_dir))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        _replace_with_retry(tmp, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass


def _digest(salt: str, token: str) -> str:
    return hashlib.sha256(salt.encode("ascii") + token.encode("ascii")).hexdigest()


def _new_record(machine: str) -> tuple[dict, str]:
    token = secrets.token_hex(32)              # 64 hex 明文，只打印一次
    salt = secrets.token_hex(16)               # 32 hex
    return ({"machine": machine, "salt": salt,
             "sha256": _digest(salt, token),
             "token_id": _token_id(token),
             "created_at": now_iso()}, token)


def _bearer(headers) -> str | None:
    """只抽 Authorization: Bearer；cookie / query 一律不看。"""
    auth = headers.get("Authorization") or ""
    parts = auth.split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    raw = parts[1].strip()
    return raw if _TOKEN_HEX_RE.fullmatch(raw) else None


def verify_machine_token(data_dir: Path, headers) -> dict | None:
    """热读凭据表并常量时比对；任何异常/空表 ⇒ None（fail-closed）。"""
    raw = _bearer(headers)
    if raw is None:
        return None
    data = _load_tokens(data_dir)
    if data is None or not data["tokens"]:
        return None
    matched = None
    for rec in data["tokens"]:
        if hmac.compare_digest(_digest(rec["salt"], raw), rec["sha256"]):
            m = str(rec["machine"] or "")
            matched = {"machine": rec["machine"], "token_id": rec["token_id"],
                       "auth_mode": "machine-token", "client_id": None,
                       "node_name": m or local_node_name()}
    return matched


def allowed_origins() -> set[str]:
    raw = os.environ.get(MCP_ALLOWED_ORIGINS_ENV) or ""
    return {p.strip() for p in raw.split(",") if p.strip()}


def origin_allowed(origin: str) -> bool:
    """空 Origin 放行（非浏览器客户端）；非空必须精确命中白名单。"""
    if not origin:
        return True
    return origin in allowed_origins()


# ---------------------------------------------------------------- 写事务锁

def _open_lock_fd(data_dir: Path) -> int:
    data_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(data_dir, 0o700)
    except OSError:
        pass
    path = lock_path(data_dir)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    if os.fstat(fd).st_size == 0:              # Windows 锁区域不能超出 EOF
        os.write(fd, b"\0")
        os.fsync(fd)
    os.lseek(fd, 0, os.SEEK_SET)
    return fd


def _try_lock_fd(fd: int) -> bool:
    try:
        if os.name == "nt":
            import msvcrt                       # noqa: PLC0415 — 平台专用
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl                        # noqa: PLC0415 — 平台专用
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _unlock_fd(fd: int) -> None:
    try:
        if os.name == "nt":
            import msvcrt                       # noqa: PLC0415
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl                        # noqa: PLC0415
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass


@contextlib.contextmanager
def tokens_write_txn(data_dir: Path):
    """跨进程写事务：RLock → 独立锁文件 → load → yield → 调用方 save。"""
    data_dir = Path(data_dir)
    with _TOKENS_RLOCK:
        fd = _open_lock_fd(data_dir)
        try:
            deadline = time.monotonic() + _LOCK_TIMEOUT_S
            while not _try_lock_fd(fd):
                if time.monotonic() >= deadline:
                    raise McpAuthError("tokens-locked",
                                       "凭据表被占用，请稍后重试")
                time.sleep(0.05)
            try:
                data = _load_tokens(data_dir)
                if data is None:
                    raise McpAuthError("tokens-corrupt",
                                       "凭据表损坏或形状非法（拒绝覆盖）")
                yield data
            finally:
                _unlock_fd(fd)
        finally:
            os.close(fd)


# ---------------------------------------------------------------- 共用写操作

def _validate_machine(machine: str | None) -> str:
    name = str(machine or "").strip()
    if not _MACHINE_RE.fullmatch(name):
        raise McpAuthError(
            "bad-machine", "机器名需匹配 [A-Za-z0-9][A-Za-z0-9._-]{0,63}")
    return name


def _find_machine(data: dict, name: str):
    lowered = name.lower()
    for idx, rec in enumerate(data["tokens"]):
        if rec["machine"].lower() == lowered:
            return idx, rec
    return None, None


def list_machine_tokens(data_dir: Path) -> dict:
    """只读列表；损坏/重复 machine ⇒ McpAuthError(tokens-corrupt)。"""
    data = _load_tokens(Path(data_dir))
    if data is None:
        raise McpAuthError("tokens-corrupt", "凭据表损坏或形状非法")
    return data


def issue_machine_token(data_dir: Path, machine: str | None) -> tuple[dict, str]:
    """签发新机器 Token；同名（大小写不敏感）⇒ machine-exists。"""
    name = _validate_machine(machine)
    with tokens_write_txn(data_dir) as data:
        idx, _old = _find_machine(data, name)
        if idx is not None:
            raise McpAuthError("machine-exists", f"机器 {name!r} 已有 Token")
        rec, token = _new_record(name)
        data["tokens"].append(rec)
        _save_tokens(data_dir, data)
    return rec, token


def rotate_machine_token(data_dir: Path, machine: str | None) -> tuple[dict, str]:
    """轮换机器 Token；不存在 ⇒ machine-unknown。"""
    name = _validate_machine(machine)
    with tokens_write_txn(data_dir) as data:
        idx, old = _find_machine(data, name)
        if idx is None:
            raise McpAuthError("machine-unknown", f"机器 {name!r} 无 Token")
        rec, token = _new_record(old["machine"])
        data["tokens"][idx] = rec
        _save_tokens(data_dir, data)
    return rec, token


def revoke_machine_token(data_dir: Path, machine: str | None) -> dict:
    """吊销机器 Token；不存在 ⇒ machine-unknown。"""
    name = _validate_machine(machine)
    with tokens_write_txn(data_dir) as data:
        idx, old = _find_machine(data, name)
        if idx is None:
            raise McpAuthError("machine-unknown", f"机器 {name!r} 无 Token")
        data["tokens"].pop(idx)
        _save_tokens(data_dir, data)
    return old


def rename_machine_token(data_dir: Path, old_machine: str | None,
                         new_machine: str | None) -> tuple[dict, bool]:
    """批40 R-2a：锁内就地改 machine；凭据四字段与列表序全不变（客户端零感知）。

    返回 `(记录副本, changed)`；全等改名 ⇒ `(副本, False)` 且不写盘。
    """
    new_name = _validate_machine(new_machine)
    old_name = str(old_machine or "").strip()
    if not old_name:
        raise McpAuthError("bad-machine", "缺少原机器名")
    with tokens_write_txn(data_dir) as data:
        _idx, old = _find_machine(data, old_name)
        if old is None:
            raise McpAuthError("not-found", f"机器 {old_name!r} 无 Token")
        if old["machine"] == new_name:
            return dict(old), False           # 全等幂等：不写盘
        if new_name.lower() != old["machine"].lower() \
                and _find_machine(data, new_name)[0] is not None:
            raise McpAuthError("machine-exists", f"机器 {new_name!r} 已有 Token")
        old["machine"] = new_name             # 就地改：同机仅改大小写亦走此路
        _save_tokens(data_dir, data)
        return dict(old), True


def approve_machine_record(data_dir: Path, record: dict) -> dict:
    """把待准入记录的加盐哈希原子迁入正式表（machine/token_hash 双唯一）。"""
    if not isinstance(record, dict):
        raise McpAuthError("bad-record", "待准入记录非法")
    machine = record.get("machine")
    salt = record.get("salt")
    digest = record.get("sha256")
    tid = record.get("token_id")
    created = record.get("created_at") or record.get("first_seen_at")
    if not (isinstance(machine, str) and _MACHINE_RE.fullmatch(machine)
            and isinstance(salt, str) and _SALT_HEX_RE.fullmatch(salt)
            and isinstance(digest, str) and _HASH_HEX_RE.fullmatch(digest)
            and isinstance(tid, str) and _TOKEN_ID_RE.fullmatch(tid)
            and isinstance(created, str) and created):
        raise McpAuthError("bad-record", "待准入记录字段非法")
    rec = {"machine": machine, "salt": salt, "sha256": digest,
           "token_id": tid, "created_at": created}
    with tokens_write_txn(data_dir) as data:
        idx, _old = _find_machine(data, machine)
        if idx is not None:
            raise McpAuthError("machine-exists", f"机器 {machine!r} 已存在")
        if any(hmac.compare_digest(r["sha256"], digest)
               for r in data["tokens"]):
            raise McpAuthError("machine-exists", "该凭据哈希已被其他机器占用")
        data["tokens"].append(rec)
        _save_tokens(data_dir, data)
    return rec


# ---------------------------------------------------------------- CLI

def cli_mcp_token(data_dir: Path, action: str, machine: str | None = None) -> int:
    """运维入口：issue/list/revoke/rotate。返回进程退出码。"""
    data_dir = Path(data_dir)
    if action not in ("issue", "list", "revoke", "rotate"):
        print(f"✗ 未知 --mcp-token 动作：{action}", file=sys.stderr)
        return 2
    try:
        if action == "list":
            data = list_machine_tokens(data_dir)
            if not data["tokens"]:
                print("（无机器 Token）")
                return 0
            print("machine\ttoken_id\tcreated_at")
            for rec in data["tokens"]:
                print(f"{rec['machine']}\t{rec['token_id']}\t{rec['created_at']}")
            return 0
        if action == "issue":
            rec, token = issue_machine_token(data_dir, machine)
            print(f"✓ 已签发机器 Token：machine={rec['machine']} "
                  f"token_id={rec['token_id']}")
            print(f"token: {token}")
            print("⚠ 明文只显示这一次；服务端只保存加盐 sha256。")
            return 0
        if action == "revoke":
            rec = revoke_machine_token(data_dir, machine)
            print(f"✓ 已吊销 machine={rec['machine']}（下一请求即 401）")
            return 0
        rec, token = rotate_machine_token(data_dir, machine)
        print(f"✓ 已轮换机器 Token：machine={rec['machine']} "
              f"token_id={rec['token_id']}")
        print(f"token: {token}")
        print("⚠ 旧 Token 已失效；明文只显示这一次。")
        return 0
    except McpAuthError as exc:
        print(f"✗ {exc.message}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"✗ 凭据表写盘失败：{type(exc).__name__}: {exc}",
              file=sys.stderr)
        return 2


def _safe(value, limit: int = 64) -> str:
    text = str(value if value is not None else "")
    text = re.sub(r"\s+", "_", text)
    return text[:limit]


def audit_mcp(machine: str, token_id: str, actor: str, tool: str,
              result: str, *, remote: str = "", http_status: int = 200,
              auth_ctx: dict | None = None, msg_id: str = "", target: str = "") -> None:
    """单行审计（stdout log）：原字段保留，追加 auth_mode/client_id 与可选 msg_id/target。

    绝不含明文 Token / 哈希 / 正文；所有外部值经 `_safe` 空白折叠与截断，防日志注入。
    """
    ctx = auth_ctx if isinstance(auth_ctx, dict) else {}
    mode = _safe(ctx.get("auth_mode") or "machine-token", 32)
    cid_raw = ctx.get("client_id")
    cid = _safe(cid_raw, 64) if cid_raw else "-"
    line = (f"mcp machine={_safe(machine)} token_id={_safe(token_id)}"
            f" actor={_safe(actor)} tool={_safe(tool)} result={_safe(result)}"
            f" remote={_safe(remote, 80)} http={int(http_status)}"
            f" auth_mode={mode} client_id={cid}")
    if msg_id or target:
        line += f" msg_id={_safe(msg_id, 40)} target={_safe(target, 96)}"
    log(line)

#!/usr/bin/env python3
"""Generate mosquitto runtime conf with a fail-closed WS listener.

mosquitto exits rc13 when `password_file` is missing (taking 1883 down with it)
and starts with an empty file (all WS auth fails).  So passwd is validated
**before** a WS listener is written.  Bad passwd => 1883-only conf + no state
file + `[broker] WS disabled: <reason>`; valid => 1883 anon + WS auth + state
file (single source for probe.sh's optional WS leg).
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import secrets
import stat
import sys
from pathlib import Path

DEFAULT_AUTH_DIR = "/data/broker-auth"
DEFAULT_OUT = "/tmp/mosquitto.runtime.conf"
DEFAULT_TCP_PORT = 1883
DEFAULT_WS_PORT = 9001
DEFAULT_DATA_DIR = "/data/broker-data"


def _env_ws_port() -> int:
    """Read BROKER_WS_PORT (may be empty); raise ValueError on garbage."""
    raw = str(os.environ.get("BROKER_WS_PORT", "") or "").strip()
    if not raw:
        return DEFAULT_WS_PORT
    return int(raw, 10)

def _validate_port(ap: argparse.ArgumentParser, name: str, value: int) -> int:
    if not (1 <= value <= 65535):
        ap.error(f"{name} 必须在 1..65535（实得 {value}）")
    return value


def _valid_hash(digest: str) -> bool:
    """Accept mosquitto's PBKDF2-SHA512 $7$ format (12B salt / 64B dk)."""
    parts = digest.split("$")
    if len(parts) != 5 or parts[0] != "" or parts[1] != "7":
        return False
    iters = parts[2]
    # ASCII digits only + length cap: Unicode digits / >4300 digits break mosquitto or CPython int.
    if not (iters.isascii() and iters.isdigit() and 1 <= len(iters) <= 9):
        return False
    try:
        count = int(iters, 10)
    except ValueError:
        return False
    if not (1 <= count <= 10_000_000):
        return False
    try:
        salt = base64.b64decode(parts[3], validate=True)
        digest_bytes = base64.b64decode(parts[4], validate=True)
    except (ValueError, TypeError):
        return False
    return len(salt) == 12 and len(digest_bytes) == 64

def _stat_path(path: Path):
    """stat 包装（测试可 patch 注入 POSIX mode/uid/gid，防 root os.access 假绿）。"""
    return path.stat()


def _check_broker_readable(path: Path, mosq_uid: int = 100,
                           mosq_gid: int = 101) -> str | None:
    """按 stat 实判 broker 用户对文件 r 权限与各级父目录 x 穿越权限（默认 uid=100/gid=101）。"""
    for idx, item in enumerate([path] + list(path.parents)):
        try:
            st = _stat_path(item)
        except OSError as exc:
            return f"{item.name or item} stat failed: {type(exc).__name__}"
        mode = stat.S_IMODE(st.st_mode)
        r_usr, r_grp, r_oth = (stat.S_IRUSR, stat.S_IRGRP, stat.S_IROTH) if idx == 0 else (stat.S_IXUSR, stat.S_IXGRP, stat.S_IXOTH)
        bit = r_usr if st.st_uid == mosq_uid else (r_grp if st.st_gid == mosq_gid else r_oth)
        if not (mode & bit):
            kind = "unreadable" if idx == 0 else "dir not traversable (no x)"
            return (f"{kind} by broker uid={mosq_uid}/gid={mosq_gid} at {item.name or item} "
                    f"(mode={mode:04o} owner={st.st_uid}:{st.st_gid})")
    return None


def _hash_password(password: str) -> str:
    """与 broker_passwd.py 一致的 $7$1000$ PBKDF2-SHA512（12B salt/64B dk）。"""
    salt = os.urandom(12)
    dk = hashlib.pbkdf2_hmac("sha512", password.encode("utf-8"), salt,
                             1000, dklen=64)
    return (f"$7$1000${base64.b64encode(salt).decode('ascii')}"
            f"${base64.b64encode(dk).decode('ascii')}")


def _validate_passwd(passwd: Path, require_broker_readable: bool = False,
                     mosq_uid: int = 100, mosq_gid: int = 101) -> str | None:
    """Return a fail-closed reason, or None when the file is WS-usable."""
    try:
        if not passwd.is_file():
            return f"passwd missing: {passwd}"
        if not require_broker_readable and not os.access(passwd, os.R_OK):
            return f"passwd not readable: {passwd}"
        data = passwd.read_bytes()
    except OSError as exc:
        return f"passwd unreadable: {exc}"
    if not data:
        return "passwd empty"
    if data.startswith(b"\xef\xbb\xbf"):
        return "passwd has UTF-8 BOM"
    if b"\r" in data:
        return "passwd contains CR/CRLF"
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return "passwd is not UTF-8"
    valid = 0
    for line in text.split("\n"):
        if not line or line.startswith("#"):
            continue
        if ":" not in line:
            return "passwd line without ':'"
        user, _, digest = line.partition(":")
        if not user or any(ch.isspace() for ch in user):
            return "passwd username invalid"
        if not digest:
            return "passwd hash empty"
        if not _valid_hash(digest):
            return "passwd hash invalid (only $7$ PBKDF2-SHA512 12/64)"
        valid += 1
    if valid == 0:
        return "passwd has no valid user:hash line"
    if require_broker_readable:
        return _check_broker_readable(passwd, mosq_uid, mosq_gid)
    return None


def _passwd_user_set(passwd: Path) -> set[str]:
    out: set[str] = set()
    for line in passwd.read_text(encoding="utf-8").split("\n"):
        if line and not line.startswith("#") and ":" in line:
            out.add(line.partition(":")[0])
    return out


_ACL_ACCESS = frozenset({"read", "write", "readwrite", "deny"})
_ACL_INSTANCE_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,62}$")
_ACL_SEAT_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_ACL_NS_RE = re.compile(r"^[a-z0-9][a-z0-9._/-]{0,127}$")


def _acl_topic_ok(topic: str) -> bool:
    """MQTT level 语法检查：通配符必须整 level，`#` 只能在末尾，禁空白/空段。"""
    if not topic or any(ch.isspace() for ch in topic) or "\x00" in topic:
        return False
    if topic.startswith("/") or topic.endswith("/") or "//" in topic:
        return False
    levels = topic.split("/")
    for i, lvl in enumerate(levels):
        if not lvl:
            return False
        if "#" in lvl and (lvl != "#" or i != len(levels) - 1):
            return False
        if "+" in lvl and lvl != "+":
            return False
    return True


def _validate_acl_text(text: str) -> str | None:
    """fail-closed 校验 ACL 文本；返回失败原因（不包含敏感内容）或 None。"""
    if not isinstance(text, str):
        return "ACL text must be string"
    if text.startswith("\ufeff"):
        return "ACL has UTF-8 BOM"
    if "\r" in text:
        return "ACL contains CR/CRLF"
    if not text.strip():
        return "ACL empty"
    rules = 0
    section_rules: int | None = None  # None=尚未进入任何 user 段
    cur_user = ""
    for lineno, raw in enumerate(text.split("\n"), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        head = parts[0]
        if head == "user":
            if len(parts) != 2 or not parts[1] or any(ch in parts[1] for ch in ": \t"):
                return f"ACL line {lineno}: invalid user line"
            if section_rules == 0:
                return f"ACL empty user section {cur_user!r} before line {lineno}"
            cur_user, section_rules = parts[1], 0
            continue
        if head in ("topic", "pattern"):
            if section_rules is None:
                return f"ACL line {lineno}: anonymous rule before any user"
            if len(parts) == 2:
                access, topic = "readwrite", parts[1]
            elif len(parts) == 3 and parts[1] in _ACL_ACCESS:
                access, topic = parts[1], parts[2]
            else:
                return f"ACL line {lineno}: invalid {head} directive"
            if not _acl_topic_ok(topic):
                return f"ACL line {lineno}: invalid MQTT level topic"
            section_rules += 1
            rules += 1
            continue
        return f"ACL line {lineno}: unsupported directive {head!r}"
    if section_rules is None:
        return "ACL has no user section"
    if section_rules == 0:
        return f"ACL empty trailing user section {cur_user!r} at EOF"
    if rules == 0:
        return "ACL has no topic/pattern rules"
    return None


def _acl_usernames(text: str) -> list[str]:
    return [ln.strip().split()[1] for ln in text.split("\n")
            if ln.strip().startswith("user ") and len(ln.strip().split()) == 2]


def _validate_acl_file(path: Path, require_broker_readable: bool = False,
                       mosq_uid: int = 100, mosq_gid: int = 101) -> str | None:
    """读取并校验 ACL 文件；缺/空/不可读/BOM/CR/坏行均 fail-closed。"""
    try:
        if not path.is_file():
            return f"ACL missing: {path}"
        if not require_broker_readable and not os.access(path, os.R_OK):
            return f"ACL not readable: {path}"
        data = path.read_bytes()
    except OSError as exc:
        return f"ACL unreadable: {type(exc).__name__}"
    if not data:
        return "ACL empty"
    if data.startswith(b"\xef\xbb\xbf"):
        return "ACL has UTF-8 BOM"
    if b"\r" in data:
        return "ACL contains CR/CRLF"
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return "ACL is not UTF-8"
    bad = _validate_acl_text(text)
    if bad:
        return bad
    if require_broker_readable:
        return _check_broker_readable(path, mosq_uid, mosq_gid)
    return None


def _acl_token(value, label: str, pattern: re.Pattern = _ACL_SEAT_RE) -> str:
    text = str(value or "").strip()
    if not text or not pattern.fullmatch(text):
        raise ValueError(f"ACL spec {label} 非法（只允许小写 slug）")
    return text


_UNSET = object()


def _clear_user(user: str, label: str, seen: set[str]) -> str:
    text = str(user or "")
    if not text or any(ch.isspace() for ch in text) or ":" in text:
        raise ValueError(f"ACL spec {label}.username 非法")
    if text in seen:
        raise ValueError(f"ACL spec username collision: {label} -> {text}")
    seen.add(text)
    return text


def _acl_origins(raw, label: str) -> list[str]:
    if raw is None:
        return []
    items = [raw] if isinstance(raw, str) else raw
    if not isinstance(items, list):
        raise ValueError(f"ACL spec {label} 必须是非空列表")
    return [_acl_token(origin, f"{label}.origin", _ACL_INSTANCE_RE) for origin in items]


def _generate_acl_text(spec: dict) -> str:
    """按显式 spec 生成 5 角色最小权限 ACL（gateway/seat/human-user/observer/bridge）。"""
    if not isinstance(spec, dict):
        raise ValueError("ACL spec must be JSON object")
    seats = spec.get("seats") or []
    bridges = spec.get("bridges") or []
    gateways = spec.get("gateways") or []
    observers = spec.get("observers") or []
    human_users = spec.get("human_users") or spec.get("humans") or []
    lists = (seats, bridges, gateways, observers, human_users)
    if not all(isinstance(x, list) for x in lists):
        raise ValueError("ACL spec 角色字段必须是 list")
    lines = ["# generated by deploy/gen_broker_conf.py — 5-role ACL template",
             "# 仅按 MQTT level 精确匹配；禁止 startswith 前缀语义。"]
    seen_usernames: set[str] = set()
    count = 0
    for item in seats:
        if not isinstance(item, dict):
            raise ValueError("ACL spec seat item must be object")
        inst = _acl_token(item.get("instance") or item.get("instance_id"),
                          "seat.instance", _ACL_INSTANCE_RE)
        ns = _acl_token(item.get("ns"), "seat.ns", _ACL_NS_RE)
        seat = _acl_token(item.get("seat") or item.get("id"), "seat.seat")
        ns_enc = ns.replace("/", "%2F")
        default_user = f"seat-{len(inst)}-{inst}-{len(ns_enc)}-{ns_enc}-{seat}"
        user = _clear_user(item.get("username") or default_user, "seat", seen_usernames)
        base = f"v2/{inst}/{ns_enc}"
        ro = (f"tasks/{seat}/inbox", f"tasks/{seat}/results", "agents/+/card",
              "agents/+/status", "groups/+/messages")
        wo = (f"agents/{seat}/card", f"agents/{seat}/status", "tasks/+/inbox",
              "tasks/+/results", "tasks/+/result", "groups/+/messages")
        lines.append(f"user {user}")
        lines.extend(f"topic read {base}/{t}" for t in ro)
        lines.extend(f"topic write {base}/{t}" for t in wo)
        lines.append("")
        count += 1
    for item in bridges:
        if not isinstance(item, dict):
            raise ValueError("ACL spec bridge item must be object")
        user = _clear_user(item.get("username"), "bridge", seen_usernames)
        legacy = item.get("origins", item.get("allowed_origins"))
        read_raw, write_raw = item.get("read_origins"), item.get("write_origins")
        read_raw = (legacy if legacy is not None else []) if read_raw is None else read_raw
        write_raw = (legacy if legacy is not None else []) if write_raw is None else write_raw
        read_origins = _acl_origins(read_raw, "bridge.read_origins")
        write_origins = _acl_origins(write_raw, "bridge.write_origins")
        if not read_origins and not write_origins:
            raise ValueError("ACL spec bridge 至少需要 read_origins 或 write_origins")
        lines.append(f"user {user}")
        for oid in dict.fromkeys(read_origins):
            lines.append(f"topic read v2/{oid}/#")
        for oid in dict.fromkeys(write_origins):
            lines.append(f"topic write v2/{oid}/#")
        lines.append("")
        count += 1
    for item in gateways:
        item = {"username": item} if isinstance(item, str) else item
        if not isinstance(item, dict):
            raise ValueError("ACL spec gateway item must be object or username")
        user = _clear_user(item.get("username") or "webui-gateway",
                           "gateway", seen_usernames)
        lines.extend([f"user {user}", "topic read v2/#", "topic write v2/#", ""])
        count += 1
    for item in observers:
        if not isinstance(item, dict):
            raise ValueError("ACL spec observer item must be object")
        user = _clear_user(item.get("username"), "observer", seen_usernames)
        seat = _acl_token(item.get("seat") or item.get("listen_seat"), "observer.seat")
        raw_ns = item.get("ns") if item.get("ns") is not None else item.get("namespaces")
        ns_list = raw_ns if isinstance(raw_ns, list) else [raw_ns]
        if not raw_ns or not ns_list:
            raise ValueError("ACL spec observer 必须指定非空 ns")
        lines.append(f"user {user}")
        for ns in ns_list:
            ns_enc = _acl_token(ns, "observer.ns", _ACL_NS_RE).replace("/", "%2F")
            lines.extend([f"topic read v2/+/{ns_enc}/tasks/{seat}/inbox",
                          f"topic read v2/+/{ns_enc}/groups/+/messages"])
        lines.append("")
        count += 1
    for item in human_users:
        item = {"username": item} if isinstance(item, str) else item
        if not isinstance(item, dict):
            raise ValueError("ACL spec human_user item must be object or username")
        user = _clear_user(item.get("username"), "human_user", seen_usernames)
        raw_inst = str(item.get("instance") or item.get("instance_id") or "").strip()
        if not raw_inst or raw_inst == "+":
            raise ValueError("ACL spec human_user 必须显式给合法 instance（禁隐式 +）")
        inst = _acl_token(raw_inst, "human_user.instance", _ACL_INSTANCE_RE)
        base = f"v2/{inst}/+"
        lines.extend([
            f"user {user}",
            f"topic write {base}/tasks/+/inbox",
            f"topic write {base}/groups/+/messages",
            f"topic write {base}/tasks/+/results",
            f"topic write {base}/tasks/+/result",
            "",
        ])
        count += 1
    if count == 0:
        raise ValueError("ACL spec 至少需要一个角色账号（seat/bridge/gateway/observer/human-user）")
    return "\n".join(lines).rstrip() + "\n"


def _load_acl_spec(path: Path) -> dict:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"ACL spec 不可读（{type(exc).__name__}）") from exc
    if text.startswith("\ufeff"):
        raise ValueError("ACL spec 不应带 UTF-8 BOM")
    obj = json.loads(text)
    if not isinstance(obj, dict):
        raise ValueError("ACL spec 必须是 JSON 对象")
    return obj


def _runtime_text(
    *, tcp_port: int, ws_port: int | None, passwd: Path, data_dir: Path,
    acl_file: Path | None = None,
) -> str:
    head = ("# generated by deploy/gen_broker_conf.py — do not edit\n"
            "persistence true\n"
            f"persistence_location {data_dir}/\n"
            "log_dest stdout\n"
            "log_timestamp true\n")
    if acl_file is None:
        if ws_port is None:
            return head + f"\nlistener {tcp_port} 127.0.0.1\nallow_anonymous true\n"
        # Mosquitto 2.1 native per-listener anonymity: 1883 anon, WS requires auth
        # (no per_listener_settings: 2.1-deprecated, source of 2.0.x will/queue bugs).
        return (head + f"\npassword_file {passwd}\n\n"
                f"listener {tcp_port} 127.0.0.1\nlistener_allow_anonymous true\n\n"
                f"listener {ws_port} 127.0.0.1\nprotocol websockets\n"
                "listener_allow_anonymous false\n")
    base = (head + f"\npassword_file {passwd}\nacl_file {acl_file}\n\n"
            f"listener {tcp_port} 127.0.0.1\nlistener_allow_anonymous false\n")
    if ws_port is None:
        return base
    return (base + f"\nlistener {ws_port} 127.0.0.1\nprotocol websockets\n"
            "listener_allow_anonymous false\n")


def _write_atomic(path: Path, text: str, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    try:
        if mode is not None and os.name == "posix":
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
                os.fchmod(f.fileno(), mode)
                f.write(text)
        else:
            tmp.write_text(text, encoding="utf-8", newline="\n")
        os.replace(tmp, path)
        if mode is not None and os.name == "posix":
            os.chmod(path, mode)
    except OSError:
        tmp.unlink(missing_ok=True)
        raise


def _chown_tree(root: Path, uid: int, gid: int) -> None:
    """Recursive chown (old entrypoint used `chown -R`; restored files may be root)."""
    for base, _dirs, files in os.walk(root):
        os.chown(base, uid, gid)
        for name in files:
            os.chown(os.path.join(base, name), uid, gid)


def _fix_ownership(
    *, auth_dir: Path, passwd: Path, data_dir: Path, no_chown: bool,
    acl_file: Path | None = None, extra_files: tuple[Path, ...] = (),
) -> str | None:
    """Container runs as root, mosquitto drops to its own user after start."""
    if no_chown or os.name != "posix" or os.geteuid() != 0:
        return None
    try:
        import pwd
        entry = pwd.getpwnam("mosquitto")
    except KeyError:
        return "mosquitto user missing (cannot chown broker-auth)"
    except (ImportError, OSError) as exc:  # pragma: no cover - exotic libc
        return f"cannot resolve mosquitto user: {exc}"
    try:
        # data-dir first: even if the auth chown path later fails (fail-closed),
        # broker persistence must still be writable by the dropped user.
        if data_dir.is_dir():
            _chown_tree(data_dir, entry.pw_uid, entry.pw_gid)
        os.chown(auth_dir, entry.pw_uid, entry.pw_gid)
        os.chmod(auth_dir, 0o755)
        os.chown(passwd, entry.pw_uid, entry.pw_gid)
        os.chmod(passwd, 0o640)
        targets = list(extra_files) + ([acl_file] if acl_file is not None else [])
        for extra in targets:
            os.chown(extra, entry.pw_uid, entry.pw_gid)
            os.chmod(extra, 0o640)
    except OSError as exc:
        return f"chown failed: {exc}"
    return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Generate mosquitto runtime conf (fail-closed WS listener)")
    ap.add_argument("--auth-dir", default=DEFAULT_AUTH_DIR)
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--state-file", default=None)
    ap.add_argument("--ws-port", type=int, default=None)
    ap.add_argument("--tcp-port", type=int, default=DEFAULT_TCP_PORT)
    ap.add_argument("--data-dir", default=DEFAULT_DATA_DIR)
    ap.add_argument("--no-chown", action="store_true")
    ap.add_argument("--acl-file", default=_UNSET,
                    help="显式启用 ACL：校验/生成并写入 acl_file")
    ap.add_argument("--acl-spec", default=_UNSET,
                    help="可选 ACL JSON 模板规范（与 --acl-file 同用则生成覆盖）")
    ap.add_argument("--require-acl", action="store_true", help="严格 ACL：坏配置 fail-closed 绝不回退匿名")
    ap.add_argument("--isolated", action="store_true", help="1883/9001 listener-local 独立 passwd+ACL 隔离")
    ap.add_argument("--gateway-password-file", default="")
    ap.add_argument("--gateway-user", default="webui-gateway")
    ap.add_argument("--observer-user", default="agent-bus")
    ap.add_argument("--observer-ns", default="public")
    ap.add_argument("--observer-seat", default="human-user")
    ap.add_argument("--mosq-uid", type=int, default=100)
    ap.add_argument("--mosq-gid", type=int, default=101)
    args = ap.parse_args(argv)

    tcp_port = _validate_port(ap, "--tcp-port", args.tcp_port)
    ws_reason = None
    if args.ws_port is None:
        try:
            ws_port = _env_ws_port()
        except ValueError:
            ws_reason = "BROKER_WS_PORT is not an integer"
            ws_port = None
        if ws_port is not None:
            if not (1 <= ws_port <= 65535):
                ws_reason = f"BROKER_WS_PORT out of range: {ws_port}"
                ws_port = None
            elif ws_port == tcp_port:
                ws_reason = f"BROKER_WS_PORT equals TCP port: {ws_port}"
                ws_port = None
    else:
        ws_port = _validate_port(ap, "--ws-port", args.ws_port)
        if ws_port == tcp_port:
            ap.error(f"--ws-port 与 --tcp-port 不得相同（{ws_port}）")

    if args.require_acl or args.isolated:
        return _run_strict_mode(args, tcp_port=tcp_port, ws_port=ws_port,
                                ws_reason=ws_reason)

    file_arg, spec_arg = args.acl_file, args.acl_spec
    file_given, spec_given = file_arg is not _UNSET, spec_arg is not _UNSET
    if file_given and (not isinstance(file_arg, str) or not file_arg.strip()):
        print("[broker] ACL refused: --acl-file must be non-empty", file=sys.stderr)
        return 2
    if spec_given and (not isinstance(spec_arg, str) or not spec_arg.strip()):
        print("[broker] ACL refused: --acl-spec must be non-empty", file=sys.stderr)
        return 2
    if spec_given and not file_given:
        print("[broker] ACL refused: --acl-spec requires --acl-file", file=sys.stderr)
        return 2

    auth_dir = Path(args.auth_dir)
    data_dir = Path(args.data_dir)
    passwd = auth_dir / "passwd"
    out = Path(args.out)
    state = (Path(args.state_file) if args.state_file
             else auth_dir / ".ws-enabled")
    acl_file = Path(file_arg) if file_given else None
    acl_spec_path = Path(spec_arg) if spec_given else None

    auth_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    acl_reason = None
    acl_text = None
    if acl_file is not None and acl_spec_path is not None:
        try:
            spec = _load_acl_spec(acl_spec_path)
            text = _generate_acl_text(spec)
            bad = _validate_acl_text(text)
            if bad:
                raise ValueError(bad)
            acl_text = text
        except Exception as exc:  # noqa: BLE001 — 只报类型/字段，不打印密钥
            acl_reason = f"ACL spec/generate failed: {type(exc).__name__}: {exc}"
    elif acl_file is not None:
        acl_reason = _validate_acl_file(acl_file)

    passwd_reason = _validate_passwd(passwd)
    if acl_file is not None:
        if acl_reason:
            print(f"[broker] ACL refused: {acl_reason}", file=sys.stderr)
            return 2
        if passwd_reason:
            print(f"[broker] ACL refused: {passwd_reason}", file=sys.stderr)
            return 2
        if acl_text is not None:
            try:
                acl_file.parent.mkdir(parents=True, exist_ok=True)
                _write_atomic(acl_file, acl_text)
                if os.name == "posix":
                    try:
                        os.chmod(acl_file, 0o640)
                    except OSError:
                        pass
            except Exception as exc:  # noqa: BLE001
                print(f"[broker] ACL refused: write failed: {type(exc).__name__}",
                      file=sys.stderr)
                return 2
    reason = ws_reason or passwd_reason
    if reason is None or acl_file is not None:
        fix_reason = _fix_ownership(
            auth_dir=auth_dir, passwd=passwd, data_dir=data_dir,
            no_chown=args.no_chown, acl_file=acl_file)
        if fix_reason and acl_file is not None:
            print(f"[broker] ACL refused: {fix_reason}", file=sys.stderr)
            return 2
        if fix_reason:
            reason = fix_reason
    elif not args.no_chown and os.name == "posix" and os.geteuid() == 0:
        # WS is disabled, but broker-data still must be writable by mosquitto.
        try:
            import pwd
            entry = pwd.getpwnam("mosquitto")
            _chown_tree(data_dir, entry.pw_uid, entry.pw_gid)
        except (KeyError, ImportError, OSError):
            pass

    if reason is None:
        try:
            _write_atomic(state, f"{ws_port}\n")
        except OSError as exc:
            # No state file => probe would silently skip the WS leg; fail closed.
            reason = f"cannot write state file {state}: {exc}"

    _write_atomic(out, _runtime_text(
        tcp_port=tcp_port,
        ws_port=None if reason else ws_port,
        passwd=passwd,
        data_dir=data_dir,
        acl_file=acl_file,
    ))
    if acl_file is not None:
        print(f"[broker] ACL enabled: {acl_file}", file=sys.stderr)
    if reason:
        try:
            state.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            print(f"[broker] WARN: cannot remove state file {state}: {exc}",
                  file=sys.stderr)
        print(f"[broker] WS disabled: {reason}", file=sys.stderr)
    else:
        print(f"[broker] WS enabled: 127.0.0.1:{ws_port} "
              f"(passwd={passwd})", file=sys.stderr)
    print(f"[broker] runtime conf: {out}", file=sys.stderr)
    return 0


def _isolated_runtime_text(*, tcp_port: int, ws_port: int, data_dir: Path,
                           pw_int: Path, acl_int: Path, pw_ext: Path,
                           acl_ext: Path) -> str:
    """1883/9001 listener-local 独立 passwd+ACL 配置（per_listener_settings true 实测真隔离）。"""
    dd = data_dir.as_posix()
    return f"""# generated by deploy/gen_broker_conf.py — isolated ACL runtime
persistence true
persistence_location {dd}/
log_dest stdout
log_timestamp true
per_listener_settings true

listener {tcp_port} 127.0.0.1
protocol mqtt
listener_allow_anonymous false
password_file {pw_int.as_posix()}
acl_file {acl_int.as_posix()}

listener {ws_port} 127.0.0.1
protocol websockets
listener_allow_anonymous false
password_file {pw_ext.as_posix()}
acl_file {acl_ext.as_posix()}
"""


def _ensure_gateway_password(path: Path) -> tuple[str | None, str | None]:
    """生成或复用 gateway.pass 高熵密码（全程 0600）；损坏文件 fail-closed。"""
    try:
        if path.exists() and path.stat().st_size > 0:
            raw = path.read_bytes()
            if b"\r" in raw:
                return None, "gateway.pass contains CR"
            text = raw.decode("utf-8")
            body = text[:-1] if text.endswith("\n") else text
            if len(body) < 16 or "\n" in body or any(ch.isspace() for ch in body):
                return None, "gateway.pass malformed (expect single high-entropy token)"
            if os.name == "posix":
                os.chmod(path, 0o600)
            return body, None
        pw = secrets.token_urlsafe(32)
        _write_atomic(path, pw + "\n", mode=0o600)
        return pw, None
    except (OSError, UnicodeDecodeError) as exc:
        return None, f"gateway.pass error: {type(exc).__name__}"


def _run_strict_mode(args, *, tcp_port: int, ws_port: int | None,
                     ws_reason: str | None) -> int:
    """--require-acl / --isolated 严格模式：全程零匿名回退，失败清除旧 conf/state。"""
    auth_dir = Path(args.auth_dir)
    data_dir = Path(args.data_dir)
    out = Path(args.out)
    state = (Path(args.state_file) if args.state_file
             else auth_dir / ".ws-enabled")
    uid, gid = args.mosq_uid, args.mosq_gid
    file_arg, spec_arg = args.acl_file, args.acl_spec
    file_given, spec_given = file_arg is not _UNSET, spec_arg is not _UNSET
    def refuse(reason: str) -> int:
        try:
            for stale in (out, state):
                stale.unlink(missing_ok=True)
        except OSError:
            pass
        print(f"[broker] ACL refused: {reason}", file=sys.stderr)
        return 2

    if file_given and (not isinstance(file_arg, str) or not file_arg.strip()):
        return refuse("--acl-file must be non-empty")
    if spec_given and (not isinstance(spec_arg, str) or not spec_arg.strip()):
        return refuse("--acl-spec must be non-empty")
    if spec_given and not file_given and not args.isolated:
        return refuse("--acl-spec requires --acl-file")
    if ws_reason or ws_port is None:
        return refuse(f"strict ACL requires valid WS listener: {ws_reason or 'ws disabled'}")

    isolated = bool(args.isolated)
    pw_ext = auth_dir / "passwd"
    pw_int = (auth_dir / "passwd.1883") if isolated else pw_ext
    acl_int = (auth_dir / "acl.1883") if isolated else None
    acl_ext = (Path(file_arg) if file_given
               else ((auth_dir / "acl.9001") if isolated else None))
    if acl_ext is None:
        return refuse("--require-acl requires --acl-file or --isolated")

    try:
        auth_dir.mkdir(parents=True, exist_ok=True)
        data_dir.mkdir(parents=True, exist_ok=True)
        extra: list[Path] = []
        if isolated:
            gw_pass = (Path(args.gateway_password_file) if args.gateway_password_file
                       else auth_dir / "gateway.pass")
            gw_pw, err = _ensure_gateway_password(gw_pass)
            if err:
                return refuse(err)
            gw_user = _acl_token(args.gateway_user, "gateway-user")
            _write_atomic(pw_int, f"{gw_user}:{_hash_password(gw_pw)}\n")
            _write_atomic(acl_int, _generate_acl_text({"gateways": [{"username": gw_user}]}))
            extra.extend([pw_int, acl_int])
            if spec_given:
                _write_atomic(acl_ext, _generate_acl_text(_load_acl_spec(Path(spec_arg))))
                extra.append(acl_ext)
            elif not acl_ext.exists():
                obs_ns = [x.strip() for x in str(args.observer_ns).split(",") if x.strip()]
                ext_text = _generate_acl_text({"observers": [{
                    "username": args.observer_user, "ns": obs_ns, "seat": args.observer_seat}]})
                _write_atomic(acl_ext, ext_text)
                extra.append(acl_ext)
        elif spec_given:
            _write_atomic(acl_ext, _generate_acl_text(_load_acl_spec(Path(spec_arg))))
        if not isolated and acl_ext not in extra:
            extra.append(acl_ext)
    except Exception as exc:  # noqa: BLE001
        return refuse(f"prepare failed: {type(exc).__name__}: {exc}")

    fix_reason = _fix_ownership(auth_dir=auth_dir, passwd=pw_ext, data_dir=data_dir,
                                no_chown=args.no_chown, extra_files=tuple(extra))
    if fix_reason:
        return refuse(fix_reason)
    if isolated and args.gateway_user in _passwd_user_set(pw_ext):
        return refuse(f"9001 external passwd must not contain internal gateway user {args.gateway_user}")
    for p in ([pw_int, pw_ext] if isolated else [pw_int]):
        bad = _validate_passwd(p, require_broker_readable=True, mosq_uid=uid, mosq_gid=gid)
        if bad:
            return refuse(bad)
    acl_pairs = ([(acl_int, pw_int), (acl_ext, pw_ext)] if isolated and acl_int
                 else [(acl_ext, pw_ext)])
    for acl_p, pw_p in acl_pairs:
        bad = _validate_acl_file(acl_p, require_broker_readable=True, mosq_uid=uid, mosq_gid=gid)
        if bad:
            return refuse(bad)
        users = set(_acl_usernames(acl_p.read_text(encoding="utf-8")))
        missing = users - _passwd_user_set(pw_p)
        if missing:
            return refuse(f"ACL users not in {pw_p.name} passwd: {sorted(missing)}")

    try:
        _write_atomic(state, f"{ws_port}\n")
        conf_text = (_isolated_runtime_text(
            tcp_port=tcp_port, ws_port=ws_port, data_dir=data_dir, pw_int=pw_int,
            acl_int=acl_int, pw_ext=pw_ext, acl_ext=acl_ext) if isolated else _runtime_text(
            tcp_port=tcp_port, ws_port=ws_port, passwd=pw_ext,
            data_dir=data_dir, acl_file=acl_ext))
        _write_atomic(out, conf_text)
    except OSError as exc:
        return refuse(f"write runtime failed: {type(exc).__name__}")
    print(f"[broker] strict ACL enabled (isolated={isolated}, conf={out})",
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

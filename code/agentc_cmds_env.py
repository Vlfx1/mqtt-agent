"""`agentc env`：仓外统一环境配置区 CLI（批31 T3 / 冻结契约 C）。

子命令：init / set / use / list / show / adopt。
   · 密码只走 `--password-stdin` 或交互 `getpass`，**无 `--password` argv**；
   · profile/secret 写入由 `env_store` 原子完成；
   · `show` 只展示引用（password_file/password_env），绝不输出密码原文。
"""
from __future__ import annotations

import getpass
import json
import sys
from pathlib import Path

from confsel_identity import resolve as _resolve_seat_path
import env_store
from common_config import load_config
from mqtt_conn import redact_broker_display


class EnvCmdError(Exception):
    pass


def _redact_parser(parser) -> None:
    """env 子解析器统一脱敏：禁缩写 + 错误不回显 argv 值。"""
    parser.allow_abbrev = False

    def _error(message):  # noqa: D401 - argparse hook
        print("✗ env 参数非法（为避免泄密不回显参数值）；"
              "密码只走 --password-stdin 或交互输入", file=sys.stderr)
        raise SystemExit(2)

    parser.error = _error


def add_env_parser(p) -> None:
    _redact_parser(p)
    esub = p.add_subparsers(dest="env_cmd", required=True)

    def _write_parser(name: str, help_text: str):
        sp = esub.add_parser(name, help=help_text)
        _redact_parser(sp)
        sp.add_argument("name")
        sp.add_argument("--url", default=None,
                        help="tcp:// / ws:// / wss://（与 --host/--port 互斥）")
        sp.add_argument("--host", default=None)
        sp.add_argument("--port", type=int, default=None)
        sp.add_argument("--username", default=None)
        sp.add_argument("--password-stdin", action="store_true",
                        help="从 stdin 读密码并写 secrets/<name>.pass（不进 argv）")
        sp.add_argument("--password-file", default=None,
                        help="引用既有密码文件（相对 profile 目录解析）")
        sp.add_argument("--password-env", default=None,
                        help="引用环境变量名（禁明文 password）")
        sp.add_argument("--ca-cert", default=None)
        sp.add_argument("--client-cert", default=None)
        sp.add_argument("--client-key", default=None)
        sp.add_argument("--webui-url", default=None)
        sp.add_argument("--default", action="store_true",
                        help="同时把该 profile 设为 env.toml 默认")
        sp.set_defaults(func=cmd_env)

    _write_parser("init", "新建环境 profile（已存在则 rc2）")
    _write_parser("set", "修改既有环境 profile（不存在则 rc2）")

    sp = esub.add_parser("use", help="切换 env.toml 默认 profile")
    _redact_parser(sp)
    sp.add_argument("name")
    sp.set_defaults(func=cmd_env)

    sp = esub.add_parser("list", help="列出全部 profile 与当前默认")
    _redact_parser(sp)
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_env)

    sp = esub.add_parser("show", help="脱敏展示 profile 或 -c <seat> 的最终解析态")
    _redact_parser(sp)
    sp.add_argument("name", nargs="?", default=None)
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_env)

    sp = esub.add_parser("adopt", help="把存量 host/port 席位迁移为 profile 引用")
    _redact_parser(sp)
    sp.add_argument("ids", nargs="+", metavar="id")
    sp.add_argument("--profile", required=True, metavar="NAME")
    sp.set_defaults(func=cmd_env)


def _err(message: str, rc: int = 2) -> int:
    print(f"✗ {message}", file=sys.stderr)
    return rc


def _address_updates(args, existing: dict | None = None) -> dict:
    updates: dict = {}
    url = str(args.url or "").strip()
    if url:
        if args.host is not None or args.port is not None:
            raise EnvCmdError("--url 与 --host/--port 互斥（同层双真源）")
        updates.update({"url": url, "host": "", "port": 0})
    else:
        if args.port is not None and args.host is None:
            if existing is None or existing.get("url"):
                raise EnvCmdError(
                    "--port 单独使用仅适用于已有 host/port profile；"
                    "URL profile 改端口请用 --url")
            updates["port"] = int(args.port)
        if args.host is not None:
            updates.update({"host": str(args.host).strip(), "url": ""})
        if args.port is not None:
            updates["port"] = int(args.port)
    return updates


def _stdin_password() -> str:
    raw = sys.stdin.buffer.readline()
    if raw.endswith(b"\n"):
        raw = raw[:-1]
    if raw.endswith(b"\r"):
        raw = raw[:-1]
    try:
        password = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise EnvCmdError(f"stdin 密码不是 UTF-8：{exc}") from None
    if not password:
        raise EnvCmdError("密码为空")
    return password


def _interactive_password() -> str:
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        raise EnvCmdError("非交互环境请用 --password-stdin（密码不进 argv）")
    try:
        password = getpass.getpass("Password: ")
        if password:
            again = getpass.getpass("Repeat password: ")
            if password != again:
                raise EnvCmdError("两次输入不一致")
    except (EOFError, KeyboardInterrupt):
        raise EnvCmdError("交互输入不可用，请用 --password-stdin") from None
    if not password:
        raise EnvCmdError("密码为空")
    return password


def _credential_updates(args, name: str) -> dict:
    selected = [
        bool(args.password_stdin),
        args.password_file is not None,
        args.password_env is not None,
    ]
    if sum(selected) > 1:
        raise EnvCmdError("--password-stdin/--password-file/--password-env 至多一个")
    if args.password_stdin:
        ref = env_store.write_secret(name, _stdin_password())
        return {"password_file": ref, "password_env": ""}
    if args.password_file is not None:
        return {"password_file": str(args.password_file).strip(),
                "password_env": ""}
    if args.password_env is not None:
        return {"password_env": str(args.password_env).strip(),
                "password_file": ""}
    if args.username is not None and sys.stdin.isatty() and sys.stdout.isatty():
        ref = env_store.write_secret(name, _interactive_password())
        return {"password_file": ref, "password_env": ""}
    return {}


def _cmd_write(args) -> int:
    name = str(args.name).strip()
    try:
        existing = env_store.load_profile(name) if args.env_cmd == "set" else None
        updates = _address_updates(args, existing)
        updates.update(_credential_updates(args, name))
        for key in ("username", "ca_cert", "client_cert", "client_key",
                    "webui_url"):
            value = getattr(args, key)
            if value is not None:
                updates[key] = str(value).strip()
        must_exist = True if args.env_cmd == "set" else False
        path = env_store.save_profile(name, updates, must_exist=must_exist)
        if args.default:
            env_store.save_env(default_profile=name)
        suffix = "（已设为默认）" if args.default else ""
        print(f"✓ 环境 profile {name} 已写入 {path}{suffix}")
        return 0
    except (ValueError, EnvCmdError) as exc:
        return _err(str(exc))


def _cmd_use(args) -> int:
    name = str(args.name).strip()
    try:
        env_store.save_env(default_profile=name)
        print(f"✓ 默认 profile → {name}")
        return 0
    except (ValueError, EnvCmdError) as exc:
        return _err(str(exc))


def _cmd_list(args) -> int:
    try:
        env = env_store.load_env()
    except (ValueError, EnvCmdError) as exc:
        return _err(str(exc))
    default = env.get("default_profile", "")
    names = env_store.list_profiles()
    if getattr(args, "json", False):
        print(json.dumps({"default_profile": default, "profiles": names},
                         ensure_ascii=False, indent=2))
        return 0
    if not names:
        print("（环境区还没有 profile；先 `agentc env init <name> …`）")
        return 0
    for name in names:
        mark = "*" if name == default else " "
        print(f"{mark} {name}")
    return 0


def _profile_view(name: str) -> dict:
    prof = env_store.redacted_profile(name)
    return {
        "source": "profile", "profile": prof["profile"],
        "default": prof["default"], "url": prof["url"],
        "host": prof["host"], "port": prof["port"],
        "endpoint": (prof["url"] or f"{prof['host']}:{prof['port']}"),
        "username": prof["username"] or None,
        "password_file": prof["password_file"] or None,
        "password_env": prof["password_env"] or None,
        "ca_cert": prof["ca_cert"] or None,
        "client_cert": prof["client_cert"] or None,
        "client_key": "(set)" if prof["client_key"] else None,
        "webui_url": prof["webui_url"] or None,
    }


def _seat_view(seat_arg: str) -> dict:
    path = _resolve_seat_path(seat_arg)
    cfg = load_config(str(path), mkdir=False)
    return {
        "source": "seat", "path": str(path),
        "id": cfg.agent_id, "namespace": cfg.namespace,
        "worktree": cfg.worktree, "profile": cfg.broker_profile or None,
        "broker_source": cfg.broker_source,
        "endpoint": redact_broker_display(cfg),
        "username": cfg.broker_username or None,
        "password_file": cfg.broker_password_file or None,
        "password_env": cfg.broker_password_env or None,
        "ca_cert": cfg.broker_ca_cert or None,
        "client_cert": cfg.broker_client_cert or None,
        "client_key": "(set)" if cfg.broker_client_key else None,
        "proxy": cfg.broker_proxy,
    }


def _cmd_show(args) -> int:
    try:
        seat = getattr(args, "config", None)
        if seat:
            data = _seat_view(seat)
        else:
            name = args.name or env_store.load_env().get("default_profile")
            if not name:
                raise EnvCmdError("未指定 profile，且 env.toml 没有 default_profile")
            data = _profile_view(name)
        if getattr(args, "json", False):
            print(json.dumps(data, ensure_ascii=False, indent=2))
            return 0
        for key, value in data.items():
            if value is not None and value != "":
                print(f"{key}: {value}")
        return 0
    except (ValueError, OSError, EnvCmdError) as exc:
        return _err(str(exc))


def _cmd_adopt(args) -> int:
    profile = str(args.profile).strip()
    try:
        env_store.load_profile(profile)
    except (ValueError, EnvCmdError) as exc:
        return _err(str(exc))
    failed = 0
    for ident in args.ids:
        try:
            path = Path(_resolve_seat_path(ident))
            removed = env_store.adopt(path, profile)
            keys = "、".join(sorted(set(removed))) or "无"
            print(f"✓ {path}：已迁移为 profile={profile}（移除 {keys}）")
        except (ValueError, OSError, EnvCmdError) as exc:
            print(f"✗ {ident}：{exc}", file=sys.stderr)
            failed = 1
    return 2 if failed else 0


def cmd_env(args) -> int:
    handler = {
        "init": _cmd_write, "set": _cmd_write,
        "use": _cmd_use, "list": _cmd_list, "show": _cmd_show,
        "adopt": _cmd_adopt,
    }.get(getattr(args, "env_cmd", ""))
    if handler is None:
        return _err("env 需要一个子命令（init/set/use/list/show/adopt）")
    try:
        return handler(args)
    except (ValueError, OSError, EnvCmdError) as exc:
        return _err(str(exc))

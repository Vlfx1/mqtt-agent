#!/usr/bin/env python3
"""Manage the mosquitto password file without ever passing a password on argv.

`mosquitto_passwd -b` puts the plaintext password into the process list, and its
interactive mode cannot be fed by a pipe on this platform (piped stdin yields
"Empty password").  So this tool writes the standard Mosquitto `$7$1000$`
PBKDF2-SHA512 hash itself (12-byte salt = mosquitto PW_SALT_LEN, 64-byte digest),
compatible with both mosquitto 2.0.x (Debian) and 2.1.x (Windows).  Writes are
atomic (`os.replace`) and the resulting file is `0600` on POSIX (best effort on Windows).

Usage:
  broker_passwd.py --user alice --password-stdin < pw.txt
  broker_passwd.py --delete alice
  broker_passwd.py --list
"""

from __future__ import annotations

import argparse
import base64
import getpass
import hashlib
import os
import sys
from pathlib import Path

DEFAULT_PASSWD = "/data/broker-auth/passwd"
ITERATIONS = 1000
SALT_LEN = 12
DIGEST_LEN = 64


def _hash_password(password: str) -> str:
    salt = os.urandom(SALT_LEN)
    digest = hashlib.pbkdf2_hmac(
        "sha512", password.encode("utf-8"), salt, ITERATIONS, dklen=DIGEST_LEN)
    return (f"$7${ITERATIONS}$"
            f"{base64.b64encode(salt).decode('ascii')}$"
            f"{base64.b64encode(digest).decode('ascii')}")


def _read_lines(path: Path) -> list[str]:
    """Read existing entries, tolerating BOM/CRLF from Windows editors."""
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        return []
    except OSError as exc:
        raise ValueError(f"cannot read {path}: {exc}") from exc
    if not data:
        return []
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError(f"{path} is not UTF-8: {exc}") from exc
    lines = [line for line in text.replace("\r\n", "\n").replace("\r", "\n")
             .split("\n") if line]
    for idx, line in enumerate(lines, 1):
        if line.startswith("#"):
            continue
        if ":" not in line:
            # Never echo the line: a misplaced plaintext password must not leak.
            raise ValueError(f"{path} line {idx} is malformed (content redacted)")
    return lines


def _atomic_write(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    try:
        tmp.write_text("\n".join(lines) + ("\n" if lines else ""),
                       encoding="utf-8", newline="\n")
        if os.name == "posix":
            os.chmod(tmp, 0o600)
        os.replace(tmp, path)
        if os.name == "posix":
            os.chmod(path, 0o600)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def _validate_user(user: str) -> str:
    if not user or ":" in user or any(ch.isspace() for ch in user):
        raise ValueError("用户名非法：不得为空、不得含 ':' 或空白")
    return user


def _username_of(line: str) -> str:
    return line.partition(":")[0]


def _read_password(password_stdin: bool) -> str:
    if password_stdin:
        raw = sys.stdin.buffer.readline()
        if raw.endswith(b"\n"):
            raw = raw[:-1]
        if raw.endswith(b"\r"):
            raw = raw[:-1]
        try:
            password = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"stdin 不是 UTF-8：{exc}") from exc
    else:
        # Windows DEVNULL can report stdin.isatty()==True; also require stdout
        # to be a terminal so detached/NUL-redirected runs fail fast instead of
        # hanging inside getpass.
        if not (sys.stdin.isatty() and sys.stdout.isatty()):
            raise ValueError("非交互环境请用 --password-stdin（密码不会进 argv）")
        try:
            password = getpass.getpass("Password: ")
            if password:
                again = getpass.getpass("Repeat password: ")
                if password != again:
                    raise ValueError("两次输入不一致")
        except (EOFError, KeyboardInterrupt) as exc:
            raise ValueError("交互输入不可用，请用 --password-stdin") from exc
    if not password:
        raise ValueError("密码为空")
    return password


class _RedactingParser(argparse.ArgumentParser):
    """Argparse errors must not echo argv values (they may be passwords)."""

    def error(self, message):      # noqa: D401 - argparse hook
        print("✗ 参数非法（为避免泄密不回显参数值）；"
              "密码只走 --password-stdin，用法见 --help", file=sys.stderr)
        raise SystemExit(2)


def main(argv: list[str] | None = None) -> int:
    ap = _RedactingParser(description="mosquitto password file manager",
                          allow_abbrev=False)
    ap.add_argument("--passwd-file", default=DEFAULT_PASSWD)
    group = ap.add_mutually_exclusive_group(required=True)
    group.add_argument("--user", "-u", help="add or update a user")
    group.add_argument("--delete", metavar="USER", help="delete a user")
    group.add_argument("--list", action="store_true", help="list usernames")
    ap.add_argument("--password-stdin", action="store_true",
                    help="read the password from stdin (never argv)")
    args = ap.parse_args(argv)
    path = Path(args.passwd_file)

    try:
        if args.list:
            if args.password_stdin:
                raise ValueError("--list 不接受 --password-stdin")
            for line in _read_lines(path):
                if line.startswith("#") or ":" not in line:
                    continue
                print(_username_of(line))
            return 0
        if args.delete is not None:
            if args.password_stdin:
                raise ValueError("--delete 不接受 --password-stdin")
            user = _validate_user(args.delete)
            lines = _read_lines(path)
            kept = [ln for ln in lines if _username_of(ln) != user]
            if len(kept) == len(lines):
                raise ValueError(f"user not found: {user}")
            _atomic_write(path, kept)
            print(f"deleted {user} from {path}")
            return 0
        user = _validate_user(args.user)
        password = _read_password(args.password_stdin)
        hashed = f"{user}:{_hash_password(password)}"
        lines = _read_lines(path)
        out: list[str] = []
        replaced = False
        for line in lines:
            if _username_of(line) == user:
                out.append(hashed)
                replaced = True
            else:
                out.append(line)
        if not replaced:
            out.append(hashed)
        _atomic_write(path, out)
        print(f"password set for {user} in {path} (PBKDF2-SHA512 $7$"
              f"{ITERATIONS}$)")
        return 0
    except ValueError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

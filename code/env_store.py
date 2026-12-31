"""仓外统一环境配置区（批31 T3 / 冻结契约 C）。

`$MQTT_AGENT_HOME/{env.toml, brokers/<name>.toml, secrets/*.pass}` 的唯一解析/写入层：
`resolve_connection(cfg)` 供 load_config 钩子；profile 缺失/损坏抛 ValueError
（`resolve_broker=False` 枚举路径不触发）；凭据相对路径以 profile 目录为基准且
不得穿越出环境区；所有写入走临时文件 + os.replace。
"""
from __future__ import annotations

import json
import os
import re
import tomllib
from pathlib import Path
from urllib.parse import urlsplit

from common_config import Config, get_default_home, validate_token
from mqtt_conn import parse_broker_url

ENV_FILE = "env.toml"
BROKERS_DIR = "brokers"
SECRETS_DIR = "secrets"
ENV_KEYS = frozenset({"default_profile", "webui_url"})
PROFILE_KEYS = frozenset({"url", "host", "port", "username", "password_file",
                          "password_env", "ca_cert", "client_cert",
                          "client_key", "proxy", "webui_url"})
TLS_KEYS = ("ca_cert", "client_cert", "client_key")
SECRET_KEYS = ("password_file", "ca_cert", "client_cert", "client_key")
DROP_BROKER_KEYS = frozenset({
    "profile", "url", "host", "port", "username", "password", "password_file",
    "password_env", "ca_cert", "client_cert", "client_key", "proxy",
})
_KEY_RE = re.compile(r"^[ \t]*([A-Za-z0-9_-]+)[ \t]*=")
def env_root() -> Path: return Path(get_default_home()).expanduser()

def env_path() -> Path: return env_root() / ENV_FILE
def brokers_dir() -> Path: return env_root() / BROKERS_DIR
def secrets_dir() -> Path: return env_root() / SECRETS_DIR

def validate_profile_name(name: str) -> str:
    return validate_token(str(name).strip(), "环境 profile 名")

def profile_path(name: str) -> Path:
    return brokers_dir() / f"{validate_profile_name(name)}.toml"

def _toml_str(value: str) -> str: return json.dumps(str(value), ensure_ascii=False)


def _check_webui_url(value, label: str) -> str:
    """webui_url 脱敏校验：非空时禁 userinfo/query/fragment（错误不回显值）。"""
    text = str(value or "").strip()
    if not text:
        return ""
    try:
        parts = urlsplit(text)
    except ValueError:
        raise ValueError(f"{label}：webui_url 无法解析（已脱敏）") from None
    if (parts.username is not None or parts.password is not None
            or parts.query or parts.fragment):
        raise ValueError(
            f"{label}：webui_url 禁止携带 userinfo/query/fragment（已脱敏，不回显）")
    return text

def _read_toml(path: Path, label: str) -> dict:
    try:
        text = path.read_bytes().decode("utf-8-sig")
    except (OSError, UnicodeDecodeError) as exc:
        raise ValueError(f"{label} 打不开/不是 UTF-8：{path}（{type(exc).__name__}）") from None
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise ValueError(f"{label} 不是合法 TOML：{path}（{exc}）") from None
    if not isinstance(data, dict): raise ValueError(f"{label} 顶层必须是表：{path}")
    return data

def _reject_keys(raw: dict, allowed: frozenset, label: str) -> None:
    if "password" in raw:
        raise ValueError(
            f"{label} 禁止明文 password（批31 D-2=A）——"
            "请改用 password_file / password_env（CLI 写 secrets/<name>.pass）")
    extra = sorted(set(raw) - set(allowed))
    if extra:
        raise ValueError(f"{label} 含未知/禁用键：{', '.join(extra)}（允许：{', '.join(sorted(allowed))}）")

def _atomic_write(path: Path, text: str, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    try:
        tmp.write_text(text, encoding="utf-8", newline="\n")
        if os.name == "posix":
            os.chmod(tmp, mode)
        os.replace(tmp, path)
        if os.name == "posix":
            os.chmod(path, mode)
    finally:
        tmp.unlink(missing_ok=True)

def load_env() -> dict:
    """读 `env.toml`；不存在返回空 dict（向后兼容无环境区形态）。"""
    path = env_path()
    if not path.is_file():
        return {}
    raw = _read_toml(path, "env.toml")
    _reject_keys(raw, ENV_KEYS, "env.toml")
    out: dict = {"default_profile": "", "webui_url": ""}
    dp = str(raw.get("default_profile", "") or "").strip()
    if dp:
        out["default_profile"] = validate_profile_name(dp)
    wu = raw.get("webui_url", "")
    if not isinstance(wu, str):
        raise ValueError("env.toml 的 webui_url 必须是字符串")
    out["webui_url"] = _check_webui_url(wu, "env.toml")
    return out
def _validate_profile(raw: dict, name: str) -> dict:
    """profile 白名单/双真源/凭据/TLS 语义校验，返回规范化 dict。"""
    label = f"环境 profile {name!r}（{profile_path(name)}）"
    _reject_keys(raw, PROFILE_KEYS, label)
    url = str(raw.get("url", "") or "").strip()
    host_val = str(raw.get("host", "") or "").strip()
    port_val = raw.get("port")
    has_host = bool(host_val)
    has_port = port_val not in (None, "", 0)
    if url and (has_host or has_port):
        raise ValueError(f"{label}：url 与 host/port 不能同时配置（同层双真源）")
    out: dict = {"url": url, "host": "", "port": 0, "username": "",
                 "password_file": "", "password_env": "", "ca_cert": "",
                 "client_cert": "", "client_key": "", "proxy": "none",
                 "webui_url": ""}
    if url:
        ep = parse_broker_url(url)
        out["url"], out["host"], out["port"] = url, ep.host, ep.port
    elif has_host or has_port:
        if not has_host:
            raise ValueError(f"{label}：写了 port 但没有 host")
        port = raw.get("port", 1883)
        if (isinstance(port, bool) or not isinstance(port, int)
                or not 1 <= port <= 65535):
            raise ValueError(f"{label}：port 必须是 1..65535 的整数，得到 {port!r}")
        out["host"], out["port"] = host_val, port
    else:
        raise ValueError(f"{label}：必须定义 url 或 host/port 之一")
    for key in ("username", "password_file", "password_env",
                "ca_cert", "client_cert", "client_key"):
        val = raw.get(key, "")
        if not isinstance(val, str):
            raise ValueError(f"{label}：{key} 必须是字符串")
        out[key] = val.strip()
    if out["password_file"] and out["password_env"]:
        raise ValueError(f"{label}：password_file 与 password_env 不能同时配置")
    if bool(out["client_cert"]) != bool(out["client_key"]):
        raise ValueError(f"{label}：client_cert 与 client_key 必须成对配置")
    proxy = str(raw.get("proxy", "none") or "").strip().lower()
    if proxy != "none":
        # 不回显 proxy 值：可能含 user:password@（凭据零泄漏）
        raise ValueError(f"{label}：本版仅支持 proxy=\"none\"（零新增依赖）")
    out["proxy"] = "none"
    wu = raw.get("webui_url", "")
    if not isinstance(wu, str):
        raise ValueError(f"{label}：webui_url 必须是字符串")
    out["webui_url"] = _check_webui_url(wu, label)
    scheme = (parse_broker_url(url).scheme if url else "tcp")
    if scheme not in ("wss", "tls", "mqtts") and any(out[k] for k in TLS_KEYS):
        raise ValueError(f"{label}：TLS/mTLS 字段仅支持 wss:// / tls:// / mqtts://（当前 {scheme}://）")
    home = env_root().resolve()
    for key in SECRET_KEYS:
        ref = out[key]
        if ref and not Path(ref).expanduser().is_absolute():
            try:
                (profile_path(name).parent / Path(ref).expanduser()).resolve().relative_to(home)
            except ValueError:
                raise ValueError(
                    f"{label}：{key} 相对路径穿越出环境区：{ref}") from None
    return out

def load_profile(name: str) -> dict:
    name = validate_profile_name(name)
    path = profile_path(name)
    if not path.is_file():
        raise ValueError(
            f"环境 profile {name!r} 不存在：{path}——先 `agentc env init {name} …`")
    return _validate_profile(_read_toml(path, f"环境 profile {name}"), name)

def _render_profile(prof: dict) -> str:
    lines = ["# mqtt-agent 环境 profile（agentc env 管理；禁明文 password）"]
    if prof.get("url"):
        lines.append(f"url = {_toml_str(prof['url'])}")
    else:
        lines.append(f"host = {_toml_str(prof['host'])}")
        lines.append(f"port = {int(prof['port'])}")
    for key in ("username", "password_file", "password_env", "ca_cert",
                "client_cert", "client_key", "webui_url"):
        if prof.get(key):
            lines.append(f"{key} = {_toml_str(prof[key])}")
    return "\n".join(lines) + "\n"

def save_profile(name: str, updates: dict, *, must_exist: bool | None = None) -> Path:
    """合并写 profile（原子）。`must_exist=True/False` 供 init/set 区分。"""
    name = validate_profile_name(name)
    path = profile_path(name)
    exists = path.is_file()
    if must_exist is True and not exists:
        raise ValueError(f"环境 profile {name!r} 不存在——先 `agentc env init {name}`")
    if must_exist is False and exists:
        raise ValueError(f"环境 profile {name!r} 已存在（{path}）——用 `env set`")
    base = load_profile(name) if exists else {}
    merged = dict(base)
    for key, value in updates.items():
        if value is not None:
            merged[key] = value
    prof = _validate_profile(merged, name)
    _atomic_write(path, _render_profile(prof))
    return path

def save_env(*, default_profile: str | None = None, webui_url: str | None = None) -> Path:
    current = load_env()
    if default_profile is not None:
        default_profile = validate_profile_name(default_profile)
        load_profile(default_profile)          # 内容合法才允许切默认（P2-2）
        current["default_profile"] = default_profile
    if webui_url is not None:
        current["webui_url"] = str(webui_url).strip()
    lines = ["# mqtt-agent 统一环境区（agentc env 管理）"]
    if current.get("default_profile"):
        lines.append(f"default_profile = {_toml_str(current['default_profile'])}")
    if current.get("webui_url"):
        lines.append(f"webui_url = {_toml_str(current['webui_url'])}")
    _atomic_write(env_path(), "\n".join(lines) + "\n")
    return env_path()

def list_profiles() -> list[str]:
    root = brokers_dir()
    if not root.is_dir():
        return []
    return sorted(p.stem for p in root.glob("*.toml") if p.is_file())

def write_secret(name: str, password: str) -> str:
    """写 `secrets/<name>.pass`（原子/0600），返回 profile 内相对引用。"""
    name = validate_profile_name(name)
    path = secrets_dir() / f"{name}.pass"
    _atomic_write(path, str(password) + "\n")
    return f"../{SECRETS_DIR}/{name}.pass"

def resolve_connection(cfg: Config) -> Config:
    """把 `cfg.broker_profile` 解析成连接字段（T3 钩子；签名不变）。"""
    name = str(getattr(cfg, "broker_profile", "") or "").strip()
    if not name:
        url = str(getattr(cfg, "broker_url", "") or "").strip()
        if url:
            ep = parse_broker_url(url)
            cfg.host, cfg.port = ep.host, ep.port
            cfg._broker_explicit_tcp = False
            cfg.broker_source = "url"
        return cfg
    prof = load_profile(name)
    path = profile_path(name)
    cfg.config_base_dir = path.parent
    cfg.broker_url = prof["url"]
    if not cfg.broker_url:
        cfg.broker_url = f"tcp://{prof['host']}:{prof['port']}"
    for attr, key in (("host", "host"), ("broker_username", "username"),
                      ("broker_password_file", "password_file"),
                      ("broker_password_env", "password_env"),
                      ("broker_ca_cert", "ca_cert"),
                      ("broker_client_cert", "client_cert"),
                      ("broker_client_key", "client_key")):
        setattr(cfg, attr, prof[key])
    cfg.port = int(prof["port"])
    cfg.broker_proxy = "none"
    cfg.broker_source = "profile"
    cfg._broker_explicit_tcp = False
    return cfg

def registration_broker(host: str | None = None, port: int | None = None,
                        url: str | None = None, profile: str | None = None,
                        fallback=None) -> dict:
    """register 的连接源选择（profile > url > host/port > 默认 profile > 旧模板）。

    `fallback()` 只在需要旧 `config.example.toml` 时惰性调用（profile 模式不依赖它）。
    """
    if profile:
        cfg = Config(broker_profile=validate_profile_name(profile))
        resolve_connection(cfg)
        return {"mode": "profile", "profile": profile, "host": cfg.host,
                "port": cfg.port, "scan_cfg": cfg,
                "lines": [f"profile = {_toml_str(profile)}"]}
    if url:
        cfg = Config(broker_url=str(url).strip())
        resolve_connection(cfg)
        return {"mode": "url", "profile": "", "host": cfg.host, "port": cfg.port,
                "scan_cfg": cfg, "lines": [f"url = {_toml_str(str(url).strip())}"]}
    if host is None and port is None:
        env = load_env()
        if env.get("default_profile"):
            return registration_broker(profile=env["default_profile"],
                                       fallback=fallback)
    need_fallback = host is None or port is None
    base_host, base_port = (fallback() if fallback and need_fallback
                            else ("127.0.0.1", 1883))
    h = str(host if host is not None else base_host)
    p = int(port if port is not None else base_port)
    return {"mode": "tcp", "profile": "", "host": h, "port": p,
            "scan_cfg": Config(host=h, port=p),
            "lines": [f"host = {_toml_str(h)}", f"port = {p}"]}

def _broker_key(line: str) -> str:
    m = _KEY_RE.match(line)
    return m.group(1) if m else ""

def adopt(path: Path, profile: str) -> list[str]:
    """把存量 host/port 席位原子迁移为 `[broker] profile = ...`。

    仅删除 `[broker]` 段内的连接键，保留 `[agent]`/`[daemon]` 与注释；
    写盘前用临时文件走正式 `load_config` 校验（新旧两侧都可解析，失败零落盘）。
    """
    profile = validate_profile_name(profile)
    if not profile_path(profile).is_file():
        raise ValueError(f"环境 profile {profile!r} 不存在——不能 adopt")
    from common_config import load_config
    load_config(str(path), mkdir=False, resolve_broker=False)   # 旧文件先可解析
    text = path.read_text(encoding="utf-8")
    out: list[str] = []
    removed: list[str] = []
    in_broker = seen = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            in_broker = stripped == "[broker]"
            out.append(line)
            if in_broker and not seen:
                out.append(f"profile = {_toml_str(profile)}")
                seen = True
            continue
        if in_broker:
            key = _broker_key(line)
            if key in DROP_BROKER_KEYS:
                removed.append(key)
                continue
        out.append(line)
    if not seen:
        raise ValueError(f"席位配置没有 [broker] 段：{path}")
    new_text = "\n".join(out) + "\n"
    tmp = path.with_name(f".{path.name}.adopt-{os.getpid()}")
    try:
        tmp.write_text(new_text, encoding="utf-8", newline="\n")
        load_config(str(tmp), mkdir=False)      # 新文件必须能解析并可解析 profile
    finally:
        tmp.unlink(missing_ok=True)
    mode = 0o600 if os.name == "posix" else 0o644
    try:
        mode = path.stat().st_mode & 0o777
    except OSError:
        pass
    _atomic_write(path, new_text, mode=mode)
    return removed

def redacted_profile(name: str) -> dict:
    """脱敏 profile 视图（密码只显引用，永不输出内容）。"""
    prof = load_profile(name)
    view = dict(prof)
    view["profile"] = validate_profile_name(name)
    view["default"] = load_env().get("default_profile") == view["profile"]
    return view

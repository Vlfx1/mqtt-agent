"""webui 鉴权面：xff/LoginLimiter/token/kdf/password/auth-mode + Gateway AuthMixin。"""
from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import math
import os
import secrets
import sys
import threading
import time
from pathlib import Path

from common_config import now_iso
from common_proto import dumps
from v2_contract import V2_RATE_LIMIT_POLICY


def log(text: str) -> None:
    print(f"{now_iso()} {text}", flush=True)



ADMIN_TOKEN_FILE = "admin-token"

ADMIN_COOKIE = "mqtt_admin"

ADMIN_COOKIE_MAX_AGE = 30 * 24 * 3600

_ADMIN_TOKEN_LEN = (32, 128)

AUTH_MODE_FILE = "auth-mode.json"

AUTH_KDF_FILE = "admin-token.kdf.json"

WEBUI_AUTH_ENV = "WEBUI_AUTH"

AUTH_PASSWORD_MIN = 12

AUTH_PASSWORD_MAX = 1024

AUTH_KDF_ALGO = "pbkdf2_sha256"

AUTH_KDF_ITERATIONS = 200_000

_LOGIN_POL = V2_RATE_LIMIT_POLICY["login"]

LOGIN_MAX_FAILS = int(_LOGIN_POL["max_fails"])

LOGIN_LOCK_SECONDS = float(_LOGIN_POL["lock_s"])

LOGIN_FAIL_WINDOW = float(_LOGIN_POL["window_s"])

DEFAULT_TRUSTED_PROXIES = ("127.0.0.1", "::1")

class AuthMixin:
    """批12 R-5b 拆分；方法只搬不改。"""
    def _init_auth_mode(self) -> tuple[bool, str]:
        """启动期解析：marker > env > default(off)；存量 token ⇒ 一次性迁移 on。"""
        marker = _read_auth_mode_raw(self.data)
        if marker is not None:
            return bool(marker["enabled"]), "panel"
        if self.admin_token_path.exists():
            # 裁定 4（人裁 2026-11-13）：存量（有 token 文件）首启一次性迁移=on，
            # 关闭「升级静默降权」洞。marker 缺失才迁移；显式 marker（含 off）不覆盖。
            _write_auth_mode(self.data, True, by="migration")
            log("⚠ 检测到存量 admin-token：鉴权已保持启用（已写 auth-mode.json=on；"
                "面板安全区或 CLI --auth-mode off 可关闭）")
            return True, "panel"
        if self._auth_env_enabled is not None:
            return self._auth_env_enabled, "env"
        log("⚠ 鉴权已关闭（off）：面板/API 不要求 token，安全边界由 443 mTLS 承担；"
            "面板安全区或 CLI `webui_server.py --auth-mode on --password-stdin` 可开启")
        return False, "default"
    def _init_admin_token(self) -> str | None:
        """on 态读取 token；**缺文件不自动生成**（防静默换钥匙，需求单 §七-1）。"""
        tok = _read_admin_token(self.admin_token_path)
        if tok is not None:
            return tok
        if not self._auth_boot_enabled:
            return None
        if self.admin_token_path.exists():
            raise ValueError(
                f"{self.admin_token_path} 存在但内容非法（须 {_ADMIN_TOKEN_LEN[0]}~"
                f"{_ADMIN_TOKEN_LEN[1]} 字符且无空白）——请用 --rotate-admin-token "
                f"或 --auth-mode on --password-stdin 重设")
        log("⚠ 鉴权为 on 但缺少 admin-token：login 将返回 401；"
            "请用 CLI `webui_server.py --auth-mode on --password-stdin` 设置密码")
        return None
    def _admin_token_current(self) -> str | None:
        """取**当前**有效 token（每请求读盘 ⇒ 轮换即时生效）。不可读 ⇒ None。"""
        tok = _read_admin_token(self.admin_token_path)
        if tok is None:
            return None
        return tok
    def auth_status(self) -> dict:
        """当前生效鉴权态（每请求读 marker ⇒ 热生效；health 与测试断言源）。
    
        source: panel（marker 存在/生效）| env | default | invalid。
        invalid = 运行期 marker 损坏 ⇒ fail-closed 视为 on（绝不静默回 off）。
        """
        has_token = _read_admin_token(self.admin_token_path) is not None
        try:
            marker = _read_auth_mode_raw(self.data)
        except ValueError as exc:
            log(f"⚠ auth-mode.json 运行期损坏（fail-closed 视为 on）：{exc}")
            return {"enabled": True, "source": "invalid", "has_token": has_token}
        if marker is not None:
            enabled, source = bool(marker["enabled"]), "panel"
        elif self._auth_env_enabled is not None:
            enabled, source = self._auth_env_enabled, "env"
        else:
            enabled, source = False, "default"
        return {"enabled": enabled, "source": source, "has_token": has_token}
    def auth_enabled(self) -> bool:
        return bool(self.auth_status()["enabled"])
    def password_mode(self) -> bool:
        """当前凭据是否为密码派生模式（kdf 旁文件存在）。"""
        return _read_kdf(self.data) is not None
    def _password_login_ok(self, headers) -> bool:
        """仅 login 用：把 Bearer 当密码，按 kdf 参数派生后与 token 常量时比较。
    
        ⚠️ 普通请求不跑 KDF（否则每请求一次派生），登录后一律用 cookie/派生 token。
        """
        rec = _read_kdf(self.data)
        cur = self._admin_token_current()
        if not rec or not cur:
            return False
        cur_b = cur.encode("utf-8")
        for cand in self._presented_tokens(headers):
            if len(cand) > AUTH_PASSWORD_MAX:
                continue
            try:
                derived = _derive_password_token(cand, rec["salt"], rec["iterations"])
                if hmac.compare_digest(derived.encode("utf-8"), cur_b):
                    return True
            except (UnicodeEncodeError, ValueError, TypeError):
                continue
        return False
    def _audit_auth_mode(self, from_enabled: bool, to_enabled: bool, remote: str,
                         path: str, result: str = "ok", **extra) -> None:
        """auth_mode_change 审计（detail 带 from/to/remote；密码零明文）。"""
        self._audit_admin("auth_mode_change", remote, path, result=result,
                          **{"from": "on" if from_enabled else "off",
                             "to": "on" if to_enabled else "off"}, **extra)
    def _presented_tokens(self, headers) -> list[str]:
        """从请求里抽候选 token：Bearer 头 + mqtt_admin cookie。
    
        ⚠️ **不接受 `?token=` 查询参数**（人裁 2026-11-12 冲突③ 裁定）——
        query token 会进 nginx access log / 浏览器历史 / Referer 头。
        SSE 用 cookie 承载（EventSource 无法设自定义头，见 sse.js:29）。
        """
        out: list[str] = []
        auth = headers.get("Authorization") or ""
        if auth:
            parts = auth.split(None, 1)
            if len(parts) == 2 and parts[0].lower() == "bearer":
                out.append(parts[1].strip())
        raw_cookie = headers.get("Cookie") or ""
        for chunk in raw_cookie.split(";"):
            name, _, val = chunk.strip().partition("=")
            if name == ADMIN_COOKIE and val:
                out.append(val.strip())
        return [t for t in out if t]
    def _auth_ok(self, headers) -> bool:
        """常量时比较；**失败关闭**：token 文件不可读 ⇒ False（受保护请求一律 401）。"""
        cur = self._admin_token_current()
        if not cur:
            return False
        cur_b = cur.encode("utf-8")
        for tok in self._presented_tokens(headers):
            try:
                if hmac.compare_digest(tok.encode("utf-8"), cur_b):
                    return True
            except (UnicodeEncodeError, ValueError):
                continue
        return False
    def _audit_admin(self, action: str, remote: str, path: str,
                     result: str = "ok", **extra) -> None:
        """admin 审计事件（kind=admin；与 A-2 事件体系同管道）。
    
        ⚠️ **永不含 token 明文**——只落 token_id（sha256 前 8 位）。
        """
        detail = {"action": action, "remote": remote, "path": path,
                  "result": result}
        cur = self._admin_token_current()
        if cur:
            detail["token_id"] = _token_id(cur)
        detail.update({k: v for k, v in extra.items() if v is not None})
        try:
            self._log_event("admin", None, detail)
        except Exception as exc:                  # noqa: BLE001
            log(f"⚠ admin 审计写入失败（不影响主流程）：{type(exc).__name__}: {exc}")
    def _audit_denied_throttled(self, remote: str, path: str, reason: str) -> None:
        """auth_denied 限速 1 次/remote/60s（人裁确认预研参数）——防刷库。"""
        now = time.time()
        with self._auth_denied_lock:
            last = self._auth_denied_at.get(remote, 0.0)
            if now - last < 60.0:
                return
            self._auth_denied_at[remote] = now
            # 顺手清理陈旧条目（面板 remote 数极少，O(n) 可接受）
            for k, v in list(self._auth_denied_at.items()):
                if now - v > 3600:
                    del self._auth_denied_at[k]
        self._audit_admin("auth_denied", remote, path, result="denied",
                          reason=reason)


def _xff_real_remote(client_address, headers, trusted) -> str:
    """批9 R-3：XFF 真源口径（仅受信代理采信；取**末跳**合法 IP）。

    nginx 场景应为 `proxy_set_header X-Forwarded-For $remote_addr`（覆盖式）；
    若部署用了追加式，最右=nginx 追加的真源、最左可被客户端伪造 ⇒ 必须取末跳。
    无头/非法/非受信代理 ⇒ 回落直连地址。
    """
    peer = str(client_address[0]) if client_address else "?"
    if peer not in trusted:
        return peer
    raw = ""
    try:
        raw = headers.get("X-Forwarded-For") or ""
    except Exception:  # noqa: BLE001
        return peer
    candidates = [p.strip() for p in str(raw).split(",") if p.strip()]
    if not candidates:
        return peer
    # 批9 P2-6（主裁 03aa3839 裁定）：**只认末跳**——XFF 最后一个候选非法
    # 即回落直连，不向前扫「更早的合法项」（那等于采信代理链上游的可伪造值）。
    try:
        return str(ipaddress.ip_address(candidates[-1]))
    except ValueError:
        return peer

class LoginLimiter:
    """批9 R-3：login 失败限速（纯逻辑，可注入时钟；KDF 前置）。

    check() = 锁窗判定（True 放行 / False+Retry-After）；fail() = 记一次失败，
    窗口内累计达 max_fails 即锁 lock_seconds；reset() = 成功登录清零。
    """

    def __init__(self, max_fails: int = LOGIN_MAX_FAILS,
                 lock_seconds: float = LOGIN_LOCK_SECONDS,
                 window: float = LOGIN_FAIL_WINDOW):
        self.max_fails = max_fails
        self.lock_seconds = lock_seconds
        self.window = window
        self._fails: dict[str, list[float]] = {}
        self._locked: dict[str, float] = {}
        self._lock = threading.Lock()

    def check(self, remote: str, now: float | None = None) -> tuple[bool, int]:
        now = time.monotonic() if now is None else now
        with self._lock:
            until = self._locked.get(remote, 0.0)
            if until > now:
                return False, max(1, int(until - now) + 1)
            self._locked.pop(remote, None)
            fails = [t for t in self._fails.get(remote, [])
                     if now - t <= self.window]
            if fails:
                self._fails[remote] = fails
            else:
                self._fails.pop(remote, None)
            return True, 0

    def fail(self, remote: str, now: float | None = None) -> None:
        now = time.monotonic() if now is None else now
        with self._lock:
            fails = [t for t in self._fails.get(remote, [])
                     if now - t <= self.window]
            fails.append(now)
            self._fails[remote] = fails
            if len(fails) >= self.max_fails:
                self._locked[remote] = now + self.lock_seconds
            # 子代理 P3：轮换来源可无限增长——超阈值时清陈旧桶（登录低频）
            if len(self._fails) > 2048:
                cutoff = now - max(self.window, self.lock_seconds)
                self._fails = {k: v for k, v in self._fails.items()
                               if v and v[-1] >= cutoff}
                self._locked = {k: v for k, v in self._locked.items()
                                if v >= now}

    def reset(self, remote: str) -> None:
        with self._lock:
            self._fails.pop(remote, None)
            self._locked.pop(remote, None)


class V2RateLimiter:
    """批62 T1：统一令牌桶限速器（契约 B：默认消费 `V2_RATE_LIMIT_POLICY`）。

    供 `mcp_tools_call`（T2 消费）与 `wake_control`（T1 `webui_wake.py`）等桶使用：
    `check(bucket, key)` 返回 `(allowed, retry_after_s)`，`allowed=True` 时 `0.0`，
    `allowed=False` 时 `retry_after_s >= 1.0` 且 `wake_control` 封顶 `<= 2.0s`。
    """

    def __init__(self, policy=None, *, clock=time.monotonic, max_buckets: int = 4096):
        self.policy = policy if policy is not None else V2_RATE_LIMIT_POLICY
        self._clock = clock
        self._max_buckets = max(64, int(max_buckets))
        self._buckets: dict[tuple[str, str], tuple[float, float]] = {}
        self._lock = threading.Lock()

    def _prune(self, now: float) -> None:
        if len(self._buckets) <= self._max_buckets:
            return
        cutoff = now - 3600.0
        stale = [k for k, (_t, last) in self._buckets.items() if last < cutoff]
        for k in stale:
            self._buckets.pop(k, None)
        while len(self._buckets) > self._max_buckets:
            self._buckets.pop(next(iter(self._buckets)))

    def check(self, bucket: str, key: str) -> tuple[bool, float]:
        pol = self.policy.get(str(bucket)) or {}
        capacity = float(pol.get("capacity", 60.0))
        refill = float(pol.get("refill_per_s", 1.0))
        now = float(self._clock())
        bkey = (str(bucket), str(key))
        with self._lock:
            tokens, last = self._buckets.get(bkey, (capacity, now))
            tokens = min(capacity, tokens + max(0.0, now - last) * refill)
            if tokens >= 1.0:
                self._buckets[bkey] = (tokens - 1.0, now)
                self._prune(now)
                return True, 0.0
            wait_s = (1.0 - tokens) / refill if refill > 0 else 60.0
            retry = float(max(1, math.ceil(wait_s)))
            if bucket == "wake_control":
                retry = min(2.0, retry)
            self._buckets[bkey] = (tokens, now)
            self._prune(now)
            return False, retry

def _token_id(token: str) -> str:
    """token 的**可安全外露**标识：sha256 前 8 位。

    ⚠️ 全链唯一允许出现在日志/审计/错误文案里的 token 派生值。
    明文 token 永不落日志（人裁 6a 验收条款「日志无 token 字面量」）。
    """
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:8]

def _read_admin_token(path: Path) -> str | None:
    """读 token 文件；不存在/为空/形状非法 ⇒ None（调用方决定是重建还是失败）。

    ⚠️ **每请求调用**（不做进程内缓存）：轮换后旧 token 下一请求即失效，
    无需重启网关。面板 QPS 低，一次小文件读可忽略。
    """
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError:
        return None
    tok = raw.strip()
    if not (_ADMIN_TOKEN_LEN[0] <= len(tok) <= _ADMIN_TOKEN_LEN[1]):
        return None
    if any(ch.isspace() for ch in tok):
        return None
    return tok

def _write_admin_token(path: Path, token: str) -> None:
    """原子写 + 0600（POSIX）；Windows 上 0600 是 best-effort（生产容器 Linux）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(token + "\n")
            f.flush()
            os.fsync(f.fileno())
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)          # 覆盖 os.replace 可能保留的旧 mode
    except OSError:
        pass

def rotate_admin_token(data_dir: Path) -> tuple[str, str]:
    """重建 token（CLI 与已认证 HTTP 端点共用）。返回 (新 token, token_id)。"""
    tok = secrets.token_urlsafe(32)
    _write_admin_token(data_dir / ADMIN_TOKEN_FILE, tok)
    return tok, _token_id(tok)

def _auth_mode_path(data_dir: Path) -> Path:
    return data_dir / AUTH_MODE_FILE

def _read_auth_mode_raw(data_dir: Path) -> dict | None:
    """严格读取持久 marker。缺失 ⇒ None；损坏/形状非法 ⇒ ValueError（启动失败）。

    ⚠️ 绝不静默回 off——静默安全降级会让「已开启的鉴权」在文件损坏后裸奔。
    """
    path = _auth_mode_path(data_dir)
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise ValueError(f"{path} 无法读取：{exc}") from exc
    try:
        obj = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"{path} 不是合法 JSON：{exc}") from exc
    if not isinstance(obj, dict) or not isinstance(obj.get("enabled"), bool):
        raise ValueError(f'{path} 形状非法（须 {{"enabled": true|false}}）')
    return obj

def _write_auth_mode(data_dir: Path, enabled: bool, *, by: str) -> None:
    """原子写 marker（tmp + os.replace + 0600，沿 _write_admin_token 范式）。"""
    path = _auth_mode_path(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    payload = dumps({"enabled": bool(enabled), "by": by, "updated_at": now_iso()})
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload + "\n")
            f.flush()
            os.fsync(f.fileno())
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass

def _remove_auth_mode(data_dir: Path) -> None:
    """删除 marker（恢复跟随 env/default）。"""
    try:
        _auth_mode_path(data_dir).unlink()
    except FileNotFoundError:
        pass

def _auth_env_mode(env: str | None = None) -> bool | None:
    """env 通道：未设/空 ⇒ None；"0"/"1" ⇒ bool；其他 ⇒ ValueError（启动失败）。

    ⚠️ 非法值必须失败而不是 warn+off（沿 Q4 toml 先例）——静默降级同属安全面。
    """
    raw = os.environ.get(WEBUI_AUTH_ENV) if env is None else env
    if raw is None:
        return None
    raw = raw.strip()
    if not raw:
        return None
    if raw == "0":
        return False
    if raw == "1":
        return True
    raise ValueError(f'{WEBUI_AUTH_ENV} 非法值 {raw!r}（只接受 "0"/"1"）')

def _kdf_path(data_dir: Path) -> Path:
    return data_dir / AUTH_KDF_FILE

def _read_kdf(data_dir: Path) -> dict | None:
    """读密码派生参数；缺失/损坏 ⇒ None（损坏不阻断启动，CLI 可重设密码）。"""
    path = _kdf_path(data_dir)
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        log(f"⚠ {path} 不可用（按无密码模式继续）：{exc}")
        return None
    if not isinstance(obj, dict):
        log(f"⚠ {path} 形状非法（按无密码模式继续）")
        return None
    salt, it = obj.get("salt"), obj.get("iterations")
    if not isinstance(salt, str) or not salt or not isinstance(it, int) \
            or not (100_000 <= it <= 2_000_000):
        log(f"⚠ {path} 形状非法（按无密码模式继续）")
        return None
    try:
        raw_salt = bytes.fromhex(salt)
    except ValueError:
        log(f"⚠ {path} salt 非 hex（按无密码模式继续）")
        return None
    if not (8 <= len(raw_salt) <= 64):
        log(f"⚠ {path} salt 长度非法（按无密码模式继续）")
        return None
    return obj

def _derive_password_token(password: str, salt_hex: str, iterations: int) -> str:
    """PBKDF2-SHA256 → 32 字节 → 64 hex（与 admin-token 文件形状同构）。

    批9 R-3 测试观测钩子：`WEBUI_KDF_COUNTER` 指向文件时每次派生追加一行
    （仅显式 env 设置时生效；产线不设 ⇒ 零副作用），矩阵用其断言
    「第 6 次 429 时 KDF 调用计数=0」。
    """
    _counter = os.environ.get("WEBUI_KDF_COUNTER")
    if _counter:
        try:
            with open(_counter, "a", encoding="utf-8") as f:
                f.write("kdf\n")
        except OSError:
            pass
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"),
                             bytes.fromhex(salt_hex), iterations)
    return dk.hex()

def _password_problem(password) -> str | None:
    """返回错误 code 或 None（密码只在内存，永不落日志/审计/响应）。"""
    if not isinstance(password, str):
        return "password-required"
    if len(password) < AUTH_PASSWORD_MIN:
        return "password-too-short"
    if len(password) > AUTH_PASSWORD_MAX:
        return "password-too-long"
    return None

def _write_kdf_record(data_dir: Path, salt_hex: str) -> None:
    path = _kdf_path(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    payload = dumps({"algo": AUTH_KDF_ALGO, "iterations": AUTH_KDF_ITERATIONS,
                     "salt": salt_hex})
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload + "\n")
            f.flush()
            os.fsync(f.fileno())
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass

def _set_admin_password(data_dir: Path, password: str) -> tuple[str, str]:
    """设定/轮换管理密码：token 先落盘（避免旧 kdf 对新 token），再写 kdf 参数。

    返回 (派生 token, token_id)。token 明文只进 0600 文件，绝不回显。
    """
    salt = secrets.token_hex(16)
    tok = _derive_password_token(password, salt, AUTH_KDF_ITERATIONS)
    _write_admin_token(data_dir / ADMIN_TOKEN_FILE, tok)
    _write_kdf_record(data_dir, salt)
    return tok, _token_id(tok)

def _read_cli_password(use_stdin: bool) -> str | None:
    """CLI 密码输入：--password-stdin 读一行；否则 TTY 下 getpass（不回显）。"""
    if use_stdin:
        try:
            return sys.stdin.readline().rstrip("\r\n")
        except OSError:
            return None
    try:
        import getpass
        return getpass.getpass(
            f"管理密码（{AUTH_PASSWORD_MIN}~{AUTH_PASSWORD_MAX} 字符，不回显）：")
    except (EOFError, OSError):
        return None

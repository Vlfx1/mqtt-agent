"""批56 T1：MCP OAuth 2.1 存储层：独立锁/原子写/零明文/轮换/删除式吊销。

`mcp-oauth.json` + `.mcp-oauth.lock` 与 `mcp-tokens.json` 物理隔离；client_secret /
code / access / refresh 只存加盐 SHA-256（目录 0700 / 文件 0600 原子写）；表损坏或
任一记录形状非法 ⇒ 整表 fail-closed 拒读；refresh 轮换 15s 宽限窗，窗外重放杀族；
吊销 Client 即彻底删除（级联清空其 codes/access/refresh 并移除 client 记录），
历史遗留的 `revoked: true` 记录在读面过滤、写面 `_prune` 自动清理。
"""
from __future__ import annotations

import base64, contextlib, hashlib, hmac, json, os, re, secrets, tempfile, threading, time
from pathlib import Path

from webui_mcp_oauth_core import (AT_PREFIX, CLIENT_PREFIX, CODE_PREFIX,
                                  PUBLIC_ORIGIN_ENV, RT_PREFIX,
                                  match_redirect_uri, resolve_from_config)

OAUTH_FILE, OAUTH_LOCK = "mcp-oauth.json", ".mcp-oauth.lock"
ACCESS_TTL_S, REFRESH_TTL_S, CODE_TTL_S = 3600, 30 * 86400, 60
REFRESH_GRACE_S, _LOCK_TIMEOUT_S = 15.0, 5.0
_CAP_CLIENTS, _CAP_CODES, _CAP_TOKENS = 64, 256, 1024
_CAP_CODE_TOMBSTONES = 256
_VERIFIER_RE = re.compile(r"[A-Za-z0-9\-._~]{43,128}\Z")
_CLOCK, _RLOCK = time.time, threading.RLock()


class OAuthError(ValueError):
    """存储业务错误：code 供 HTTP 层映射（corrupt/full/locked/not-found）。"""

    def __init__(self, code, message=""):
        super().__init__(message or code)
        self.code, self.message = code, message or code

def _set_clock_for_test(fn):
    """注入时钟（零真睡）；返回旧时钟供还原。"""
    global _CLOCK
    old, _CLOCK = _CLOCK, fn
    return old

def _now():
    return float(_CLOCK())

def _digest(salt, token):
    return hashlib.sha256(str(salt).encode("ascii", "strict")
                          + str(token).encode("utf-8")).hexdigest()

def _num(value):
    try: return float(value)
    except (TypeError, ValueError): return 0.0

def _num_ok(value, allow_none=False):
    """严格数值校验（bool 不算数值）；allow_none 用于 used_at/rotated_at。"""
    if value is None and allow_none:
        return True
    return isinstance(value, (int, float)) and not isinstance(value, bool)

def _rec_ok(kind, r):
    """逐条严格形状校验（任一字段非法 ⇒ False，整表 fail-closed 拒读）。"""
    if not isinstance(r, dict):
        return False
    salt, digest = str(r.get("salt") or ""), str(r.get("sha256") or "")
    if not (re.fullmatch(r"[0-9a-f]{32}", salt)
            and re.fullmatch(r"[0-9a-f]{64}", digest) and _num_ok(r.get("created_at"))):
        return False
    if kind == "clients":
        uris = r.get("redirect_uris")
        return (isinstance(r.get("client_id"), str)
                and isinstance(r.get("name"), str)
                and isinstance(r.get("machine"), str)
                and isinstance(uris, list)
                and all(isinstance(u, str) for u in uris)
                and isinstance(r.get("revoked"), bool))
    if kind == "codes":
        return (all(isinstance(r.get(k), str) for k in (
                "client_id", "redirect_uri", "challenge", "method",
                "resource", "scope", "machine", "family_id"))
                and _num_ok(r.get("expires_at"))
                and _num_ok(r.get("used_at"), True))
    if kind == "refresh":
        return (all(isinstance(r.get(k), str) for k in (
                "client_id", "family_id", "scope", "machine"))
                and _num_ok(r.get("expires_at"))
                and isinstance(r.get("revoked"), bool)
                and _num_ok(r.get("rotated_at"), True))
    if kind == "access":
        return (all(isinstance(r.get(k), str) for k in (
                "client_id", "family_id", "scope", "machine"))
                and _num_ok(r.get("expires_at"))
                and isinstance(r.get("revoked"), bool))
    return False

def _chmod(path, mode):
    try: os.chmod(path, mode)
    except OSError: pass

_KEYS = ("clients", "codes", "access", "refresh")

def load(data_dir):
    """热读：缺失 ⇒ 空表；损坏/形状非法（含任一坏记录）⇒ None（fail-closed）。

    旧版遗留的 `nonces` 键/记录不再校验也不再写回（写盘即平滑清理），不判坏。
    """
    try:
        obj = json.loads((Path(data_dir) / OAUTH_FILE).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"version": 1, "config": {"enabled": False, "public_origin": ""},
                "clients": [], "codes": [], "access": [], "refresh": []}
    except (OSError, ValueError):
        return None
    if not isinstance(obj, dict) or not isinstance(obj.get("config"), dict):
        return None
    cfg = obj["config"]
    enabled, origin = cfg.get("enabled"), cfg.get("public_origin")
    if not isinstance(enabled, bool) or not isinstance(origin, str):
        return None
    out = {"version": 1, "config": {"enabled": enabled, "public_origin": origin}}
    for key in _KEYS:
        rows = obj.get(key)
        if not isinstance(rows, list) or not all(_rec_ok(key, r) for r in rows):
            return None
        out[key] = rows
    return out

def _prune(data):
    """按 `_now()` 清过期/已吊销项；codes 活池与墓碑池独立裁剪互不挤占。

    活池（未消费且未过期，cap `_CAP_CODES` 按 `expires_at`）与墓碑池（已消费且
    `used_at + ACCESS_TTL_S > now`，cap `_CAP_CODE_TOMBSTONES` 按 `used_at`）合并
    写回 `data["codes"]`（零新顶层键，旧版可直接读回）。
    """
    now = _now()
    data["clients"] = [r for r in data["clients"] if not r.get("revoked")]
    live = [r for r in data["codes"]
            if r.get("used_at") is None and _num(r.get("expires_at")) >= now]
    tomb = [r for r in data["codes"]
            if r.get("used_at") is not None
            and _num(r.get("used_at")) + ACCESS_TTL_S > now]
    if len(live) > _CAP_CODES:
        live = sorted(live, key=lambda r: _num(r.get("expires_at")))[-_CAP_CODES:]
    if len(tomb) > _CAP_CODE_TOMBSTONES:
        tomb = sorted(tomb, key=lambda r: _num(r.get("used_at")))[-_CAP_CODE_TOMBSTONES:]
    data["codes"] = live + tomb
    for key in ("access", "refresh"):
        data[key] = [r for r in data[key] if not r.get("revoked")
                     and _num(r.get("expires_at")) > now]
    for key, cap in (("access", _CAP_TOKENS), ("refresh", _CAP_TOKENS)):
        if len(data[key]) > cap:
            data[key] = sorted(data[key], key=lambda r: _num(r.get("expires_at")))[-cap:]
    if len(data["clients"]) > _CAP_CLIENTS:
        raise OAuthError("full", "OAuth 表容量已满（拒绝静默清理有效项）")

def _save(data_dir, data):
    """原子写：同目录 tempfile → fsync → os.replace；目录 0700 / 文件 0600。"""
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    _chmod(data_dir, 0o700)
    _prune(data)
    for key in tuple(data):
        if key not in ("version", "config", *_KEYS):
            data.pop(key, None)             # 旧版 nonces 等遗留键随写盘清除
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n"
    fd, tmp = tempfile.mkstemp(prefix=".mcp-oauth-", dir=str(data_dir))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        for delay in (0.02, 0.04, 0.08, 0.12, 0.16, 0.0):
            try:
                os.replace(tmp, data_dir / OAUTH_FILE)
                break
            except PermissionError:
                if delay <= 0:
                    raise
                time.sleep(delay)
    finally:
        if os.path.exists(tmp):
            with contextlib.suppress(OSError):
                os.unlink(tmp)

def _open_lock_fd(data_dir):
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    _chmod(data_dir, 0o700)
    path = data_dir / OAUTH_LOCK
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    _chmod(path, 0o600)
    if os.fstat(fd).st_size == 0:
        os.write(fd, b"\0")
        os.fsync(fd)
    os.lseek(fd, 0, os.SEEK_SET)
    return fd

def _flock(fd, unlock=False):
    try:
        if os.name == "nt":
            import msvcrt                       # noqa: PLC0415 — 平台专用
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK if unlock else msvcrt.LK_NBLCK, 1)
        else:
            import fcntl                        # noqa: PLC0415 — 平台专用
            fcntl.flock(fd, fcntl.LOCK_UN if unlock else fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return unlock

@contextlib.contextmanager
def _txn(data_dir):
    """跨进程写事务：RLock → 独立锁文件 → load → yield → 调用方 save。"""
    with _RLOCK:
        fd = _open_lock_fd(data_dir)
        try:
            deadline = time.monotonic() + _LOCK_TIMEOUT_S
            while not _flock(fd):
                if time.monotonic() >= deadline:
                    raise OAuthError("locked", "OAuth 存储被占用")
                time.sleep(0.05)
            data = load(data_dir)
            if data is None:
                raise OAuthError("corrupt", "OAuth 存储损坏（拒绝覆盖）")
            try:
                yield data
            finally:
                _flock(fd, unlock=True)
        finally:
            os.close(fd)

def _client(data, client_id):
    return next((r for r in data["clients"] if r.get("client_id") == client_id), None)

def _public(rec, active):
    return {"client_id": rec.get("client_id"), "name": rec.get("name"),
            "machine": rec.get("machine"),
            "redirect_uris": list(rec.get("redirect_uris") or []),
            "created_at": rec.get("created_at"), "active_tokens": active,
            "revoked": bool(rec.get("revoked"))}

def clients_list(data_dir):
    """存活客户端列表（零 secret/哈希；历史 `revoked: true` 不出现）；损坏 ⇒ ([], True)。"""
    data = load(data_dir)
    if data is None:
        return [], True
    now, counts = _now(), {}
    for rec in data["access"]:
        if not rec.get("revoked") and _num(rec.get("expires_at")) > now:
            cid = str(rec.get("client_id") or "")
            counts[cid] = counts.get(cid, 0) + 1
    return [_public(rec, counts.get(rec.get("client_id"), 0))
            for rec in data["clients"] if not rec.get("revoked")], False

def config_set(data_dir, enabled, public_origin):
    with _txn(data_dir) as data:
        data["config"] = {"enabled": bool(enabled),
                          "public_origin": str(public_origin or "")}
        _save(data_dir, data)
        return dict(data["config"])

def client_create(data_dir, name, machine, redirect_uris):
    secret, salt = secrets.token_hex(32), secrets.token_hex(16)
    rec = {"client_id": CLIENT_PREFIX + secrets.token_hex(16), "name": name,
           "machine": machine, "salt": salt, "sha256": _digest(salt, secret),
           "redirect_uris": list(redirect_uris), "created_at": int(_now()),
           "revoked": False}
    with _txn(data_dir) as data:
        data["clients"].append(rec)
        _save(data_dir, data)
    return _public(rec, 0), secret

def client_update_redirects(data_dir, client_id, redirect_uris):
    with _txn(data_dir) as data:
        rec = _client(data, client_id)
        if rec is None or rec.get("revoked"):
            raise OAuthError("not-found", "client 不存在")
        rec["redirect_uris"] = list(redirect_uris)
        _save(data_dir, data)
    return _public(rec, 0)

def client_revoke(data_dir, client_id):
    """删除式吊销：清空其 codes/access/refresh 并移除 client；找不到 ⇒ None。"""
    with _txn(data_dir) as data:
        if _client(data, client_id) is None:
            return None
        n = 0
        for key in ("access", "refresh"):
            keep = [r for r in data[key] if r.get("client_id") != client_id]
            n += len(data[key]) - len(keep)
            data[key] = keep
        data["codes"] = [r for r in data["codes"]
                         if r.get("client_id") != client_id]
        data["clients"] = [r for r in data["clients"]
                           if r.get("client_id") != client_id]
        _save(data_dir, data)
    return n

def client_lookup(data_dir, client_id, secret=None):
    """热读校验 client；未知/已删除（或 secret 不符）⇒ None（compare_digest 常量时）。"""
    data = load(data_dir)
    rec = _client(data, client_id) if data is not None else None
    if rec is None or rec.get("revoked"):
        return None
    if secret is None:
        return rec
    return rec if hmac.compare_digest(
        _digest(str(rec.get("salt")), secret), str(rec.get("sha256"))) else None

def authorize_issue(data_dir, *, client_id, redirect_uri, challenge, resource,
                    scope, machine):
    """写锁事务内：复校 client/redirect_uri + 签发 60s 一次性 code（无 nonce）。"""
    with _txn(data_dir) as data:
        rec = _client(data, client_id)
        if rec is None or rec.get("revoked"):
            return "client", None
        if not match_redirect_uri(redirect_uri, rec.get("redirect_uris")):
            return "redirect", None
        code, salt = CODE_PREFIX + secrets.token_hex(32), secrets.token_hex(16)
        data["codes"].append({"salt": salt, "sha256": _digest(salt, code),
                              "client_id": client_id, "redirect_uri": redirect_uri,
                              "challenge": challenge, "method": "S256",
                              "resource": resource, "scope": scope, "machine": machine,
                              "family_id": secrets.token_hex(16),
                              "expires_at": _now() + CODE_TTL_S, "used_at": None,
                              "created_at": int(_now())})
        _save(data_dir, data)
    return "ok", code

def _pkce_ok(verifier, challenge):
    if not isinstance(verifier, str) or not _VERIFIER_RE.fullmatch(verifier):
        return False
    calc = base64.urlsafe_b64encode(hashlib.sha256(
        verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return hmac.compare_digest(calc, str(challenge or ""))

def _mint(data, client, family_id, scope):
    now = _now()
    tokens = {"access": AT_PREFIX + secrets.token_hex(32),
              "refresh": RT_PREFIX + secrets.token_hex(32)}
    for kind, token in tokens.items():
        salt = secrets.token_hex(16)
        rec = {"salt": salt, "sha256": _digest(salt, token),
               "client_id": client.get("client_id"), "machine": client.get("machine"),
               "family_id": family_id, "scope": scope, "revoked": False,
               "created_at": int(now),
               "expires_at": now + (ACCESS_TTL_S if kind == "access" else REFRESH_TTL_S)}
        if kind == "refresh":
            rec["rotated_at"] = None
        data[kind].append(rec)
    return {"access_token": tokens["access"], "refresh_token": tokens["refresh"],
            "token_type": "Bearer", "expires_in": ACCESS_TTL_S, "scope": scope}

def _revoke_family(data, family_id, client_id=None):
    n = 0
    for key in ("access", "refresh"):
        for rec in data[key]:
            if rec.get("revoked"):
                continue
            hit = (rec.get("client_id") == client_id if client_id is not None
                   else rec.get("family_id") == family_id)
            if hit:
                rec["revoked"] = True
                n += 1
    return n

def _find(records, raw):
    want = str(raw)
    for item in records:
        salt = item.get("salt")
        if not isinstance(salt, str):
            continue
        try:
            if hmac.compare_digest(_digest(salt, want), str(item.get("sha256"))):
                return item
        except (TypeError, ValueError, UnicodeError): continue
    return None

def exchange_code(data_dir, raw_code, client_id, redirect_uri, resource, verifier):
    """原子兑换：code 无论成败立即消费；重放墓碑 ⇒ 吊销整族并返 replay。"""
    with _txn(data_dir) as data:
        rec = _find(data["codes"], raw_code)
        if rec is None:
            return "invalid", 0
        if rec.get("used_at") is not None:
            n = _revoke_family(data, rec.get("family_id"))
            _save(data_dir, data)
            return "replay", n
        rec["used_at"] = _now()
        ok = (rec.get("client_id") == client_id
              and rec.get("redirect_uri") == redirect_uri
              and (not resource or resource == rec.get("resource"))
              and _num(rec.get("expires_at")) >= _now()
              and _pkce_ok(verifier, rec.get("challenge")))
        client = _client(data, client_id)
        if ok and (client is None or client.get("revoked")):
            ok = False
        pair = _mint(data, client, rec["family_id"],
                     str(rec.get("scope") or "")) if ok else None
        _save(data_dir, data)
        return ("ok", pair) if ok else ("invalid", 0)

def refresh_exchange(data_dir, raw_refresh, client_id):
    """refresh 轮换：15s 宽限窗（锚点不后移）内重试放行，窗外重放级联吊销整族。"""
    with _txn(data_dir) as data:
        rec = _find(data["refresh"], raw_refresh)
        client = _client(data, client_id)
        if (rec is None or rec.get("client_id") != client_id or rec.get("revoked")
                or _num(rec.get("expires_at")) <= _now()
                or client is None or client.get("revoked")):
            return "invalid", 0
        now, rotated = _now(), rec.get("rotated_at")
        if rotated is not None:
            if now - _num(rotated) > REFRESH_GRACE_S:
                n = _revoke_family(data, rec.get("family_id"))
                _save(data_dir, data)
                return "replay", n
        else:
            rec["rotated_at"] = now
        pair = _mint(data, client, str(rec.get("family_id")),
                     str(rec.get("scope") or ""))
        _save(data_dir, data)
        return "ok", pair

def revoke_token(data_dir, raw_token, client_id):
    """RFC 7009：未知/已废恒 200 {}；refresh 命中吊销整族，access 命中单杀。"""
    with _txn(data_dir) as data:
        for key in ("access", "refresh"):
            rec = _find(data[key], raw_token)
            if rec is None:
                continue
            if rec.get("client_id") != client_id:
                return 0
            if key == "refresh":
                n = _revoke_family(data, rec.get("family_id"))
            else:
                n = 0 if rec.get("revoked") else 1
                rec["revoked"] = True
            if n == 0:
                return 0            # 无 False→True 变更（已吊销/幂等重放）跳过 _save
            _save(data_dir, data)
            return n
    return 0

def verify_access_token(data_dir, headers):
    """`/mcp` 双轨第二腿：单次读盘验 `mqa_at_` Bearer + 启用态；异常 ⇒ None。"""
    try:
        parts = (headers.get("Authorization") or "").split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            return None
        raw = parts[1].strip()
        if not raw.startswith(AT_PREFIX):
            return None
        data = load(data_dir)
        if data is None or not resolve_from_config(
                data["config"],
                (os.environ.get(PUBLIC_ORIGIN_ENV) or "").strip())["active"]:
            return None
        rec = _find(data["access"], raw)
        if rec is None or rec.get("revoked") \
                or _num(rec.get("expires_at")) <= _now():
            return None
        client = _client(data, str(rec.get("client_id") or ""))
        if client is None or client.get("revoked"):
            return None
        cid = str(client.get("client_id") or rec.get("client_id") or "")
        return {"machine": str(client.get("machine") or ""),
                "token_id": hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8],
                "client_id": cid, "oauth": True, "auth_mode": "oauth",
                "node_name": str(client.get("machine") or cid or "oauth-client")}
    except Exception:                       # noqa: BLE001 — 双轨隔离：绝不外溢
        return None

"""b40-mcp-lifecycle：批40 T1 机器重命名 + 批39 L-79 S1 安全清债黑盒格。
V-2-1：POST /api/admin/mcp/rename 全分支（原密钥直通且 token_id/列表序/created_at
不变、改大小写、全等幂等不写盘、撞他机 409、非法名 422、不存在 404、锁超时 503、
表损坏 409、401/403 闸门、目标名 pending 被清、旧名再入队标红、审计零明文）；
V-3-1：未授权+非法 Origin 同形 401 不入队、IP 限速 peek 短路读盘且不伤刷新、
_revoked TTL/cap、跨机重复 sha256 fail-closed、401 全头同形（去 Date）；
红锚：M1 去 rename 重名检查、M2 去非法 Origin 跳过 record()（基线绿 ∧ 变异红）。
"""
from __future__ import annotations

import sys
from pathlib import Path

# 独立自跑（不依赖 matrix.registry）：先把 tests/ 与 code/ 注入 sys.path。
if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

import http.client
import io
import json
import re
import secrets
import shutil
import sqlite3
import subprocess
import threading
import time
import types

from matrix.core import expect, skip
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.tiers import skip_mutations
from matrix.webui_support import _spawn_webui_port, _webui_ready


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))


_INIT = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
         "params": {"protocolVersion": "2025-03-26"}}
_TOKENS = "mcp-tokens.json"
_LOCK_HOLD_S = "14"                 # 持锁秒数：须 > 2 个请求各 5s 的锁超时


# ---------------------------------------------------------------- 基础 HTTP

def _request(port: int, method: str, path: str, body: bytes | None = None,
             headers: dict | None = None, timeout: float = 20.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, {str(k).lower(): str(v)
                             for k, v in resp.getheaders()}, raw
    finally:
        conn.close()


def _mcp_post(port: int, obj, token: str | None = None,
              machine: str | None = None, extra: dict | None = None):
    body = json.dumps(obj).encode("utf-8")
    hdrs = {"Content-Type": "application/json",
            "Content-Length": str(len(body))}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    if machine:
        hdrs["X-MCP-Machine"] = machine
    hdrs.update(extra or {})
    return _request(port, "POST", "/mcp", body=body, headers=hdrs)


def _shape(resp) -> tuple:
    """同形比较键：status + 全响应头（剔除逐秒变化的 Date）+ 正文原始字节。"""
    st, hdrs, body = resp
    return st, {k: v for k, v in hdrs.items() if k != "date"}, body


def _admin_req(port: int, method: str, path: str, data: Path, *,
               body=None, auth: bool = True, csrf: bool = True,
               origin: bool = True, origin_value: str | None = None,
               xwebui: bool = True):
    hdrs: dict = {}
    if auth:
        hdrs["Authorization"] = f"Bearer {_admin_token(data)}"
    raw = None
    if body is not None:
        raw = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
        hdrs["Content-Length"] = str(len(raw))
    if csrf:
        if origin:
            hdrs["Origin"] = origin_value or f"http://127.0.0.1:{port}"
        if xwebui:
            hdrs["X-WebUI"] = "1"
    return _request(port, method, path, body=raw, headers=hdrs)


def _rename(port: int, data: Path, old, new, **kw):
    return _admin_req(port, "POST", "/api/admin/mcp/rename", data,
                      body={"machine": old, "new_machine": new}, **kw)


def _overview(port: int, data: Path) -> dict:
    st, _, body = _admin_req(port, "GET", "/api/admin/mcp/overview", data)
    expect(st == 200, f"overview 应 200：{st} {body[:120]}")
    return json.loads(body.decode("utf-8"))


def _pending(snap: dict, machine: str):
    for item in (snap.get("pending") or {}).get("items") or []:
        if item.get("machine") == machine:
            return item
    return None


def _names(snap: dict) -> list[str]:
    return [t["machine"] for t in snap["tokens"]]


def _admin_events(data: Path, action: str) -> list[dict]:
    con = sqlite3.connect(str(data / "archive.db"))
    try:
        rows = con.execute("SELECT detail FROM events WHERE kind='admin'"
                           ).fetchall()
    finally:
        con.close()
    out = []
    for (text,) in rows:
        try:
            obj = json.loads(text)
        except ValueError:
            continue
        if isinstance(obj, dict) and obj.get("action") == action:
            out.append(obj)
    return out


# ---------------------------------------------------------------- 夹具

def _admin_token(data_dir: Path) -> str:
    return (data_dir / "admin-token").read_text(encoding="utf-8").strip()


def _cli(env, data: Path, *args, script: Path | None = None):
    return subprocess.run(
        [env.python, str(script or (APP_DIR / "webui_server.py")),
         "--data", str(data), *args],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv)


def _issue_token(env, data: Path, machine: str) -> str:
    r = _cli(env, data, "--mcp-token", "issue", "--machine", machine)
    expect(r.returncode == 0, f"mcp-token issue 失败：{r.stdout}{r.stderr}")
    m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout, re.M)
    expect(m is not None, f"issue 未打印一次性明文：{r.stdout}")
    return m.group(1)


def _seed_auth(data_dir: Path) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "auth-mode.json").write_text(
        json.dumps({"enabled": True}), encoding="utf-8")
    (data_dir / "admin-token").write_text(
        secrets.token_urlsafe(32) + "\n", encoding="utf-8")


def _spawn_script(env, script: Path, port: int, data_dir: Path):
    _seed_auth(data_dir)
    log_path = env.tmp / f"webui-{port}.log"
    fh = open(log_path, "wb")
    env.pending_files.append(fh)
    p = subprocess.Popen(
        [env.python, str(script), "--port", str(port), "--data", str(data_dir),
         "--broker-host", "127.0.0.1", "--broker-port", str(env.port)],
        stdout=fh, stderr=subprocess.STDOUT, cwd=str(HERE), env=env.subenv)
    env.procs.append(p)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if p.poll() is not None:
            raise RuntimeError(f"mutant webui 退出 {p.returncode}："
                               f"{log_path.read_text('utf-8', 'replace')[:400]}")
        try:
            if _request(port, "GET", "/api/health")[0] == 200:
                return p
        except OSError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"mutant webui 90s 未就绪：{port}")


def _stop(p) -> None:
    if p is None:
        return
    try:
        p.terminate()
        p.wait(timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        try:
            p.kill()
        except OSError:
            pass


def _mutant(env, tag: str, append: str, target: str):
    dst = env.tmp / f"mutant-{tag}"
    shutil.copytree(APP_DIR, dst, ignore=shutil.ignore_patterns("__pycache__"))
    t = dst / target
    t.write_text(t.read_text(encoding="utf-8") + append, encoding="utf-8")
    return dst / "webui_server.py"


_LOCK_HOLDER = """import os, sys, time
fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT, 0o600)
os.fstat(fd).st_size == 0 and os.write(fd, b"\\0")
os.lseek(fd, 0, os.SEEK_SET)
if os.name == "nt":
    import msvcrt
    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
else:
    import fcntl
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
print("locked", flush=True)
time.sleep(float(sys.argv[2]))
"""


class _FakeHeaders:
    def __init__(self, items: dict | None = None):
        self._d = {str(k).lower(): str(v) for k, v in (items or {}).items()}

    def get(self, key, default=None):
        return self._d.get(str(key).lower(), default)


class _FakeHandler:
    def __init__(self, body: bytes = b"", headers: dict | None = None,
                 remote: str = "127.0.0.1"):
        self.headers = _FakeHeaders(headers)
        self.rfile = io.BytesIO(body)
        self.wfile = io.BytesIO()
        self.close_connection = False
        self.status: int | None = None
        self.out: dict[str, list[str]] = {}
        self._remote = remote

    def send_response(self, code, message=None):
        self.status = int(code)

    def send_header(self, key, value):
        self.out.setdefault(str(key), []).append(str(value))

    def end_headers(self):
        pass

    def _remote_real(self):
        return self._remote

    def body(self) -> bytes:
        return self.wfile.getvalue()


def _fake_post(gw, token: str | None, machine: str | None, remote: str):
    import webui_mcp
    raw = json.dumps(_INIT).encode("utf-8")
    h = {"Content-Type": "application/json", "Content-Length": str(len(raw))}
    if token:
        h["Authorization"] = f"Bearer {token}"
    if machine:
        h["X-MCP-Machine"] = machine
    fake = _FakeHandler(raw, h, remote)
    webui_mcp.handle_mcp_post(fake, gw)
    return fake


# ---------------------------------------------------------------- 用例主体

def case_b40_mcp_lifecycle(env) -> None:
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    # 本格全程带 Origin 白名单：只影响 /mcp，管理面 CSRF 走 Origin==Host 另一套。
    env.subenv["MCP_ALLOWED_ORIGINS"] = "https://ok.example"
    port = _free_port()
    data = env.tmp / "b40-main-data"
    p, port, data = _spawn_webui_port(env, port=port, data_dir=data,
                                      auth_mode="on")
    try:
        ta = _leg_rename(env, port, data)
        _leg_origin(port, data, ta)
        _leg_same_shape(port, data, ta)
        _leg_dup_sha256(env, port, data, ta)
    finally:
        _stop(p)
    _leg_inproc(env)
    if not skip_mutations():
        _leg_mutations(env)
    print("[b40] V-2-1 rename 全分支 + V-3-1 L-79 S1 五项 ok")


def _leg_rename(env, port: int, data: Path) -> str:
    ta = _issue_token(env, data, "ren-a")
    tb = _issue_token(env, data, "ren-b")
    snap0 = _overview(port, data)
    order0 = _names(snap0)
    row0 = {t["machine"]: t for t in snap0["tokens"]}
    tid_a = row0["ren-a"]["token_id"]
    raw0 = (data / _TOKENS).read_bytes()

    # ── 正常改名：原密钥直通，凭据四字段与列表序零改动 ─────────────────
    st, hdrs, body = _rename(port, data, "ren-a", "ren-z")
    obj = json.loads(body.decode("utf-8"))
    expect(st == 200 and obj.get("ok") is True, f"rename 应 200：{st} {body[:160]}")
    expect(obj.get("renamed") == {"old_machine": "ren-a", "machine": "ren-z",
                                  "token_id": tid_a, "changed": True},
           f"renamed 形状不符：{obj.get('renamed')}")
    expect("token" not in obj and ta not in body.decode() and tb not in body.decode(),
           "rename 响应泄露明文 token")
    expect(hdrs.get("cache-control") == "no-store", "rename 缺 no-store")
    order1 = ["ren-z" if m == "ren-a" else m for m in order0]
    expect(_names(obj) == order1, f"列表序/成员应不变：{_names(obj)} ≠ {order1}")
    expect({t["machine"]: (t["token_id"], t["created_at"]) for t in obj["tokens"]}
           == {"ren-z": (row0["ren-a"]["token_id"], row0["ren-a"]["created_at"]),
               "ren-b": (row0["ren-b"]["token_id"], row0["ren-b"]["created_at"])},
           "token_id/created_at 应零改动")
    tbl0 = json.loads(raw0)["tokens"]
    tbl1 = json.loads((data / _TOKENS).read_bytes())["tokens"]
    expect([r["machine"] for r in tbl1] == ["ren-z", "ren-b"]
           and [{k: v for k, v in r.items() if k != "machine"} for r in tbl1]
           == [{k: v for k, v in r.items() if k != "machine"} for r in tbl0],
           "凭据表应只改 machine（salt/sha256/token_id/created_at/序不变）")
    expect(_mcp_post(port, _INIT, ta)[0] == 200, "改名后原密钥应直通 200")
    expect(_mcp_post(port, _INIT, ta, "ren-a")[0] == 200,
           "改名后旧 X-MCP-Machine 头应仍 200（客户端零感知）")

    # ── 同机改大小写 / 全等幂等不写盘 ──────────────────────────────────
    st, _, body = _rename(port, data, "ren-z", "REN-Z")
    obj = json.loads(body.decode("utf-8"))
    expect(st == 200 and obj["renamed"]["changed"] is True
           and obj["renamed"]["machine"] == "REN-Z"
           and obj["renamed"]["old_machine"] == "ren-z",
           f"同机改大小写应 200：{st} {body[:160]}")
    raw_before = (data / _TOKENS).read_bytes()
    n_ev = len(_admin_events(data, "mcp_rename"))
    st, _, body = _rename(port, data, "REN-Z", "REN-Z")
    obj = json.loads(body.decode("utf-8"))
    expect(st == 200 and obj["renamed"]["changed"] is False,
           f"全等改名应 200 changed=false：{st} {body[:160]}")
    expect((data / _TOKENS).read_bytes() == raw_before, "全等幂等不得写盘")
    expect(len(_admin_events(data, "mcp_rename")) == n_ev, "全等幂等不得写审计")

    # ── 失败分支：撞他机/非法名/不存在/body 形状/闸门 ─────────────────
    for old, new, code, v2c, leg in (("REN-Z", "ren-B", 422, "semantic_conflict", "machine-exists"),
                                     ("REN-Z", "bad name!", 400, "invalid_args", "bad-machine"),
                                     ("no-such", "ren-c", 404, "not_found", "not-found")):
        st, _, body = _rename(port, data, old, new)
        expect(st == code and _b62_v2e(json.loads(body), v2c, leg),
               f"rename {old}->{new} 应 {code} {v2c}（{leg}）：{st} {body[:120]}")
        expect((data / _TOKENS).read_bytes() == raw_before,
               f"失败分支 {leg} 不得写盘")
    for bad in ({"machine": "REN-Z"}, {"new_machine": "x"},
                {"machine": 5, "new_machine": "x"},
                {"machine": "REN-Z", "new_machine": None}, {}):
        st, _, body = _admin_req(port, "POST", "/api/admin/mcp/rename", data,
                                 body=bad)
        expect(st == 400 and _b62_v2e(json.loads(body), "invalid_args", "bad-machine"),
               f"缺字段/非 str 应 400 invalid_args（bad-machine）：{bad} ⇒ {st} {body[:120]}")
    st, _, body = _admin_req(port, "POST", "/api/admin/mcp/rename", data,
                             body=[])
    expect(st == 400 and _b62_v2e(json.loads(body), "bad_request", "bad-json"),
           f"body 非 dict 应 400 bad_request（bad-json）：{st} {body[:120]}")
    for kw, code in (({"auth": False}, 401), ({"csrf": False}, 403),
                     ({"origin_value": "http://evil.example"}, 403),
                     ({"xwebui": False}, 403)):
        expect(_rename(port, data, "REN-Z", "gate", **kw)[0] == code,
               f"rename 闸门 {kw} 应 {code}")

    # ── 目标名 pending 被清 + 旧名标红（跨名） ─────────────────────────
    tp, tx = secrets.token_hex(32), secrets.token_hex(32)
    expect(_mcp_post(port, _INIT, tp, "ren-c",
                     {"X-Forwarded-For": "10.40.0.1"})[0] == 401, "ren-c 首连应 401")
    expect(_pending(_overview(port, data), "ren-c") is not None, "ren-c 应在待准入")
    st, _, body = _rename(port, data, "REN-Z", "ren-c")
    obj = json.loads(body.decode("utf-8"))
    expect(st == 200 and obj["renamed"]["changed"] is True
           and obj["renamed"]["old_machine"] == "REN-Z",
           f"改名到已有 pending 的目标名应 200（丢 pending 不 409）：{st} {body[:160]}")
    expect(_pending(obj, "ren-c") is None, "目标名残留 pending 应被清")
    expect("ren-c" in _names(obj) and "REN-Z" not in _names(obj),
           f"改名后成员应 ren-c 且无 REN-Z：{_names(obj)}")
    expect(_mcp_post(port, _INIT, ta)[0] == 200, "二次改名后原密钥应仍 200")
    expect(_mcp_post(port, _INIT, tp, "ren-c",
                     {"X-Forwarded-For": "10.40.0.2"})[0] == 401,
           "被占名的旧客户端应持续 401")
    expect(_pending(_overview(port, data), "ren-c") is None,
           "已注册名不得再入待准入")
    expect(_mcp_post(port, _INIT, tx, "REN-Z",
                     {"X-Forwarded-For": "10.40.0.3"})[0] == 401, "旧名再入队应 401")
    item = _pending(_overview(port, data), "REN-Z")
    expect(item is not None and item["recently_revoked"] is True,
           f"跨名改名后旧名再入队应标 recently_revoked：{item}")

    # ── 审计：含 old_machine/machine/machine_token_id，零明文 ───────────
    evs = _admin_events(data, "mcp_rename")
    expect(len(evs) == 3 and evs[0].get("old_machine") == "ren-a"
           and evs[0].get("machine") == "ren-z"
           and evs[0].get("machine_token_id") == tid_a
           and evs[0].get("result") == "ok"
           and evs[2].get("old_machine") == "REN-Z" and evs[2].get("machine") == "ren-c",
           f"mcp_rename 审计不符：{evs}")
    log = (env.tmp / f"webui-{port}.log").read_text(encoding="utf-8",
                                                    errors="replace")
    blob = json.dumps(evs) + log + json.dumps(_overview(port, data))
    for secret in (ta, tb, tp, tx):
        expect(secret not in blob, "rename/审计/日志泄露明文 token")

    # ── 锁超时 503（跨进程持锁；rename 与 issue 同一套映射） ────────────
    holder_py = env.tmp / "b40_lock_holder.py"
    holder_py.write_text(_LOCK_HOLDER, encoding="utf-8")
    holder = subprocess.Popen(
        [env.python, str(holder_py), str(data / ".mcp-tokens.lock"), _LOCK_HOLD_S],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        encoding="utf-8", errors="replace", env=env.subenv)
    env.procs.append(holder)
    got: dict = {}
    try:
        expect(holder.stdout.readline().strip() == "locked", "持锁子进程未就绪")
        reqs = {"rename": lambda: _rename(port, data, "ren-c", "ren-y"),
                "issue": lambda: _admin_req(port, "POST", "/api/admin/mcp/tokens",
                                            data, body={"machine": "lock-box"})}
        ths = [threading.Thread(target=lambda k=k: got.setdefault(k, reqs[k]()))
               for k in reqs]
        for th in ths:
            th.start()
        for th in ths:
            th.join(timeout=30)
        for key in ("rename", "issue"):
            st, _, body = got[key]
            expect(st == 409 and _b62_v2e(json.loads(body), "lease_conflict", "tokens-locked"),
                   f"锁超时 {key} 应 409 lease_conflict（tokens-locked）：{st} {body[:120]}")
        expect("ren-c" in _names(_overview(port, data))
               and "lock-box" not in _names(_overview(port, data)),
               "锁超时不得落盘")
    finally:
        holder.wait(timeout=40)
    st, _, body = _rename(port, data, "ren-c", "ren-y")
    expect(st == 200, f"锁释放后 rename 应 200：{st} {body[:120]}")
    print("[b40] V-2-1 rename 正常/幂等/失败分支/闸门/pending/标红/审计/锁超时 ok")
    return ta


def _leg_origin(port: int, data: Path, ta: str) -> None:
    base = _shape(_mcp_post(port, _INIT))
    o1, o2, o3 = (secrets.token_hex(32) for _ in range(3))
    r = _mcp_post(port, _INIT, o1, "orig-evil",
                  {"Origin": "https://evil.example", "X-Forwarded-For": "10.41.0.1"})
    expect(r[0] == 401 and _shape(r) == base, "非法 Origin 应返同形 401")
    expect(_pending(_overview(port, data), "orig-evil") is None,
           "未授权+非法 Origin 不得入待准入队列")
    r = _mcp_post(port, _INIT, o2, "orig-ok",
                  {"Origin": "https://ok.example", "X-Forwarded-For": "10.41.0.2"})
    expect(r[0] == 401 and _pending(_overview(port, data), "orig-ok") is not None,
           "白名单 Origin 应仍可入队")
    r = _mcp_post(port, _INIT, o3, "orig-none", {"X-Forwarded-For": "10.41.0.3"})
    expect(r[0] == 401 and _pending(_overview(port, data), "orig-none") is not None,
           "空 Origin 应仍可入队")
    r = _mcp_post(port, _INIT, ta, None, {"Origin": "https://evil.example"})
    expect(r[0] == 403 and (json.loads(r[2]).get("error") or {}).get("code") == "forbidden",
           f"已授权+非法 Origin 仍应 403：{r[0]} {r[2][:120]}")
    print("[b40] V-3-1 未授权非法 Origin 同形 401 且不入队 ok")


def _leg_same_shape(port: int, data: Path, ta: str) -> None:
    ref = _shape(_mcp_post(port, _INIT))
    t1, t2 = secrets.token_hex(32), secrets.token_hex(32)
    x = {"X-Forwarded-For": "10.42.0.1"}
    variants = [("no-auth", None, None, {}), ("bad-token", "a" * 63, None, x),
                ("no-machine", t1, None, x), ("bad-machine", t1, "bad name!", x),
                ("enroll", t1, "shape-a", x), ("retry", t1, "shape-a", x),
                ("same-machine-new-token", t2, "shape-a", x),
                ("same-token-other-machine", t1, "shape-b", x),
                ("registered-name", "3" * 64, "ren-y", x)]
    variants += [(f"fill{i}", f"{i + 10:064x}", f"s{i}", x) for i in range(4)]
    variants += [("rate-limited", "9" * 64, "s-rate", x),
                 ("refresh-after-rate-limit", t1, "shape-a", x)]
    for label, tok, machine, extra in variants:
        r = _mcp_post(port, _INIT, tok, machine, extra)
        expect(_shape(r) == ref, f"{label} 401 应与基线全头同形：{_shape(r)}")
        expect("connection" not in r[1], f"{label} 可排空请求不应带 Connection 头")
    for label, tok, machine in (("chunked-no-auth", None, None),
                                ("chunked-enroll", t2, "shape-c"),
                                ("chunked-registered", "3" * 64, "ren-y")):
        r = _mcp_post(port, _INIT, tok, machine,
                      {"Transfer-Encoding": "chunked", **x})
        expect(r[0] == 401 and r[1].get("connection") == "close"
               and r[2] == ref[2], f"{label} 应 401 + Connection: close：{r[:2]}")
    print("[b40] V-3-1 401 全头同形（去 Date；Connection 仅由 framing 决定）ok")


def _leg_dup_sha256(env, port: int, data: Path, ta: str) -> None:
    """跨机重复 sha256 ⇒ 整表 fail-closed（本腿破坏凭据表，必须最后跑）。"""
    good = (data / _TOKENS).read_bytes()
    tbl = json.loads(good)
    dup = dict(tbl["tokens"][0])
    dup["machine"] = "dup-copy"
    tbl["tokens"].append(dup)
    (data / _TOKENS).write_text(json.dumps(tbl), encoding="utf-8")
    bad = (data / _TOKENS).read_bytes()
    snap = _overview(port, data)
    expect(snap["tokens_corrupt"] is True and snap["tokens"] == [],
           f"跨机重复 sha256 应 tokens_corrupt：{snap['tokens']}")
    expect(_mcp_post(port, _INIT, ta)[0] == 401, "重复 sha256 表下原密钥应 401")
    r = _cli(env, data, "--mcp-token", "list")
    expect(r.returncode == 2, f"重复 sha256 表 CLI list 应 rc2：{r.returncode}")
    st, _, body = _rename(port, data, "ren-y", "ren-x")
    expect(st == 500 and _b62_v2e(json.loads(body), "internal_error", "tokens-corrupt"),
           f"重复 sha256 表 rename 应 500 internal_error（tokens-corrupt）：{st} {body[:120]}")
    expect((data / _TOKENS).read_bytes() == bad, "重复 sha256 表不得被覆盖")
    (data / _TOKENS).write_bytes(good)
    expect(_overview(port, data)["tokens_corrupt"] is False
           and _mcp_post(port, _INIT, ta)[0] == 200, "恢复后应回归正常")
    print("[b40] V-3-1 跨机重复 sha256 fail-closed ok")


def _leg_inproc(env) -> None:
    import webui_mcp
    import webui_mcp_auth
    import webui_mcp_enroll
    Store = webui_mcp_enroll.McpEnrollStore
    data = env.tmp / "b40-inproc-data"
    data.mkdir(parents=True, exist_ok=True)
    webui_mcp_auth.issue_machine_token(data, "legacy-inproc")

    # ── IP 限速 peek：桶满短路读盘；刷新重试不受限速、不读盘 ────────────
    calls = {"n": 0}
    orig = webui_mcp_auth._load_tokens
    def counted(path):
        calls["n"] += 1
        return orig(path)
    webui_mcp_auth._load_tokens = counted
    webui_mcp_enroll._load_tokens = counted
    try:
        store = Store(ip_limit=1)
        gw = types.SimpleNamespace(data=data, mcp_enroll=store)
        a = secrets.token_hex(32)
        def item_of(st, machine):
            return next((i for i in st.snapshot()["items"]
                         if i["machine"] == machine), None)
        def post(tok, machine, remote="7.7.7.1"):
            calls["n"] = 0
            fake = _fake_post(gw, tok, machine, remote)
            return fake.status, calls["n"]
        st, n = post(a, "peek-a")
        expect(st == 401 and n == 2, f"新候选应读盘 2 次（verify+record）：{n}")
        item = item_of(store, "peek-a")
        expect(item is not None and item["attempts"] == 1, "peek-a 应入队")
        st, n = post(a, "peek-a")
        expect(st == 401 and n == 1 and item_of(store, "peek-a")["attempts"] == 2,
               f"幂等刷新应只读 1 次（verify）且 attempts+1：reads={n}")
        st, n = post(secrets.token_hex(32), "peek-b")
        expect(st == 401 and n == 1 and item_of(store, "peek-b") is None,
               f"IP 桶满的新候选应被 peek 短路（record 零读盘、不入队）：reads={n}")
        st, n = post(a, "peek-a")
        expect(st == 401 and n == 1 and item_of(store, "peek-a")["attempts"] == 3,
               f"IP 桶满后刷新重试仍应生效（b39:353 语义）：reads={n}")
        st, n = post(secrets.token_hex(32), "peek-c", "7.7.7.2")
        expect(st == 401 and n == 2 and item_of(store, "peek-c") is not None,
               "其他 IP 的新候选应正常入队")
    finally:
        webui_mcp_auth._load_tokens = orig
        webui_mcp_enroll._load_tokens = orig

    # ── _revoked：cap 淘汰 / TTL 过期 / now_fn 注入 / clear 清标记 ────────
    now = [1000.0]
    clk = lambda: now[0]                          # noqa: E731
    def flag(store, machine):
        rc = store.record(data, _FakeHeaders({
            "Authorization": f"Bearer {secrets.token_hex(32)}",
            "X-MCP-Machine": machine}), "5.5.5.5")
        items = [i for i in store.snapshot()["items"] if i["machine"] == machine]
        return rc, (items[0]["recently_revoked"] if items else None)
    dflt = Store()
    expect(dflt.revoked_cap == 64 and dflt.revoked_ttl_s == 86400.0,
           "缺省 cap=64 / TTL=24h")
    s = Store(revoked_cap=2, revoked_ttl_s=100.0, clock=clk)
    s.mark_revoked("Cap-1")
    s.mark_revoked("cap-2")
    expect(flag(s, "CAP-1")[1] is True and flag(s, "cap-2")[1] is True,
           "吊销标记应大小写不敏感生效")
    s.mark_revoked("cap-3")                       # 超 cap=2 ⇒ 最老 cap-1 淘汰
    expect(flag(s, "cap-3")[1] is True, "新吊销应生效")
    s2 = Store(revoked_cap=2, revoked_ttl_s=100.0, clock=clk)
    for name in ("cap-1", "cap-2", "cap-3"):
        s2.mark_revoked(name)
    expect(flag(s2, "cap-1")[1] is False and flag(s2, "cap-2")[1] is True
           and flag(s2, "cap-3")[1] is True, "超 cap 应按最老时间戳淘汰")
    s3 = Store(revoked_ttl_s=50.0, clock=clk)
    s3.mark_revoked("ttl-1")
    s3.mark_revoked("ttl-2")
    now[0] = 1049.0
    expect(flag(s3, "ttl-1")[1] is True, "TTL 内标记应生效")
    now[0] = 1050.0
    expect(flag(s3, "ttl-2")[1] is False, "TTL 过期后标记应失效")
    s4 = Store(revoked_ttl_s=50.0, clock=lambda: 99999.0, now_fn=clk)
    s4.mark_revoked("fn-1")
    s4.mark_revoked("fn-2")
    now[0] = 1060.0                       # 按 now_fn 才在 TTL 内（clock 早已过期）
    expect(flag(s4, "fn-1")[1] is True, "now_fn 注入应驱动 TTL（仍在期内）")
    now[0] = 1101.0
    expect(flag(s4, "fn-2")[1] is False, "now_fn 注入应驱动 TTL（已过期）")
    s5 = Store(clock=clk)
    s5.mark_revoked("clr-1")
    s5.clear_machine("CLR-1")
    expect(flag(s5, "clr-1")[1] is False, "clear_machine 应清吊销标记")

    # ── 跨机重复 sha256：_load_tokens ⇒ None，verify 随之 fail-closed ────
    d = env.tmp / "b40-dup-data"
    d.mkdir(parents=True, exist_ok=True)
    _rec, tok_d = webui_mcp_auth.issue_machine_token(d, "dup-a")
    hdr = _FakeHeaders({"Authorization": f"Bearer {tok_d}"})
    expect(webui_mcp_auth.verify_machine_token(d, hdr) is not None, "前置：应可验证")
    webui_mcp_auth.issue_machine_token(d, "dup-b")        # digest 互异 ⇒ 合法
    expect(webui_mcp_auth._load_tokens(d) is not None, "digest 互异的两机应合法")
    tbl = json.loads((d / _TOKENS).read_bytes())
    tbl["tokens"].append({**tbl["tokens"][0], "machine": "dup-copy"})
    (d / _TOKENS).write_text(json.dumps(tbl), encoding="utf-8")
    expect(webui_mcp_auth._load_tokens(d) is None
           and webui_mcp_auth.verify_machine_token(d, hdr) is None,
           "跨机重复 sha256 应整表 fail-closed")
    print("[b40] V-3-1 限速 peek / _revoked cap+TTL / 重复 sha256（进程内）ok")


def _leg_mutations(env) -> None:
    # M1：去掉 rename 重名检查 ⇒ 撞他机（大小写变体）竟 200（基线 409 见 _leg_rename）
    script = _mutant(env, "rename-nodup", '''

def rename_machine_token(data_dir, old_machine, new_machine):  # MUTANT
    new_name = _validate_machine(new_machine)
    old_name = str(old_machine or "").strip()
    if not old_name:
        raise McpAuthError("bad-machine", "x")
    with tokens_write_txn(data_dir) as data:
        _idx, old = _find_machine(data, old_name)
        if old is None:
            raise McpAuthError("not-found", "x")
        if old["machine"] == new_name:
            return dict(old), False
        old["machine"] = new_name
        _save_tokens(data_dir, data)
        return dict(old), True
''', "webui_mcp_auth.py")
    port = _free_port()
    data = env.tmp / "b40-m1-data"
    p = _spawn_script(env, script, port, data)
    try:
        _issue_token(env, data, "mut-a")
        _issue_token(env, data, "mut-b")
        st, _, body = _rename(port, data, "mut-a", "MUT-B")
        expect(st == 200, f"M1 变异体应放行撞他机改名（红锚未变红）：{st} {body[:120]}")
        expect(_overview(port, data)["tokens_corrupt"] is True,
               "M1 变异体应写出大小写重名表（整表 fail-closed）")
    finally:
        _stop(p)
    print("[b40] M1 mutant rename-collision=200 -> RED ANCHOR OK")
    # M2：去掉未授权非法 Origin 跳过 record() ⇒ 竟入队（基线见 _leg_origin）
    script = _mutant(env, "origin-enroll", '''

_ORIG_HANDLE = handle_mcp_post


def handle_mcp_post(handler, gw, *, tool_provider=None):  # MUTANT
    orig = origin_allowed
    globals()["origin_allowed"] = lambda origin: True
    try:
        return _ORIG_HANDLE(handler, gw, tool_provider=tool_provider)
    finally:
        globals()["origin_allowed"] = orig
''', "webui_mcp.py")
    port = _free_port()
    p = _spawn_script(env, script, port, env.tmp / "b40-m2-data")
    data = env.tmp / "b40-m2-data"
    try:
        r = _mcp_post(port, _INIT, secrets.token_hex(32), "mut-evil",
                      {"Origin": "https://evil.example", "X-Forwarded-For": "10.43.0.1"})
        expect(r[0] == 401, f"M2 变异体应仍 401：{r[0]}")
        item = _pending(_overview(port, data), "mut-evil")
        expect(item is not None,
               f"M2 变异体应把非法 Origin 请求入队（红锚未变红）：{item}")
    finally:
        _stop(p)
    print("[b40] M2 mutant evil-origin-enqueued -> RED ANCHOR OK")


if __name__ == "__main__":
    from matrix.env import Env
    _env = Env(18871, sys.executable)
    try:
        _env.start_broker()
        case_b40_mcp_lifecycle(_env)
        print("[b40-mcp-lifecycle] PASS")
    finally:
        _env.cleanup()

"""b47-space-archive-symmetry：批47 R-3 归档/复位/删除归档三端点与防复活（含真红变异）。

覆盖契约 C：401/403 闸序、保留席全 ns 拒绝、在线席禁归档、离线归档/幂等/复位
（updated_at 刷新）、删除归档仅已归档且保留 messages/group_messages、retained
清空、tombstone 丢陈旧回灌、已归档席仅 fresh online 可复活、WakeHub 拒租已归档
与 revoke_seat。探针 + M1/M2/M3 三项真红变异。
"""
from __future__ import annotations

import sys
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

import json
import re
import shutil
import socket
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone

from matrix.core import _card, expect, skip
from matrix.env import Env, SeedMqtt
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.support_b10 import _b10_poll
from matrix.tiers import skip_mutations
from matrix.webui_support import (_a6a_http, _a6a_token, _a6b_json,
                                  _spawn_webui_port, _wait_card_archived,
                                  _webui_ready)


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))


NS = "b47ns"
S_ON, S_OFF, S_HIST, S_ARCH, S_LEASE = ("b47on", "b47off", "b47hist",
                                         "b47arch", "b47lease")
SEATS = (S_ON, S_OFF, S_HIST, S_ARCH, S_LEASE)


def _now(offset=0):
    return (datetime.now(timezone.utc).astimezone()
            - timedelta(seconds=offset)).isoformat(timespec="seconds")


def _status(online, age=0.0):
    return {"status": "online" if online else "offline", "timestamp": _now(age),
            "machine": "remote-x", "holder": "1-dead", "heartbeat_seconds": 300.0}


def _stop(p):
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


def _get_seats(port, tok):
    st, data = _a6b_json(port, f"/api/ns/{NS}/seats?include_archived=1", tok)
    expect(st == 200, f"GET seats 应 200：{st} {data}")
    return data


def _wait_seats(port, tok, fn, desc, timeout=12):
    return _b10_poll(lambda: fn(_get_seats(port, tok)), timeout, desc)


def _audit_has(port, tok, kind, sid):
    st, data = _a6b_json(port, f"/api/events?kind={kind}&ns={NS}&limit=50", tok)
    expect(st == 200, f"审计查询 {kind} 应 200：{st}")
    raw = json.dumps(data, ensure_ascii=False)
    expect(tok not in raw, f"{kind} 审计泄露 admin token")
    return any(e.get("kind") == kind
               and json.loads(e.get("detail") or "{}").get("seat_id") == sid
               for e in data.get("events") or [])


def _issue_machine(env, data, machine):
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data),
         "--mcp-token", "issue", "--machine", machine],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv, timeout=30)
    expect(r.returncode == 0, f"mcp-token issue 失败：{r.stdout}{r.stderr}")
    m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout, re.M)
    expect(m is not None, f"issue 未打印 token：{r.stdout[:200]}")
    return m.group(1)


def _publish(env, topic, payload, *, retain=False):
    m = SeedMqtt("127.0.0.1", env.port, f"b47p-{uuid.uuid4().hex[:6]}")
    try:
        if retain:
            env.retained.append(topic)
            m.publish_retained(topic, json.dumps(payload).encode("utf-8"))
        else:
            m.publish(topic, json.dumps(payload).encode("utf-8"))
    finally:
        m.close()


def _sse_open(port, tok):
    s = socket.create_connection(("127.0.0.1", port), timeout=8)
    s.sendall((f"GET /api/events/stream HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
               f"Authorization: Bearer {tok}\r\nAccept: text/event-stream\r\n"
               "Connection: close\r\n\r\n").encode("ascii"))
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = s.recv(4096)
        if not chunk:
            break
        buf += chunk
    head, _, rest = buf.partition(b"\r\n\r\n")
    expect(b" 200 " in head.split(b"\r\n", 1)[0], f"SSE 未 200：{head[:120]!r}")
    return s, rest


def _sse_expect(s, buf, needle, timeout=6.0):
    data = buf
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if needle.encode("utf-8") in data:
                return True
            s.settimeout(max(0.05, deadline - time.monotonic()))
            try:
                chunk = s.recv(4096)
            except (socket.timeout, TimeoutError, OSError):
                break
            if not chunk:
                break
            data += chunk
    finally:
        try:
            s.close()
        except OSError:
            pass
    return needle.encode("utf-8") in data


# ---------------------------------------------------------------- in-process probe
_PROBE = r'''import json, sys, tempfile, threading
from pathlib import Path
from types import SimpleNamespace
code = sys.argv[1]; sys.path.insert(0, code)
from webui_archive import Archive
from webui_delivery import DeliveryMixin
from webui_pool import PoolMixin
NS = "b47probe"
def ok(cond, msg):
    if not cond: raise SystemExit("FAIL: " + msg)
tmp = Path(sys.argv[2]); tmp.mkdir(parents=True, exist_ok=True)
arc = Archive(tmp / "archive.db")
def seed(sid, status=None):
    arc.upsert_seat(NS, sid, "card", json.dumps({"name": sid, "machine": "remote-x"}))
    arc.upsert_seat(NS, sid, "status", json.dumps(status or {"status": "offline", "timestamp": "2000-01-01T00:00:00+08:00"}))
# ① 数据层：归档/复位刷 updated_at/删除仅归档且不动消息表
seed("s1")
with arc._lock:
    arc.db.execute("UPDATE seats SET updated_at=? WHERE ns=? AND seat_id=?",
                   ("2000-01-01T00:00:00+08:00", NS, "s1")); arc.db.commit()
meta = arc.seat_meta(NS, "s1")
ok(meta["exists"] and not meta["archived"], "s1 meta 初始错")
ok(arc.archive_seat(NS, "s1", meta["updated_at"], "2026-12-19T00:00:00+08:00"), "archive_seat 失败")
ok(arc.is_seat_archived(NS, "s1"), "is_seat_archived 应真")
ok(arc.restore_seat(NS, "s1") > 0, "restore_seat 失败")
m2 = arc.seat_meta(NS, "s1")
ok(not m2["archived"] and m2["updated_at"] != "2000-01-01T00:00:00+08:00",
   "restore 未刷 updated_at / 未清归档")
ok(arc.delete_archived_seat(NS, "s1") == 0, "活跃席 delete_archived 应 0")
arc.add_message({"id": "a" * 32, "from": "x", "to": "s1", "body": "h", "ts": "t"}, ns=NS, topic="t", direction="inbox")
arc.add_group_message({"id": "b" * 32, "from": "x", "body": "g", "ts": "t", "mentions": [], "mention_all": False}, ns=NS, room="default")
cnt = lambda: (arc.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0],
               arc.db.execute("SELECT COUNT(*) FROM group_messages").fetchone()[0])
c0 = cnt()
meta = arc.seat_meta(NS, "s1")
ok(arc.archive_seat(NS, "s1", meta["updated_at"], "2026-12-19T00:00:00+08:00"), "二次归档失败")
ok(arc.delete_archived_seat(NS, "s1") == 2 and cnt() == c0, "删除归档动消息表或未删两行")
# ② PoolMixin 端点语义（fake gateway）
class FakeWake:
    def __init__(self): self.calls = []
    def revoke_seat(self, *a, **k): self.calls.append((a, k))
class G(PoolMixin):
    pass
g = G(); g.archive = arc; g.wake = FakeWake(); g._seat_tombs = {}; g._seat_tombs_lock = threading.Lock()
g.public_ns = "public"; g.args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883)
g._clear_retained = lambda ns, sid: None
seed("s2"); seed("s3", {"status": "online", "timestamp": "2099-01-01T00:00:00+08:00"})
g.seat_view = lambda ns, sid: {"online": sid == "s3", "ghost": False,
                               "liveness": "fresh" if sid == "s3" else "offline"}
for rid in ("webui-gateway", "human-user"):
    code, resp = g.seat_archive(NS, rid)
    ok(code == 403 and resp.get("error") == "reserved_seat", f"保留席 {rid} 未拒：{code} {resp}")
code, resp = g.seat_archive(NS, "nope")
ok(code == 404 and resp.get("error") == "seat_not_found", "缺席未 404")
code, resp = g.seat_archive(NS, "s3")
ok(code == 409 and resp.get("error") == "seat_online", f"在线席未拒归档：{code} {resp}")
code, resp = g.seat_archive(NS, "s2")
ok(code == 200 and resp.get("archived") and not resp.get("already_archived"), f"离线归档失败：{code} {resp}")
ok(any(c[1].get("publish_offline") is False and c[1].get("reason") == "seat_archived" for c in g.wake.calls),
   "归档未 revoke_seat(publish_offline=False)")
code, resp = g.seat_archive(NS, "s2")
ok(code == 200 and resp.get("already_archived") is True, "幂等归档错")
code, resp = g.seat_restore(NS, "s2")
ok(code == 200 and resp.get("restored") is True, f"复位失败：{code} {resp}")
code, resp = g.seat_archive_delete(NS, "s2")
ok(code == 409 and resp.get("error") == "seat_not_archived", f"活跃席删归档未 409：{code} {resp}")
code, resp = g.seat_archive(NS, "s2"); ok(code == 200, "再归档失败")
code, resp = g.seat_archive_delete(NS, "s2")
ok(code == 200 and resp.get("deleted") is True and resp.get("seats_removed") == 2, f"删除归档失败：{code} {resp}")
ok(any(c[1].get("reason") == "seat_deleted" for c in g.wake.calls), "删除未 revoke_seat(seat_deleted)")
seed("s4"); code, resp = g.seat_archive(NS, "s4"); ok(code == 200, "s4 归档失败")
g._clear_retained = lambda ns, sid: (_ for _ in ()).throw(RuntimeError("boom"))
code, resp = g.seat_archive_delete(NS, "s4")
ok(code == 503 and resp.get("error") == "clear_retained_failed", f"清 retained 失败未 503：{code} {resp}")
ok(arc.is_seat_archived(NS, "s4"), "clear 失败后归档行被误删")
# ③ Delivery：tombstone 丢陈旧 status；已归档席 offline/card 不复活
class Hub:
    def __init__(self): self.events = []
    def publish(self, *a): self.events.append(a)
class D(DeliveryMixin, PoolMixin):
    pass
d = D(); d.archive = arc; d.hub = Hub(); d.args = SimpleNamespace(broker_host="127.0.0.1", broker_port=1883)
d._ns_sorted = [NS]; d._local_pid_ns = None; d.last_update = ""; d.public_ns = "public"; d.pool = {}
d._seat_tombs = {}; d._seat_tombs_lock = threading.Lock()
d._seat_on = lambda ns, sid: False
d.seat_view = lambda ns, sid: {"online": False, "ghost": False, "liveness": "offline",
    "liveness_detail": "", "heartbeat_age_s": None, "holder": None, "machine": None,
    "machine_local": None, "kind": "ai", "residual": False, "status": "offline",
    "worktree": "", "card": None}
def msg(sid, kind, payload):
    return SimpleNamespace(topic=f"v2/local/{NS}/agents/{sid}/{kind}",
                           payload=json.dumps(payload).encode("utf-8"))
d._suppress_seat_upsert(NS, "s9", ttl_s=5.0)
d._on_message_inner(None, None, msg("s9", "status", {"status": "offline", "timestamp": "2020-01-01T00:00:00+08:00"}))
ok(not arc.seat_meta(NS, "s9")["exists"], "tombstone 期旧 offline status 仍落 upsert")
seed("s8"); meta = arc.seat_meta(NS, "s8")
ok(arc.archive_seat(NS, "s8", meta["updated_at"], "2026-12-19T00:00:00+08:00"), "s8 归档失败")
d._clear_seat_suppress(NS, "s8")
d._on_message_inner(None, None, msg("s8", "status", {"status": "offline", "timestamp": "2026-12-19T00:00:01+08:00"}))
ok(arc.is_seat_archived(NS, "s8"), "已归档席被 offline status 摘标复活")
d._on_message_inner(None, None, msg("s8", "card", {"name": "s8", "machine": "remote-x"}))
ok(arc.is_seat_archived(NS, "s8"), "已归档席被 card 重放摘标复活")
# 批48 T1（V-1-5）：safe_seat_kind / safe_publish_seat 异常兜底不抛 500
try:
    from webui_api import safe_seat_kind as _api_kind, safe_publish_seat as _api_pub
    class _NoKind:
        def seat_view(self, ns, sid): return {"id": sid}
    class _BadView:
        def seat_view(self, ns, sid): raise RuntimeError("seat_view boom")
    ok(_api_kind(_NoKind(), "demo", "x") == "ai", "safe_seat_kind 缺 kind 未回落 ai")
    ok(_api_kind(_BadView(), "demo", "x") == "ai", "safe_seat_kind seat_view 异常未回落 ai")
    class _BadHub:
        def publish(self, *a, **k): raise RuntimeError("hub boom")
    class _GW:
        hub = _BadHub()
    try:
        _api_pub(_GW(), {"ns": "demo", "id": "x", "kind": "ai"})
        ok(True, "safe_publish_seat 异常外溢")
    except Exception:
        ok(False, "safe_publish_seat 未吞掉 SSE 异常")
except Exception as exc:
    ok(False, f"V-1-5 导入/执行失败：{type(exc).__name__}: {exc}")
print("PROBE_OK")
'''

_MUTS = (
    ("m1", "webui_delivery.py",
     "if callable(is_arch) and is_arch(ns, parts[1]):",
     "if False:"),
    ("m2", "webui_delivery.py",
     "if callable(suppress) and suppress(ns, parts[1], parts[2], payload):",
     "if False:"),
    ("m3", "webui_pool.py",
     "if _seat_is_live(self.seat_view(ns, seat_id)):",
     "if False:"),
)


def _run_probe(env, code_dir):
    p = env.tmp / f"b47-probe-{uuid.uuid4().hex[:6]}.py"
    p.write_text(_PROBE, encoding="utf-8")
    return subprocess.run([env.python, str(p), str(code_dir),
                           str(env.tmp / f"b47-wprobe-{uuid.uuid4().hex[:6]}")],
                          capture_output=True, text=True, encoding="utf-8",
                          errors="replace", cwd=str(HERE), env=env.subenv,
                          timeout=60)


def _leg_mutations(env):
    base = _run_probe(env, APP_DIR)
    expect(base.returncode == 0 and "PROBE_OK" in base.stdout,
           f"b47 探针基线失败：rc={base.returncode} {base.stdout[-300:]}{base.stderr[-300:]}")
    if skip_mutations():
        print("      · b47-space-archive-symmetry：探针基线全绿（fast 跳过 M1/M2/M3 真红变异）")
        return
    for tag, rel, old, new in _MUTS:
        mut = env.tmp / f"b47-mut-{tag}-{uuid.uuid4().hex[:6]}"
        shutil.copytree(APP_DIR, mut, ignore=shutil.ignore_patterns("__pycache__"))
        tgt = mut / rel
        src = tgt.read_text(encoding="utf-8")
        expect(src.count(old) == 1, f"{tag} 变异锚点缺失/不唯一：{rel} {old[:60]!r}")
        tgt.write_text(src.replace(old, new, 1), encoding="utf-8")
        r = _run_probe(env, mut)
        expect(r.returncode != 0 and "PROBE_OK" not in r.stdout,
               f"{tag} 变异未翻红：rc={r.returncode} {r.stdout[-200:]}{r.stderr[-200:]}")
    print("      · b47-space-archive-symmetry：M1（已归档复活门）/ M2（tombstone）/ M3（在线禁归档）真红变异均成立")


# ---------------------------------------------------------------- live gateway legs
def _leg_gates(port, tok):
    cases = ((f"/api/seats/{S_OFF}/archive?ns={NS}", "POST"),
             (f"/api/seats/{S_OFF}/restore?ns={NS}", "POST"),
             (f"/api/seats/{S_OFF}/archive?ns={NS}", "DELETE"))
    for path, method in cases:
        body = b"{}" if method == "POST" else None
        st, _ = _a6a_http(port, path, method=method, body=body)
        expect(st == 401, f"无 token {method} {path} 应 401，实得 {st}")
        st, _ = _a6b_json(port, path, tok, method=method, csrf=False, body={} if body else None)
        expect(st == 403, f"缺 CSRF {method} {path} 应 403，实得 {st}")
    st, obj = _a6b_json(port, f"/api/seats/{S_OFF}/archive?ns=", tok,
                        method="POST", csrf=True, body={})
    expect(st == 400, f"空 ns 应 400，实得 {st} {obj}")
    st, obj = _a6b_json(port, f"/api/seats/BADID/archive?ns={NS}", tok,
                        method="POST", csrf=True, body={})
    expect(st == 400, f"非法 id 应 400，实得 {st} {obj}")
    for rid in ("webui-gateway", "human-user"):
        for path, method in (
                (f"/api/seats/{rid}/archive?ns={NS}", "POST"),
                (f"/api/seats/{rid}/restore?ns={NS}", "POST"),
                (f"/api/seats/{rid}/archive?ns={NS}", "DELETE")):
            st, obj = _a6b_json(port, path, tok, method=method, csrf=True,
                                body={} if method == "POST" else None)
            expect(st == 403 and _b62_v2e(obj, "forbidden", "reserved_seat"),
                   f"保留席 {rid} {method} 应 403 forbidden（reserved_seat）：{st} {obj}")
    st, obj = _a6b_json(port, f"/api/seats/nosuch/archive?ns={NS}", tok,
                        method="POST", csrf=True, body={})
    expect(st == 404 and _b62_v2e(obj, "not_found", "seat_not_found"),
           f"不存在的席应 404 not_found（seat_not_found）：{st} {obj}")


def _archive(port, tok, sid, method="POST", action="archive"):
    return _a6b_json(port, f"/api/seats/{sid}/{action}?ns={NS}", tok,
                     method=method, csrf=True, body={} if method == "POST" else None)


def _leg_lifecycle(env, port, tok):
    # 在线席禁归档
    st, obj = _archive(port, tok, S_ON)
    expect(st == 422 and _b62_v2e(obj, "semantic_conflict", "seat_online"),
           f"在线席归档应 422 semantic_conflict（seat_online）：{st} {obj}")
    # SSE seat 广播（离线席归档触发）
    sse, rest = _sse_open(port, tok)
    st, obj = _archive(port, tok, S_OFF)
    expect(st == 200 and obj.get("archived") is True and obj.get("archived_at"),
           f"离线席归档应 200：{st} {obj}")
    expect(_sse_expect(sse, rest, S_OFF),
           "归档成功未在 SSE events/stream 广播 seat 事件")
    expect(_audit_has(port, tok, "seat_archive", S_OFF),
           "归档未写 _audit_manage(seat_archive) 审计")
    d = _get_seats(port, tok)
    expect(S_OFF in {x["id"] for x in d.get("archived") or []}
           and S_OFF not in {x["id"] for x in d.get("seats") or []},
           f"归档后席位列表不符：{d}")
    # 幂等归档 + 复位
    st, obj = _archive(port, tok, S_OFF)
    expect(st == 200 and obj.get("already_archived") is True,
           f"重复归档应幂等 already_archived：{st} {obj}")
    st, obj = _archive(port, tok, S_OFF, action="restore")
    expect(st == 200 and obj.get("restored") is True, f"复位应 200：{st} {obj}")
    expect(_audit_has(port, tok, "seat_restore", S_OFF),
           "复位未写 _audit_manage(seat_restore) 审计")
    d = _get_seats(port, tok)
    expect(S_OFF in {x["id"] for x in d.get("seats") or []}
           and S_OFF not in {x["id"] for x in d.get("archived") or []},
           f"复位后席位列表不符：{d}")
    # 活跃席删除归档 -> 409
    st, obj = _archive(port, tok, S_OFF, method="DELETE")
    expect(st == 422 and _b62_v2e(obj, "semantic_conflict", "seat_not_archived"),
           f"活跃席删除归档应 422 semantic_conflict（seat_not_archived）：{st} {obj}")


def _leg_history_delete(env, port, tok):
    # 先为已归档席造私信 + 群聊历史
    st, _ = _a6b_json(port, "/api/send", tok, method="POST", csrf=True,
                      body={"ns": NS, "to": S_HIST, "body": "b47-history"})
    expect(st == 200, f"前置发信应 200：{st}")
    st, _ = _a6b_json(port, "/api/group/send", tok, method="POST", csrf=True,
                      body={"ns": NS, "room": "default", "body": "b47-group"})
    expect(st == 200, f"前置群聊发言应 200：{st}")
    st, md0 = _a6b_json(port, f"/api/ns/{NS}/messages?limit=100", tok)
    st2, gd0 = _a6b_json(port, f"/api/ns/{NS}/group/messages?room=default&limit=100", tok)
    expect(st == 200 and any(m.get("body") == "b47-history" for m in md0.get("messages", [])),
           f"私信历史未落：{md0}")
    expect(st2 == 200 and any(m.get("body") == "b47-group" for m in gd0.get("messages", [])),
           f"群聊历史未落：{gd0}")
    st, obj = _archive(port, tok, S_HIST)
    expect(st == 200 and obj.get("archived") is True, f"历史席归档应 200：{st} {obj}")
    st, obj = _archive(port, tok, S_HIST, method="DELETE")
    expect(st == 200 and obj.get("deleted") is True and obj.get("seats_removed", 0) >= 2,
           f"删除归档应 200：{st} {obj}")
    expect(_audit_has(port, tok, "seat_archive_delete", S_HIST),
           "删除归档未写 _audit_manage(seat_archive_delete) 审计")
    d = _get_seats(port, tok)
    expect(S_HIST not in {x["id"] for x in d.get("seats") or []}
           and S_HIST not in {x["id"] for x in d.get("archived") or []},
           f"删除归档后席位仍存在：{d}")
    st, md1 = _a6b_json(port, f"/api/ns/{NS}/messages?limit=100", tok)
    st2, gd1 = _a6b_json(port, f"/api/ns/{NS}/group/messages?room=default&limit=100", tok)
    expect(st == 200 and any(m.get("body") == "b47-history" for m in md1.get("messages", [])),
           f"删除归档误删 messages：{md1}")
    expect(st2 == 200 and any(m.get("body") == "b47-group" for m in gd1.get("messages", [])),
           f"删除归档误删 group_messages：{gd1}")
    topics = [f"v2/local/{NS}/agents/{S_HIST}/card", f"v2/local/{NS}/agents/{S_HIST}/status"]
    rd = SeedMqtt("127.0.0.1", env.port, f"b47rd-{uuid.uuid4().hex[:6]}")
    try:
        got = rd.read_retained(topics, timeout=0.8)
    finally:
        rd.close()
    expect(not any(got.get(t) for t in topics),
           f"删除归档未清 retained card/status：{got}")
    # tombstone：刚删后陈旧 status/card 重放不得复活
    old = {"status": "online", "timestamp": _now(60), "machine": "remote-x",
           "holder": "1-dead", "heartbeat_seconds": 300.0}
    _publish(env, f"v2/local/{NS}/agents/{S_HIST}/status", old)
    _publish(env, f"v2/local/{NS}/agents/{S_HIST}/card", _card(S_HIST, [], ns=NS,
                                                     machine="remote-x"))
    time.sleep(0.5)
    d2 = _get_seats(port, tok)
    expect(S_HIST not in {x["id"] for x in d2.get("seats") or []}
           and S_HIST not in {x["id"] for x in d2.get("archived") or []},
           f"删除归档后陈旧 status/card 重放使席位复活：{d2}")


def _leg_wake(env, port, data, tok):
    mtok = _issue_machine(env, data, "b47-mach")
    hdr = {"Authorization": f"Bearer {mtok}", "Content-Type": "application/json"}
    # 已归档席拒租
    st, obj = _archive(port, tok, S_ARCH)
    expect(st == 200 and obj.get("archived") is True, f"leases 席归档失败：{st} {obj}")
    body = json.dumps({"v": 1, "seats": [f"{S_ARCH}@{NS}"]}).encode("utf-8")
    st, text = _a6a_http(port, "/mcp/wake/lease", method="POST", headers=hdr, body=body)
    expect(st == 403 and json.loads(text).get("error", {}).get("code") == "seat_archived",
           f"已归档席应 403 seat_archived：{st} {text[:160]}")
    # 活跃租约 → 归档 revoke_seat → 旧 lease 404 unknown_lease
    body = json.dumps({"v": 1, "seats": [f"{S_LEASE}@{NS}"]}).encode("utf-8")
    st, text = _a6a_http(port, "/mcp/wake/lease", method="POST", headers=hdr, body=body)
    obj = json.loads(text)
    expect(st == 200 and re.fullmatch(r"[0-9a-f]{32}", obj.get("lease_id", "")),
           f"离线席租约应 200：{st} {obj}")
    lid = obj["lease_id"]
    # 租约心跳状态改为 offline，使该席可手动归档
    _publish(env, f"v2/local/{NS}/agents/{S_LEASE}/status", _status(False), retain=True)
    _wait_seats(port, tok, lambda d: any(
        x["id"] == S_LEASE and x["liveness"] == "offline"
        for x in d.get("seats") or []), "租约席转 offline")
    st, obj = _archive(port, tok, S_LEASE)
    expect(st == 200 and obj.get("archived") is True, f"租约席归档应 200：{st} {obj}")
    body = json.dumps({"v": 1, "lease_id": lid}).encode("utf-8")
    st, text = _a6a_http(port, "/mcp/wake/offline", method="POST", headers=hdr, body=body)
    expect(st == 404 and json.loads(text).get("error", {}).get("code") == "unknown_lease",
           f"归档后旧租约应 404 unknown_lease：{st} {text[:160]}")


def case_b47_space_archive_symmetry(env) -> None:
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    for aid in SEATS:
        rc, out, err = env.register(aid, ns=NS)
        expect(rc == 0, f"register {aid} 失败：{out}{err}")
        online = aid == S_ON
        env.seed(NS, aid, _card(aid, [], ns=NS, machine="remote-x"),
                 _status(online, age=0))
    port = _free_port()
    data = env.tmp / "b47-data"
    p, port, data = _spawn_webui_port(
        env, port=port, data_dir=data, auth_mode="on",
        extra_args=["--wake-heartbeat", "60", "--wake-ttl", "120"])
    try:
        tok = _a6a_token(data)
        for aid in SEATS:
            _wait_card_archived(port, NS, aid)
        _wait_seats(port, tok, lambda d: any(
            x["id"] == S_ON and x["liveness"] == "fresh"
            for x in d.get("seats") or []), "在线席变 fresh")
        _leg_gates(port, tok)
        _leg_lifecycle(env, port, tok)
        _leg_history_delete(env, port, tok)
        _leg_wake(env, port, data, tok)
    finally:
        _stop(p)
    _leg_mutations(env)
    print("[b47-space-archive-symmetry] 401/403/保留席/在线拒归档/归档-复位-幂等/"
          "删除归档保历史-清retained-tombstone/WakeHub 拒租-revoke + M1-M3 真红变异全绿")


if __name__ == "__main__":
    _env = Env(18950, sys.executable)
    try:
        _env.start_broker()
        case_b47_space_archive_symmetry(_env)
        print("[b47-space-archive-symmetry] PASS")
    finally:
        _env.cleanup()

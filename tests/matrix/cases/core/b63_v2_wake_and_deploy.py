"""b63-v2-wake-and-deploy：批 63 T3 轻量 fast 格（V-5-1..V-5-3 / V-2-5 / V-4-4 + 红锚）。

纯进程内 fake HTTP/Archive（零 broker、零 docker），覆盖：
  · Wake 流配额按 instance_id 分桶、死流即时释放、HTTP 429 平铺 + Retry-After；
  · 60s 续租审计聚合（renew_count）与异常即时脱敏审计；
  · 废全局 `_ring` 后 per-lease/seat 隔离在线续传、Last-Event-ID 回放/resync；
  · 离线 `@` 持久化表入队/backlog 消费/mcp_read 去重/跨联邦 @all 降权/7d prune；
  · 单调剩余 TTL 与远端镜像排除本地 409 仲裁；
  · deploy compose/entrypoint/rebuild 参数化静态门与红锚。
"""
from __future__ import annotations

import ast
import io
import json
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix import db_seed as ds
from matrix.core import expect
from matrix.env import Env
from matrix.paths import REPO_ROOT
from matrix.ports import _free_port

def _wait_for(cond, label: str, timeout: float = 3.0) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return
        time.sleep(0.01)
    raise AssertionError(f"等待超时：{label}")


OFFLINE_DDL = (
    """CREATE TABLE IF NOT EXISTS wake_offline_mentions (
        instance_id TEXT NOT NULL, ns TEXT NOT NULL, seat_id TEXT NOT NULL,
        origin_instance TEXT NOT NULL, msg_id TEXT NOT NULL,
        room_key TEXT NOT NULL DEFAULT '', room TEXT NOT NULL DEFAULT 'default',
        sender TEXT NOT NULL DEFAULT '', body_preview TEXT NOT NULL DEFAULT '',
        ts_ms INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
        delivered_at TEXT,
        PRIMARY KEY (instance_id, ns, seat_id, origin_instance, msg_id))""",
    """CREATE INDEX IF NOT EXISTS idx_wake_offline_seat_ts
        ON wake_offline_mentions (instance_id, ns, seat_id, delivered_at, ts_ms)""",
    """CREATE INDEX IF NOT EXISTS idx_wake_offline_created
        ON wake_offline_mentions (created_at)""",
)


class _Info:
    rc = 0


class _Client:
    def __init__(self):
        self.sent = []

    def publish(self, topic, payload, qos=1, retain=False, properties=None):
        self.sent.append((topic, payload))
        return _Info()


class _H:
    def __init__(self, body=b"", method="POST", headers=None):
        self.headers = dict(headers or {})
        self.rfile = io.BytesIO(body)
        self.wfile = io.BytesIO()
        self.command = method
        self.close_connection = False
        self._body_consumed = False
        self.status = 0
        self.sent_headers = {}

    def send_response(self, code):
        self.status = int(code)

    def send_header(self, k, v):
        self.sent_headers[k] = v

    def end_headers(self):
        pass

    def _remote_real(self):
        return "127.0.0.1"


def _mk_gw(tmp: Path, archive, instance_id: str = "local"):
    gw = SimpleNamespace(
        data=tmp, instance_id=instance_id,
        args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
        connected=threading.Event(), _hidden_ns=set(), _purged_ns=set(),
        archive=archive, _client=_Client(), _stop=threading.Event())
    gw.connected.set()
    return gw


def _create_offline_table(arc):
    for sql in OFFLINE_DDL:
        arc.db.execute(sql)
    arc.db.commit()


def _mk_archive(tmp: Path, sub: str):
    import webui_archive as wa
    arc = wa.Archive(tmp / sub)
    _create_offline_table(arc)
    return arc


def _post(W, gw, tok, path, obj):
    raw = json.dumps(obj).encode("utf-8")
    h = _H(raw, "POST", {"Authorization": "Bearer " + tok,
                         "Content-Type": "application/json",
                         "Content-Length": str(len(raw))})
    W.handle_wake_post(h, gw, path)
    body = h.wfile.getvalue().decode("utf-8")
    return h.status, json.loads(body) if body else {}, h.sent_headers


def _get(W, gw, tok, path, qs):
    h = _H(b"", "GET", {"Authorization": "Bearer " + tok})
    W.handle_wake_get(h, gw, path, qs)
    body = h.wfile.getvalue().decode("utf-8")
    return h.status, json.loads(body) if body else {}, h.sent_headers


def _lease(W, gw, tok, seats, *, lease_id=None, force=False, machine="probe-m"):
    body = {"v": 1, "seats": seats, "machine": machine}
    if lease_id:
        body["lease_id"] = lease_id
    if force:
        body["force"] = True
    st, obj, _ = _post(W, gw, tok, "/mcp/wake/lease", body)
    expect(st == 200, f"lease 失败：{st} {obj}")
    return obj


def _check_quota_and_stream(W, env):
    from webui_mcp_auth import issue_machine_token
    tmp = env.tmp / "quota"
    tmp.mkdir()
    arc = _mk_archive(tmp, "archive.db")
    _, tok = issue_machine_token(tmp, "probe-m")
    for seat in ("a1", "a2", "b1"):
        arc.mcp_agent_allow("demo", seat, broadcast=False)
    gw = _mk_gw(tmp, arc, "inst-a")
    gw.stream_limits = {
        "inst-a": {"max_streams_total": 1, "max_streams_per_machine": 1,
                   "max_streams_per_seat": 1},
        "inst-b": {"max_streams_total": 1, "max_streams_per_machine": 1},
    }
    hub = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0)
    gw.wake = hub
    la1 = _lease(W, gw, tok, ["a1@demo"])
    st, res = hub.open_stream(la1["lease_id"], "probe-m", "")
    expect(st == 0, f"A1 首流应放行：{st} {res}")
    stream_a1 = res["stream"]
    la2 = _lease(W, gw, tok, ["a2@demo"])
    st, res = hub.open_stream(la2["lease_id"], "probe-m", "")
    expect(st == 429 and res.get("error") == "too_many_streams",
           f"A 实例满额应 429：{st} {res}")
    st_h, body, hdrs = _get(W, gw, tok, "/mcp/wake/stream",
                            {"lease_id": [la2["lease_id"]]})
    expect(st_h == 429 and body.get("ok") is False
           and body.get("error", {}).get("code") == "too_many_streams"
           and body.get("error", {}).get("details", {}).get("retry_after_ms") == 1000
           and str(hdrs.get("Retry-After", "")).isdigit() and int(hdrs["Retry-After"]) >= 1,
           f"HTTP 429 应嵌套 too_many_streams + 整数秒 Retry-After：{st_h} {body} {hdrs}")
    hub.close_stream(stream_a1)
    st, res = hub.open_stream(la2["lease_id"], "probe-m", "")
    expect(st == 0, f"close_stream 后配额应即时释放：{st} {res}")
    stream_a2 = res["stream"]
    gw.instance_id = "inst-b"
    lb1 = _lease(W, gw, tok, ["b1@demo"])
    st, res_b = hub.open_stream(lb1["lease_id"], "probe-m", "")
    expect(st == 0, f"实例 A 满额不应阻断实例 B：{st} {res_b}")
    hub.close_stream(stream_a2)
    hub.close_stream(res_b["stream"])
    expect(hub._limits_for("inst-a")["max_streams_per_seat"] == 1,
           "per-instance max_streams_per_seat 未生效")
    # 租约过期 / 撤席即时释放死流配额
    gw.instance_id = "inst-a"
    st, res = hub.open_stream(la2["lease_id"], "probe-m", "")
    expect(st == 0, f"la2 重开流失败：{st} {res}")
    hub._leases[la2["lease_id"]].last_seen = hub._now() - 999.0
    hub.reap_expired()
    la2b = _lease(W, gw, tok, ["a2@demo"])
    st, res = hub.open_stream(la2b["lease_id"], "probe-m", "")
    expect(st == 0, f"reap_expired 后死流配额未释放：{st} {res}")
    hub.revoke_seat("demo", "a2")
    la2c = _lease(W, gw, tok, ["a2@demo"])
    st, res = hub.open_stream(la2c["lease_id"], "probe-m", "")
    expect(st == 0, f"revoke_seat 后死流配额未释放：{st} {res}")
    hub.close_stream(res["stream"])
    # P2：env 覆盖入口（部署态可配）
    env_keys = ("MQTT_AGENT_WAKE_MAX_STREAMS_TOTAL",
                "MQTT_AGENT_WAKE_MAX_STREAMS_PER_MACHINE",
                "MQTT_AGENT_WAKE_MAX_STREAMS_PER_SEAT")
    saved_env = {k: os.environ.get(k) for k in env_keys}
    try:
        os.environ["MQTT_AGENT_WAKE_MAX_STREAMS_TOTAL"] = "7"
        os.environ["MQTT_AGENT_WAKE_MAX_STREAMS_PER_MACHINE"] = "6"
        os.environ["MQTT_AGENT_WAKE_MAX_STREAMS_PER_SEAT"] = "5"
        lim = hub._limits_for("inst-a")
        expect(lim == {"max_streams_total": 7, "max_streams_per_machine": 6,
                       "max_streams_per_seat": 5}, f"env 流配额未生效：{lim}")
    finally:
        for k, v in saved_env.items():
            if v is None: os.environ.pop(k, None)
            else: os.environ[k] = v
    # P2 行为级配额红锚：独立内存模块 AST 变异，原模块拒绝（绿）/变异放行（红）
    import types
    src = (REPO_ROOT / "code" / "webui_wake_hub.py").read_text(encoding="utf-8")

    class _QuotaOff(ast.NodeTransformer):
        hits = 0

        def visit_If(self, node):
            self.generic_visit(node)
            t = node.test
            call = t.operand if isinstance(t, ast.UnaryOp) and isinstance(t.op, ast.Not) else t
            if (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
                    and call.func.attr == "_quota_allows_locked"):
                node.test = ast.Constant(value=False)
                self.hits += 1
            return node

    tree = ast.parse(src)
    tf = _QuotaOff()
    tf.visit(tree)
    expect(tf.hits == 1, f"配额判定 AST 节点命中 {tf.hits} 次（应恰 1）")
    ast.fix_missing_locations(tree)
    mod = types.ModuleType("b63_wake_hub_mut")
    mod.__file__ = str(REPO_ROOT / "code" / "webui_wake_hub.py") + "<mut>"
    exec(compile(tree, mod.__file__, "exec"), mod.__dict__)
    def _second_stream(mod_cls, label):
        d = env.tmp / f"quota-{label}"; d.mkdir()
        a = _mk_archive(d, "archive.db")
        _, t = issue_machine_token(d, "probe-m")
        for seat in ("q1", "q2"):
            a.mcp_agent_allow("demo", seat, broadcast=False)
        g = _mk_gw(d, a, "inst-m")
        g.stream_limits = {"max_streams_total": 1, "max_streams_per_machine": 1}
        h = mod_cls(g, heartbeat=30.0, ttl=120.0, ping=15.0)
        g.wake = h
        l1 = _lease(W, g, t, ["q1@demo"])
        st1, _ = h.open_stream(l1["lease_id"], "probe-m", "")
        expect(st1 == 0, f"{label} 首流失败：{st1}")
        l2 = _lease(W, g, t, ["q2@demo"])
        return h.open_stream(l2["lease_id"], "probe-m", "")[0]
    expect(_second_stream(W.WakeHub, "green") == 429, "原模块配额未拒绝超限")
    expect(_second_stream(mod.WakeHub, "red") == 0, "配额变异模块未放行超限")


def _check_audit(W, WH, env):
    from webui_mcp_auth import issue_machine_token
    tmp = env.tmp / "audit"
    tmp.mkdir()
    arc = _mk_archive(tmp, "archive.db")
    _, tok = issue_machine_token(tmp, "probe-m")
    _, tok_other = issue_machine_token(tmp, "other-m")
    for seat in ("alice", "bob", "webui-gateway"):
        arc.mcp_agent_allow("demo", seat, broadcast=False)
    gw = _mk_gw(tmp, arc, "inst-a")
    now = [1000.0]
    hub = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0,
                    instance_id="inst-a", clock=lambda: now[0])
    gw.wake = hub
    calls = []

    def fake_audit(machine, token_id, actor, tool, result, **kw):
        calls.append({"machine": machine, "token_id": token_id, "actor": actor,
                      "tool": tool, "result": result, **kw})

    old_w, old_h = W.audit_mcp, WH.audit_mcp
    W.audit_mcp = fake_audit
    WH.audit_mcp = fake_audit
    try:
        la = _lease(W, gw, tok, ["alice@demo"])
        lid = la["lease_id"]
        st1, r1 = hub.open_stream(lid, "probe-m", "")
        st2, r2 = hub.open_stream(lid, "probe-m", "")
        expect(st1 == 0 and st2 == 0, f"同租约流替换失败：{st1}/{st2}")
        hub.close_stream(r1["stream"]); hub.close_stream(r2["stream"])
        expect(any(c["tool"] == "wake_stream" and c["result"] == "replaced"
                   for c in calls), "同租约流替换未写 wake_stream/replaced 审计")
        for t in (1030.0, 1060.0, 1090.0, 1120.0):
            now[0] = t
            _lease(W, gw, tok, ["alice@demo"], lease_id=lid)
        hub.flush_renew_audits(all_pending=True)
        renews = [c for c in calls if c["tool"] == "wake_lease"
                  and "renew_count=" in str(c["result"])]
        expect(len(renews) == 2 and sum(
            int(str(c["result"]).split("renew_count=")[1].split()[0]) for c in renews) == 4,
            f"60s 续租聚合应 4 次续租压成 2 条（各带 renew_count）：{renews}")
        expect(all(c["machine"] == "probe-m" and c["token_id"]
                   and c["actor"] == "alice@demo" for c in renews),
               f"续租审计缺 machine/token_id/actor：{renews}")
        expect(all((c.get("auth_ctx") or {}).get("auth_mode") == "machine-token"
                   and "client_id" in (c.get("auth_ctx") or {}) for c in renews),
               f"续租审计缺 auth_mode/client_id：{renews}")
        expect(all(str(c.get("target") or "").startswith("lease:")
                   for c in renews), f"续租审计缺脱敏 lease 短前缀：{renews}")
        # 异常即时审计：401 / 403 / 409 / expired / offline
        _get(W, gw, "bad-token", "/mcp/wake/lease", {})
        st, o, _ = _post(W, gw, tok, "/mcp/wake/lease",
                         {"v": 1, "seats": ["webui-gateway@demo"], "machine": "probe-m"})
        expect(st == 403 and o.get("error", {}).get("code") == "reserved_seat", f"保留席应 403：{st} {o}")
        st, o, _ = _post(W, gw, tok_other, "/mcp/wake/lease",
                         {"v": 1, "lease_id": lid, "seats": ["alice@demo"],
                          "machine": "other-m"})
        expect(st == 403 and o.get("error", {}).get("code") == "lease_forbidden", f"异机续租应 403：{st} {o}")
        lb = _lease(W, gw, tok, ["bob@demo"], machine="other-m")
        st, o, _ = _post(W, gw, tok, "/mcp/wake/lease",
                         {"v": 1, "seats": ["bob@demo"], "machine": "probe-m"})
        expect(st == 409 and o.get("error", {}).get("code") == "lease_conflict", f"冲突应 409：{st} {o}")
        st, o, _ = _post(W, gw, tok, "/mcp/wake/offline",
                         {"v": 1, "lease_id": lb["lease_id"]})
        expect(st == 200, f"offline 应 200：{st} {o}")
        now[0] = 2000.0
        hub.reap_expired()
        # P1：慢审计下 flush/shutdown 有界 ≤200ms 且不丢计数
        slow = [0.12]
        def slow_audit(machine, token_id, actor, tool, result, **kw):
            if slow[0] and "renew_count=" in str(result):
                time.sleep(slow[0])
            calls.append({"machine": machine, "token_id": token_id, "actor": actor,
                          "tool": tool, "result": result, **kw})
        W.audit_mcp = WH.audit_mcp = slow_audit
        hub.record_renew_audit({"machine": "m", "token_id": "t", "remote": "r"},
                               "1" * 32, "s1@demo", now=5000.0)
        hub.record_renew_audit({"machine": "m", "token_id": "t", "remote": "r"},
                               "2" * 32, "s2@demo", now=5000.0)
        t0 = time.monotonic()
        hub.flush_renew_audits(all_pending=True, deadline_s=0.2)
        elapsed = time.monotonic() - t0
        expect(elapsed <= 0.25, f"flush 慢审计超时：{elapsed:.3f}s")
        _wait_for(lambda: len([c for c in calls if c["tool"] == "wake_lease"
                               and "renew_count=" in str(c["result"])
                               and c.get("actor") in ("s1@demo", "s2@demo")]) == 2
                  and hub._renew_audits.pending_count() == 0, "慢审计 flush 完成")
        slow_renews = [c for c in calls if c["tool"] == "wake_lease"
                       and "renew_count=" in str(c["result"])
                       and c.get("actor") in ("s1@demo", "s2@demo")]
        expect(len(slow_renews) == 2 and hub._renew_audits.pending_count() == 0,
               f"慢审计 flush 丢计数：{len(slow_renews)} pending={hub._renew_audits.pending_count()}")
        # shutdown：先 teardown 再 flush，且慢审计下同样 ≤200ms 量级、不丢计数
        _lease(W, gw, tok, ["alice@demo"])
        hub.record_renew_audit({"machine": "m", "token_id": "t", "remote": "r"},
                               "3" * 32, "s3@demo", now=5100.0)
        hub.record_renew_audit({"machine": "m", "token_id": "t", "remote": "r"},
                               "4" * 32, "s4@demo", now=5100.0)
        t_sh = time.monotonic()
        hub.shutdown()
        elapsed_sh = time.monotonic() - t_sh
        expect(elapsed_sh <= 0.25, f"shutdown 慢审计阻塞：{elapsed_sh:.3f}s")
        _wait_for(lambda: len([c for c in calls
                               if c.get("actor") in ("s3@demo", "s4@demo")]) == 2,
                  "shutdown 慢审计完成")
        s34 = [c for c in calls if c.get("actor") in ("s3@demo", "s4@demo")]
        expect(len(s34) == 2 and hub._renew_audits.pending_count() == 0,
               f"shutdown flush 丢计数：{len(s34)} pending={hub._renew_audits.pending_count()}")
        lost_idx = next((i for i, c in enumerate(calls)
                         if c["tool"] == "wake_lease_lost" and c["result"] == "shutdown"), -1)
        s3_idx = next((i for i, c in enumerate(calls) if c.get("actor") == "s3@demo"), -1)
        expect(lost_idx >= 0 and s3_idx > lost_idx,
               "shutdown 未在租约 teardown 之后 flush 续租聚合")
    finally:
        W.audit_mcp, WH.audit_mcp = old_w, old_h
    tools = {c["tool"] for c in calls}
    results = {(c["tool"], c["result"]) for c in calls}
    expect(("wake_lease", "unauthorized") in results
           and ("wake_lease", "reserved_seat") in results
           and ("wake_lease", "lease_forbidden") in results
           and ("wake_lease", "lease_conflict") in results,
           f"401/403/409 未即时审计：{results}")
    expect(("wake_lease_lost", "expired") in results
           and any(t == "wake_lease_lost" and r == "offline" for t, r in results),
           f"expired/offline lease_lost 未即时审计：{results}")
    expect("wake_offline" in tools, f"offline 请求未即时审计：{tools}")



def _check_force_and_shrink(W, WH, env):
    from webui_mcp_auth import issue_machine_token
    tmp = env.tmp / "force"
    tmp.mkdir()
    arc = _mk_archive(tmp, "archive.db")
    _, tok = issue_machine_token(tmp, "probe-m")
    for seat in ("f1", "s1", "s2"):
        arc.mcp_agent_allow("demo", seat, broadcast=False)
    gw = _mk_gw(tmp, arc, "inst-a")
    gw.stream_limits = {"max_streams_total": 1, "max_streams_per_machine": 1}
    hub = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0)
    gw.wake = hub
    calls = []
    def fake_audit(machine, token_id, actor, tool, result, **kw):
        calls.append({"machine": machine, "token_id": token_id, "actor": actor,
                      "tool": tool, "result": result, **kw})
    old_w, old_h = W.audit_mcp, WH.audit_mcp
    W.audit_mcp = WH.audit_mcp = fake_audit
    try:
        old_lease = _lease(W, gw, tok, ["f1@demo"])
        st, res = hub.open_stream(old_lease["lease_id"], "probe-m", "")
        expect(st == 0, f"force 基线流失败：{st} {res}")
        old_stream = res["stream"]
        new_lease = _lease(W, gw, tok, ["f1@demo"], force=True)
        expect(old_lease["lease_id"] not in hub._leases,
               "force 接管后旧租约未从 _leases 移除")
        expect(old_stream.released, "force 接管后旧流未释放")
        st, res2 = hub.open_stream(new_lease["lease_id"], "probe-m", "")
        expect(st == 0, f"force 后死流继续占配额：{st} {res2}")
        hub.close_stream(res2["stream"])
        expect(any(c["tool"] == "wake_lease_lost"
                   and c["result"] == "holder_overwritten" for c in calls),
               f"force 接管旧租约未写 wake_lease_lost 审计：{calls}")
        # 续租缩减 seats：被移除席位缓冲与 floor 必须清理
        ld = _lease(W, gw, tok, ["s1@demo", "s2@demo"])
        gen = hub._leases[ld["lease_id"]].seats[("demo", "s2")].gen
        hub._append_event("message", {"v": 1, "kind": "message", "ns": "demo",
                                      "seat": "s2", "msg_id": "9" * 32},
                          ld["lease_id"], "demo", "s2", gen)
        expect(hub.buffered_event_count(ld["lease_id"]) == 1,
               "续租缩减前置缓冲未建立")
        _lease(W, gw, tok, ["s1@demo"], lease_id=ld["lease_id"])
        expect((ld["lease_id"], "demo", "s2") not in hub._buffers
               and hub.lease_evicted_seq(ld["lease_id"]) == 0,
               "续租缩减 seats 未清席位缓冲/floor")
    finally:
        W.audit_mcp, WH.audit_mcp = old_w, old_h

def _check_ring_and_ttl(W, env):
    from webui_mcp_auth import issue_machine_token
    tmp = env.tmp / "ring"
    tmp.mkdir()
    arc = _mk_archive(tmp, "archive.db")
    _, tok = issue_machine_token(tmp, "probe-m")
    for seat in ("a", "b", "r"):
        arc.mcp_agent_allow("demo", seat, broadcast=False)
    gw = _mk_gw(tmp, arc, "inst-local")
    base = [1000.0]
    hub = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0,
                    instance_id="inst-local", clock=lambda: base[0])
    gw.wake = hub
    expect(not hasattr(hub, "_ring"), "WakeHub 仍保留全局 _ring")
    la = _lease(W, gw, tok, ["a@demo"])
    lb = _lease(W, gw, tok, ["b@demo"])
    gen_a = hub._leases[la["lease_id"]].seats[("demo", "a")].gen
    gen_b = hub._leases[lb["lease_id"]].seats[("demo", "b")].gen
    seq_b = hub._append_event("message", {"v": 1, "kind": "message", "ns": "demo",
                                          "seat": "b", "msg_id": "b" * 32},
                              lb["lease_id"], "demo", "b", gen_b)
    for i in range(600):
        hub._append_event("message", {"v": 1, "kind": "message", "ns": "demo",
                                      "seat": "a", "msg_id": f"{i:032x}"},
                          la["lease_id"], "demo", "a", gen_a)
    expect(hub.lease_evicted_seq(la["lease_id"]) > 0
           and hub.lease_evicted_seq(lb["lease_id"]) == 0,
           "per-lease 缓冲未隔离：A 刷 600 条挤占 B 水位")
    st, res_b = hub.open_stream(lb["lease_id"], "probe-m", f"{hub.epoch}-{seq_b - 1}")
    expect(st == 0 and res_b["resync"] is False
           and any(d.get("msg_id") == "b" * 32 for _e, d in res_b["replay"]),
           f"B 的 Last-Event-ID 回放失败：{st} {res_b}")
    hub.close_stream(res_b["stream"])
    st, res_a = hub.open_stream(la["lease_id"], "probe-m", f"{hub.epoch}-1")
    expect(st == 0 and res_a["resync"] is True,
           f"A 自身溢出应 resync=True：{st} {res_a}")
    hub.close_stream(res_a["stream"])
    # 单调 TTL：拨墙钟 ±1h 不影响 remaining_ttl_s/reap
    base[0] = 1060.0
    ttl = hub.remaining_ttl_s(la["lease_id"])
    expect(55.0 <= ttl <= 60.0, f"单调剩余 ttl 不符：{ttl}")
    old_time = time.time
    try:
        time.time = lambda: old_time() + 3600.0
        expect(55.0 <= hub.remaining_ttl_s(la["lease_id"]) <= 60.0,
               "拨墙钟 +1h 改变了单调剩余 ttl")
        hub.reap_expired()
        expect(la["lease_id"] in hub._leases, "拨墙钟 +1h 误判死租约")
    finally:
        time.time = old_time
    expect(not hub.is_remote_status({"instance_id": "local", "status": "online"})
           and not hub.is_remote_status({"origin_instance": "inst-local",
                                         "instance_id": "local"})
           and hub.is_remote_status({"origin_instance": "inst-other",
                                     "instance_id": "local"})
           and hub.is_remote_status({"instance_id": "inst-remote", "status": "online"})
           and not hub.is_remote_status({"instance_id": "inst-local", "status": "online"})
           and not hub.is_remote_status({"origin_instance": "inst-local"})
           and hub.is_remote_status({"connection_mode": "federated",
                                     "origin_instance": "inst-local"}),
           "远端镜像识别错误（local 占位/真实 origin 边界）")
    gw_local = _mk_gw(tmp, arc, "local")
    hub_local = W.WakeHub(gw_local, heartbeat=30.0, ttl=120.0, ping=15.0)
    expect(not hub_local.is_remote_status({"instance_id": "local"})
           and not hub_local.is_remote_status({"origin_instance": "local",
                                               "instance_id": "local"})
           and hub_local.is_remote_status({"instance_id": "inst-x"})
           and hub_local.is_remote_status({"origin_instance": "inst-x",
                                           "instance_id": "local"}),
           "单机 local 实例远端识别错误")
    ok_pub = hub._publish_status("demo", "a", True, "holder-x", "m1")
    sent_payload = json.loads(gw._client.sent[-1][1]) if gw._client.sent else {}
    expect(ok_pub and sent_payload.get("instance_id") == "inst-local",
           f"_publish_status 未写真实 hub 实例 id：{sent_payload}")
    # 远端 status 不得触发本地 409
    lr = _lease(W, gw, tok, ["r@demo"])
    hub.revoke_seat("demo", "r")
    arc.get_seat = lambda ns, seat, kind: {
        "status": "online", "holder": "rogue", "machine": "remote-m",
        "instance_id": "inst-remote", "connection_mode": "federated",
        "timestamp": datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds"),
        "heartbeat_seconds": 30.0}
    lr2 = _lease(W, gw, tok, ["r@demo"])
    expect(lr2.get("ok") is True and lr["lease_id"] != lr2["lease_id"],
           "远端镜像触发了本地 lease_conflict 409")
    hub.revoke_seat("demo", "r")


def _check_offline(W, WO, env):
    from webui_mcp_auth import issue_machine_token
    tmp = env.tmp / "offline"
    tmp.mkdir()
    arc = _mk_archive(tmp, "archive.db")
    _, tok = issue_machine_token(tmp, "probe-m")
    for seat in ("alice", "bob", "dave", "erin", "frank"):
        arc.mcp_agent_allow("demo", seat, broadcast=False)
    gw = _mk_gw(tmp, arc, "inst-local")
    hub = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0,
                    instance_id="inst-local")
    gw.wake = hub
    mid1 = "1" * 32
    hub.on_group_message("demo", "room", {
        "id": mid1, "from": "peer", "from_ns": "demo", "body": "hello @bob",
        "mentions": ["bob"], "mention_all": False, "wake": True}, {
        "msg_id": mid1, "seq": 1, "from": "peer", "from_ns": "demo",
        "body": "hello @bob", "mentions": ["bob"], "mention_all": False,
        "ts": "2026-12-27T20:00:00+08:00"})
    expect(WO.count_pending(arc, instance_id="inst-local", ns="demo", seat_id="bob") == 1,
           "离线 @bob 未入持久化队列")
    # 重启后仍在（新 WakeHub 对象共享同一 archive）
    hub2 = W.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0,
                     instance_id="inst-local")
    gw.wake = hub2
    lb = _lease(W, gw, tok, ["bob@demo"])
    st, body, _ = _get(W, gw, tok, "/mcp/wake/backlog",
                       {"lease_id": [lb["lease_id"]]})
    items = body.get("items") or []
    item1 = next((i for i in items if i.get("kind") == "group_message"
                  and i.get("msg_id") == mid1
                  and (i.get("extra") or {}).get("offline_mention") is True), None)
    expect(st == 200 and item1 is not None,
           f"重启后离线 @ 未由 backlog 补拉：{st} {body}")
    expect(str(item1.get("ts") or "") and not str(item1.get("ts")).startswith("1970")
           and "2026-12-27" in str(item1.get("ts")),
           f"离线提及 ts_ms 缺失未解析 ISO ts：{item1}")
    expect(WO.count_pending(arc, instance_id="inst-local", ns="demo", seat_id="bob") == 0,
           "backlog 消费后未标记 delivered_at")
    # mcp_read 去重
    mid2 = "2" * 32
    WO.enqueue(arc, instance_id="inst-local", ns="demo", seat_id="bob",
               origin_instance="inst-local", msg_id=mid2, room="room",
               sender="peer", body_preview="read already")
    ds.seed_mcp_read(arc, "demo", "bob", mid2, origin_instance="inst-local",
                     read_at="2026-12-27T20:01:00+08:00")
    expect(not any(r["msg_id"] == mid2 for r in WO.pending_rows(
        arc, instance_id="inst-local", ns="demo", seat_id="bob")),
        "mcp_read 已读消息仍出现在离线队列")
    # 跨联邦 @all 先降权再入队
    mid3 = "3" * 32
    hub2.on_group_message("demo", "room", {
        "id": mid3, "from": "peer", "from_ns": "remote", "body": "@all",
        "mentions": [], "mention_all": True, "origin_instance": "inst-remote",
        "wake": True}, {
        "msg_id": mid3, "seq": 2, "from": "peer", "from_ns": "remote",
        "body": "@all", "mentions": [], "mention_all": True,
        "origin_instance": "inst-remote", "ts": "2026-12-27T20:01:00+08:00"})
    expect(not any(r["msg_id"] == mid3 for r in WO.pending_rows(
        arc, instance_id="inst-local", ns="demo", seat_id="bob")),
        "跨联邦 @all 未降权仍入队")
    mid4 = "4" * 32
    hub2.revoke_seat("demo", "bob")
    hub2.on_group_message("demo", "room", {
        "id": mid4, "from": "peer", "from_ns": "remote", "body": "explicit",
        "mentions": ["inst-local:demo/bob"], "mention_all": True,
        "origin_instance": "inst-remote", "wake": True}, {
        "msg_id": mid4, "seq": 3, "from": "peer", "from_ns": "remote",
        "body": "explicit", "mentions": ["inst-local:demo/bob"],
        "mention_all": True, "origin_instance": "inst-remote",
        "ts": "2026-12-27T20:02:00+08:00"})
    expect(any(r["msg_id"] == mid4 for r in WO.pending_rows(
        arc, instance_id="inst-local", ns="demo", seat_id="bob")),
        "跨联邦显式全限定本地 mention 未入队")
    # 自席离线行必须标 delivered，避免永久占页
    WO.enqueue(arc, instance_id="inst-local", ns="demo", seat_id="bob",
               origin_instance="inst-local", msg_id="6" * 32, room="room",
               sender="bob", body_preview="self row")
    lb2 = _lease(W, gw, tok, ["bob@demo"])
    st, body, _ = _get(W, gw, tok, "/mcp/wake/backlog",
                       {"lease_id": [lb2["lease_id"]]})
    self_deliv = arc.db.execute(
        "SELECT delivered_at FROM wake_offline_mentions WHERE instance_id=?"
        " AND ns=? AND seat_id=? AND msg_id=?",
        ("inst-local", "demo", "bob", "6" * 32)).fetchone()
    expect(st == 200 and not any(i.get("msg_id") == "6" * 32
                                 for i in body.get("items") or [])
           and self_deliv and self_deliv[0],
           f"自席离线行未标 delivered：{body} {self_deliv}")
    # mcp_read 跨 origin 同 msg_id 去重 + 三列 keyset
    if "origin_instance" not in {r[1] for r in arc.db.execute("PRAGMA table_info(mcp_read)")}:
        arc.db.execute("ALTER TABLE mcp_read ADD COLUMN origin_instance TEXT NOT NULL DEFAULT 'local'")
        arc.db.commit()
    dup_mid, dup_created = "7" * 32, "2026-12-27T20:10:00+08:00"
    for origin in ("inst-a", "inst-b"):
        WO.enqueue(arc, instance_id="inst-local", ns="demo", seat_id="dave",
                   origin_instance=origin, msg_id=dup_mid, room="room",
                   sender="peer", body_preview="dup", created_at=dup_created)
    ds.seed_mcp_read(arc, "demo", "dave", dup_mid, origin_instance="inst-a",
                     read_at=dup_created)
    rows_d = WO.pending_rows(arc, instance_id="inst-local", ns="demo", seat_id="dave",
                             limit=10)
    expect(len(rows_d) == 1 and rows_d[0]["origin_instance"] == "inst-b",
           f"mcp_read 跨 origin 同 msg_id 误抑制：{rows_d}")
    rows_after = WO.pending_rows(
        arc, instance_id="inst-local", ns="demo", seat_id="dave", limit=10,
        after=(dup_created, dup_mid, "inst-a"))
    expect(len(rows_after) == 1 and rows_after[0]["origin_instance"] == "inst-b",
           f"离线 keyset 未按 origin_instance 推进：{rows_after}")
    expect(not WO.pending_rows(
        arc, instance_id="inst-local", ns="demo", seat_id="dave", limit=10,
        after=(dup_created, dup_mid, "inst-b")), "离线 keyset 越界返回")
    # 缺 mcp_read 表时必须真实走无去重回退分支
    arc.db.execute("ALTER TABLE mcp_read RENAME TO mcp_read_bak")
    arc.db.commit()
    try:
        rows_nom = WO.pending_rows(arc, instance_id="inst-local", ns="demo",
                                   seat_id="dave", limit=10)
        expect(len(rows_nom) == 2, f"缺 mcp_read 回退分支未生效：{rows_nom}")
    finally:
        arc.db.execute("ALTER TABLE mcp_read_bak RENAME TO mcp_read")
        arc.db.commit()
    # since 下推 SQL：旧行 > limit 也不得截断新行
    for i in range(3):
        WO.enqueue(arc, instance_id="inst-local", ns="demo", seat_id="erin",
                   origin_instance="inst-local", msg_id=f"{i+1:032x}",
                   room="room", sender="peer", body_preview="old",
                   created_at="2026-12-27T19:00:00+08:00")
    new_mid, cutoff = "8" * 32, "2026-12-27T20:20:00+08:00"
    WO.enqueue(arc, instance_id="inst-local", ns="demo", seat_id="erin",
               origin_instance="inst-local", msg_id=new_mid, room="room",
               sender="peer", body_preview="new", created_at="2026-12-27T20:30:00+08:00")
    rows_e = WO.pending_rows(arc, instance_id="inst-local", ns="demo", seat_id="erin",
                             limit=1, since=cutoff)
    expect(len(rows_e) == 1 and rows_e[0]["msg_id"] == new_mid,
           f"since 未下推 SQL 导致漏页：{rows_e}")
    # 跨联邦群限流回调：超限只落库不唤醒/不入队
    lim_calls = []
    gw.federation_limiter = lambda origin, room_key: (lim_calls.append((origin, room_key)) or False)
    mid5 = "5" * 32
    hub2.revoke_seat("demo", "frank")
    hub2.on_group_message("demo", "room", {
        "id": mid5, "from": "peer", "from_ns": "remote", "body": "@all",
        "mentions": [], "mention_all": True, "origin_instance": "inst-remote",
        "wake": True}, {
        "msg_id": mid5, "seq": 4, "from": "peer", "from_ns": "remote",
        "body": "@all", "mentions": [], "mention_all": True,
        "origin_instance": "inst-remote", "ts": "2026-12-27T20:05:00+08:00"})
    expect(lim_calls and not any(r["msg_id"] == mid5 for r in WO.pending_rows(
        arc, instance_id="inst-local", ns="demo", seat_id="frank")),
        f"限流回调未生效：{lim_calls}")
    gw.federation_limiter = lambda origin, room_key: True
    mid6 = "a" * 32
    hub2.on_group_message("demo", "room", {
        "id": mid6, "from": "peer", "from_ns": "remote", "body": "explicit",
        "mentions": ["inst-local:demo/frank"], "mention_all": True,
        "origin_instance": "inst-remote", "wake": True}, {
        "msg_id": mid6, "seq": 5, "from": "peer", "from_ns": "remote",
        "body": "explicit", "mentions": ["inst-local:demo/frank"],
        "mention_all": True, "origin_instance": "inst-remote",
        "ts": "2026-12-27T20:06:00+08:00"})
    expect(any(r["msg_id"] == mid6 for r in WO.pending_rows(
        arc, instance_id="inst-local", ns="demo", seat_id="frank")),
        "限流放行后离线 @ 未入队")
    # 7d prune
    old = datetime.now(timezone.utc).astimezone() - timedelta(days=8)
    WO.enqueue(arc, instance_id="inst-local", ns="demo", seat_id="bob",
               origin_instance="inst-local", msg_id="5" * 32, created_at=old)
    n = WO.prune(arc)
    expect(n >= 1 and not any(r["msg_id"] == "5" * 32 for r in WO.pending_rows(
        arc, instance_id="inst-local", ns="demo", seat_id="bob")),
        f"7d prune 未删除过期离线提及：n={n}")


def _deploy_errors(compose: str, entry: str, rebuild: str) -> list[str]:
    errs = []
    for needle in ("BROKER_TCP_PORT", "MQTT_AGENT_INSTANCE_ID", "BROKER_WS_PORT",
                   "federation:", "profiles:", "network_mode: host"):
        if needle not in compose:
            errs.append(f"compose 缺 {needle}")
    for needle in ("BROKER_TCP_PORT", "BROKER_WS_PORT", "SO_REUSEADDR",
                   "bind_precheck", "federation)", "federation_bridge",
                   '--broker-port "$BROKER_TCP_PORT"'):
        if needle not in entry:
            errs.append(f"entrypoint 缺 {needle}")
    if "--broker-port 1883" in entry:
        errs.append("entrypoint 仍硬编码 --broker-port 1883")
    for needle in ("BROKER_TCP_PORT", "COMPOSE_PROJECT_NAME", "MQTT_AGENT_INSTANCE_ID",
                   "sync_updater_current_version"):
        if needle not in rebuild:
            errs.append(f"rebuild.sh 缺 {needle}")
    return errs


def _check_deploy(env):
    compose = (REPO_ROOT / "deploy" / "docker-compose.yml").read_text(encoding="utf-8")
    entry = (REPO_ROOT / "deploy" / "entrypoint.sh").read_text(encoding="utf-8")
    rebuild = (REPO_ROOT / "deploy" / "rebuild.sh").read_text(encoding="utf-8")
    expect(not _deploy_errors(compose, entry, rebuild),
           f"部署参数化静态门失败：{_deploy_errors(compose, entry, rebuild)}")
    # 红锚 1：删 compose TCP 端口
    mut_c = compose.replace("BROKER_TCP_PORT", "BROKER_PORT_REMOVED")
    expect(mut_c != compose and _deploy_errors(mut_c, entry, rebuild),
           "部署红锚 1 未翻红")
    # 红锚 2：删 rebuild 实例 id 保留
    mut_r = rebuild.replace("MQTT_AGENT_INSTANCE_ID", "INSTANCE_ID_REMOVED")
    expect(mut_r != rebuild and _deploy_errors(compose, entry, mut_r),
           "部署红锚 2 未翻红")


def case_b63_v2_wake_and_deploy(env: Env) -> None:
    import webui_wake as W
    import webui_wake_hub as WH
    import webui_wake_offline as WO
    _check_quota_and_stream(W, env)
    _check_audit(W, WH, env)
    _check_force_and_shrink(W, WH, env)
    _check_ring_and_ttl(W, env)
    _check_offline(W, WO, env)
    _check_deploy(env)
    print("[b63-v2-wake-and-deploy] 配额/429+Retry-After/审计聚合/隔离续传/离线@/单调TTL/部署参数化 + 红锚 全绿")


run = case_b63_v2_wake_and_deploy


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B63_PORT") or _free_port()), sys.executable)
    try:
        case_b63_v2_wake_and_deploy(_env)
        print("[b63-v2-wake-and-deploy] PASS")
    finally:
        _env.cleanup()

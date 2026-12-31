"""b64-v2-wake-and-plugins：批 64 T1 进程内轻量格（无 broker/CDP/变异腿）。

覆盖 V-1-1..V-1-3 / V-2-1：Wake IN-02 4+1 信封、SSE/backlog origin_instance、
AstrBot 配置自迁与 Python 向量、agentc wake v2 双读写、三端 vendored wake_core 哈希/入口。
"""
from __future__ import annotations
import importlib.util
import io
import json
import os
import shutil
import sys
import tempfile
import threading
from pathlib import Path
from types import SimpleNamespace
if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)
from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR, REPO_ROOT


def _e(cond, msg="b64 expect failed"):
    expect(cond, msg)


def _load_http():
    path = APP_DIR / "hooks" / "astrbot" / "plugin" / "cloud_wake_http.py"
    name = "b64_astrbot_cloud_wake_http"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _check_errors():
    import webui_wake_errors as E
    _e(set(E.envelope("lease_conflict")) == {"ok", "error"})
    _e({"code", "message", "retryable", "hint"} <= set(E.envelope("lease_conflict")["error"])
       and set(E.envelope("lease_conflict")["error"]) <= {"code", "message", "retryable", "hint", "details"})
    for code in ("bad_json", "bad_limit", "unauthorized", "forbidden_origin",
                 "reserved_seat", "seat_not_in_lease", "seat_not_active",
                 "lease_forbidden", "unknown_seat", "not_found",
                 "lease_offline", "unknown_lease", "message_not_found",
                 "method_not_allowed", "payload_too_large", "rate_limited",
                 "too_many_streams", "broker_unavailable", "wake_unavailable"):
        e = E.envelope(code)["error"]
        _e(e["code"] == code and isinstance(e["hint"], str)
               and isinstance(e["retryable"], bool), f"信封字段非法：{code} {e}")
    _e(E.envelope("lease_forbidden")["error"]["retryable"] is True,
           "lease_forbidden 必须 retryable=true")
    _e(E.envelope("message_not_found")["error"]["retryable"] is False,
           "message_not_found 必须 retryable=false 且不折叠")
    body = E.bad_payload("lease_conflict", fields={
        "ok": False, "error": "lease_conflict", "seat": "s@n", "holder": "h",
        "machine": "m", "heartbeat_age_s": 1.5, "hint": "stop old"})
    e = body["error"]
    _e(set(body) == {"ok", "error"} and e["hint"] == "stop old"
           and e["details"] == {"seat": "s@n", "holder": "h", "machine": "m",
                                "heartbeat_age_s": 1.5},
           f"409 details 过滤错误：{body}")
    r = E.envelope("too_many_streams", retry_after_ms=1000)["error"]
    _e(r["retryable"] is True and r["details"]["retry_after_ms"] == 1000,
           f"429 retry_after_ms 位置错误：{r}")
    leak = E.envelope("unauthorized", message="Bearer " + "a" * 64)
    _e("a" * 64 not in json.dumps(leak), f"错误信封泄漏 64hex：{leak}")


def _check_vendored():
    import hashlib
    paths = [APP_DIR / "hooks" / p / "plugin" / "lib" / "wake_core.mjs"
             for p in ("zcode", "antigravity", "gemini")]
    hashes = []
    for p in paths:
        raw = p.read_text(encoding="utf-8").replace("\r\n", "\n").replace("\r", "\n")
        hashes.append(hashlib.sha256(raw.encode("utf-8")).hexdigest())
        _e("from \"./" not in raw and "require(" not in raw,
               f"wake_core 含相对 import/require：{p}")
    _e(len(set(hashes)) == 1, f"三端 wake_core 哈希不一致：{hashes}")
    for rel in ("zcode/plugin/lib/cloud_sse.js", "antigravity/plugin/lib/cloud_sse.mjs",
                "gemini/plugin/lib/cloud.mjs"):
        src = (APP_DIR / "hooks" / rel).read_text(encoding="utf-8")
        _e('from "./wake_core.mjs"' in src, f"{rel} 未静态 import wake_core.mjs")


def _check_origin_instance():
    import webui_wake as W
    import webui_wake_hub as WH
    gw = SimpleNamespace(args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883))
    hub = WH.WakeHub(gw, instance_id="inst-b64", heartbeat=30.0, ttl=120.0, ping=15.0)
    lid = "a" * 32
    lease = WH._Lease(lid, "cloud-" + lid[:8], "m1", "m1", ["ack", "group"], {},
                      "tok", instance_id="inst-b64")
    lease.seats[("demo", "alice")] = WH._Seat("demo", "alice", 1, "active")
    hub._leases[lid] = lease
    hub._seat_owner[("demo", "alice")] = lid
    mid = "b" * 32
    payload = {"id": mid, "ts": "2026-12-28T00:00:00+08:00", "from": "peer",
               "from_ns": "demo", "to": "alice", "body": "hi", "wake": True,
               "track": True}
    hub.on_inbox_message("demo", "alice", payload, None, True)
    recs = hub._buffers[(lid, "demo", "alice")]
    _e(recs and recs[0][2].get("origin_instance") == "inst-b64",
           f"实时 SSE 缺 origin_instance：{recs[0][2] if recs else recs}")
    _e((hub._meta.get(mid) or {}).get("origin_instance") == "inst-b64",
       f"_record_meta 未记录 origin_instance：{hub._meta.get(mid)}")
    hub._record_meta("e" * 32, "demo", "alice",
                     {"from": "peer", "origin_instance": "inst-meta-direct"}, None)
    _e((hub._meta.get("e" * 32) or {}).get("origin_instance") == "inst-meta-direct",
       "_record_meta 未采用 payload origin_instance")
    # SSE 群 on_group_message 顶层 origin_instance 与离线群 backlog 一致
    gmid = "d" * 32
    hub.on_group_message("demo", "dev", {"origin_instance": "inst-remote"}, {
        "msg_id": gmid, "from": "peer", "from_ns": "demo", "body": "@alice hi",
        "mentions": ["inst-b64:demo/alice"], "mention_all": False, "origin_instance": "inst-remote",
        "room": "dev", "ts": "2026-12-28T00:00:01+08:00"})
    grecs = [r for r in hub._buffers[(lid, "demo", "alice")]
             if r[1] == "group_message" and r[2].get("msg_id") == gmid]
    _e(grecs and grecs[0][2].get("origin_instance") == "inst-remote",
       f"SSE 群顶层 origin_instance 非远端：{grecs}")
    # backlog 私信（远端归档/meta/缺失兜底）与离线群顶层 origin_instance（monkeypatch 数据源）
    old_rows, old_pending = W._silent.backlog_rows, W._offline.pending_rows
    old_mark, old_audit = W._offline.mark_delivered, W._audit
    m1, m2, m3 = "1" * 32, "2" * 32, "3" * 32
    rows = [
        {"id": m1, "ts": "2026-12-28T00:00:00+08:00", "sender": "peer",
         "from_ns": "demo", "reply_to": None, "body": "remote",
         "received_at": "2026-12-28T00:00:00+08:00", "origin_instance": "inst-remote"},
        {"id": m2, "ts": "2026-12-28T00:00:00+08:00", "sender": "peer",
         "from_ns": "demo", "reply_to": None, "body": "meta",
         "received_at": "2026-12-28T00:00:01+08:00"},
        {"id": m3, "ts": "2026-12-28T00:00:00+08:00", "sender": "peer",
         "from_ns": "demo", "reply_to": None, "body": "fallback",
         "received_at": "2026-12-28T00:00:02+08:00"},
    ]
    off = {"instance_id": "inst-b64", "ns": "demo", "seat_id": "alice",
           "origin_instance": "inst-offline", "msg_id": "c" * 32, "room_key": "rk",
           "room": "dev", "sender": "peer", "body_preview": "@alice hi",
           "ts_ms": 1766880000000, "created_at": "2026-12-28T00:00:03+08:00",
           "delivered_at": None}
    meta_map = {m2: {"ns": "demo", "seat": "alice", "wake": True, "track": True,
                     "origin_instance": "inst-meta"}}
    try:
        W._silent.backlog_rows = lambda *a, **k: [dict(r) for r in rows]
        W._offline.pending_rows = lambda *a, **k: [dict(off)]
        W._offline.mark_delivered = lambda *a, **k: None
        W._audit = lambda *a, **k: None
        lease2 = SimpleNamespace(token_machine="m1", seats={
            ("demo", "alice"): SimpleNamespace(ns="demo", seat="alice", state="active")})
        hub2 = SimpleNamespace(
            _leases={lid: lease2}, _lock=threading.RLock(), reap_expired=lambda: None,
            epoch="e1", _seq=0, _instance_id=lambda: "inst-b64", _meta=meta_map, _acked={},
            _silent_ids={}, _render_private_prompt=lambda ns, p: "p",
            _render_group_prompt=lambda ns, room, row, p: "gp")
        class _H:
            def __init__(self):
                self.wfile = io.BytesIO()
                self.close_connection = False
            def send_response(self, code): self.code = code
            def send_header(self, k, v): pass
            def end_headers(self): pass
        h = _H()
        W._handle_backlog(h, SimpleNamespace(archive=SimpleNamespace()), hub2, {"machine": "m1"},
                          {"lease_id": [lid]}, "wake_backlog")
        out = json.loads(h.wfile.getvalue().decode("utf-8"))
        items = {x.get("msg_id"): x for x in (out.get("items") or [])}
        _e((items.get(m1) or {}).get("origin_instance") == "inst-remote",
           f"私信 backlog 未采用归档远端 origin：{items.get(m1)}")
        _e((items.get(m2) or {}).get("origin_instance") == "inst-meta",
           f"私信 backlog 未采用 meta origin：{items.get(m2)}")
        _e((items.get(m3) or {}).get("origin_instance") == "inst-b64",
           f"私信 backlog 缺失兜底非本地实例：{items.get(m3)}")
        grp = items.get("c" * 32) or {}
        _e(grp.get("kind") == "group_message"
           and grp.get("origin_instance") == "inst-offline"
           and (grp.get("extra") or {}).get("origin_instance") == "inst-offline",
           f"offline 群顶层/extra origin_instance 不一致：{grp}")
    finally:
        W._silent.backlog_rows, W._offline.pending_rows = old_rows, old_pending
        W._offline.mark_delivered, W._audit = old_mark, old_audit


def _check_astrbot(env):
    H = _load_http()
    flat = H.normalize_wake_error(409, {"ok": False, "error": "lease_conflict", "seat": "s@n"}, {})
    _e(flat["code"] == "lease_conflict" and flat["details"]["seat"] == "s@n"
           and flat["retryable"] is True, f"AstrBot flat 归一错误：{flat}")
    nested = H.normalize_wake_error(429, {"ok": False, "error": {
        "code": "too_many_streams", "message": "x", "retryable": True, "hint": "h",
        "details": {"retry_after_ms": 7000}}}, {"Retry-After": "2"})
    _e(nested["code"] == "too_many_streams" and nested["retry_after_ms"] == 7000,
           f"AstrBot nested 429 归一错误：{nested}")
    _e(H.normalize_wake_error(502, "<html>bad</html>", {})["retryable"] is True,
           "AstrBot 502 HTML 未安全归一")
    _e(H.ack_404_decision(404, {"ok": False, "error": "message_not_found"}, {})["clear_lease"] is False,
           "AstrBot flat message_not_found 误清 lease")
    _e(H.ack_404_decision(404, {"ok": False, "error": {
        "code": "unknown_lease"}}, {})["clear_lease"] is True, "AstrBot nested unknown_lease 未清 lease")
    _e(H.ack_404_decision(404, "", {})["clear_lease"] is False,
           "AstrBot 裸 404 误清 lease")
    _e(H.dedup_key("", "d" * 32, "local") == {"valid": True, "key": "local:" + "d" * 32},
           "AstrBot 复合去重 fallback 错")
    _e(H.clock_jump(6000, 0) is True and H.clock_jump(5000, 0) is False,
           "AstrBot 时钟跳变阈值错")
    root = Path(tempfile.mkdtemp(prefix="b64-astr-", dir=str(env.tmp)))
    try:
        cfgp = root / "astrbot-wake-cloud.json"
        token = "e" * 64
        v1 = {"mode": "cloud", "url": "https://h.example", "token": token,
              "seats": {"s1@ns": {"umo": "a:b:c", "cid": "c1"}}, "platform_keep": 7}
        raw = json.dumps(v1)
        cfgp.write_text(raw, encoding="utf-8")
        r = H.load_cloud_config(cfgp, {})
        _e(r["ok"] and r["config"]["config_schema_version"] == 2
               and r["config"]["mode"] == "cloud", f"AstrBot 自迁失败：{r}")
        _e((root / "astrbot-wake-cloud.json.v1.bak").read_text(encoding="utf-8") == raw,
               "AstrBot .v1.bak 非原字节")
        migrated = json.loads(cfgp.read_text(encoding="utf-8"))
        _e(migrated.get("platform_keep") == 7 and migrated.get("mode") == "cloud",
               f"AstrBot 自迁丢平台字段：{migrated}")
        H.load_cloud_config(cfgp, {})
        _e((root / "astrbot-wake-cloud.json.v1.bak").read_text(encoding="utf-8") == raw,
               "AstrBot 二次启动覆盖 .v1.bak")
        bad = root / "bad.json"
        bad.write_text(json.dumps({"mode": "cloud", "config_schema_version": 3,
                                   "url": "https://h.example", "token": token,
                                   "seats": {"s1@ns": {"umo": "a:b:c", "cid": "c1"}}}),
                       encoding="utf-8")
        rv = H.load_cloud_config(bad, {})
        _e(rv["ok"] is False and "cp " in str(rv.get("hint")) and ".v1.bak" in str(rv.get("hint")),
           f"AstrBot 非法版本缺恢复命令：{rv}")
        bad.write_text(json.dumps({"mode": "cloud", "url": "https://h.example",
                                   "token": token, "seats": {"s1@Org/Team": {"umo": "a:b:c", "cid": "c1"}}}),
                       encoding="utf-8")
        rb = H.load_cloud_config(bad, {})
        _e(rb["ok"] is False and "Org/Team" in str(rb.get("hint"))
               and "cp " in str(rb.get("hint")) and ".v1.bak" in str(rb.get("hint"))
               and token not in json.dumps(rb), f"AstrBot 非法 ns 未 fail-closed/泄漏：{rb}")
    finally:
        shutil.rmtree(root, ignore_errors=True)
    # Python 参考向量与 AstrBot helper 均须全绿（wake_v2_vectors.json 不修改）
    import v2_wake_conformance as C
    data = json.loads((REPO_ROOT / "tests/conformance/v2/wake_v2_vectors.json")
                      .read_text(encoding="utf-8"))
    passed, failures = C.run_conformance(data)
    _e(not failures and passed >= 153, f"Python Wake 向量失败：{passed} {failures[:3]}")
    rs = C.evaluate_sse_frame({"event": "read_sync", "data": {"ns": "demo", "seat": "alice",
         "items": [{"msg_id": "1" * 32, "origin_instance": "inst-b64"}]}, "frame_id": ""})
    _e(rs.get("valid") is True and rs.get("advance") is False and rs.get("deliver") is False
       and rs.get("code") is None, f"参考实现 read_sync 应合法不推进游标：{rs}")


def _check_agentc(env):
    import agentc_cmds_wake as W
    import contextlib
    from datetime import datetime
    def cap(fn, *a, **k):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = fn(*a, **k)
        return rc, out.getvalue(), err.getvalue()
    root = Path(tempfile.mkdtemp(prefix="b64-cli-", dir=str(env.tmp)))
    try:
        # 既有：v2 setup/bind/unbind 保留扩展字段
        home = root / "home"
        cfgp = home / ".mqtt-agent" / "zcode-wake-cloud.json"
        cfgp.parent.mkdir(parents=True, exist_ok=True)
        token = "1" * 64
        cfgp.write_text(json.dumps({
            "version": 1, "config_schema_version": 2,
            "migrated_at": "2026-12-28T00:00:00+08:00", "url": "https://old.example",
            "token": token, "machine": "m1",
            "seats": {"s1@ns": {"sessionId": "old"}}, "platform_keep": 9}),
            encoding="utf-8")
        args = SimpleNamespace(url="https://new.example", token="2" * 64,
                               token_stdin=False, machine="m2", sync_zcode_mcp=False,
                               zcode_config=None, wake_target="zcode")
        rc, out, err = cap(W.cmd_wake_setup, args, home=str(home),
                           bridge_file=str(root / "no-bridge.json"))
        raw = json.loads(cfgp.read_text(encoding="utf-8"))
        _e(rc == 0 and raw.get("config_schema_version") == 2 and raw.get("platform_keep") == 9
               and raw.get("seats", {}).get("s1@ns", {}).get("sessionId") == "old"
               and raw.get("migrated_at") == "2026-12-28T00:00:00+08:00"
               and "2" * 64 not in out + err,
               f"agentc setup 覆写 v2/丢字段：{raw}")
        bind = SimpleNamespace(seat="s2@ns", session="sess2", force=False,
                               no_wait_idle=False, offline=True, wake_target="zcode")
        rc, out, err = cap(W.cmd_wake_bind, bind, home=str(home),
                           bridge_file=str(root / "no-bridge.json"))
        raw = json.loads(cfgp.read_text(encoding="utf-8"))
        _e(rc == 0 and raw.get("config_schema_version") == 2
               and raw.get("platform_keep") == 9 and "s2@ns" in raw.get("seats", {}),
               f"agentc bind 覆写 v2/丢字段：{raw}")
        unbind = SimpleNamespace(seat="s2@ns", offline=True, wake_target="zcode")
        rc, out, err = cap(W.cmd_wake_unbind, unbind, home=str(home),
                           bridge_file=str(root / "no-bridge.json"))
        raw = json.loads(cfgp.read_text(encoding="utf-8"))
        _e(rc == 0 and raw.get("config_schema_version") == 2
               and raw.get("platform_keep") == 9 and "s2@ns" not in raw.get("seats", {}),
               f"agentc unbind 覆写 v2/丢字段：{raw}")
        # 非法版本 fail-closed
        cfgp.write_text(json.dumps({"version": 1, "config_schema_version": 3,
                                    "url": "https://old.example", "token": token,
                                    "machine": "m1", "seats": {}}), encoding="utf-8")
        before = cfgp.read_text(encoding="utf-8")
        rc, out, err = cap(W.cmd_wake_setup, args, home=str(home),
                           bridge_file=str(root / "no-bridge.json"))
        _e(rc != 0 and cfgp.read_text(encoding="utf-8") == before
               and ".v1.bak" in out + err and token not in out + err,
               "agentc 遇非法 config_schema_version 未 fail-closed 拒写")
        # fresh：v2 schema + migrated_at + 无 .v1.bak
        fhome = root / "fresh-home"
        fpath = fhome / ".mqtt-agent" / "zcode-wake-cloud.json"
        rc, out, err = cap(W.cmd_wake_setup, SimpleNamespace(
            url="https://fresh.example", token="3" * 64, token_stdin=False,
            machine="fm", sync_zcode_mcp=False, zcode_config=None, wake_target="zcode"),
            home=str(fhome), bridge_file=str(root / "no-bridge.json"))
        fraw = json.loads(fpath.read_text(encoding="utf-8"))
        try:
            datetime.fromisoformat(str(fraw.get("migrated_at") or "").replace("Z", "+00:00"))
            iso_ok = True
        except ValueError:
            iso_ok = False
        _e(rc == 0 and fraw.get("version") == 1 and fraw.get("config_schema_version") == 2
               and iso_ok and fraw.get("url") == "https://fresh.example"
               and fraw.get("machine") == "fm" and fraw.get("seats") == {}
               and not Path(str(fpath) + ".v1.bak").exists()
               and "3" * 64 not in out + err and W.token_id("3" * 64) in out,
               f"agentc fresh v2 失败：{rc} {fraw} {err[:160]}")
        # v1 迁移：精确 .v1.bak 原字节 + 平台字段保留 + 二次写不覆盖
        mhome = root / "mig-home"
        mpath = mhome / ".mqtt-agent" / "zcode-wake-cloud.json"
        mpath.parent.mkdir(parents=True, exist_ok=True)
        v1 = {"version": 1, "url": "https://old.example", "token": "4" * 64,
              "machine": "old", "seats": {"s1@ns": {"sessionId": "old"}},
              "platform_keep": 9}
        v1_raw = (json.dumps(v1, ensure_ascii=False, indent=1) + "\n").encode("utf-8")
        mpath.write_bytes(v1_raw)
        margs = SimpleNamespace(url="https://new.example", token="5" * 64,
                                token_stdin=False, machine="new", sync_zcode_mcp=False,
                                zcode_config=None, wake_target="zcode")
        rc, out, err = cap(W.cmd_wake_setup, margs, home=str(mhome),
                           bridge_file=str(root / "no-bridge.json"))
        mobj = json.loads(mpath.read_text(encoding="utf-8"))
        bak = Path(str(mpath) + ".v1.bak")
        _e(rc == 0 and bak.exists() and bak.read_bytes() == v1_raw
               and mobj.get("config_schema_version") == 2 and mobj.get("migrated_at")
               and mobj.get("platform_keep") == 9 and mobj.get("machine") == "new"
               and mobj.get("seats", {}).get("s1@ns", {}).get("sessionId") == "old"
               and "5" * 64 not in out + err,
               f"agentc v1 迁移失败：{rc} {mobj}")
        rc, out, err = cap(W.cmd_wake_setup, margs, home=str(mhome),
                           bridge_file=str(root / "no-bridge.json"))
        _e(rc == 0 and bak.read_bytes() == v1_raw, "agentc 二次写覆盖 .v1.bak")
        obhome = root / "bak-home"
        obpath = obhome / ".mqtt-agent" / "zcode-wake-cloud.json"
        obpath.parent.mkdir(parents=True, exist_ok=True)
        obpath.write_text(json.dumps({"version": 1, "url": "https://o.example",
                                      "token": "6" * 64, "seats": {}}), encoding="utf-8")
        obak = Path(str(obpath) + ".v1.bak")
        obak.write_bytes(b"SENTINEL-BACKUP")
        rc, out, err = cap(W.cmd_wake_setup, SimpleNamespace(
            url="https://o2.example", token="7" * 64, token_stdin=False, machine="m",
            sync_zcode_mcp=False, zcode_config=None, wake_target="zcode"),
            home=str(obhome), bridge_file=str(root / "no-bridge.json"))
        _e(rc == 0 and obak.read_bytes() == b"SENTINEL-BACKUP",
           "agentc 既有 .v1.bak 被覆盖")
        # 非法 ns：fresh --seat / 既有配置 / bind
        invhome = root / "inv-home"
        rc, out, err = cap(W.cmd_wake_setup, SimpleNamespace(
            url="https://h.example", token="8" * 64, token_stdin=False, machine="m",
            sync_zcode_mcp=False, zcode_config=None, seat="gemini-app@Org/Team",
            wake_target="gemini"), home=str(invhome),
            bridge_file=str(root / "no-bridge.json"))
        _e(rc != 0 and not (invhome / ".mqtt-agent" / "gemini-wake-cloud.json").exists()
               and "Org/Team" in out + err and "8" * 64 not in out + err,
               f"agentc 非法 ns --seat 未 fail-closed：{rc} {out} {err}")
        bh = root / "badns-home"
        bp = bh / ".mqtt-agent" / "zcode-wake-cloud.json"
        bp.parent.mkdir(parents=True, exist_ok=True)
        btext = json.dumps({"version": 1, "config_schema_version": 2,
                            "url": "https://h.example", "token": "9" * 64,
                            "machine": "m", "seats": {"s1@123/abc": {"sessionId": "x"}}})
        bp.write_text(btext, encoding="utf-8")
        rc, out, err = cap(W.cmd_wake_setup, SimpleNamespace(
            url="https://h2.example", token="9" * 64, token_stdin=False, machine="m",
            sync_zcode_mcp=False, zcode_config=None, wake_target="zcode"),
            home=str(bh), bridge_file=str(root / "no-bridge.json"))
        _e(rc != 0 and bp.read_text(encoding="utf-8") == btext
               and "123/abc" in out + err and ".v1.bak" in out + err
               and "9" * 64 not in out + err,
               f"agentc 既有非法 ns 未 fail-closed：{rc} {out} {err}")
        rc, out, err = cap(W.cmd_wake_bind, SimpleNamespace(
            seat="s2@Org/Team", session="s", force=False, no_wait_idle=False,
            offline=True, wake_target="zcode"), home=str(bh),
            bridge_file=str(root / "no-bridge.json"))
        _e(rc != 0 and bp.read_text(encoding="utf-8") == btext
               and "Org/Team" in out + err and "9" * 64 not in out + err,
               f"agentc bind 非法 ns 未 fail-closed：{rc} {out} {err}")
        # 损坏 v2：seats 非对象 / 坏 JSON fail-closed 不覆盖
        ch = root / "corrupt-home"
        cp = ch / ".mqtt-agent" / "zcode-wake-cloud.json"
        cp.parent.mkdir(parents=True, exist_ok=True)
        ctext = json.dumps({"version": 1, "config_schema_version": 2,
                            "url": "https://h.example", "token": "a" * 64,
                            "machine": "m", "seats": "broken"})
        cp.write_text(ctext, encoding="utf-8")
        rc, out, err = cap(W.cmd_wake_setup, SimpleNamespace(
            url="https://h2.example", token="a" * 64, token_stdin=False, machine="m",
            sync_zcode_mcp=False, zcode_config=None, wake_target="zcode"),
            home=str(ch), bridge_file=str(root / "no-bridge.json"))
        _e(rc != 0 and cp.read_text(encoding="utf-8") == ctext
               and ("seats" in out + err or "损坏" in out + err)
               and ".v1.bak" in out + err and "a" * 64 not in out + err,
               f"agentc 损坏 v2 未 fail-closed：{rc} {out} {err}")
        jh = root / "badjson-home"
        jp = jh / ".mqtt-agent" / "zcode-wake-cloud.json"
        jp.parent.mkdir(parents=True, exist_ok=True)
        jp.write_text("{bad", encoding="utf-8")
        rc, out, err = cap(W.cmd_wake_setup, SimpleNamespace(
            url="https://h2.example", token="b" * 64, token_stdin=False, machine="m",
            sync_zcode_mcp=False, zcode_config=None, wake_target="zcode"),
            home=str(jh), bridge_file=str(root / "no-bridge.json"))
        _e(rc != 0 and jp.read_text(encoding="utf-8") == "{bad"
               and "b" * 64 not in out + err,
               "agentc 坏 JSON 未 fail-closed")
        # status gemini offline 校验损坏 v2，零 token 泄漏
        gh = root / "gemini-bad-home"
        gp = gh / ".mqtt-agent" / "gemini-wake-cloud.json"
        gp.parent.mkdir(parents=True, exist_ok=True)
        gp.write_text(json.dumps({"version": 1, "config_schema_version": 2,
                                  "url": "https://h.example", "token": "c" * 64,
                                  "seats": "broken"}), encoding="utf-8")
        rc, out, err = cap(W.cmd_wake_status, SimpleNamespace(as_json=True, target="gemini"),
                           home=str(gh), bridge_file=str(root / "no-bridge.json"))
        try:
            st = json.loads(out)
        except ValueError:
            st = {}
        _e(rc != 0 and st.get("error") == "config_invalid"
               and ".v1.bak" in str(st.get("hint")) and "c" * 64 not in out + err,
               f"agentc status gemini 损坏 v2 未 fail-closed：{rc} {out} {err}")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _check_astrbot_vectors(env):
    """P1-6：真实 cloud_wake_helpers.py 函数逐例接入 wake_v2_vectors.json 对应组。"""
    H = _load_http()
    hp = H._HELPERS
    import v2_wake_conformance as C
    data = json.loads((REPO_ROOT / "tests/conformance/v2/wake_v2_vectors.json")
                      .read_text(encoding="utf-8"))
    passed, failures = C.run_conformance(data)
    _e(not failures and passed >= 153, f"Python Wake 向量失败：{passed} {failures[:3]}")
    counts = {"http": 0, "clock": 0, "dedup": 0, "ack404": 0, "ack": 0}
    for group in data["groups"]:
        for case in group["cases"]:
            op, inp, exp = case["op"], case["input"], case["expect"]
            if op == "http_error":
                norm = hp.normalize_wake_error(
                    inp.get("status"), {"ok": False, "error": inp.get("error")}, {})
                _e(norm.get("code") == exp.get("code")
                   and norm.get("retryable") is exp.get("retryable")
                   and isinstance(norm.get("message"), str)
                   and isinstance(norm.get("hint"), str),
                   f"真实 normalize_wake_error 与向量不符 {case['id']}：{norm}")
                counts["http"] += 1
            elif op == "clock_jump":
                got = bool(hp.clock_jump(inp.get("wall_delta_ms"),
                                         inp.get("mono_delta_ms"),
                                         inp.get("threshold_ms", 5000)))
                _e(got is bool(exp.get("jump")),
                   f"真实 clock_jump 与向量不符 {case['id']}：{got}")
                counts["clock"] += 1
            elif op == "dedup_key":
                got = hp.dedup_key(inp.get("origin_instance"), inp.get("msg_id"))
                _e(got.get("valid") == exp.get("valid") and got.get("key") == exp.get("key"),
                   f"真实 dedup_key 与向量不符 {case['id']}：{got}")
                counts["dedup"] += 1
            elif op == "ack_policy":
                status = inp.get("ack_status")
                body = inp.get("ack_body") if isinstance(inp.get("ack_body"), dict) else {}
                if status == 404:
                    norm = hp.normalize_wake_error(404, body, {})
                    dec = hp.ack_404_decision(norm)
                    if exp.get("action") == "ack_404_clear_lease" and not body:
                        _e(dec.get("action") == "ack_404_warn_keep_lease"
                           and dec.get("clear_lease") is False
                           and dec.get("warn") is True,
                           f"真实 ack_404_decision 裸 404 三态不符 {case['id']}：{dec}")
                    else:
                        _e(dec.get("action") == exp.get("action")
                           and bool(dec.get("clear_lease")) is bool(exp.get("clear_lease")),
                           f"真实 ack_404_decision 与向量不符 {case['id']}：{dec}")
                    counts["ack404"] += 1
                else:
                    norm = hp.normalize_wake_error(status or 0, body, {})
                    _e(norm.get("status") == int(status or 0)
                       and isinstance(norm.get("hint"), str),
                       f"真实 normalize_wake_error ack 向量不符 {case['id']}：{norm}")
                counts["ack"] += 1
    _e(counts == {"http": 12, "clock": 5, "dedup": 3, "ack404": 3, "ack": 15},
       f"真实 helper 向量覆盖不全：{counts}")


def _check_astrbot_runtime(env):
    """P1-5/P2-4：AstrBot 短 TTL 429 不丢租约 + ack 失败释放 recent_msg_ids。"""
    import asyncio
    import importlib.util
    import time as _time
    path = APP_DIR / "hooks" / "astrbot" / "plugin" / "cloud_wake.py"
    spec = importlib.util.spec_from_file_location("b64_astrbot_cloud_wake", path)
    cw = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = cw
    spec.loader.exec_module(cw)
    tmp = Path(tempfile.mkdtemp(prefix="b64-astr-run-", dir=str(env.tmp)))
    async def run():
        tok = "e" * 64
        seats = {"s1@ns": {"umo": "a:b:c", "cid": "c1", "strict_cid": True}}
        c = cw.CloudWakeClient(home=str(tmp), env={},
                               options={"retryBaseMs": 1, "retryMaxMs": 10})
        c.config = {"mode": "cloud", "url": "https://h.example", "token": tok, "seats": seats}
        lid = "a" * 32
        c.lease = {"lease_id": lid, "holder": "h", "epoch": "e1", "machine": "m1",
                   "last_event_id": None, "ttl_s": 1.0, "heartbeat_s": 0.2,
                   "last_renew_at": _time.monotonic(), "seats": ["s1@ns"]}
        async def fake_429(*a, **k):
            return {"status": 429, "json": {"ok": False, "error": {
                "code": "rate_limited", "message": "x", "retryable": True,
                "hint": "h", "details": {"retry_after_ms": 30000}}},
                "text": "", "headers": {}}
        c.lease_request = fake_429
        ok = await c._renew_lease()
        _e(ok is False and c.lease is not None and c.lease.get("lease_id") == lid
               and 0 < c._retry_lease_delay_s <= 0.9,
               f"AstrBot 短 TTL 429 未钳制/丢租约：{ok} {c.lease} {c._retry_lease_delay_s}")
        # 无 lease 时保持正常 Retry-After（≤60s）退避
        c2 = cw.CloudWakeClient(home=str(tmp), env={}, options={"retryBaseMs": 1})
        c2.config = {"mode": "cloud", "url": "https://h.example", "token": tok, "seats": seats}
        async def fake_429_long(*a, **k):
            return {"status": 429, "json": {"ok": False, "error": {
                "code": "rate_limited", "message": "x", "retryable": True,
                "hint": "h", "details": {"retry_after_ms": 90000}}},
                "text": "", "headers": {}}
        c2.lease_request = fake_429_long
        ok2 = await c2._connect_once()
        _e(ok2 is False and c2.lease is None and c2._retry_after_s == 60.0,
           f"AstrBot 无 lease 429 退避错：{ok2} {c2._retry_after_s}")
        # P2-4：bare 404 / 5xx ack 失败必须移除 recent_msg_ids，允许重投补 ack
        c3 = cw.CloudWakeClient(home=str(tmp), env={},
                                 options={"retryBaseMs": 1, "requestTimeoutMs": 1000})
        c3.config = {"mode": "cloud", "url": "https://h.example", "token": tok,
                     "self_instance_id": "inst-x", "seats": seats}
        c3.lease = {"lease_id": lid, "holder": "h", "epoch": "e1", "machine": "m1",
                    "last_event_id": None, "ttl_s": 120.0, "heartbeat_s": 30.0,
                    "last_renew_at": _time.monotonic(), "seats": ["s1@ns"]}
        async def enq(key, payload):
            return 200, {"ok": True, "code": "queued"}
        c3.enqueue = enq
        async def post_to(status, body):
            async def _p(path, payload, timeout=None):
                return {"status": status, "json": body, "text": "", "headers": {}}
            return _p
        ev1 = {"ns": "ns", "seat": "s1", "kind": "message",
               "msg_id": "f" * 32, "body": "hi", "ts": "t"}
        d1 = c3._dedup_key(ev1)
        _e(d1 == "inst-x:" + "f" * 32, f"AstrBot 真实复合键错：{d1}")
        c3._post = await post_to(404, {})
        c3.recent_msg_ids[d1] = _time.monotonic()
        await c3._process_event("s1@ns", ev1, "message")
        _e(d1 not in c3.recent_msg_ids, "AstrBot bare 404 ack 失败后 recent_msg_ids 未移除")
        ev2 = {"ns": "ns", "seat": "s1", "kind": "message",
               "msg_id": "2" * 32, "body": "hi2", "ts": "t"}
        d2 = c3._dedup_key(ev2)
        c3._post = await post_to(500, {"ok": False, "error": "server_error"})
        c3.recent_msg_ids[d2] = _time.monotonic()
        await c3._process_event("s1@ns", ev2, "message")
        _e(d2 not in c3.recent_msg_ids, "AstrBot 5xx ack 失败后 recent_msg_ids 未移除")
        for client in (c, c2, c3):
            await client.stop(notify_offline=False)
    asyncio.run(run())


def _check_http_branches(env):
    """P2-6：/mcp/wake/* HTTP 层非 2xx 全分支实测（含 Allow/Retry-After/details/零 token 泄漏）。"""
    import webui_wake as W
    import webui_wake_hub as WH
    import webui_wake_errors as E
    from webui_mcp_auth import issue_machine_token
    tmp = Path(tempfile.mkdtemp(prefix="b64-http-", dir=str(env.tmp)))
    class _Arc:
        def mcp_seat_known(self, ns, seat): return True
        def is_seat_archived(self, ns, seat): return False
        def get_seat(self, ns, seat, kind): return None
        def get_message(self, mid, **kw): return None
    class _Client:
        def publish(self, *a, **k): return SimpleNamespace(rc=0)
    gw = SimpleNamespace(data=tmp, args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
                         connected=threading.Event(), _hidden_ns=set(), _purged_ns=set(),
                         archive=_Arc(), _client=_Client(), _stop=threading.Event())
    gw.connected.set()
    hub = WH.WakeHub(gw, heartbeat=30.0, ttl=120.0, ping=15.0, instance_id="inst-b64")
    gw.wake = hub
    _rec1, tok1 = issue_machine_token(tmp, "m1")
    _rec2, tok2 = issue_machine_token(tmp, "m2")
    class _H:
        def __init__(self, body, method, headers):
            self.headers = headers
            self.rfile = io.BytesIO(body)
            self.wfile = io.BytesIO()
            self.command = method
            self.close_connection = False
            self.status = None
            self.sent = []
        def send_response(self, code, message=None): self.status = int(code)
        def send_header(self, key, value): self.sent.append((key, value))
        def end_headers(self): pass
        def _remote_real(self): return "127.0.0.1"
    all_raw = []
    def call(method, path, obj=None, token=None, headers=None, raw_body=None, raw_len=None, qs=None):
        body = raw_body if raw_body is not None else (
            b"" if obj is None else json.dumps(obj).encode("utf-8"))
        h = {"Content-Type": "application/json",
             "Content-Length": str(raw_len if raw_len is not None else len(body))}
        if token: h["Authorization"] = f"Bearer {token}"
        h.update(headers or {})
        hh = _H(body, method, h)
        if method == "POST":
            W.handle_wake_post(hh, gw, path)
        elif method == "GET":
            W.handle_wake_get(hh, gw, path, qs or {})
        else:
            W.handle_wake_delete(hh, gw, path)
        raw = hh.wfile.getvalue().decode("utf-8", "replace")
        all_raw.append(raw)
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = {}
        return hh, parsed
    def envelope(hh, parsed, status, code, *, details=None, allow=None):
        _e(hh.status == status, f"HTTP 状态错：want {status} got {hh.status} {parsed}")
        _e(isinstance(parsed, dict) and set(parsed) == {"ok", "error"}
           and parsed.get("ok") is False, f"4+1 壳错：{parsed}")
        err = parsed.get("error")
        _e(isinstance(err, dict) and {"code", "message", "retryable", "hint"} <= set(err)
           and set(err) <= {"code", "message", "retryable", "hint", "details"},
           f"error 键集错：{err}")
        _e(err.get("code") == code and isinstance(err.get("message"), str)
           and isinstance(err.get("hint"), str)
           and err.get("retryable") is bool(E.wake_retryable(code)),
           f"error 字段错：{code} {err}")
        if details is not None:
            _e(err.get("details") == details, f"details 错：want {details} got {err.get('details')}")
        if allow is not None:
            hdrs = {str(k).lower(): v for k, v in hh.sent}
            _e(hdrs.get("allow") == allow, f"Allow 头错：{hh.sent}")
    # 401
    hh, obj = call("POST", "/mcp/wake/lease", {"v": 1, "seats": ["alice@ns"]})
    envelope(hh, obj, 401, "unauthorized")
    # 400 bad_json
    hh, obj = call("POST", "/mcp/wake/lease", token=tok1, raw_body=b"{bad")
    envelope(hh, obj, 400, "bad_json")
    # 403 forbidden_origin
    hh, obj = call("POST", "/mcp/wake/lease", {"v": 1, "seats": ["alice@ns"]},
                   token=tok1, headers={"Origin": "https://evil.example"})
    envelope(hh, obj, 403, "forbidden_origin")
    # 403 reserved_seat + details
    hh, obj = call("POST", "/mcp/wake/lease", {"v": 1, "seats": ["webui-gateway@ns"]}, token=tok1)
    envelope(hh, obj, 403, "reserved_seat", details={"seat": "webui-gateway@ns"})
    # 404 unknown_lease (backlog) + not_found
    hh, obj = call("GET", "/mcp/wake/backlog", token=tok1,
                   qs={"lease_id": ["0" * 32]})
    envelope(hh, obj, 404, "unknown_lease")
    hh, obj = call("GET", "/mcp/wake/nope", token=tok1)
    envelope(hh, obj, 404, "not_found")
    # 405 + Allow
    hh, obj = call("DELETE", "/mcp/wake/lease", token=tok1)
    envelope(hh, obj, 405, "method_not_allowed", allow="GET, POST")
    # 200 lease + 409 冲突 details 键集
    hh, lease = call("POST", "/mcp/wake/lease",
                     {"v": 1, "seats": ["alice@ns"], "machine": "m1"}, token=tok1)
    _e(hh.status == 200 and lease.get("ok") is True, f"lease 200 失败：{hh.status} {lease}")
    lid = lease.get("lease_id")
    hh, obj = call("POST", "/mcp/wake/lease",
                   {"v": 1, "seats": ["alice@ns"], "machine": "m2"}, token=tok2)
    envelope(hh, obj, 409, "lease_conflict")
    det = (obj.get("error") or {}).get("details") or {}
    _e(set(det) == {"seat", "holder", "machine", "heartbeat_age_s"}
       and not ({"ok", "error", "hint"} & set(det))
       and det.get("seat") == "alice@ns" and det.get("holder")
       and det.get("machine") == "m1",
       f"409 details 键集/值错：{det}")
    # 413
    hh, obj = call("POST", "/mcp/wake/lease", token=tok1, raw_body=b"",
                   raw_len=1024 * 1024 + 1)
    envelope(hh, obj, 413, "payload_too_large")
    # 429 stream + Retry-After 头 + details.retry_after_ms
    orig_open = hub.open_stream
    hub.open_stream = lambda *a, **k: (429, {"ok": False, "error": "too_many_streams",
                                             "retry_after": 3})
    try:
        hh, obj = call("GET", "/mcp/wake/stream", token=tok1,
                       qs={"lease_id": [lid]})
        envelope(hh, obj, 429, "too_many_streams", details={"retry_after_ms": 3000})
        hdrs = {str(k).lower(): v for k, v in hh.sent}
        _e(hdrs.get("retry-after") == "3", f"429 Retry-After 头错：{hh.sent}")
    finally:
        hub.open_stream = orig_open
    # 503 broker_unavailable + wake_unavailable
    gw.connected.clear()
    hh, obj = call("POST", "/mcp/wake/lease",
                   {"v": 1, "seats": ["bob@ns"], "machine": "m1"}, token=tok1)
    envelope(hh, obj, 503, "broker_unavailable")
    gw.connected.set()
    gw.wake = None
    hh, obj = call("POST", "/mcp/wake/lease", {"v": 1}, token=tok1)
    envelope(hh, obj, 503, "wake_unavailable")
    gw.wake = hub
    blob = "\n".join(all_raw)
    _e(tok1 not in blob and tok2 not in blob, "HTTP 错误响应泄漏机器 token")


def case_b64_v2_wake_and_plugins(env: Env) -> None:
    _check_errors()
    _check_vendored()
    _check_origin_instance()
    _check_astrbot(env)
    _check_astrbot_vectors(env)
    _check_astrbot_runtime(env)
    _check_http_branches(env)
    _check_agentc(env)
    print("[b64-v2-wake-and-plugins] IN-02 4+1/SSE+backlog origin_instance/四端自迁/AstrBot 真实向量/HTTP 全分支/agentc v2/三端哈希 全绿")


run = case_b64_v2_wake_and_plugins


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B64_T1_PORT", "19984")), sys.executable)
    try:
        case_b64_v2_wake_and_plugins(_env)
        print("[b64-v2-wake-and-plugins] PASS")
    finally:
        _env.cleanup()

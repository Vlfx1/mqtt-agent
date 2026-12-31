"""b67-v22-mcp-and-read-sync：批67 v2.2.0 核心契约验收格（fast）。

覆盖 req v2 / spec 验收总表 V-1-1..V-4-3 与 V-5-1 关键可证伪判据：
  · 4 工具精确 21 参、已删参统一 `invalid_args`、`bus_brief.limit` 0..2000 边界、静态基线 `5859` bytes 降幅 ≥25%；
  · `bus_send` 同 space 裸 `to`/`self`/去重/防误自发非阻断提示/跨 ns broadcast/非法寻址拒绝；`bus_doctor` 联邦段自动显隐；
  · `bus_brief` 仅标读 `_trim` 后下发 items（`limit+1` 不全标 + 超 29.6k 裁剪弹出条仍绝不被误标读）、`limit=0` 不标私信、
    默认群游标 `last_seq + vec_json` 原子推进、非 default 房间不推、`bus_query` 纯只读；
  · `mcp_ack_tokens` 新库不建、存量 uv=2 库迁 v3 后 DROP 清场、`uv=3`、`_mcp_prune`/`_mcp_prune_ns` 零报错；
  · 真实入库 + 真 `WakeHub` + 真 `_serve_stream` SSE 字节流端到端 `read_sync`（三标读口、`queued`/`mirror_read` 不推、
    原始帧无 `id:`/`event_id`/`kind`、不入 `_buffers`/不推 `cursor`/不耗 `_seq`、DB `'local'` 归一命中 SSE 复合键、跨席隔离）；
  · `V-4-3` AST/正则零进程扫描 + 零 CSRF 落盘守门（含 CLI 静默同步后临时 HOME 全文件零 CSRF 实测）；
  · `V-5-1` 账本/7 轻量/权重帽/红线 4 文件/b37/b48 原身份/三端 `wake_core.mjs` 哈希/代码行数守门。
"""
from __future__ import annotations

import ast
import io
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

from matrix import db_seed as ds
from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR, HERE, REPO_ROOT

NS_A, NS_B = "nsab67", "nsbb67"
BASELINE_SCHEMA_BYTES = 5859
MAX_SCHEMA_BYTES = 4394


def _load():
    if str(APP_DIR) not in sys.path:
        sys.path.insert(0, str(APP_DIR))
    import v2_contract as vc
    import webui_mcp_tools as wmt
    return vc, wmt


class _Client:
    def __init__(self):
        self.sent = []

    def publish(self, topic, payload=None, qos=1, **kw):
        val = json.loads(payload) if isinstance(payload, (str, bytes)) else payload
        self.sent.append((str(topic), val))
        return SimpleNamespace(rc=0, wait_for_publish=lambda timeout=None: None)


def _now_iso() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _mk_gw(arc, *, instance_id="local"):
    return SimpleNamespace(
        archive=arc, _client=_Client(), connected=SimpleNamespace(is_set=lambda: True),
        args=SimpleNamespace(broker_host="127.0.0.1", broker_port=1883),
        mcp_coldstart_window=3600.0, _hidden_ns=set(), last_update="now",
        instance_id=instance_id, wake=None, hub=None, v2_limiter=None,
        _stop=threading.Event(), data=None)


def _err_code(p):
    e = (p or {}).get("error") if isinstance(p, dict) else None
    return e.get("code") if isinstance(e, dict) else None


def _leg_schema_and_bytes(vc) -> None:
    tools = vc.V2_MCP_TOOLS
    vc.validate_strict_mcp_schema(tools)
    names = [t["name"] for t in tools]
    expect(names == ["bus_send", "bus_brief", "bus_query", "bus_doctor"] and len(names) == 4,
           f"V-1-1 工具名/顺序错：{names}")
    want_props = {
        "bus_send": {"agent", "body", "to", "room", "reply_to", "reply_to_origin_instance", "wake", "track", "client_msg_id"},
        "bus_brief": {"agent", "limit"},
        "bus_query": {"agent", "scope", "msg_id", "room", "peer_ns", "include_read", "unreplied_only", "since", "limit"},
        "bus_doctor": {"agent"},
    }
    total = 0
    for t in tools:
        props = t["inputSchema"]["properties"]
        total += len(props)
        expect(set(props) == want_props[t["name"]] and t["inputSchema"]["additionalProperties"] is False,
               f"V-1-1 {t['name']} 参数集不精确：{sorted(props)}")
        expect("agent" in t["inputSchema"]["required"], f"{t['name']} agent 未 required")
    expect(total == 21, f"V-1-1 总参数须精确 21，实得 {total}")
    expect(len(vc.V2_ERROR_CATALOG) == 14 and "invalid_ack_token" in vc.V2_ERROR_CATALOG,
           "V-2-2 14 错误码目录（含 invalid_ack_token）未保留")
    q_tool = next(t for t in tools if t["name"] == "bus_query")
    expect("settle" not in json.dumps(q_tool, ensure_ascii=False), "V-1-4 bus_query 描述仍含 settle 字样")
    expect("ack_token" not in vc.V2_MCP_INSTRUCTIONS, "V2_MCP_INSTRUCTIONS 残留 ack_token 引导")
    raw_bytes = len(json.dumps(tools, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    expect(raw_bytes <= MAX_SCHEMA_BYTES
           and (BASELINE_SCHEMA_BYTES - raw_bytes) / float(BASELINE_SCHEMA_BYTES) >= 0.25,
           f"V-1-4 schema {raw_bytes}B 未较静态基线 {BASELINE_SCHEMA_BYTES}B 降幅 ≥25%（上限 {MAX_SCHEMA_BYTES}B）")


def _leg_tools_and_limits(env: Env, wmt) -> None:
    from webui_archive import Archive
    d = Path(tempfile.mkdtemp(prefix="b67-mcp-", dir=str(env.tmp)))
    arc = Archive(d / "archive.db", instance_id="local")
    try:
        for ns, sid, bc in ((NS_A, "s1", True), (NS_A, "s2", False), (NS_B, "s3", True)):
            arc.upsert_seat(ns, sid, "card", json.dumps({"name": sid}))
            arc.mcp_agent_allow(ns, sid, broadcast=bc)
        gw = _mk_gw(arc, instance_id="local")

        def call(name, args, ctx=None):
            return wmt.dispatch_cloud_tool(gw, ctx or {"machine": "m1", "auth_mode": "machine-token"}, name, args)

        deleted = (
            ("bus_brief", "ack_token", "x"), ("bus_brief", "compact", True), ("bus_brief", "include_group", True),
            ("bus_brief", "room", "ops"), ("bus_brief", "peer_ns", "*"), ("bus_brief", "private_limit", 5),
            ("bus_brief", "group_limit", 5), ("bus_send", "no_check", True), ("bus_send", "no_mark_read", True),
            ("bus_send", "no_auto_mention", True), ("bus_send", "target_ns", NS_B),
            ("bus_doctor", "include_federation", False),
        )
        base_args = {"bus_brief": {}, "bus_send": {"body": "x", "to": [f"{NS_A}/s2"]}, "bus_doctor": {}}
        for tool, key, val in deleted:
            p, e = call(tool, {"agent": f"{NS_A}/s1", **base_args[tool], key: val})
            expect(e and _err_code(p) == "invalid_args", f"V-1-1 已删参 {tool}.{key} 未拒 invalid_args：{p}")
        pq, eq = call("bus_query", {"agent": f"{NS_A}/s1", "scope": "messages", "ack_token": "t"})
        expect(eq and _err_code(pq) == "invalid_args" and "bus_brief" in (pq["error"].get("hint") or ""),
               f"V-2-2 bus_query ack_token hint 未含 bus_brief：{pq}")
        for bad_lim in (-1, 2001, True, "5"):
            p, e = call("bus_brief", {"agent": f"{NS_A}/s1", "limit": bad_lim})
            expect(e and _err_code(p) == "invalid_args", f"V-1-1 limit={bad_lim!r} 未拒：{p}")

        for i in range(22):
            arc.add_message({"id": f"{i + 100:032x}", "from": "s2", "to": "s1", "body": f"b{i}",
                             "kind": "notice", "ts": _now_iso()}, ns=NS_A, topic="t", direction="inbox")
        p_def, e_def = call("bus_brief", {"agent": f"{NS_A}/s1"})
        expect(not e_def and len(p_def["unread"].get("items") or []) == 20 and p_def["unread"]["count"] == 22,
               f"V-1-1 默认 limit=20 未生效：{p_def['unread']}")
        q_left, _ = call("bus_query", {"agent": f"{NS_A}/s1", "scope": "messages", "include_read": False})
        expect(q_left["count"] == 2, f"默认 brief 应标读 20 剩 2，实剩 {q_left['count']}")
        p_l0, e_l0 = call("bus_brief", {"agent": f"{NS_A}/s1", "limit": 0})
        expect(not e_l0 and p_l0["unread"]["count"] == 2 and not (p_l0["unread"].get("items") or []),
               f"V-1-1 limit=0 应返 count=2 且空 items 不标读：{p_l0['unread']}")
        p_l2k, e_l2k = call("bus_brief", {"agent": f"{NS_A}/s1", "limit": 2000})
        expect(not e_l2k and p_l2k["unread"]["count"] == 2 and "ack_token" not in p_l2k
               and "ack_applied" not in p_l2k, f"V-1-1 limit=2000 合法边界异常：{p_l2k}")

        # V-1-2 裸 to / self / 去重 / 跨 ns broadcast / 防误自发提示 / 负向拒绝
        p1, e1 = call("bus_send", {"agent": f"{NS_A}/s1", "to": ["s2", "self", f"{NS_B}/s3"], "body": "hi"})
        got_to = {f"{r['to']['ns']}/{r['to']['seat']}" for r in (p1.get("results") or [])}
        expect(not e1 and p1.get("ok") is True and got_to == {f"{NS_A}/s2", f"{NS_A}/s1", f"{NS_B}/s3"}
               and all(r.get("ok") for r in p1["results"]), f"V-1-2 裸 to 解析投递失败：{p1}")
        n_before = len(gw._client.sent)
        pdup, edup = call("bus_send", {"agent": f"{NS_A}/s1", "to": ["s2", f"{NS_A}/s2"], "body": "dedup"})
        expect(not edup and len(pdup["results"]) == 1 and len(gw._client.sent) == n_before + 1,
               f"V-1-2 to 归一去重未生效（应仅发 1 封）：{pdup}")
        pself, eself = call("bus_send", {"agent": f"{NS_A}/s1", "to": ["s1"], "body": "bare-self"})
        expect(not eself and pself.get("ok") is True
               and "resolved bare seat to self" in (pself.get("warnings") or ""),
               f"V-1-2 裸 to 命中本席缺非阻断提示：{pself}")
        pself_kw, eself_kw = call("bus_send", {"agent": f"{NS_A}/s1", "to": ["self"], "body": "kw-self"})
        expect(not eself_kw and "resolved bare seat to self" not in (pself_kw.get("warnings") or ""),
               f"显式 self 不应触发自发提示：{pself_kw}")
        pa, ea = call("bus_send", {"agent": "s1", "body": "x", "to": [f"{NS_A}/s2"]})
        expect(ea and _err_code(pa) == "invalid_args", f"V-1-2 裸 agent 未拒 invalid_args：{pa}")
        for bad_to in ("a@ns",):
            pt, et = call("bus_send", {"agent": f"{NS_A}/s1", "to": [bad_to], "body": "x"})
            expect(et and pt.get("ok") is not True and bool(pt["error"].get("hint") or pt["error"].get("message")),
                   f"V-1-2 非法 to={bad_to!r} 未拒或无提示：{pt}")

        # V-1-3 bus_doctor 联邦段按 _federation_enabled 自动显隐
        pd_off, ed_off = call("bus_doctor", {"agent": f"{NS_A}/s1"})
        expect(not ed_off and "federation" not in pd_off, f"V-1-3 单机 bus_doctor 不应含 federation：{pd_off}")
        import federation_config as fc
        raw_fed = {"enabled": True, "instance_id": "inst-aaaaaaaaaaaa", "peers": [
            {"instance_id": "inst-bbbbbbbbbbbb", "allowed_origins": ["inst-bbbbbbbbbbbb"],
             "bridge_principal": "bridge-b", "broker_host": "127.0.0.1", "broker_port": 1883,
             "transports": {"wss": {"online": True, "broker_host": "127.0.0.1", "broker_port": 1883}}}],
            "bridge_keys": [{"kid": "k1", "secret": "s" * 32, "origins": ["inst-aaaaaaaaaaaa", "inst-bbbbbbbbbbbb"]}],
            "bridge_username": "bridge-a", "bridge_password": "p" * 16,
            "listen_host": "127.0.0.1", "broker_host": "127.0.0.1", "broker_port": 1883, "max_hops": 4}
        fed_obj = fc.load_federation_config(raw_fed, local_instance_id="inst-aaaaaaaaaaaa")
        gw_fed = SimpleNamespace(**{**gw.__dict__, "federation_config": fed_obj})
        pd_on, ed_on = wmt.dispatch_cloud_tool(gw_fed, {}, "bus_doctor", {"agent": f"{NS_A}/s1"})
        expect(not ed_on and pd_on.get("federation", {}).get("enabled") is True,
               f"V-1-3 启用联邦 bus_doctor 应自动包含联邦段：{pd_on.get('federation')}")
    finally:
        arc.close()


def _leg_brief_trim_and_cursor(env: Env, wmt) -> None:
    from webui_archive import Archive
    d = Path(tempfile.mkdtemp(prefix="b67-trim-", dir=str(env.tmp)))
    arc = Archive(d / "archive.db", instance_id="inst-trim")
    try:
        for s in ("cu", "ct", "cg"):
            arc.upsert_seat(NS_A, s, "card", json.dumps({"name": s}))
            arc.mcp_agent_allow(NS_A, s)
        gw = _mk_gw(arc, instance_id="inst-trim")

        def call(name, args):
            return wmt.dispatch_cloud_tool(gw, {}, name, args)

        # ① limit+1 未全标 + limit=0 不标私信
        ids4 = [f"{700 + i:032x}" for i in range(4)]
        for mid_, i in zip(ids4, range(4)):
            arc.add_message({"id": mid_, "from": "s2", "to": "cu", "body": f"m{i}",
                             "kind": "notice", "ts": _now_iso()}, ns=NS_A, topic="t", direction="inbox")
        r3, e3 = call("bus_brief", {"agent": f"{NS_A}/cu", "limit": 3})
        surv3 = [it["id"] for it in (r3["unread"].get("items") or [])]
        expect(not e3 and len(surv3) == 3 and "ack_token" not in r3, f"limit=3 下发异常：{r3['unread']}")
        q_u, _ = call("bus_query", {"agent": f"{NS_A}/cu", "scope": "messages", "include_read": False})
        expect({it["id"] for it in q_u["items"]} == set(ids4) - set(surv3) and q_u["count"] == 1,
               f"V-2-1 limit=N 发生全标（第 N+1 条变已读）：{[it['id'] for it in q_u['items']]}")
        r0, _ = call("bus_brief", {"agent": f"{NS_A}/cu", "limit": 0})
        q_u2, _ = call("bus_query", {"agent": f"{NS_A}/cu", "scope": "messages", "include_read": False})
        expect(r0["unread"]["count"] == 1 and not (r0["unread"].get("items") or []) and q_u2["count"] == 1,
               "V-2-1 limit=0 误标读私信")

        # ② 超 29.6k _trim 被弹出条绝不被误标读（4×9000 甲 → 裁掉尾部，弹出条仍未读、存活条已标读）
        t_ids = [f"{800 + i:032x}" for i in range(4)]
        for mid_, i in zip(t_ids, range(4)):
            arc.add_message({"id": mid_, "from": "s2", "to": "ct", "body": "甲" * 9000,
                             "kind": "notice", "ts": _now_iso()}, ns=NS_A, topic="t", direction="inbox")
        rb, eb = call("bus_brief", {"agent": f"{NS_A}/ct", "limit": 4})
        got_b = [it["id"] for it in (rb["unread"].get("items") or [])]
        expect(not eb and 0 < len(got_b) < 4 and got_b == t_ids[:len(got_b)] and rb.get("truncated_utf16") is True,
               f"V-2-1 29.6k 裁剪未按预期弹出尾部：surv={len(got_b)} trunc={rb.get('truncated_utf16')}")
        popped = set(t_ids) - set(got_b)
        qt, _ = call("bus_query", {"agent": f"{NS_A}/ct", "scope": "messages", "include_read": False})
        expect(qt["count"] == len(popped) and {it["id"] for it in qt["items"]} == popped,
               f"V-2-1 被 _trim 弹出的未读条被误标读（静默丢信）：query={qt['count']} popped={len(popped)}")

        # ③ 默认房间群游标同锁快照推进 last_seq + vec_json，非 default 不推，bus_query 纯只读
        for k, oi in enumerate(("inst-ga", "inst-ga", "inst-gb")):
            arc.add_group_message({"id": f"{900 + k:032x}", "from": "s2", "body": f"g{k}",
                                   "ts": _now_iso(), "origin_instance": oi}, ns=NS_A, room="default")
        for k in range(2):
            arc.add_group_message({"id": f"{950 + k:032x}", "from": "s2", "body": f"op{k}",
                                   "ts": _now_iso(), "origin_instance": "inst-ga"}, ns=NS_A, room="ops")
        changes0 = arc.db.total_changes
        qg1, _ = call("bus_query", {"agent": f"{NS_A}/cg", "scope": "group", "room": "default", "limit": 10})
        qg_row0 = arc.db.execute("SELECT last_seq FROM mcp_group_cursor WHERE ns=? AND seat_id='cg' AND room='default'", (NS_A,)).fetchone()
        expect(qg1["count"] >= 3 and qg_row0 is None and arc.db.total_changes == changes0,
               f"V-2-1 bus_query 非纯只读或改变了群游标：{qg_row0} Δchanges={arc.db.total_changes - changes0}")
        rg1, eg1 = call("bus_brief", {"agent": f"{NS_A}/cg", "limit": 0})
        row1 = arc.db.execute("SELECT last_seq, vec_json FROM mcp_group_cursor WHERE ns=? AND seat_id='cg' AND room='default'", (NS_A,)).fetchone()
        max_seq = arc.db.execute("SELECT MAX(seq) FROM group_messages WHERE ns=? AND room='default'", (NS_A,)).fetchone()[0]
        expect(not eg1 and row1 is not None and int(row1[0]) == int(max_seq)
               and (rg1["group"].get("omitted") or 0) >= 3 and rg1["group"]["cursor"] == int(row1[0]),
               f"V-2-1 默认群游标未汇报即推进 last_seq：{rg1['group']} row={row1}")
        vec1 = json.loads(row1[1] or "{}")
        for oi in ("inst-ga", "inst-gb"):
            mo = arc.db.execute("SELECT MAX(origin_seq) FROM group_messages WHERE ns=? AND room='default' AND origin_instance=? AND seq<=?",
                                (NS_A, oi, max_seq)).fetchone()[0]
            expect(int(vec1.get(oi) or 0) == int(mo or 0) and int(mo or 0) >= 1,
                   f"V-2-1 群游标 vec_json 未同步推进：vec={vec1} {oi} max_origin_seq={mo}")
        rg2, _ = call("bus_brief", {"agent": f"{NS_A}/cg", "limit": 0})
        expect((rg2["group"].get("omitted") or 0) == 0 and rg2["group"]["cursor"] == int(max_seq),
               f"V-2-1 群游标推进后二次 brief 红点未归零：{rg2['group']}")
        ops_row = arc.db.execute("SELECT last_seq FROM mcp_group_cursor WHERE ns=? AND seat_id='cg' AND room='ops'", (NS_A,)).fetchone()
        expect(ops_row is None or int(ops_row[0]) == 0, "非 default 房间游标被 bus_brief 推进")
    finally:
        arc.close()


def _leg_storage_prune(env: Env, wmt) -> None:
    from webui_archive import Archive, CURRENT_SCHEMA_VERSION
    d = Path(tempfile.mkdtemp(prefix="b67-prune-", dir=str(env.tmp)))
    fa = Archive(d / "fresh.db")
    try:
        tabs = {r[0] for r in fa.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        expect(CURRENT_SCHEMA_VERSION == 3 and fa.db.execute("PRAGMA user_version").fetchone()[0] == 3
               and "mcp_ack_tokens" not in tabs, f"V-2-2 新建库不应含 mcp_ack_tokens 或 uv!=3")
        fa._mcp_prune("2000-01-01T00:00:00+08:00")
        fa._mcp_prune_ns(NS_A)
        expect(not hasattr(fa, "mcp_issue_ack_token") and not hasattr(fa, "mcp_apply_ack_token"),
               "archive 仍残留 mcp_issue/apply_ack_token 方法")
        fa.upsert_seat(NS_A, "pu", "card", '{"name":"pu"}'); fa.mcp_agent_allow(NS_A, "pu")
        gw = _mk_gw(fa, instance_id="local")
        pd, ed = wmt.dispatch_cloud_tool(gw, {}, "bus_doctor", {"agent": f"{NS_A}/pu"})
        expect(not ed and pd.get("ok") is True, f"V-2-2 新库 bus_doctor 异常：{pd}")
    finally:
        fa.close()

    # 存量 uv=2 库含 mcp_ack_tokens：重开触发 v2→v3 迁移，表 DROP、行不残留、.pre-v3.bak 生成
    old_p = d / "legacy.db"; old_a = Archive(old_p); old_a.close()
    con2 = sqlite3.connect(str(old_p))
    con2.execute("DROP TABLE IF EXISTS spaces"); con2.execute("DROP TABLE IF EXISTS agents")
    con2.execute("CREATE TABLE mcp_ack_tokens (token_hash TEXT PRIMARY KEY, ns TEXT NOT NULL, seat_id TEXT NOT NULL, private_ids TEXT NOT NULL, group_cursors TEXT NOT NULL, expires_at TEXT NOT NULL, created_at TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 2)")
    ds.raw_sql(con2, "INSERT INTO mcp_ack_tokens VALUES ('keep-1', 'ns1', 's', '[]', '{}', '2000-01-01T00:00:00+08:00', '2020-01-01T00:00:00+08:00', 2)",
               reason="legacy-ack-seed")
    con2.execute("PRAGMA user_version = 2"); con2.commit(); con2.close()
    reop = Archive(old_p)
    try:
        reop._mcp_prune("2000-01-01T00:00:00+08:00")
        reop._mcp_prune_ns("ns1")
        rtabs = {r[0] for r in reop.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        expect("mcp_ack_tokens" not in rtabs and reop.db.execute("PRAGMA user_version").fetchone()[0] == 3
               and old_p.with_name(old_p.name + ".pre-v3.bak").is_file(),
               f"V-2-2 存量 uv=2 库迁移后 mcp_ack_tokens 未 DROP/uv!=3/缺 .pre-v3.bak：{sorted(rtabs)}")
    finally:
        reop.close()


def _sse_blocks(raw: str) -> list[tuple[str, dict | None, str]]:
    out = []
    for blk in raw.split("\n\n"):
        lines = [l for l in blk.split("\n") if l]
        evs = [l for l in lines if l.startswith("event:")]
        if not evs:
            continue
        ev = evs[0][6:].strip()
        dls = [(l[5:][1:] if l[5:].startswith(" ") else l[5:]) for l in lines if l.startswith("data:")]
        try:
            d = json.loads("\n".join(dls)) if dls else None
        except ValueError:
            d = None
        out.append((ev, d if isinstance(d, dict) else None, blk))
    return out


class _FrameWriter:
    def __init__(self):
        self.buf = bytearray()
        self.lock = threading.Lock()

    def write(self, b):
        with self.lock:
            self.buf.extend(b)
        return len(b)

    def flush(self):
        return None

    def text(self) -> str:
        with self.lock:
            return bytes(self.buf).decode("utf-8", errors="replace")


class _SHandler:
    def __init__(self, body=b"", method="POST", token=""):
        raw = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
        self.headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json",
                        "Content-Length": str(len(raw))}
        self.rfile = io.BytesIO(raw)
        self.wfile = io.BytesIO()
        self.command = method
        self.close_connection = False
        self.status = 0

    def send_response(self, code, message=None):
        self.status = int(code)

    def send_header(self, key, value):
        pass

    def end_headers(self):
        pass

    def _remote_real(self):
        return "127.0.0.1"


def _wait(cond, label: str, timeout: float = 4.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        v = cond()
        if v:
            return v
        time.sleep(0.02)
    raise AssertionError(f"等待超时：{label}")


def _leg_read_sync_e2e(env: Env, wmt) -> None:
    import webui_wake as W
    import webui_wake_hub as WH
    from webui_archive import Archive
    from webui_mcp_auth import issue_machine_token

    d = Path(tempfile.mkdtemp(prefix="b67-e2e-", dir=str(env.tmp)))
    arc = Archive(d / "archive.db", instance_id="local")  # DB origin_instance 列故意存 'local'
    for seat in ("alice", "bob"):
        arc.upsert_seat(NS_A, seat, "card", json.dumps({"name": seat}))
        arc.mcp_agent_allow(NS_A, seat)
    _rec, tok = issue_machine_token(d, "m-b67")
    gw = _mk_gw(arc, instance_id="inst-b67local")
    gw.data = d
    hub = WH.WakeHub(gw, heartbeat=10.0, ttl=120.0, ping=0.2, instance_id="inst-b67local")
    gw.wake = hub

    def post(path, obj):
        h = _SHandler(obj, "POST", tok)
        W.handle_wake_post(h, gw, path)
        return h.status, json.loads(h.wfile.getvalue().decode("utf-8") or "{}")

    def deliver(seat, mid_, body, *, wake_flag=True):
        arc.add_message({"id": mid_, "from": "bob", "from_ns": NS_A, "to": seat, "body": body,
                         "kind": "notice", "ts": _now_iso()}, ns=NS_A, topic="t", direction="inbox")
        hub.on_inbox_message(NS_A, seat, {
            "id": mid_, "ts": _now_iso(), "from": "bob", "from_ns": NS_A, "to": seat,
            "body": body, "wake": wake_flag}, None, True)

    def rs_frames(w):
        return [(raw, d) for ev, d, raw in _sse_blocks(w.text()) if ev == "read_sync" and d is not None]

    def _quiet_barrier(*pairs):
        bases = [(w, w.text().count(": ping")) for _s, w in pairs]
        _wait(lambda: all(w.text().count(": ping") > b for w, b in bases),
              "SSE ping 静默屏障", timeout=3.0)

    socks, threads = [], []

    def open_sse(lid):
        machine = hub._leases[lid].token_machine
        code, opened = hub.open_stream(lid, machine, "")
        expect(code == 0, f"open_stream 失败：{code} {opened}")
        stream = opened["stream"]
        sw = _FrameWriter()
        s1, s2 = socket.socketpair()
        socks.extend([s1, s2])

        class _SH(_SHandler):
            def __init__(self):
                super().__init__(b"", "GET", tok)
                self.wfile = sw
                self.connection = s1

        h = _SH()
        done = threading.Event()

        def _run():
            try:
                W._serve_stream(h, hub, opened)
            finally:
                done.set()

        t = threading.Thread(target=_run, daemon=True)
        t.start()
        threads.append((t, done))
        _wait(lambda: "event: ready" in sw.text(), f"lease {lid[:6]} ready 帧")
        return stream, sw

    try:
        arc.mcp_agent_allow(NS_A, "alice"); arc.mcp_agent_allow(NS_A, "bob")
        st1, o1 = post("/mcp/wake/lease", {"v": 1, "seats": [f"alice@{NS_A}"], "machine": "m-b67"})
        st2, o2 = post("/mcp/wake/lease", {"v": 1, "seats": [f"bob@{NS_A}"], "machine": "m-b67"})
        expect(st1 == 200 and st2 == 200 and o1.get("ok") and o2.get("ok"), f"租约失败：{st1} {st2} {o1} {o2}")
        lid_a = o1["lease_id"]
        stream_a, wa = open_sse(lid_a)
        stream_b, wb = open_sse(o2["lease_id"])

        # ① bus_brief 自动标读 → read_sync（DB 'local' 归一命中 SSE message 复合键、无 id:/event_id/kind、不入缓冲不推游标不耗 _seq、不扰他席）
        m1, m2 = "1" * 31 + "a", "2" * 31 + "b"
        deliver("alice", m1, "实时一"); deliver("alice", m2, "实时二")
        _wait(lambda: m1 in wa.text() and m2 in wa.text(), "SSE message 实时帧到达")
        _wait(lambda: stream_a.cursor == hub._seq, "SSE 消息消费追平游标")
        seq_b, cur_b = hub._seq, stream_a.cursor
        pb, eb = wmt.dispatch_cloud_tool(gw, {}, "bus_brief", {"agent": f"{NS_A}/alice", "limit": 10})
        expect(not eb and pb["unread"]["count"] == 2 and "ack_token" not in pb, f"brief 下发失败：{pb}")

        def _has_brief_rs():
            fr = rs_frames(wa)
            mids = {it["msg_id"] for _r, p in fr for it in p["items"]}
            return {m1, m2} <= mids

        _wait(_has_brief_rs, "bus_brief 自动标读推送 read_sync")
        sse_keys = {f"{m['origin_instance']}:{m['msg_id']}" for ev, m, _r in _sse_blocks(wa.text())
                    if ev == "message" and m}
        matched = [(raw, p) for raw, p in rs_frames(wa) if {it["msg_id"] for it in p["items"]} & {m1, m2}]
        for raw, p in matched:
            expect("id:" not in raw and all(not l.startswith("id:") for l in raw.splitlines()),
                   f"read_sync 原始块含 id: 行：{raw!r}")
            expect(set(p) == {"ns", "seat", "items"} and p["ns"] == NS_A and p["seat"] == "alice"
                   and all(set(it) == {"msg_id", "origin_instance"} for it in p["items"]),
                   f"read_sync 载荷键集违规（须仅 ns/seat/items 且 item 仅 msg_id/origin_instance）：{p}")
            for it in p["items"]:
                expect("event_id" not in it and "kind" not in it
                       and f"{it['origin_instance']}:{it['msg_id']}" in sse_keys,
                       f"read_sync item 未命中 SSE 复合键或含违禁键：{it} vs {sse_keys}")
        all_rs_items = {it["msg_id"]: it for _r, p in matched for it in p["items"]}
        expect(all(all_rs_items[m]["origin_instance"] == "inst-b67local" for m in (m1, m2)),
               f"DB 'local' origin_instance 未按 SSE 同式归一为 inst-b67local：{all_rs_items}")
        expect(arc.db.execute("SELECT COUNT(*) FROM mcp_read WHERE msg_id IN (?,?)", (m1, m2)).fetchone()[0] == 2,
               "bus_brief 后 DB mcp_read 未落已读行")
        _quiet_barrier((stream_a, wa), (stream_b, wb))
        expect(hub._seq == seq_b and stream_a.cursor == cur_b
               and all(r[1] != "read_sync" for buf in hub._buffers.values() for r in buf),
               f"read_sync 污染游标/_seq/_buffers：seq {seq_b}->{hub._seq} cur {cur_b}->{stream_a.cursor}")
        expect(not rs_frames(wb), f"read_sync 误推到他席 bob 的 SSE 流：{rs_frames(wb)}")

        # ② bus_send(reply_to) 私信标读推 read_sync；群 reply_to 不标读不推
        m_r = "3" * 32
        deliver("alice", m_r, "待回复私信")
        _wait(lambda: m_r in wa.text(), "reply 目标 SSE 到达")
        n_rs0 = len(rs_frames(wa))
        pr, er = wmt.dispatch_cloud_tool(gw, {}, "bus_send",
                                         {"agent": f"{NS_A}/alice", "reply_to": m_r, "body": "回复"})
        expect(not er and pr.get("marked_read") is True and "no_mark_read" not in pr, f"reply_to 私信标读异常：{pr}")
        _wait(lambda: any(m_r in {it["msg_id"] for it in p["items"]} for _r, p in rs_frames(wa)[n_rs0:]),
              "reply_to 私信标读未推 read_sync")
        gm = "4" * 32
        arc.add_group_message({"id": gm, "from": "bob", "body": "群消息", "ts": _now_iso()}, ns=NS_A, room="default")
        arc.db.commit()
        n_rs1 = len(rs_frames(wa))
        gr, egr = wmt.dispatch_cloud_tool(gw, {}, "bus_send",
                                          {"agent": f"{NS_A}/alice", "reply_to": gm, "room": "default", "body": "群回"})
        expect(not egr and gr.get("marked_read") is False and gr.get("ok") is True, f"群 reply 不应标读：{gr}")
        _quiet_barrier((stream_a, wa))
        expect(len(rs_frames(wa)) == n_rs1, "群 reply 误触发 read_sync")

        # ③ wake ack queued 不推不标；direct 批标读含 earlier(queued 水位) + bundled + 主消息全部推出
        s1, q1, md = "5" * 32, "6" * 32, "7" * 32
        deliver("alice", s1, "静默捎带一", wake_flag=False)
        deliver("alice", md, "主消息 DIRECT")
        _wait(lambda: md in wa.text(), "direct 主消息 SSE 到达")
        deliver("alice", q1, "更早 QUEUED")
        _wait(lambda: q1 in wa.text(), "queued 消息 SSE 到达")
        n_rs_q = len(rs_frames(wa))
        sq, esq = post("/mcp/wake/ack", {"v": 1, "lease_id": lid_a, "seat": f"alice@{NS_A}",
                                         "msg_id": q1, "kind": "message", "delivery": "queued"})
        expect(esq.get("ok") is True and sq == 200 and arc.db.execute(
            "SELECT 1 FROM mcp_read WHERE msg_id=?", (q1,)).fetchone() is None, f"queued ack 误标读：{sq} {esq}")
        _quiet_barrier((stream_a, wa))
        expect(len(rs_frames(wa)) == n_rs_q, "queued ack 误推 read_sync")
        sd, _esd = post("/mcp/wake/ack", {"v": 1, "lease_id": lid_a, "seat": f"alice@{NS_A}",
                                          "msg_id": md, "kind": "message", "delivery": "direct"})
        expect(sd == 200, f"direct ack HTTP 失败：{sd} {_esd}")

        _wait(lambda: {md, q1} <= {it["msg_id"] for _r, p in rs_frames(wa)[n_rs_q:] for it in p["items"]},
              "direct ack 未推出主消息与 earlier queued 已读项")
        direct_mids = {it["msg_id"] for _r, p in rs_frames(wa)[n_rs_q:] for it in p["items"]}
        read_rows = {r[0] for r in arc.db.execute("SELECT msg_id FROM mcp_read WHERE msg_id IN (?,?,?)", (md, q1, s1))}
        expect({md, q1, s1} <= read_rows and read_rows <= direct_mids,
               f"direct 批标读集合与 read_sync items 不一致：db={read_rows} pushed={direct_mids}")

        # ④ WebUI mirror_read 不推 read_sync
        from webui_pool import HUMAN_ID
        hm = "8" * 32
        arc.add_message({"id": hm, "from": "bob", "to": HUMAN_ID, "body": "镜像信", "kind": "notice",
                         "ts": _now_iso()}, ns=NS_A, topic="t", direction="inbox")
        arc.db.commit()
        n_rs_m = len(rs_frames(wa))
        arc.mark_mirror_read(NS_A)
        _quiet_barrier((stream_a, wa))
        expect(len(rs_frames(wa)) == n_rs_m, "mirror_read 误推 read_sync")
    finally:
        gw._stop.set()
        for t, done in threads:
            t.join(timeout=3.0)
            done.set()
        for s in socks:
            try:
                s.close()
            except OSError:
                pass
        arc.close()


def _iter_js_calls(src: str, names: tuple[str, ...]):
    rx = re.compile(r"\b(?:" + "|".join(names) + r")\s*\(")
    for m in rx.finditer(src):
        start = m.end()
        depth, j, quote, esc = 1, start, "", False
        while j < len(src) and depth:
            ch = src[j]
            if quote:
                if esc:
                    esc = False
                elif ch == "\\":
                    esc = True
                elif ch == quote:
                    quote = ""
            else:
                if ch in ("'", '"', "`"):
                    quote = ch
                elif ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
            j += 1
        yield src[m.start():j]


def _leg_v43_v51_guards(env: Env, wmt) -> None:
    # ① V-4-3 零进程扫描/未文档化端口探测 + 零 CSRF 写盘 AST/JS 调用参数扫描
    rel_py = ("code/agentc_cmds_wake.py", "code/agentc_cmds_bus.py",
              "code/webui_wake_read_sync.py", "code/webui_wake_silent.py")
    rel_js = ("code/hooks/antigravity/plugin/hooks/hook-handler.mjs",
              "code/hooks/antigravity/plugin/lib/cloud_sse.mjs",
              "code/hooks/antigravity/plugin/lib/mcp_proxy.mjs",
              "code/hooks/antigravity/plugin/lib/idle_gate.mjs",
              "code/hooks/zcode/plugin/lib/idle_gate.js",
              "code/hooks/zcode/plugin/lib/cloud_sse.js",
              "code/hooks/zcode/plugin/lib/deliver.js")
    scan_rx = re.compile(r"\bwmic\b|\btasklist\b|Get-CimInstance|Get-Process|Get-WmiObject|\blsof\s+-|/proc/\d+/")
    cache_name_rx = re.compile(r"antigravity-wake-creds|wake-creds\.json|csrf-cache|csrf_cache\.json", re.I)
    write_attrs = {"write_text", "write_bytes", "write", "writelines", "append", "appendFile"}
    for rel in rel_py + rel_js:
        p = REPO_ROOT / rel
        expect(p.is_file(), f"V-4-3 受检文件缺失：{rel}")
        src = p.read_text(encoding="utf-8")
        m_sc = scan_rx.search(src)
        expect(m_sc is None, f"V-4-3 {rel} 命中进程扫描/未文档化探测特征：{m_sc.group(0) if m_sc else ''}")
        expect(not cache_name_rx.search(src), f"V-4-3 {rel} 出现 CSRF 落盘缓存文件名")
        if rel.endswith(".py"):
            for node in ast.walk(ast.parse(src)):
                if isinstance(node, ast.Call):
                    fn = node.func
                    nm = fn.attr if isinstance(fn, ast.Attribute) else (fn.id if isinstance(fn, ast.Name) else "")
                    if nm in write_attrs or (isinstance(fn, ast.Attribute) and fn.attr == "open"):
                        dump = ast.dump(node)
                        expect("csrfToken" not in dump and "csrf_token" not in dump,
                               f"V-4-3 {rel}:{getattr(node, 'lineno', 0)} 写文件调用参数含 CSRF 变量")
        else:
            for call_src in _iter_js_calls(src, ("writeFileSync", "writeFile", "appendFileSync", "appendFile", "createWriteStream")):
                expect("csrfToken" not in call_src and "csrf_token" not in call_src,
                       f"V-4-3 {rel} fs 写盘调用参数含 CSRF 明文变量：{call_src[:120]}")
    # hook stamp 函数块零明文凭据（仅存 pid/fp/at 指纹）
    hh = (REPO_ROOT / "code/hooks/antigravity/plugin/hooks/hook-handler.mjs").read_text(encoding="utf-8")
    i0 = hh.index("function writeCredentialStamp(")
    fn_seg = hh[i0:i0 + 500].split("\n}", 1)[0]
    expect("csrfToken" not in fn_seg and "csrf" not in fn_seg.lower().replace("credentials", ""),
           f"hook stamp 写入块含明文 CSRF：{fn_seg[:200]}")

    # ② 运行时实测：CLI 本地静默同步真实发生后，临时 HOME 所有落盘文件零 CSRF 字节
    import http.server
    csrf_val = "b67-csrf-never-on-disk-7f6e5d4c3b2a"
    bridge_hits, mcp_hits = [], []

    class _BH(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, obj):
            raw = json.dumps(obj).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            self._send({"ok": True})

        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}")
            bridge_hits.append((self.path, body))
            self._send({"ok": True, "credentialsReady": True})

    class _MH(_BH):
        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            self.rfile.read(n)
            mcp_hits.append(1)
            self._send({"jsonrpc": "2.0", "id": 1, "result": {
                "structuredContent": {"ok": True}, "content": [{"type": "text", "text": '{"ok":true}'}], "isError": False}})

    bsrv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _BH)
    msrv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MH)
    for s in (bsrv, msrv):
        threading.Thread(target=s.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
    home = Path(tempfile.mkdtemp(prefix="b67-nocsrf-home-", dir=str(env.tmp)))
    try:
        dot = home / ".mqtt-agent"
        dot.mkdir(parents=True, exist_ok=True)
        bjson = {"port": bsrv.server_port, "token": "b" * 32, "pid": os.getpid()}
        (dot / "antigravity-wake-bridge.json").write_text(json.dumps(bjson), encoding="utf-8")
        (dot / "zcode-wake-bridge.json").write_text(json.dumps(bjson), encoding="utf-8")
        (dot / "zcode-wake-cloud.json").write_text(json.dumps({
            "version": 1, "url": f"http://127.0.0.1:{msrv.server_port}", "token": "c" * 64,
            "seats": {"alice@nsab67": {"sessionId": "s1"}}}), encoding="utf-8")
        e = {k: v for k, v in os.environ.items() if not k.startswith("ANTIGRAVITY_")}
        e.update({"HOME": str(home), "USERPROFILE": str(home), "PYTHONIOENCODING": "utf-8",
                  "PYTHONDONTWRITEBYTECODE": "1", "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:65520",
                  "ANTIGRAVITY_CSRF_TOKEN": csrf_val})
        r = subprocess.run([sys.executable, "-B", str(APP_DIR / "agentc.py"), "bus", "brief",
                            "--agent", f"{NS_A}/alice", "--json"],
                           capture_output=True, text=True, encoding="utf-8", cwd=str(HERE), env=e, timeout=15)
        expect(r.returncode == 0 and bridge_hits and mcp_hits,
               f"CLI 本地静默同步前置未真实发生（无法证零落盘）：rc={r.returncode} hits={len(bridge_hits)} {r.stderr[-200:]}")
        for fp in home.rglob("*"):
            if fp.is_file():
                expect(csrf_val.encode() not in fp.read_bytes(),
                       f"V-4-3 CSRF 落盘泄露到文件 {fp.relative_to(home)}")
        expect(csrf_val not in r.stdout and csrf_val not in r.stderr, "CLI 输出泄露明文 CSRF")
    finally:
        for s in (bsrv, msrv):
            s.shutdown(); s.server_close()

    # ③ V-5-1 账本/轻量 7/权重帽/原格身份/红线 4 文件/三端 SHA/行数守门
    from matrix import tiers
    lw_want = {"b13-space-render-runtime-probe", "b14-events-summary", "b15-delivered-state",
               "b16-delivered-乙案", "b21-export-normalize", "b37-astrbot-plugin", "b37-mcp-brief-slim"}
    expect(tiers.LIGHTWEIGHT_MUTATION_CASES == lw_want and len(tiers.LIGHTWEIGHT_MUTATION_CASES) == 7,
           f"LIGHTWEIGHT_MUTATION_CASES != 7 原集合：{sorted(tiers.LIGHTWEIGHT_MUTATION_CASES)}")
    expect(tiers.FAST_WEIGHT_CAP <= 1750.0, f"FAST_WEIGHT_CAP 超上限：{tiers.FAST_WEIGHT_CAP}")
    expect("b37-mcp-brief-slim" not in tiers.FULL_ONLY_CASES
           and "b48-mcp-json-slim" in tiers.REQUIRED_FAST_CASES
           and "b48-mcp-json-slim" not in tiers.FULL_ONLY_CASES,
           "b37 / b48 原 fast / REQUIRED_FAST 身份被破坏")
    from matrix.registry import CASES
    from matrix.tiers import FULL_ONLY_CASES
    full_only_want = frozenset({
        "b11-unregister-ns-prefix", "b15-addr-free", "b15-delivered-state",
        "b19-single-present", "b26-group-proto-and-cli", "b27-hooks-and-junction",
        "b31-env-profile", "b31-wss-broker", "b31-wss-client", "b33-msg-symmetry",
        "b39-mcp-enroll-api", "b40-mcp-lifecycle", "b40-space-seat-lifecycle",
        "b60-unit-tests", "b63-v2-federation-e2e", "b7-toml-section-rc2",
        "b8-card-delete-seats", "b9-presence-isolation", "b9-route-split",
        "batch6-mobile-drawer", "envelope-kind-derive", "pair-merge-window-acks",
        "pair-reply-auto-ack", "pair-reply-content-reply", "pair-send-content-reply",
        "pair-send-no-receipt", "s-g-env-subprocess", "webui-humanuser-timeout",
        "webui-read-idempotent-readonly", "webui-replyto-full-id",
    })
    case_names = [c for c, _ in CASES]
    expect(len(CASES) >= 192 and FULL_ONLY_CASES == full_only_want
           and "b67-v22-mcp-and-read-sync" in case_names and "b67-v22-mcp-and-read-sync" not in FULL_ONLY_CASES,
           f"矩阵账本应为 CASES>=192 / FULL_ONLY=30 精确集合（b67 挂 fast）：CASES={len(CASES)} "
           f"FULL={len(FULL_ONLY_CASES)} diff={sorted(set(FULL_ONLY_CASES) ^ full_only_want)}")
    for rel, lim in (("code/webui_wake_hub.py", 800), ("code/webui_mcp_tools.py", 750),
                     ("code/webui_mcp_archive.py", 800), ("code/agentc_cmds_wake.py", 800),
                     ("tests/matrix/cases/core/b67_v22_mcp_and_read_sync.py", 800)):
        n = len((REPO_ROOT / rel).read_bytes().splitlines())
        expect(n <= lim, f"行数超限 {rel}：{n} > {lim}")
    import hashlib
    hashes = []
    for p in ("zcode", "antigravity", "gemini"):
        raw = (APP_DIR / "hooks" / p / "plugin" / "lib" / "wake_core.mjs").read_bytes().replace(b"\r\n", b"\n")
        hashes.append(hashlib.sha256(raw).hexdigest())
    expect(len(set(hashes)) == 1, f"三端 wake_core.mjs LF-SHA256 不一致：{hashes}")
    if (REPO_ROOT / ".git").exists():
        git_env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
        r = subprocess.run(["git", "diff", "--quiet", "4afa95f", "--", "AGENTS.md",
                            "deploy/updater.py", "deploy/host/update.sh", "code/webui/css/group.css"],
                           cwd=str(REPO_ROOT), env=git_env, capture_output=True, timeout=20)
        expect(r.returncode == 0, f"V-5-1 红线 4 文件相对基线 4afa95f 发生改动：rc={r.returncode}")


def case_b67_v22_mcp_and_read_sync(env: Env) -> None:
    vc, wmt = _load()
    _leg_schema_and_bytes(vc)
    orig_br = wmt._broker_ok
    wmt._broker_ok = lambda _g: True
    try:
        _leg_tools_and_limits(env, wmt)
        _leg_brief_trim_and_cursor(env, wmt)
        _leg_storage_prune(env, wmt)
        _leg_read_sync_e2e(env, wmt)
        _leg_v43_v51_guards(env, wmt)
    finally:
        wmt._broker_ok = orig_br
    print("[b67-v22-mcp-and-read-sync] 21参/schema-25%/裸to/自动标读防丢信/游标vec/uv3迁移/read_sync端到端/零CSRF落盘/账本守门 全绿")


run = case_b67_v22_mcp_and_read_sync

"""批 68 T3 · `webui_name_map` / schema v3 迁移边界 / `agentc bus` 与 `bus doctor` 高频单元测试（纯 stdlib unittest）。

凭据纪律：token 仅经 `--token-stdin`（io.StringIO）或内存 `mock` 注入，不进 argv/日志断言明文外泄；
所有临时目录自动清理；不触网络（`post_mcp` 全部打桩捕获）。
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
CODE = ROOT / "code"
for _p in (str(CODE), str(ROOT / "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from matrix import db_seed as ds  # noqa: E402

INST = "inst-b68unit01"


def _make_v2_db(path: Path, *, with_ack_table: bool = True) -> None:
    """以 L3 裸 sqlite3 建真实 uv=2 的 v2 库（含脏事件/异常席位候选由调用方追加）。"""
    ds.legacy_archive_fixture(path, version=2, with_ack_tokens=with_ack_table,
                              include_indexes=False)
    if with_ack_table:
        ds.raw_sql(
            path,
            "INSERT INTO mcp_ack_tokens VALUES ('th-b68', 'DailyWork', 'ds-v4.1flash', "
            "'[]', '{}', '2999-01-01T00:00:00+08:00', '2026-01-01T00:00:00+08:00')",
            reason="legacy-ack-seed")


def _uv(path: Path) -> int:
    con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        return int(con.execute("PRAGMA user_version").fetchone()[0])
    finally:
        con.close()


def _tables(path: Path) -> set[str]:
    con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        con.close()


class NameMapPureTests(unittest.TestCase):
    def test_name_regex_truth_table(self):
        import webui_name_map as nm
        ok_names = ["a", "Z", "中文", "RevSSH", "a-1", "a_b", "中文-1_2", "9号席", "a" * 64, "研" * 64]
        bad_names = ["", "-a", "_a", "a/b", "a@b", "a:b", "a.b", "a b", " a", "a ",
                     "a%", "a$b", "a+b", "a#b", "a\nb", "ß", "café", "a" * 65, "研" * 65, "名.字"]
        for s in ok_names:
            self.assertIsNotNone(nm.NAME_RE.fullmatch(s), f"应合法却被拒：{s!r}")
        for s in bad_names:
            self.assertIsNone(nm.NAME_RE.fullmatch(s), f"非法名却被放行：{s!r}")

    def test_normalize_and_reserved_sets(self):
        import webui_name_map as nm
        self.assertEqual(nm.normalize_name_ci("RevSSH"), "revssh")
        self.assertEqual(nm.normalize_name_ci("REVSSH"), "revssh")
        self.assertEqual(nm.normalize_name_ci("中文Seat"), "中文seat")
        self.assertEqual(nm.normalize_name_ci(nm.normalize_name_ci("ReV")), "rev")
        self.assertEqual(set(nm.RESERVED_SPACE_NAMES), {"public"})
        self.assertEqual(
            set(nm.RESERVED_SEAT_NAMES),
            {"webui-gateway", "human-user", "humanuser", "all", "self"})

    def test_build_renamed_payload_exact_keys(self):
        from webui_wake_renamed import build_renamed_payload
        p1 = build_renamed_payload("sp_0123abcd", "新空间名")
        self.assertEqual(set(p1), {"space_id", "space_name"})
        self.assertEqual(p1["space_id"], "sp_0123abcd")
        self.assertEqual(p1["space_name"], "新空间名")
        self.assertNotIn("event_id", p1)
        self.assertNotIn("kind", p1)
        p2 = build_renamed_payload("sp_0123abcd", "新空间名", seat_id="ag_11223344", seat_name="新Seat名")
        self.assertEqual(set(p2), {"space_id", "space_name", "seat_id", "seat_name"})
        self.assertEqual(p2["seat_id"], "ag_11223344")
        self.assertEqual(p2["seat_name"], "新Seat名")
        self.assertNotIn("event_id", p2)
        self.assertNotIn("kind", p2)


class SchemaV3MigrationUnitTests(unittest.TestCase):
    def test_pre_v3_snapshot_uv2_only_and_rollback_retry_idempotent(self):
        from webui_archive import Archive
        from webui_archive_migrate_v3 import create_pre_v3_snapshot
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db = root / "archive.db"
            _make_v2_db(db)
            # 脏数据：含 '.' 与大写席位、NULL/空/'None'/逗号异常行、local 实例行
            con = sqlite3.connect(str(db))
            ts = "2026-12-01T00:00:00+08:00"
            ds.seed_seat(con, "DailyWork", "ds-v4.1flash", kind="card",
                         payload='{"name":"其他名字"}', ts=ts, instance_id="local")
            ds.seed_seat(con, "OralExam", "OralExam", kind="card",
                         payload='{"name":"x"}', ts=ts, instance_id="local")
            for ns_v, sid_v in (("", "s_empty_ns"), ("n1", ""),
                                ("n1", "None"), ("n1", "a,b")):
                ds.seed_seat(con, ns_v, sid_v, kind="card", payload="{}",
                             ts=ts, instance_id="local")
            ds.seed_event(con, "ev", None, "{}", at=ts)
            ds.seed_event(con, "ev", "", "{}", at=ts)
            con.commit()
            con.close()

            # create_pre_v3_snapshot 仅认 uv=2；uv!=2 抛错
            snap = Path(str(create_pre_v3_snapshot(db)))
            self.assertTrue(snap.is_file() and snap.name.endswith(".pre-v3.bak"))
            self.assertEqual(_uv(snap), 2)
            bad_db = root / "uv1.db"
            _make_v2_db(bad_db, with_ack_table=False)
            c1 = sqlite3.connect(str(bad_db))
            c1.execute("PRAGMA user_version = 1")
            c1.commit()
            c1.close()
            with self.assertRaises(Exception):
                create_pre_v3_snapshot(bad_db)

            # 注入 v3 迁移函数执行后抛错 → Archive 构造整体回滚到 uv=2 且无半表/原表原行还在
            import webui_archive_migrate_v3 as mv3
            import webui_archive as wa
            real_fn = mv3.migrate_archive_v3

            def boom(conn, **kw):
                real_fn(conn, **kw)
                raise RuntimeError("b68 injected failure after v3 steps")

            targets = []
            if hasattr(wa, "migrate_archive_v3"):
                targets.append(mock.patch.object(wa, "migrate_archive_v3", side_effect=boom))
            targets.append(mock.patch.object(mv3, "migrate_archive_v3", side_effect=boom))
            for t in targets:
                t.start()
            try:
                with self.assertRaises(RuntimeError):
                    Archive(db, instance_id=INST)
            finally:
                for t in targets:
                    t.stop()
            self.assertEqual(_uv(db), 2, "迁移失败后 user_version 未回滚为 2")
            self.assertNotIn("spaces", _tables(db))
            self.assertNotIn("agents", _tables(db))
            con = sqlite3.connect(str(db))
            self.assertEqual(con.execute("SELECT COUNT(*) FROM mcp_ack_tokens").fetchone()[0], 1)
            con.close()

            # 还原后正常迁移成功且重开幂等
            a = Archive(db, instance_id=INST)
            a.close()
            self.assertEqual(_uv(db), 3)
            tabs = _tables(db)
            self.assertIn("spaces", tabs)
            self.assertIn("agents", tabs)
            self.assertNotIn("mcp_ack_tokens", tabs)
            c2 = sqlite3.connect(str(db))
            try:
                dirty_seats = {r[0] for r in c2.execute("SELECT seat_id FROM agents").fetchall()}
                for bad in ("", "None", "a,b"):
                    self.assertNotIn(bad, dirty_seats, f"脏 seat_id 未过滤：{bad}")
                self.assertIsNone(c2.execute("SELECT 1 FROM agents WHERE seat_id IS NULL").fetchone())
                # 含 '.' 与大写存量豁免：name == id 原样保留，绝不取 card.name='其他名字'
                row = c2.execute(
                    "SELECT name FROM agents WHERE space_id='DailyWork' AND seat_id='ds-v4.1flash'").fetchone()
                self.assertIsNotNone(row)
                self.assertEqual(row[0], "ds-v4.1flash")
                self.assertIsNotNone(c2.execute(
                    "SELECT 1 FROM agents WHERE space_id='OralExam' AND seat_id='OralExam'").fetchone())
                # 'local' 归一到属主实例
                insts = {r[0] for r in c2.execute("SELECT DISTINCT instance_id FROM agents")}
                self.assertNotIn("local", insts)
                self.assertIn(INST, insts)
                ts_before = c2.execute(
                    "SELECT created_at, updated_at FROM agents WHERE seat_id='ds-v4.1flash'").fetchone()
                cnt_before = (c2.execute("SELECT COUNT(*) FROM agents").fetchone()[0],
                              c2.execute("SELECT COUNT(*) FROM spaces").fetchone()[0])
            finally:
                c2.close()
            a2 = Archive(db, instance_id=INST)
            a2.close()
            c3 = sqlite3.connect(str(db))
            try:
                ts_after = c3.execute(
                    "SELECT created_at, updated_at FROM agents WHERE seat_id='ds-v4.1flash'").fetchone()
                cnt_after = (c3.execute("SELECT COUNT(*) FROM agents").fetchone()[0],
                             c3.execute("SELECT COUNT(*) FROM spaces").fetchone()[0])
            finally:
                c3.close()
            self.assertEqual(cnt_before, cnt_after)
            self.assertEqual(ts_before, ts_after, "重开刷新/改写了 created_at/updated_at")

    def test_ns_scan_tables_exact_5_and_reversed_dirty_ns_no_ghost_space(self):
        # 主裁裁定（批68 P2-a）：_NS_SCAN_TABLES 精确 5 表；生产 mcp_seat_watermark/mcp_group_cursor
        # 存在写反脏行（如 ('zcode-exp','mqtt-agent')），若纳入扫描会把 seat_id 当 ns 建幽灵 Space。
        import webui_archive_migrate_v3 as mv3
        from webui_archive import Archive
        self.assertEqual(tuple(mv3._NS_SCAN_TABLES),
                         ("seats", "messages", "group_messages", "events", "mcp_agents"))
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "archive.db"
            _make_v2_db(db, with_ack_table=False)
            ts = "2026-12-01T00:00:00+08:00"
            con = sqlite3.connect(str(db))
            try:
                # 2 张非扫描表各放一个独有脏 ns（其它 5 表绝不出现同名 ns）
                ds.seed_mcp_watermark(con, "zcode-exp", "mqtt-agent",
                                      since_ts=ts, created_at=ts)
                ds.seed_mcp_group_cursor(con, "nsrevb68cur", "ag_rev000001", "default",
                                         last_seq=1, updated_at=ts)
                # 5 张扫描表各放一个独有干净 ns（seats/mcp_agents 同时提供 seat_id）
                ds.seed_seat(con, "nsonlyseats1", "s1", kind="card", payload="{}",
                             ts=ts, instance_id="local")
                ds.seed_message(con, msg_id="b" * 32, ns="nsonlymsgs01", topic="t",
                                direction="inbox", from_id="s1", to_id="s2", body="b",
                                ts=ts, received_at=ts)
                ds.seed_group_message(con, msg_id="c" * 32, ns="nsonlygroup1", room="default",
                                      from_id="s1", body="g", ts=ts, received_at=ts)
                ds.seed_event(con, "ev", "nsonlyevent1", "{}", at=ts)
                ds.seed_mcp_agent(con, "nsonlymcpa01", "s9", broadcast=False)
                ds.time_travel(con, "mcp_agents", "created_at",
                               "ns=? AND seat_id=?", ("nsonlymcpa01", "s9"), ts)
                con.commit()
            finally:
                con.close()
            arc = Archive(db, instance_id=INST)
            try:
                sp_ids = {r[0] for r in arc.db.execute("SELECT space_id FROM spaces").fetchall()}
            finally:
                arc.close()
            for want in ("nsonlyseats1", "nsonlymsgs01", "nsonlygroup1", "nsonlyevent1", "nsonlymcpa01"):
                self.assertIn(want, sp_ids, f"5 表扫描源漏了 {want}")
            for ghost in ("zcode-exp", "nsrevb68cur"):
                self.assertNotIn(ghost, sp_ids, f"非扫描 2 表写反脏行产生了幽灵 Space：{ghost}")


class RenameTransactionUnitTests(unittest.TestCase):
    def _mk_arc(self, root: Path):
        from webui_archive import Archive
        arc = Archive(root / "archive.db", instance_id=INST)
        for sp, nm_txt, ci in (("sp_aaaa0001", "原空间A", "原空间a"),
                               ("sp_bbbb0002", "原空间B", "原空间b")):
            ds.raw_sql(
                arc,
                "INSERT OR REPLACE INTO spaces (instance_id, space_id, name, name_ci, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?)", (INST, sp, nm_txt, ci, "t1", "t1"),
                reason="dirty-name-map-fixture")
        for sp, sid in (("sp_aaaa0001", "ag_00000001"), ("sp_aaaa0001", "ag_00000002"), ("sp_bbbb0002", "ag_00000001")):
            ds.raw_sql(
                arc,
                "INSERT OR REPLACE INTO agents (instance_id, space_id, seat_id, name, name_ci, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?)", (INST, sp, sid, sid, sid, "t1", "t1"),
                reason="dirty-name-map-fixture")
        ds.seed_message(arc, msg_id="m-hist-1", ns="sp_aaaa0001", topic="t", direction="inbox",
                        from_id="ag_00000001", to_id="ag_00000002", body="hi",
                        ts="t1", received_at="t1")
        return arc

    def test_rename_seat_audit_immutable_history_and_conflicts(self):
        import webui_name_map as nm
        with tempfile.TemporaryDirectory() as td:
            arc = self._mk_arc(Path(td))
            try:
                db_path = arc.db.execute("PRAGMA database_list").fetchone()[2]
                conn = sqlite3.connect(db_path, isolation_level=None, timeout=10)
                try:
                    conn.execute("PRAGMA busy_timeout=5000")
                    # 同 Space 内大小写判重：seat2 改名 ag_00000001 大小写变体 → 抛异常且零半写
                    ev0 = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
                    with self.assertRaises(Exception):
                        nm.rename_seat(conn, INST, "sp_aaaa0001", "ag_00000002", "ag_00000001")
                    # 跨 Space 同名允许（D-8=A）：sp_bbbb0002 下改同名不冲突——先验证同 Space 冲突
                    with self.assertRaises(Exception):
                        nm.rename_seat(conn, INST, "sp_aaaa0001", "ag_00000002", "bad.name")
                    with self.assertRaises(Exception):
                        nm.rename_seat(conn, INST, "sp_aaaa0001", "ag_00000002", "SELF")
                    conn.rollback()

                    # 合法改名（保留大小写与中文）
                    ev_before = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
                    nm.rename_seat(conn, INST, "sp_aaaa0001", "ag_00000002", "新Rev名")
                    row = conn.execute(
                        "SELECT name, name_ci FROM agents WHERE instance_id=? AND space_id='sp_aaaa0001' AND seat_id='ag_00000002'",
                        (INST,)).fetchone()
                    self.assertEqual(row, ("新Rev名", "新rev名"))
                    conn.commit()
                    evs = conn.execute(
                        "SELECT kind, detail FROM events ORDER BY id DESC LIMIT 1").fetchall()
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM events").fetchone()[0], ev_before + 1)
                    self.assertEqual(evs[0][0], "seat_rename")
                    detail = json.loads(evs[0][1])
                    for k in ("old_name", "new_name", "seat_id"):
                        self.assertIn(k, detail)
                    self.assertEqual(detail["old_name"], "ag_00000002")
                    self.assertEqual(detail["new_name"], "新Rev名")
                    # 历史 messages 原列零改写
                    self.assertEqual(conn.execute("SELECT ns, from_id, to_id FROM messages WHERE msg_id='m-hist-1'").fetchone(),
                                    ("sp_aaaa0001", "ag_00000001", "ag_00000002"))
                    # 跨 Space 同名（不同 space_id 下都叫 新Rev名）允许
                    nm.rename_seat(conn, INST, "sp_bbbb0002", "ag_00000001", "新Rev名")
                    # 改名 Space + public 禁改名/禁撞名 + 撞既有 space_id 的 name 拒绝
                    with self.assertRaises(Exception):
                        nm.rename_space(conn, INST, "sp_aaaa0001", "Public")
                    with self.assertRaises(Exception):
                        nm.rename_space(conn, INST, "sp_aaaa0001", "sp_bbbb0002")
                    conn.rollback()
                    nm.rename_space(conn, INST, "sp_aaaa0001", "空间新名A")
                    srow = conn.execute(
                        "SELECT name, name_ci FROM spaces WHERE instance_id=? AND space_id='sp_aaaa0001'",
                        (INST,)).fetchone()
                    self.assertEqual(srow, ("空间新名A", "空间新名a"))
                finally:
                    conn.close()
            finally:
                arc.close()

    def test_concurrent_rename_sqlite_unique_no_double_write(self):
        import threading
        import webui_name_map as nm
        with tempfile.TemporaryDirectory() as td:
            arc = self._mk_arc(Path(td))
            arc.close()
            db_p = str(Path(td) / "archive.db")
            barrier = threading.Barrier(2)
            outcomes = []

            def worker(seat_id, new_name):
                c = sqlite3.connect(db_p, isolation_level=None, timeout=10)
                try:
                    c.execute("PRAGMA busy_timeout=5000")
                    barrier.wait(timeout=5)
                    try:
                        nm.rename_seat(c, INST, "sp_aaaa0001", seat_id, new_name)
                        outcomes.append("ok")
                    except Exception:
                        outcomes.append("err")
                finally:
                    c.close()

            # 两个不同席并发改同一名称 → 恰一成一败
            t1 = threading.Thread(target=worker, args=("ag_00000001", "并发席名同"))
            t2 = threading.Thread(target=worker, args=("ag_00000002", "并发席名同"))
            t1.start(); t2.start(); t1.join(10); t2.join(10)
            self.assertEqual(sorted(outcomes), ["err", "ok"], f"并发双写未恰一成一败：{outcomes}")
            # 两个不同席并发改同一 name_ci 大小写变体（name_ci 唯一兜底）
            outcomes.clear()
            b2 = threading.Barrier(2)

            def worker_ci(seat_id, name_ci_variant):
                c = sqlite3.connect(db_p, isolation_level=None, timeout=10)
                try:
                    c.execute("PRAGMA busy_timeout=5000")
                    b2.wait(timeout=5)
                    try:
                        nm.rename_seat(c, INST, "sp_aaaa0001", seat_id, name_ci_variant)
                        outcomes.append("ok")
                    except Exception:
                        outcomes.append("err")
                finally:
                    c.close()

            ta = threading.Thread(target=worker_ci, args=("ag_00000001", "CaseName"))
            tb = threading.Thread(target=worker_ci, args=("ag_00000002", "casename"))
            ta.start(); tb.start(); ta.join(10); tb.join(10)
            self.assertEqual(sorted(outcomes), ["err", "ok"], f"大小写并发未 UNIQUE 拦截：{outcomes}")


class AgentcBusAndDoctorUnitTests(unittest.TestCase):
    def _parser(self):
        import argparse
        import agentc_cmds_bus as acb
        p = argparse.ArgumentParser(prog="agentc")
        sub = p.add_subparsers(dest="cmd", required=True)
        sp = sub.add_parser("bus")
        acb.add_bus_parser(sp)
        return p

    def test_resolve_agent_explicit_and_cached_name(self):
        import agentc_cmds_bus as acb
        self.assertEqual(acb.resolve_agent("中文空间/RevSSH", {}), "中文空间/RevSSH")
        for bad in ("bareid", "a@ns", "a//b", "/b", "a/"):
            with self.assertRaises(Exception):
                acb.resolve_agent(bad, {})
        cfg = {"seats": {"ag_12345678@sp_87654321": {"space_name": "中文空间", "seat_name": "RevSSH", "keep": 1}}}
        self.assertEqual(acb.resolve_agent(None, cfg), "中文空间/RevSSH")
        with self.assertRaises(Exception):
            acb.resolve_agent(None, {"seats": {"a@b": {}, "c@d": {}}})

    def test_cmd_bus_four_tools_name_args_and_stdin_token_redaction(self):
        import agentc_cmds_bus as acb
        p = self._parser()
        tok = "a" * 64
        calls = []
        base = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="b68-cli-homes-")))
        homes = []
        for i in range(5):
            h = base / f"h{i}"
            h.mkdir()
            homes.append(h)

        def fake_post(url, token, arguments, tool_name, **kw):
            calls.append((url, token, dict(arguments), tool_name))
            return ({"ok": True, "tool": tool_name}, False)

        with mock.patch.object(acb, "post_mcp", side_effect=fake_post), \
             contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            rc1 = acb.cmd_bus(p.parse_args(["bus", "send", "--to", "中文空间/RevSSH", "--agent", "研发组/Coord-1",
                                            "--url", "https://example.com/mcp", "--token-stdin", "--json", "hi"]),
                              stdin=io.StringIO(tok + "\n"), home=homes[0])
            rc2 = acb.cmd_bus(p.parse_args(["bus", "query", "seats", "--peer-ns", "研发组", "--agent", "研发组/Coord-1",
                                            "--url", "https://example.com/mcp", "--token-stdin"]),
                              stdin=io.StringIO(tok + "\n"), home=homes[1])
            rc3 = acb.cmd_bus(p.parse_args(["bus", "brief", "--agent", "研发组/Coord-1",
                                            "--url", "https://example.com/mcp", "--token-stdin"]),
                              stdin=io.StringIO(tok + "\n"), home=homes[2])
            rc4 = acb.cmd_bus(p.parse_args(["bus", "doctor", "--agent", "研发组/Coord-1",
                                            "--url", "https://example.com/mcp", "--token-stdin"]),
                              stdin=io.StringIO(tok + "\n"), home=homes[3])
        self.assertEqual([rc1, rc2, rc3, rc4], [0, 0, 0, 0])
        self.assertEqual([c[3] for c in calls], ["bus_send", "bus_query", "bus_brief", "bus_doctor"])
        self.assertEqual(calls[0][2]["agent"], "研发组/Coord-1")
        self.assertEqual(calls[0][2]["to"], ["中文空间/RevSSH"])
        self.assertEqual(calls[1][2]["peer_ns"], "研发组")
        for c in calls:
            self.assertNotIn(tok, json.dumps(c[2], ensure_ascii=False))

        # 后端业务错误 message 含 token 时输出必须脱敏
        def err_post(url, token, arguments, tool_name, **kw):
            raise acb.BusHttpError(f"bad credential {tok}", code="forbidden", hint=f"use {tok}")

        buf_o, buf_e = io.StringIO(), io.StringIO()
        with mock.patch.object(acb, "post_mcp", side_effect=err_post), \
             contextlib.redirect_stdout(buf_o), contextlib.redirect_stderr(buf_e):
            rc_err = acb.cmd_bus(p.parse_args(["bus", "send", "--to", "研发组/RevSSH", "--agent", "研发组/Coord-1",
                                               "--url", "https://example.com/mcp", "--token-stdin", "--json", "hi"]),
                                 stdin=io.StringIO(tok + "\n"), home=homes[4])
        out_all = buf_o.getvalue() + buf_e.getvalue()
        self.assertEqual(rc_err, 1)
        self.assertNotIn(tok, out_all)
        self.assertIn("REDACTED", out_all)

    def test_doctor_liveness_helper_fresh_pass_stale_fail(self):
        import agentc_cmds_doctor as acd
        base = {"ok": True, "seat": {"online": True, "liveness": "fresh", "state": "online",
                                     "known": True, "space_id": "sp_1", "seat_id": "ag_1", "liveness_detail": "ok"}}
        st_ok, _ = acd._seat_liveness(base, "研发空间", "RevSSH")
        self.assertEqual(st_ok, acd.PASS)
        stale = json.loads(json.dumps(base))
        stale["seat"]["liveness"] = "stale"
        st_bad, _ = acd._seat_liveness(stale, "研发空间", "RevSSH")
        self.assertEqual(st_bad, acd.FAIL)


if __name__ == "__main__":
    unittest.main()

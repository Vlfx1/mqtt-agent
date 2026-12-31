"""批 66 T1 单测：超长唤醒短指针 / 离线 @ 回查 / group msg_id 单查 / conformance 向量。"""
from __future__ import annotations

import json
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
import v2_wake_conformance as WC  # noqa: E402
import wake_render as WR  # noqa: E402
import webui_mcp_tools as MT  # noqa: E402
import webui_wake as WK  # noqa: E402
import webui_wake_offline as OFF  # noqa: E402
import webui_wake_silent as WS  # noqa: E402
from webui_archive import Archive  # noqa: E402
from webui_mcp_archive import McpStoreError  # noqa: E402
from webui_wake_hub import WakeHub, _Lease, _Seat  # noqa: E402
from v2_contract import ContractError, validate_bus_query_args  # noqa: E402

MID = "0123456789abcdef0123456789abcdef"


def _group_row(arch, *, msg_id=MID, ns="demo", room="ops", body="x" * 100,
               origin="inst-a", seq=1):
    ds.raw_sql(
        arch,
        "INSERT INTO group_messages (msg_id,ns,room,from_id,from_ns,body,reply_to,"
        "mentions,mention_all,ts,received_at,origin_instance,room_key,origin_seq,"
        "ts_ms,kind,ack_for) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (msg_id, ns, room, "bob", None, body, None, "[]", 0,
         "2026-12-29T19:00:00+08:00", "2026-12-29T19:00:00+08:00", origin,
         f"{origin}:{ns}/{room}", seq, 0, "", "[]"),
        reason="group-query-fixture")


class WakePointerTests(unittest.TestCase):
    def test_pointer_thresholds_lengths_and_safety(self):
        # 28000 仍正常渲染；28001 起及 29999/30000/30001 全部指针。
        normal = WR.render_wake_prompt(
            {"id": MID, "from": "alice", "body": "a" * 28000, "seat": "alice"}, local_ns="demo")
        self.assertFalse(WR.is_wake_pointer(normal))
        self.assertEqual(WR.utf16_units(normal) > 28000, True)
        for count in (28001, 29999, 30000, 30001):
            item = {"id": MID, "ts": "2026-12-29T19:00:00+08:00",
                    "from": "alice", "body": "a" * count, "seat": "alice"}
            ptr = WR.render_wake_prompt(item, local_ns="demo")
            self.assertTrue(WR.is_wake_pointer(ptr), f"count={count} should pointer")
            self.assertLessEqual(WR.utf16_units(ptr), WR.POINTER_MAX_UNITS)
            self.assertIn(MID[:8], ptr)
            self.assertIn(MID, ptr)
            self.assertIn(str(count), ptr)
            self.assertIn("alice", ptr)
            self.assertIn(
                f'bus_query(agent="demo/alice", scope="messages", msg_id="{MID}")', ptr)
            self.assertNotIn("正文截断", ptr)
            self.assertNotIn("a" * 20, ptr)
        # emoji 代理对：按 UTF-16 单元判定，不劈开代理对、指针不夹带正文。
        emoji = "😀" * 15001
        eptr = WR.render_wake_pointer(
            {"id": MID, "from": "alice", "body": emoji, "seat": "alice"}, local_ns="demo")
        self.assertLessEqual(WR.utf16_units(eptr), WR.POINTER_MAX_UNITS)
        self.assertIn("30002", eptr)
        self.assertNotIn("😀", eptr)
        # 群聊指针带 room + group 精确单查指引。
        gptr = WR.render_wake_pointer(
            {"id": MID, "from": "bob", "body": "b" * 30001, "chat": "group",
             "room": "ops", "seat": "alice"}, group=True, room="ops", local_ns="demo")
        self.assertIn("(群:ops)", gptr)
        self.assertIn(
            f'bus_query(agent="demo/alice", scope="group", room="ops", msg_id="{MID}")', gptr)
        self.assertLessEqual(WR.utf16_units(gptr), WR.POINTER_MAX_UNITS)
        self.assertNotIn("正文截断", gptr)
        # 极限长度 ns/seat/sender/room 下仍须 ≤512 且保留完整 agent/msg_id 指引。
        long_agent = "a" * 128 + "/" + "q" * 64
        long_ptr = WR.render_wake_pointer(
            {"id": MID, "from": "s" * 64, "from_ns": "n" * 128,
             "body": "z" * 30001, "chat": "group", "room": "r" * 32,
             "seat": "q" * 64}, local_ns="demo", group=True, room="r" * 32,
            agent=long_agent)
        self.assertLessEqual(WR.utf16_units(long_ptr), WR.POINTER_MAX_UNITS)
        self.assertIn(f'agent="{long_agent}"', long_ptr)
        self.assertIn(MID, long_ptr)

    def test_group_wake_block_notice_uses_bus_query(self):
        _items, text = WR.render_group_wake_block(
            "ops", [{"id": MID, "from": "bob", "body": "hi"}], truncated_count=2)
        self.assertNotIn("agentc group history", text)
        self.assertIn('bus_query(scope="group", room="ops")', text)

    def test_hub_render_methods_use_pointer(self):
        hub = WakeHub(SimpleNamespace(instance_id="local", archive=None), instance_id="local")
        lid = "a" * 32
        lease = _Lease(lid, "cloud-" + lid[:8], "mach", "mach", ["ack", "group"], {}, "tok", instance_id="local")
        lease.seats[("demo", "alice")] = _Seat("demo", "alice", 1, "active")
        hub._leases[lid] = lease; hub._seat_owner[("demo", "alice")] = lid
        hub.on_inbox_message("demo", "alice", {
            "id": MID, "ts": "2026-12-29T19:00:00+08:00", "from": "bob",
            "to": "alice", "seat": "alice", "body": "x" * 35000}, None, True)
        p = hub._buffers[(lid, "demo", "alice")][-1][2]["prompt"]
        self.assertTrue(WR.is_wake_pointer(p))
        self.assertNotIn("x" * 20, p)
        self.assertLessEqual(WR.utf16_units(p), WR.POINTER_MAX_UNITS)
        self.assertIn(
            f'bus_query(agent="demo/alice", scope="messages", msg_id="{MID}")', p)
        hub.on_group_message("demo", "ops", {"id": MID, "seat": "alice", "body": "y" * 35000}, {
            "msg_id": MID, "ts": "2026-12-29T19:00:00+08:00", "from": "bob",
            "seat": "alice", "body": "y" * 35000, "origin_instance": "local",
            "mentions": ["local:demo/alice"]})
        g = hub._buffers[(lid, "demo", "alice")][-1][2]["prompt"]
        self.assertTrue(WR.is_wake_pointer(g))
        self.assertIn('(群:ops)', g)
        self.assertIn(
            f'bus_query(agent="demo/alice", scope="group", room="ops", msg_id="{MID}")', g)
        self.assertNotIn("正文截断", g)

    def test_silent_build_prompt_keeps_pointer_and_silent_items(self):
        silent_id = "a" * 32
        silent = [{"id": silent_id, "ts": "2026-12-29T18:00:00+08:00",
                   "from": "carol", "body": "short silent body",
                   "received_at": "2026-12-29T18:00:00+08:00",
                   "wake": False, "kind": "silent"}]
        payload = {"id": MID, "ts": "2026-12-29T19:00:00+08:00",
                   "from": "alice", "seat": "alice", "body": "x" * 35000}
        main = WR.render_wake_pointer(payload, local_ns="demo")
        with mock.patch.object(WS, "select_silent", return_value=(silent, 0)):
            out, bundled = WS.build_prompt(
                SimpleNamespace(), "demo", "alice", payload, main, [silent_id])
        self.assertEqual(bundled, [silent_id])
        self.assertTrue(WR.is_wake_pointer(out))
        self.assertIn(
            f'bus_query(agent="demo/alice", scope="messages", msg_id="{MID}")', out)
        self.assertIn("short silent body", out)
        self.assertNotIn("x" * 20, out)
        self.assertLessEqual(WR.utf16_units(out), WS.SILENT_BUDGET_UNITS)
        self.assertEqual(WS.SILENT_BUDGET_UNITS, 30000)

    def test_offline_group_backlog_reads_real_body_then_pointer(self):
        td = tempfile.TemporaryDirectory()
        arch = None
        try:
            arch = Archive(Path(td.name) / "archive.db", instance_id="inst-a")
            long_body = "Z" * 35000
            _group_row(arch, body=long_body)
            OFF.enqueue(
                arch, instance_id="inst-a", ns="demo", seat_id="alice",
                origin_instance="inst-a", msg_id=MID,
                room_key="inst-a:demo/ops", room="ops", sender="bob",
                body_preview="short preview", ts_ms=0,
                created_at="2026-12-29T19:00:00+08:00")
            gw = SimpleNamespace(archive=arch, data=None, instance_id="inst-a",
                                 args=SimpleNamespace(broker_host="x", broker_port=1))
            hub = WakeHub(gw, instance_id="inst-a")
            lid = "a" * 32
            lease = _Lease(lid, "cloud-" + lid[:8], "mach", "mach",
                           ["ack", "group"], {}, "tok", instance_id="inst-a")
            lease.seats[("demo", "alice")] = _Seat("demo", "alice", 1, "active")
            hub._leases[lid] = lease
            hub._seat_owner[("demo", "alice")] = lid
            captured = {}

            def fake_send(handler, code, obj, extra=None, close=False):
                captured["code"], captured["obj"] = code, obj

            auth = {"machine": "mach", "token_id": "tok", "remote": False,
                    "auth_mode": "x", "client_id": None}
            gw.wake = hub
            with mock.patch.object(WK, "_audit", lambda *a, **k: None), \
                    mock.patch.object(WK, "_send_json", fake_send), \
                    mock.patch.object(WK, "_gate", lambda *a, **k: auth), \
                    mock.patch.object(WK, "_wake_control_ok", lambda *a, **k: True):
                WK.handle_wake_get(SimpleNamespace(), gw, "/mcp/wake/backlog",
                                   {"lease_id": [lid], "limit": ["50"]})
            self.assertEqual(captured.get("code"), 200)
            items = captured["obj"]["items"]
            self.assertEqual(len(items), 1)
            item = items[0]
            self.assertEqual(item["kind"], "group_message")
            self.assertEqual(len(item["body"]), 35000)
            self.assertTrue(WR.is_wake_pointer(item["prompt"]))
            self.assertIn(
                f'bus_query(agent="demo/alice", scope="group", room="ops", msg_id="{MID}")',
                item["prompt"])
            self.assertNotIn("正文截断", item["prompt"])
        finally:
            if arch is not None:
                arch.close()
            td.cleanup()


class GroupQueryTests(unittest.TestCase):
    def test_contract_group_msg_id_allows_room_and_rejects_mixed_filters(self):
        self.assertEqual(
            validate_bus_query_args({"scope": "group", "msg_id": MID[:8], "room": "ops"}),
            {"scope": "group", "single": True})
        for bad in (
            {"scope": "group", "msg_id": MID, "since": "2026-01-01"},
            {"scope": "group", "msg_id": MID, "limit": 10},
            {"scope": "messages", "msg_id": MID, "room": "ops"},
        ):
            with self.assertRaises(ContractError) as cm:
                validate_bus_query_args(bad)
            self.assertEqual(cm.exception.code, "semantic_conflict")
        with self.assertRaises(ContractError) as cm:
            validate_bus_query_args({"scope": "group", "msg_id": "XYZ"})
        self.assertEqual(cm.exception.code, "invalid_args")

    def test_group_exact_prefix_query_and_ambiguous(self):
        td = tempfile.TemporaryDirectory()
        arch = None
        try:
            arch = Archive(Path(td.name) / "archive.db", instance_id="inst-a")
            arch.ensure_space_if_absent("demo", name="demo"); arch.ensure_seat_if_absent("demo", "alice", name="alice")
            body = "G" * 35000
            _group_row(arch, body=body)
            item = arch.mcp_get_group("demo", MID, room="ops")
            self.assertEqual(item["id"], MID)
            self.assertEqual(item["msg_id"], MID)
            self.assertEqual(item["room"], "ops")
            self.assertEqual(item["body"], body)
            self.assertEqual(arch.mcp_get_group("demo", MID[:8])["id"], MID)
            self.assertIsNone(arch.mcp_get_group("demo", MID, room="other"))
            gw = SimpleNamespace(archive=arch, mcp_coldstart_window=3600.0)
            res = MT._query(gw, {}, {"agent": "demo/alice", "scope": "group",
                                     "msg_id": MID, "room": "ops"})
            self.assertTrue(res["single"])
            self.assertEqual(res["count"], 1)
            self.assertEqual(res["items"][0]["body"], body)
            # 同 msg_id 跨 origin_instance → ambiguous_target（与私信单查对齐）
            _group_row(arch, origin="inst-b", seq=2)
            with self.assertRaises(McpStoreError) as cm:
                arch.mcp_get_group("demo", MID, room="ops")
            self.assertEqual(cm.exception.code, "ambiguous_target")
            # 无命中返回空（scope 行为与 messages 单查一致）
            res2 = MT._query(gw, {}, {"agent": "demo/alice", "scope": "group",
                                      "msg_id": "f" * 32, "room": "ops"})
            self.assertEqual(res2["count"], 0)
            self.assertEqual(res2["items"], [])
        finally:
            if arch is not None:
                arch.close()
            td.cleanup()

    def test_conformance_vectors_and_pointer_helpers(self):
        data = json.loads(
            (ROOT / "tests/conformance/v2/wake_v2_vectors.json").read_text(encoding="utf-8"))
        passed, failures = WC.run_conformance(data)
        self.assertEqual(failures, [])
        self.assertEqual(passed, sum(len(g["cases"]) for g in data["groups"]))
        self.assertFalse(WC.should_wake_pointer(28000, 28200))
        self.assertTrue(WC.should_wake_pointer(28001, 28200))
        self.assertTrue(WC.should_wake_pointer(100, 30001))
        self.assertTrue(WC.wake_pointer_fits("a" * 512))
        self.assertFalse(WC.wake_pointer_fits("a" * 513))


if __name__ == "__main__":
    unittest.main(verbosity=2)

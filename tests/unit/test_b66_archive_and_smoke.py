"""批 66 T1 单测：archive.db idx_events_ns_id 与 deploy_smoke 保留名片探针修复。"""
from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import sqlite3
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CODE = ROOT / "code"
for _p in (str(CODE), str(ROOT / "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from matrix import db_seed as ds  # noqa: E402


def _load_deploy_smoke():
    spec = importlib.util.spec_from_file_location("b66_deploy_smoke", ROOT / "tests" / "deploy_smoke.py")
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


class ArchiveIndexTests(unittest.TestCase):
    def test_new_archive_has_ns_id_index_and_query_plan_uses_it(self):
        from webui_archive import Archive
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "archive.db"
            arch = Archive(db, instance_id="inst-b66")
            try:
                idx = {r[0] for r in arch.db.execute(
                    "SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
                self.assertIn("idx_events_ns_id", idx)
                self.assertIn("idx_events_at", idx)
                ds.seed_event(arch, "message", "demo", {},
                              at="2026-12-29T00:00:00+08:00")
                plan = " ".join(str(r[3]) for r in arch.db.execute(
                    "EXPLAIN QUERY PLAN SELECT id, at, kind, ns, detail FROM events "
                    "WHERE ns=? ORDER BY id DESC LIMIT ?", ("demo", 10)).fetchall())
                self.assertIn("USING INDEX idx_events_ns_id", plan)
                self.assertNotIn("SCAN events", plan)
            finally:
                arch.close()

    def test_old_v2_reopen_recreates_missing_index_without_row_loss(self):
        from webui_archive import Archive
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "archive.db"
            arch = Archive(db, instance_id="inst-b66")
            ds.seed_event(arch, "message", "demo", '{"k":1}',
                          at="2026-12-29T00:00:00+08:00")
            arch.close()
            con = sqlite3.connect(str(db))
            con.execute("DROP INDEX IF EXISTS idx_events_ns_id")
            con.commit()
            con.close()
            arch2 = Archive(db, instance_id="inst-b66")
            try:
                idx = {r[0] for r in arch2.db.execute(
                    "SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
                self.assertIn("idx_events_ns_id", idx)
                self.assertEqual(arch2.db.execute("PRAGMA user_version").fetchone()[0], 3)
                self.assertEqual(arch2.db.execute(
                    "SELECT COUNT(*) FROM events WHERE ns='demo'").fetchone()[0], 1)
            finally:
                arch2.close()

    def test_cli_migrate_uv2_ensures_index_offline(self):
        from webui_archive import Archive
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "archive.db"
            arch = Archive(db, instance_id="inst-b66")
            ds.seed_event(arch, "message", "demo", '{"k":2}',
                          at="2026-12-29T00:00:00+08:00")
            arch.close()
            con = sqlite3.connect(str(db))
            con.execute("DROP INDEX IF EXISTS idx_events_ns_id")
            con.commit()
            con.close()
            r = subprocess.run(
                [sys.executable, "-B", str(CODE / "webui_archive_migrate.py"),
                 "--db", str(db), "--migrate", "--instance-id", "inst-b66",
                 "--offline-confirmed"],
                capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60)
            self.assertEqual(r.returncode, 0, f"rc={r.returncode} out={r.stdout} err={r.stderr}")
            self.assertIn('"noop": true', r.stdout)
            con = sqlite3.connect(str(db))
            try:
                idx = {row[0] for row in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
                self.assertIn("idx_events_ns_id", idx)
                self.assertEqual(con.execute("PRAGMA user_version").fetchone()[0], 3)
                self.assertEqual(con.execute(
                    "SELECT COUNT(*) FROM events WHERE ns='demo'").fetchone()[0], 1)
            finally:
                con.close()


class DeploySmokeProbeTests(unittest.TestCase):
    def _run_embedded(self, code: str, rc_value: int, with_message: bool = False):
        calls = {"loop": 0}

        class FakeClient:
            CallbackAPIVersion = types.SimpleNamespace(VERSION2=2)
            MQTTv5 = 5

            def __init__(self, *a, **kw):
                self.on_connect = None
                self.on_message = None

            def username_pw_set(self, u, p):
                self.user, self.pw = u, p

            def connect(self, host, port, keepalive=10):
                self.host, self.port = host, port
                rc = types.SimpleNamespace(value=rc_value)
                if callable(self.on_connect):
                    self.on_connect(self, None, None, rc, None)

            def loop_start(self):
                calls["loop"] += 1

            def subscribe(self, topic, qos=1):
                if with_message and rc_value == 0 and callable(self.on_message):
                    self.on_message(self, None, types.SimpleNamespace(
                        payload=b'{"ok":true}'))

            def loop_stop(self):
                pass

            def disconnect(self):
                pass

        fake_client = types.ModuleType("paho.mqtt.client")
        fake_client.Client = FakeClient
        fake_client.CallbackAPIVersion = FakeClient.CallbackAPIVersion
        fake_client.MQTTv5 = FakeClient.MQTTv5
        fake_mqtt = types.ModuleType("paho.mqtt")
        fake_mqtt.client = fake_client
        fake_paho = types.ModuleType("paho")
        fake_paho.mqtt = fake_mqtt
        saved = {k: sys.modules.get(k) for k in ("paho", "paho.mqtt", "paho.mqtt.client")}
        sys.modules["paho"] = fake_paho
        sys.modules["paho.mqtt"] = fake_mqtt
        sys.modules["paho.mqtt.client"] = fake_client
        out, err = io.StringIO(), io.StringIO()
        ns = {"__name__": "__main__"}
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                try:
                    exec(compile(code, "<embedded-card-probe>", "exec"), ns)
                    rc = 0
                except SystemExit as exc:
                    rc = int(exc.code) if isinstance(exc.code, int) else 1
        finally:
            for k, v in saved.items():
                if v is None:
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = v
        return rc, out.getvalue(), err.getvalue()

    def test_read_retained_cards_formats_and_runs_embedded_script(self):
        sm = _load_deploy_smoke()
        captured = {}

        def fake_shquote(code):
            captured["code"] = code
            return "CAPTURED"

        def fake_sh(cmd, timeout=120, cwd=None):
            return 0, '{"cards":["card-a"],"auth":true}', ""

        old_shquote, old_sh = sm._shquote, sm.sh
        sm._shquote, sm.sh = fake_shquote, fake_sh
        td = tempfile.TemporaryDirectory()
        try:
            pf = Path(td.name) / "gateway.pass"
            pf.write_bytes(b"pw\n")
            args = types.SimpleNamespace(
                container_password_file=str(pf), broker_username="webui-gateway",
                broker_host="127.0.0.1", broker_port=1883,
                compose="docker compose", compose_dir="/tmp")
            cards, err = sm._read_retained_cards(args, "v2/inst/demo/seat/card/get", timeout=5.0)
            self.assertIsNone(err)
            self.assertEqual(cards, ["card-a"])
            code = captured["code"]
            # 成功分支：import time 生效，on_connect rc=0，输出可解析 JSON。
            rc, out, err = self._run_embedded(code, 0)
            self.assertEqual(rc, 0, f"out={out} err={err}")
            data = json.loads(out.strip().splitlines()[-1])
            self.assertTrue(data["auth"])
            # err_box 分支：内层 %s 已转义，打印 connack refused 并以 4 退出。
            rc, out, err = self._run_embedded(code, 5)
            self.assertEqual(rc, 4, f"out={out} err={err}")
            self.assertIn("connack refused: 5", err)
        finally:
            sm._shquote, sm.sh = old_shquote, old_sh
            td.cleanup()


if __name__ == "__main__":
    unittest.main(verbosity=2)

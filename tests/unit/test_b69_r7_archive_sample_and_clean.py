"""批69 T1 自包含单测：R-7a 采样裁剪/SQL 最新行、R-7b 空 Space 防采与读兜底、
R-7c v3 迁移过滤、R-7d 离线清理工具与硬护栏。零依赖 T2/T3 新模块。"""
from __future__ import annotations

import hashlib
import inspect
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[2]
CODE_DIR = ROOT / "code"
if str(CODE_DIR) not in sys.path:
    sys.path.insert(0, str(CODE_DIR))

from common_config import MQTT_AGENT_VERSION  # noqa: E402
from webui_archive import Archive, CURRENT_SCHEMA_VERSION, _probe_user_version  # noqa: E402
import webui_archive_clean as clean_mod  # noqa: E402
import webui_archive_migrate_v3 as mig_v3  # noqa: E402
from webui_delivery import DeliveryMixin  # noqa: E402
from webui_http_pages import HttpPagesMixin  # noqa: E402
import webui_server  # noqa: E402


def _iso_days_ago(days: float, *, ref: datetime | None = None) -> str:
    base = ref or datetime.now(timezone.utc).astimezone()
    return (base - timedelta(days=days)).isoformat(timespec="seconds")


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_version_and_cli_flags():
    assert MQTT_AGENT_VERSION == "2.3.1"
    assert CURRENT_SCHEMA_VERSION == 3
    assert webui_server.main(["--sample-retention-days", "0"]) == 2
    assert webui_server.main(["--sample-retention-days", "366"]) == 2
    assert webui_server.main(["--sample-every", "0"]) == 2


def test_r7a_prune_samples_and_daily_isolation():
    with tempfile.TemporaryDirectory(prefix="b69-r7a-") as td:
        db = Path(td) / "archive.db"
        arch = Archive(db, instance_id="inst-test")
        try:
            ref = datetime.now(timezone.utc).astimezone()
            rows = [
                (_iso_days_ago(45, ref=ref), "sample", "sp1", '{"online_seats":1,"total_seats":2}'),
                (_iso_days_ago(35, ref=ref), "sample", "sp1", '{"online_seats":1,"total_seats":2}'),
                (_iso_days_ago(31, ref=ref), "sample", "sp1", '{"online_seats":1,"total_seats":2}'),
                (_iso_days_ago(29, ref=ref), "sample", "sp1", '{"online_seats":2,"total_seats":2}'),
                (_iso_days_ago(5, ref=ref), "sample", "sp1", '{"online_seats":2,"total_seats":2}'),
                (_iso_days_ago(50, ref=ref), "receive", "sp1", '{"m":"keep"}'),
                (_iso_days_ago(80, ref=ref), "space_purge", "ackloss", '{"result":"ok"}'),
            ]
            arch.db.executemany(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)", rows)
            arch.db.commit()

            # 保持 Archive.prune() 原签名 3 元组
            sig = inspect.signature(Archive.prune)
            assert list(sig.parameters) == ["self", "before", "batch_size"]

            cutoff = _iso_days_ago(30, ref=ref)
            deleted = arch.prune_samples(cutoff, batch_size=2, sleep_ms=0)
            assert deleted == 3
            left_s = arch.db.execute(
                "SELECT COUNT(*) FROM events WHERE kind='sample'").fetchone()[0]
            left_biz = arch.db.execute(
                "SELECT COUNT(*) FROM events WHERE kind!='sample'").fetchone()[0]
            assert left_s == 2
            assert left_biz == 2

            # prune_daily() 兼容缺 sample_retention_days 的旧 stub + min(sr, prune_window)
            arch.db.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (_iso_days_ago(15, ref=ref), "sample", "sp1", '{"online_seats":1,"total_seats":1}'))
            arch.db.commit()
            calls: list[str] = []

            class _Stub(DeliveryMixin):
                def __init__(self, args):
                    self.archive = arch
                    self.args = args
                    self._seat_archive_due = 0.0

                def archive_stale_seats(self, max_age_days=None):
                    calls.append("archived")
                    return 0

            # 无 sample_retention_days 属性 → 缺省 30d；15d sample 应保留
            res = _Stub(SimpleNamespace(prune_window=100)).prune_daily()
            assert isinstance(res, tuple) and len(res) == 3
            assert calls == ["archived"]
            assert arch.db.execute(
                "SELECT COUNT(*) FROM events WHERE kind='sample'").fetchone()[0] == 3

            # prune_window=10 < sample_retention_days=30 → 有效窗 10d，15d sample 应删
            calls.clear()
            _Stub(SimpleNamespace(prune_window=10, sample_retention_days=30)).prune_daily()
            assert calls == ["archived"]
            assert arch.db.execute(
                "SELECT COUNT(*) FROM events WHERE kind='sample'").fetchone()[0] == 1

            # 异常隔离：prune_samples 抛异常不影响 archive_stale_seats
            calls.clear()
            orig = arch.prune_samples
            try:
                arch.prune_samples = lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("boom"))
                res2 = _Stub(SimpleNamespace(prune_window=100, sample_retention_days=30)).prune_daily()
            finally:
                arch.prune_samples = orig
            assert isinstance(res2, tuple) and len(res2) == 3
            assert calls == ["archived"]
        finally:
            arch.close()


def test_r7a_latest_samples_since_tiebreak():
    with tempfile.TemporaryDirectory(prefix="b69-latest-") as td:
        arch = Archive(Path(td) / "archive.db", instance_id="inst-test")
        try:
            t1 = _iso_days_ago(2)
            t2 = _iso_days_ago(1)
            arch.db.executemany(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                [
                    (t1, "sample", "sp-a", '{"online_seats":0,"total_seats":2}'),
                    (t2, "sample", "sp-a", '{"online_seats":1,"total_seats":2}'),
                    (t2, "sample", "sp-a", '{"online_seats":2,"total_seats":2}'),  # 同 at 更大 rowid 胜
                    (t2, "sample", "sp-b", '{"online_seats":1,"total_seats":1}'),
                    (_iso_days_ago(40), "sample", "sp-old", '{"online_seats":1,"total_seats":1}'),
                ])
            arch.db.commit()
            rows = arch.latest_samples_since(_iso_days_ago(7))
            by_ns = {r["ns"]: json.loads(r["detail"]) for r in rows}
            assert set(by_ns) == {"sp-a", "sp-b"}
            assert by_ns["sp-a"] == {"online_seats": 2, "total_seats": 2}
            assert by_ns["sp-b"] == {"online_seats": 1, "total_seats": 1}
        finally:
            arch.close()


def test_r7b_empty_space_skip_normalize_and_metrics_fallback():
    with tempfile.TemporaryDirectory(prefix="b69-r7b-") as td:
        arch = Archive(Path(td) / "archive.db", instance_id="inst-test")
        try:
            sp_live = arch.create_space("live-proj")
            sid_live = sp_live["space_id"]
            sp_empty = arch.create_space("empty-proj")
            sid_empty = sp_empty["space_id"]
            sp_purged = arch.create_space("gone-proj")
            sid_purged = sp_purged["space_id"]

            arch.upsert_seat(sid_live, "s1", "card", json.dumps({"name": "s1"}))
            # empty-proj 仅留非 public residual gateway 与已归档 card
            arch.upsert_seat(sid_empty, "webui-gateway", "card", json.dumps({"name": "gw"}))
            arch.upsert_seat(sid_empty, "old-s", "card", json.dumps({"name": "old"}))
            meta_old = arch.seat_meta(sid_empty, "old-s")
            assert arch.archive_seat(sid_empty, "old-s", meta_old["updated_at"], _iso_days_ago(1)) is True
            arch.upsert_seat(sid_purged, "p1", "card", json.dumps({"name": "p1"}))

            class _Gw(DeliveryMixin):
                public_ns = "public"

                def __init__(self):
                    self.archive = arch
                    self.pool = {}
                    # 同时放 name 与 space_id，验证 resolve_space 归一去重只写 1 条
                    self._known_ns = {"live-proj", sid_live, sid_empty, sid_purged}
                    self._purged_ns = {sid_purged}

                def seat_view(self, ns, seat_id):
                    return {"online": True, "ghost": False, "liveness": "fresh"}

            gw = _Gw()
            gw.sample()
            samples = arch.db.execute(
                "SELECT ns, detail FROM events WHERE kind='sample'").fetchall()
            assert len(samples) == 1
            assert samples[0][0] == sid_live
            assert json.loads(samples[0][1]) == {"online_seats": 1, "total_seats": 1}

            # 模拟曾经有席位写过 online_seats=1/total_seats=1，后来全部归档清空
            # 先验证读侧正路：有活席 → 1.0
            captured_live: dict = {}

            class _LiveHandler(HttpPagesMixin):
                def __init__(self):
                    self.gw = gw

                def _json(self, code, payload):
                    captured_live["code"] = code
                    captured_live["payload"] = payload

            _LiveHandler()._metrics({"window": ["24h"]})
            assert captured_live["code"] == 200
            assert captured_live["payload"]["online_rate"].get(sid_live) == 1.0

            # 再验证历史旧格式 sample（seats 表从未有该 ns 行，如 b8）：不误伤回落 0.5
            hist_ns = "hist-only"
            gw._known_ns.add(hist_ns)
            arch.db.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (_iso_days_ago(0.1), "sample", hist_ns, '{"online_ai":1,"total_ai":2}'))
            # 硬删腿：无 seats 行、仅有 at >= sample.at 的 card_delete 事件 → 必须覆写 0.0
            del_ns = "deleted-only"
            gw._known_ns.add(del_ns)
            arch.db.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (_iso_days_ago(0.2), "sample", del_ns, '{"online_seats":1,"total_seats":1}'))
            arch.db.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (_iso_days_ago(0.1), "card_delete", del_ns, '{"seat_id":"gone"}'))
            arch.db.commit()

            # 最后归档清空 live-proj → 必须兜底 0.0
            meta_live = arch.seat_meta(sid_live, "s1")
            assert arch.archive_seat(sid_live, "s1", meta_live["updated_at"], _iso_days_ago(0)) is True

            captured: dict = {}

            class _Handler(HttpPagesMixin):
                def __init__(self):
                    self.gw = gw

                def _json(self, code, payload):
                    captured["code"] = code
                    captured["payload"] = payload

            orig_samples_since = arch.samples_since
            arch.samples_since = lambda *_a: (_ for _ in ()).throw(
                AssertionError("_metrics 不得再调全量 samples_since()"))
            try:
                _Handler()._metrics({"window": ["24h"]})
            finally:
                arch.samples_since = orig_samples_since

            assert captured["code"] == 200
            rate = captured["payload"]["online_rate"]
            assert rate.get(sid_live) == 0.0
            assert rate.get(hist_ns) == 0.5
            assert rate.get(del_ns) == 0.0
            assert sid_empty not in rate  # 从未写过 sample 的空 Space 不报错、不伪造键
            assert sid_purged not in rate

            # P2-3：别名旧席位与 space_id 合并计数，不误判 total==0
            sp_alias = arch.create_space("alias-proj")
            sid_alias = sp_alias["space_id"]
            arch.upsert_seat("alias-proj", "old-alias-seat", "card", json.dumps({"name": "old"}))
            gw._known_ns = {"alias-proj", sid_alias}
            gw.sample()
            al_rows = arch.db.execute(
                "SELECT detail FROM events WHERE kind='sample' AND ns=?", (sid_alias,)).fetchall()
            assert len(al_rows) == 1
            assert json.loads(al_rows[0][0]) == {"online_seats": 1, "total_seats": 1}
        finally:
            arch.close()


def test_r7a_prune_samples_handles_persist_error():
    from common_proto import PersistError

    with tempfile.TemporaryDirectory(prefix="b69-pe-") as td:
        arch = Archive(Path(td) / "archive.db", instance_id="inst-test")
        try:
            arch.db.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (_iso_days_ago(40), "sample", "sp1", '{"online_seats":1,"total_seats":1}'))
            arch.db.commit()
            with patch.object(arch, "_commit", side_effect=PersistError("busy")):
                n = arch.prune_samples(_iso_days_ago(30), batch_size=10, sleep_ms=0)
            assert n == 0
            assert not arch.db.in_transaction
        finally:
            arch.close()


def test_r7c_migrate_v3_filters_sample_space_purge_and_purged_json():
    assert mig_v3._NS_SCAN_TABLES == ("seats", "messages", "group_messages", "events", "mcp_agents")
    with tempfile.TemporaryDirectory(prefix="b69-r7c-") as td:
        dd = Path(td)
        db = dd / "archive.db"
        con = sqlite3.connect(str(db))
        try:
            con.executescript("""
                CREATE TABLE seats (ns TEXT, seat_id TEXT, kind TEXT, payload TEXT, instance_id TEXT);
                CREATE TABLE messages (ns TEXT, msg_id TEXT, body TEXT);
                CREATE TABLE group_messages (ns TEXT, msg_id TEXT, body TEXT);
                CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT, kind TEXT, ns TEXT, detail TEXT);
                CREATE TABLE mcp_agents (ns TEXT, seat_id TEXT);
                CREATE TABLE mcp_seat_watermark (ns TEXT, seat_id TEXT, since_ts TEXT);
                CREATE TABLE mcp_group_cursor (ns TEXT, room TEXT, seat_id TEXT, last_seq INTEGER);
                CREATE TABLE mcp_ack_tokens (tok TEXT PRIMARY KEY);
                PRAGMA user_version = 2;
            """)
            con.execute("INSERT INTO seats VALUES ('normal','s1','card','{}','inst-1')")
            con.execute("INSERT INTO messages VALUES ('real_biz','m1','hello')")
            con.execute("INSERT INTO events(at,kind,ns,detail) VALUES ('2026-12-01T00:00:00+08:00','sample','ackloss','{}')")
            con.execute("INSERT INTO events(at,kind,ns,detail) VALUES ('2026-12-02T00:00:00+08:00','space_purge','ackloss','{}')")
            con.execute("INSERT INTO events(at,kind,ns,detail) VALUES ('2026-12-02T00:00:00+08:00','receive','ev_real','{}')")
            con.execute("INSERT INTO mcp_seat_watermark VALUES ('zcode-exp','mqtt-agent','2026-12-01T00:00:00+08:00')")
            con.execute("INSERT INTO mcp_group_cursor VALUES ('zcode-exp','default','mqtt-agent',1)")
            con.commit()

            (dd / "hidden-ns.json").write_text(json.dumps(["AckLoss", "normal"]), encoding="utf-8")
            (dd / "spaces-created.json").write_text(json.dumps(["ghost_json"]), encoding="utf-8")
            (dd / "purged-ns.json").write_text(json.dumps(["ackloss", "ghost_json", "real_biz"]), encoding="utf-8")

            res = mig_v3.migrate_archive_v3(con, instance_id="inst-1", data_dir=dd)
            assert res["skipped"] is False and res["user_version"] == 3
            assert res["dropped_ack_tokens"] is True

            spaces = {r[0] for r in con.execute("SELECT space_id FROM spaces").fetchall()}
            assert "ackloss" not in spaces
            assert "AckLoss" not in spaces
            assert "ghost_json" not in spaces
            assert "zcode-exp" not in spaces
            assert {"normal", "real_biz", "ev_real"} <= spaces

            # 二次迁移 uv>=3 幂等跳过
            res2 = mig_v3.migrate_archive_v3(con, instance_id="inst-1", data_dir=dd)
            assert res2["skipped"] is True and res2["user_version"] == 3
        finally:
            con.close()


def _build_dirty_v3_db(db_path: Path, ref: datetime) -> None:
    arch = Archive(db_path, instance_id="inst-prod")
    try:
        arch.create_space("mqtt-agent", space_id="mqtt-agent", allow_reserved=True)
        arch.create_space("DailyWork", space_id="DailyWork")
        for sid in ("ds-v4.1flash", "glm-5.3flash", "qwen-3.8flash"):
            arch.upsert_seat("DailyWork", sid, "card", json.dumps({"name": sid}))
            arch.ensure_seat_if_absent("DailyWork", sid)

        # 合法 space_purge 审计 + 脏 sample（超 30d + 近 30d 空 Space 新旧键）+ 正常 sample
        ev_rows = [
            (_iso_days_ago(40, ref=ref), "sample", "mqtt-agent", '{"online_seats":2,"total_seats":3}'),
            (_iso_days_ago(5, ref=ref), "sample", "DailyWork", '{"online_seats":0,"total_seats":0}'),
            (_iso_days_ago(4, ref=ref), "sample", "DailyWork", '{"online_ai":0,"total_ai":0}'),
            (_iso_days_ago(2, ref=ref), "sample", "mqtt-agent", '{"online_seats":3,"total_seats":3}'),
            (_iso_days_ago(3, ref=ref), "space_purge", "ackloss", '{"result":"ok"}'),
        ]
        arch.db.executemany(
            "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)", ev_rows)

        # 孤儿 watermark/cursor + 合法 watermark/cursor
        now_s = ref.isoformat(timespec="seconds")
        arch.db.execute(
            "INSERT INTO mcp_seat_watermark (ns, seat_id, since_ts, created_at) VALUES (?,?,?,?)",
            ("zcode-exp", "mqtt-agent", _iso_days_ago(10, ref=ref), now_s))
        arch.db.execute(
            "INSERT INTO mcp_seat_watermark (ns, seat_id, since_ts, created_at) VALUES (?,?,?,?)",
            ("mqtt-agent", "zcode-task", _iso_days_ago(1, ref=ref), now_s))
        arch.db.execute(
            "INSERT INTO mcp_group_cursor (ns, room, seat_id, last_seq, updated_at) VALUES (?,?,?,?,?)",
            ("zcode-exp", "default", "mqtt-agent", 5, now_s))
        arch.db.execute(
            "INSERT INTO mcp_group_cursor (ns, room, seat_id, last_seq, updated_at) VALUES (?,?,?,?,?)",
            ("mqtt-agent", "default", "zcode-task", 9, now_s))

        # messages：1 条 to_id='None' + 2 条逗号拼接 + 1 条正常
        msg_rows = [
            ("m-none", "mqtt-agent", "t", "a", "None", "hi", None, now_s, now_s, "inbox"),
            ("m-c1", "mqtt-agent", "t", "a", "b,c", "fan1", None, now_s, now_s, "inbox"),
            ("m-c2", "mqtt-agent", "t", "a", "c,d", "fan2", None, now_s, now_s, "inbox"),
            ("m-ok", "mqtt-agent", "t", "a", "b", "ok", None, now_s, now_s, "inbox"),
        ]
        arch.db.executemany(
            "INSERT INTO messages (msg_id, ns, topic, from_id, to_id, body, reply_to,"
            " ts, received_at, direction) VALUES (?,?,?,?,?,?,?,?,?,?)", msg_rows)
        # 制造可回收 freelist 页
        for i in range(120):
            arch.db.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (_iso_days_ago(60, ref=ref), "sample", "mqtt-agent", json.dumps({"pad": "x" * 2048, "i": i})))
        arch.db.commit()
    finally:
        arch.close()


def test_r7d_clean_dry_run_guards_apply_vacuum_and_idempotency():
    with tempfile.TemporaryDirectory(prefix="b69-r7d-") as td:
        dd = Path(td)
        db = dd / "archive.db"
        ref = datetime.now(timezone.utc).astimezone()
        ref_s = ref.isoformat(timespec="seconds")
        _build_dirty_v3_db(db, ref)
        # 写一笔未 checkpoint WAL（保持连接打开直到复制确认或用 autocheckpoint=0），验证 dry-run 对原文件/-wal/-shm 零触
        raw_con = sqlite3.connect(str(db))
        raw_con.execute("PRAGMA wal_autocheckpoint=0")
        raw_con.execute(
            "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
            (_iso_days_ago(45, ref=ref), "sample", "mqtt-agent", '{"online_seats":1,"total_seats":1}'))
        raw_con.commit()
        raw_con.execute("SELECT 1").fetchone()
        wal_p = Path(str(db) + "-wal")
        assert wal_p.is_file() and wal_p.stat().st_size > 0, "测试夹具须真实产出未 checkpoint -wal"

        before_files = sorted(p.name for p in dd.iterdir())
        before_meta = {
            p.name: (_sha256(p), p.stat().st_mtime_ns)
            for p in dd.iterdir() if p.is_file()
        }

        rc, rep = clean_mod.dry_run_clean(db, sample_retention_days=30, expect_uv=3, ref_now=ref_s)
        assert rc == 0 and rep["ok"] is True
        after_files = sorted(p.name for p in dd.iterdir())
        after_meta = {
            p.name: (_sha256(p), p.stat().st_mtime_ns)
            for p in dd.iterdir() if p.is_file()
        }
        assert after_files == before_files
        assert after_meta == before_meta
        raw_con.close()

        d_del = rep["dirty_deletable"]
        assert d_del["orphan_mcp_seat_watermark"]["count"] == 1
        assert d_del["orphan_mcp_seat_watermark"]["keys"] == [["zcode-exp", "mqtt-agent"]]
        assert d_del["orphan_mcp_group_cursor"]["count"] == 1
        assert d_del["orphan_mcp_group_cursor"]["keys"] == [["zcode-exp", "default", "mqtt-agent"]]
        assert d_del["expired_samples"] == 122  # 1 + 120 pad + 1 wal
        assert d_del["empty_space_samples"] == 2
        kb = rep["known_baseline_report_only"]
        assert kb["messages_to_id_none"] == 1
        assert kb["messages_to_id_comma"] == 2
        assert kb["space_purge_events_kept"] == 1
        assert kb["dotted_seats_kept"] == 3

        # CLI 硬护栏：缺 --offline / --vacuum 配 --dry-run / expect-uv 不符 / 锁冲突 / 磁盘不足
        snap_meta = (_sha256(db), db.stat().st_mtime_ns)
        assert clean_mod.main(["--db", str(db), "--apply", "--json"]) == 2
        assert clean_mod.main(["--db", str(db), "--dry-run", "--vacuum", "--json"]) == 2
        rc_uv, _ = clean_mod.apply_clean(db, offline=True, expect_uv=99, ref_now=ref_s)
        assert rc_uv == 2

        lock_path = db.with_name(f".{db.name}.clean.lock")
        with clean_mod._dir_lock(lock_path):
            rc_lk, _ = clean_mod.apply_clean(db, offline=True, ref_now=ref_s)
            assert rc_lk == 2

        with patch.object(shutil, "disk_usage", return_value=SimpleNamespace(total=1000, used=999, free=1)):
            rc_sp, _ = clean_mod.apply_clean(db, offline=True, ref_now=ref_s)
            assert rc_sp == 2

        assert (_sha256(db), db.stat().st_mtime_ns) == snap_meta
        assert list(dd.glob("*.bak")) == []

        # 正式 --apply --offline --vacuum
        rc_ap, rep_ap = clean_mod.apply_clean(
            db, offline=True, vacuum=True, sample_retention_days=30, expect_uv=3, ref_now=ref_s)
        assert rc_ap == 0 and rep_ap["ok"] is True and rep_ap["vacuumed"] is True
        assert not lock_path.exists()
        bak = Path(rep_ap["backup_path"])
        assert bak.is_file()
        assert ".pre-clean-" in bak.name and not bak.name.endswith((".pre-v3.bak", ".pre-v2.bak"))
        assert rep_ap["deleted"]["total_rows"] == 126
        assert rep_ap["after"]["integrity"] == "ok"
        assert rep_ap["after"]["journal_mode"] == "wal"
        assert rep_ap["after"]["freelist_count"] == 0
        assert rep_ap["after"]["db_bytes"] < rep_ap["before"]["db_bytes"]

        # 核对合法数据 100% 留存
        vcon = sqlite3.connect(str(db))
        try:
            assert vcon.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 4
            assert vcon.execute("SELECT COUNT(*) FROM events WHERE kind='space_purge'").fetchone()[0] == 1
            assert vcon.execute("SELECT COUNT(*) FROM events WHERE kind='sample'").fetchone()[0] == 1
            assert vcon.execute("SELECT COUNT(*) FROM mcp_seat_watermark").fetchone()[0] == 1
            assert vcon.execute("SELECT COUNT(*) FROM mcp_group_cursor").fetchone()[0] == 1
            assert vcon.execute(
                "SELECT COUNT(*) FROM seats WHERE ns='DailyWork' AND seat_id LIKE '%.%'").fetchone()[0] == 3
        finally:
            vcon.close()

        # 二次 --apply 幂等删 0 行且跳过重复写 .pre-clean-*.bak
        bak_count_before = len(list(dd.glob("*.pre-clean-*.bak")))
        rc2, rep2 = clean_mod.apply_clean(
            db, offline=True, vacuum=False, sample_retention_days=30, expect_uv=3, ref_now=ref_s)
        assert rc2 == 0 and rep2["deleted"]["total_rows"] == 0
        assert rep2.get("skipped_no_op") is True and rep2["backup_path"] is None
        assert len(list(dd.glob("*.pre-clean-*.bak"))) == bak_count_before
        assert not lock_path.exists()

        # _probe_user_version 正常读 3
        assert _probe_user_version(db) == 3
        # clean_archive.sh 为 LF 换行
        sh_bytes = (ROOT / "deploy" / "clean_archive.sh").read_bytes()
        assert b"\r\n" not in sh_bytes

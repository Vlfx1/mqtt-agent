"""webui 领域 case 第 3b 块（批60 T2 自 part3.py 拆出，守 ≤700L）。

导出（W2 需在 tests/matrix/registry.py 改从此模块导入）：
  · case_webui_tz_bucket_key
  · case_webui_prune_retention_boundary
"""
from __future__ import annotations

import datetime
import json
import re
import time
from matrix.core import CaseError, expect, skip
from matrix.paths import APP_DIR
from matrix.ports import _free_port
from matrix.webui_support import _acquire_webui, _auth_headers, _webui_ready


def case_webui_tz_bucket_key(env: Env) -> None:
    """TZ 口径断言：桶键取**落库 received_at 的本地日期分量**，不掺入进程时区。

    缺陷形态（容器化头号风险）：容器默认 UTC ⇒ 若桶键由「把 received_at
    重新按进程本地时区解析渲染」得出，本地 00:00~08:00 的信会被记到**前一天**
    的桶里，图表整体错 8h。

    判据设计（确定性，不依赖宿主 TZ 可变性）：
      Windows 无 time.tzset ⇒ 进程内改 TZ 不可用；且实测子进程 TZ 环境变量
      对 datetime.astimezone() **无效**（TZ=UTC 与 TZ=Asia/Shanghai 输出均为
      +00:00）⇒ 「子进程 TZ 对照」在 Windows 上恒真＝假绿，弃用该形态。
      改用「本地日期 ≠ UTC 日期」的时间戳做确定性对照：
      造一条 received_at = <5 天前> T01:30:00+08:00 的信——它的**本地日期**
      与 **UTC 日期**差一天。桶键必须是本地日期（该桶 messages ≥ 1），
      且 UTC 日期那个桶必须是 0（零填充出来的空桶）。
      ⇒ 若实现掺入 UTC/进程时区，两个桶会互换 ⇒ 红。
      本形态与宿主 TZ 可变性无关，在任何平台都确定。

    另断：桶键形态与定宽（day=YYYY-MM-DD；hour=YYYY-MM-DDTHH:00:00 无时区后缀）。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import urllib.request
    import urllib.error
    import sqlite3

    # P2-2（task 互审 aa71b2b1）：同 M1，用空闲端口避免并发互踩。
    port = _free_port()
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        arch_db = data_dir / "archive.db"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if arch_db.exists():
                break
            time.sleep(0.2)
        expect(arch_db.exists(), f"archive.db 未就绪：{arch_db}")

        # 1. 造「本地日期 ≠ UTC 日期」的样本：5 天前的本地 01:30（+08:00）
        #    ⇒ 该时刻的 UTC 是**前一天**的 17:30 ⇒ UTC 日期比本地日期早一天。
        #    桶键必须落在本地日期。
        #    ⚠️ UTC 日期必须从**该 ISO 时刻**推（astimezone），不能用
        #    time.gmtime(now-5d)——后者给的是「当前时刻」的 UTC 日期，
        #    与样本时刻无关，会让对照失效（自测实测：两者同为 2026-11-01）。
        now_t = time.time()
        local_dt = time.localtime(now_t - 5 * 86400)
        iso_probe = time.strftime("%Y-%m-%dT01:30:00+08:00", local_dt)
        probe_dt = datetime.datetime.strptime(iso_probe, "%Y-%m-%dT%H:%M:%S%z")
        day_key_of_probe = probe_dt.strftime("%Y-%m-%d")
        utc_key_of_probe = probe_dt.astimezone(
            datetime.timezone.utc).strftime("%Y-%m-%d")
        expect(day_key_of_probe != utc_key_of_probe,
               f"TZ 对照样本构造失败：本地日期 {day_key_of_probe} 与 UTC 日期 "
               f"{utc_key_of_probe} 相同（构造的 {iso_probe} 未跨 UTC 日界）"
               f"——本用例失去对照意义")

        con = sqlite3.connect(str(arch_db))
        try:
            for i in range(3):
                iso = time.strftime("%Y-%m-%dT%H:00:00+08:00",
                                    time.localtime(now_t - 3600 * (i + 1)))
                con.execute(
                    "INSERT INTO messages (msg_id, ns, topic, direction, from_id,"
                    " to_id, body, reply_to, ts, received_at) VALUES "
                    "(?, 'mqtt-agent', 'test', 'send', 'w-tz-a',"
                    " 'w-tz-b', 'tz-test', NULL, ?, ?)",
                    (f"msg-tz-{i:03d}", iso, iso))
            # 对照样本：本地 01:30+08:00 ⇒ UTC 日期比本地日期早一天
            con.execute(
                "INSERT INTO messages (msg_id, ns, topic, direction, from_id,"
                " to_id, body, reply_to, ts, received_at) VALUES "
                "('msg-tz-probe', 'mqtt-agent', 'test', 'send', 'w-tz-a',"
                " 'w-tz-b', 'tz-probe', NULL, ?, ?)", (iso_probe, iso_probe))
            con.commit()
        finally:
            con.close()

        # ② day 粒度：桶键必须是 YYYY-MM-DD（定宽 10）
        url = f"http://127.0.0.1:{port}/api/metrics?window=7d&granularity=day"
        try:
            # A-6a：受保护端点 ⇒ Request + Bearer
            with urllib.request.urlopen(
                    urllib.request.Request(url, headers=_auth_headers(port)),
                    timeout=5) as resp:
                expect(resp.status == 200, f"端点 {url} 预期 200，实为 {resp.status}")
                data = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            raise CaseError(f"端点 {url} 请求异常：{type(exc).__name__}: {exc}")

        buckets = data.get("buckets")
        expect(isinstance(buckets, list) and buckets,
               f"/api/metrics 的 buckets 必须是非空数组：{buckets}")
        day_keys = [str(b.get("t")) for b in buckets]
        bad_day = [k for k in day_keys
                   if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", k)]
        expect(not bad_day,
               f"TZ 桶键格式断言失败：day 粒度桶键必须是 YYYY-MM-DD，"
               f"实得异常键 {bad_day[:3]}（全部键：{day_keys[:5]}）")
        expect(len(set(len(k) for k in day_keys)) == 1,
               f"TZ 桶键定宽断言失败：day 粒度各桶键长度不一致"
               f"（{day_keys[:5]}）——桶键须定宽，否则 substr 切片口径分裂")

        # ③ hour 粒度：桶键必须是 YYYY-MM-DDTHH:00:00（定宽 19，无时区后缀）
        url2 = f"http://127.0.0.1:{port}/api/metrics?window=24h&granularity=hour"
        try:
            # A-6a：受保护端点 ⇒ Request + Bearer
            with urllib.request.urlopen(
                    urllib.request.Request(url2, headers=_auth_headers(port)),
                    timeout=5) as resp:
                expect(resp.status == 200, f"端点 {url2} 预期 200，实为 {resp.status}")
                data2 = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            raise CaseError(f"端点 {url2} 请求异常：{type(exc).__name__}: {exc}")
        buckets2 = data2.get("buckets")
        expect(isinstance(buckets2, list) and buckets2,
               f"/api/metrics 的 buckets 必须是非空数组：{buckets2}")
        hour_keys = [str(b.get("t")) for b in buckets2]
        bad_hour = [k for k in hour_keys
                    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:00:00", k)]
        expect(not bad_hour,
               f"TZ 桶键格式断言失败：hour 粒度桶键必须是 YYYY-MM-DDTHH:00:00"
               f"（不得带时区后缀——isoformat 会多出 +08:00 导致两种键型分裂），"
               f"实得异常键 {bad_hour[:3]}")
        expect(len(set(len(k) for k in hour_keys)) == 1,
               f"TZ 桶键定宽断言失败：hour 粒度各桶键长度不一致（{hour_keys[:5]}）")

        # ④ 批66 R-5：删去 substr/msg_buckets 源码字面量静态锚，改由下方确定性行为实证
        #    直接证明桶键取本地落库 ISO 日期且不受 UTC/进程时区干扰（更强且无文本误报）。

        # ⑤ 桶键与宿主 TZ 解耦的**确定性行为实证**（本条才是 TZ 用例的主体）：
        #    造一条 received_at = <5 天前> T01:30:00+08:00 的信——它的**本地
        #    日期**与 **UTC 日期**差一天。桶键必须落在**本地日期**那个桶，
        #    UTC 日期那个桶必须是 0（零填充出来的空桶）。
        #    ⇒ 若实现掺入 UTC/进程时区，两个桶互换 ⇒ 红。
        #    ⚠️ 为什么不用「子进程 + TZ 环境变量」对照：Windows 无 time.tzset，
        #    子进程的 TZ 对 datetime.astimezone() **无效**（实测两者输出均为
        #    +00:00），那样的对照恒真＝假绿。本形态与宿主 TZ 可变性无关，
        #    在任何平台都确定。
        local_day = day_key_of_probe
        utc_day = utc_key_of_probe
        expect(local_day != utc_day,
               f"TZ 对照样本构造失败：本地日期 {local_day} 与 UTC 日期 {utc_day} "
               f"相同（构造的 01:30+08:00 未跨 UTC 日界）——本用例失去对照意义")
        by_day = {str(b.get("t")): b.get("messages") for b in buckets}
        expect(int(by_day.get(local_day, 0)) >= 1,
               f"TZ 桶键口径断言失败：本地日期 {local_day} 的桶应有消息"
               f"（对照样本 received_at={iso_probe}，本地 01:30+08:00），"
               f"实为 {by_day.get(local_day)}——桶键可能掺入了 UTC/进程时区")
        expect(int(by_day.get(utc_day, 0)) == 0,
               f"TZ 桶键口径断言失败：UTC 日期 {utc_day} 的桶必须为空"
               f"（该样本的本地日期是 {local_day}），实为 {by_day.get(utc_day)}"
               f"——桶键被按 UTC/进程时区错置了一天")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_webui_prune_retention_boundary(env: Env) -> None:
    """prune 保留期边界（spec §0.1 task P2 协调）：第 99d 保留 / 第 101d 删除。

    口径（spec §0.1 钉死项）：
      · 100d 保留期现采 ②messages+events 统一（口径待人裁快裁，按②执行）；
      · 本批 prune 的 WHERE 放开含 sample（原 webui_server.py:278 有 `AND kind != 'sample'`）；
      · 判据＝第 99 天的 sample 保留、第 101 天的 sample 删除。
    执行方式（spec §0.1 prune 可测钩子 a）：
      直接调用 Archive.prune(before) 纯函数（不依赖主循环定时器），边界精确可测。
    另附定时路径存在性断言（spec §0.1 prune 可测钩子 b）：
      主循环必须有独立的 prune 调度点（否则「每日定时 prune」只有代码不存在行为断言）。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import sqlite3

    # ---------- (a) 边界用例：直调 Archive.prune ----------
    # 造一个隔离 archive.db，灌入 99d / 101d 两条 sample + 两条业务事件
    tmp_db = env.tmp / "prune-boundary.db"
    expect(not tmp_db.exists(), f"临时库已存在（用例重入保护）：{tmp_db}")
    con = sqlite3.connect(str(tmp_db))
    try:
        con.execute(
            """CREATE TABLE IF NOT EXISTS messages (
                   msg_id      TEXT PRIMARY KEY, ns TEXT NOT NULL,
                   topic TEXT NOT NULL, direction TEXT NOT NULL,
                   from_id TEXT NOT NULL, to_id TEXT NOT NULL,
                   body TEXT NOT NULL, reply_to TEXT,
                   ts TEXT NOT NULL, received_at TEXT NOT NULL)""")
        con.execute(
            """CREATE TABLE IF NOT EXISTS events (
                   id INTEGER PRIMARY KEY AUTOINCREMENT,
                   at TEXT NOT NULL, kind TEXT NOT NULL,
                   ns TEXT, detail TEXT)""")
        now = time.time()
        day = 86400.0
        # 造 4 行：99d 前（应保留）/ 101d 前（应删除）各一条 sample、一条业务事件
        for tag, age in (("keep99", 99 * day), ("drop101", 101 * day)):
            at = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                               time.localtime(now - age))
            con.execute(
                "INSERT INTO messages (msg_id, ns, topic, direction, from_id,"
                " to_id, body, reply_to, ts, received_at) VALUES "
                f"('msg-prune-{tag}', 'mqtt-agent', 'test', 'send', 'w-prune-a',"
                " 'w-prune-b', 'prune-test', NULL, ?, ?)", (at, at))
            con.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (at, "sample", "mqtt-agent", '{"online_ai": 1, "total_ai": 2}'))
            con.execute(
                "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
                (at, "receive", "mqtt-agent",
                 '{"from": "w-prune-a", "to": "human-user", "msg_id": "x"}'))
        con.commit()
    finally:
        con.close()

    # 直调 Archive.prune：before = 100d 前（保留 100d）
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "_webui_under_test", APP_DIR / "webui_server.py")
    wui = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(wui)

    arch = wui.Archive(tmp_db)
    before = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                            time.localtime(now - 100 * day))
    # 批27 T2：群聊独立表同窗清理——99d 保留 / 101d 删除（L-46 S3 / V-3-2）。
    for tag, age in (("keep99", 99 * day), ("drop101", 101 * day)):
        at = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                           time.localtime(now - age))
        arch.db.execute(
            "INSERT INTO group_messages (msg_id, ns, room, from_id, from_ns,"
            " body, reply_to, mentions, mention_all, ts, received_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (f"g-prune-{tag}", "mqtt-agent", "default", "w-prune-a", None,
             "prune-group", None, "[]", 0, at, at))
    arch.db.commit()
    m_del, e_del, g_del = arch.prune(before)

    con = sqlite3.connect(str(tmp_db))
    try:
        keep99 = con.execute(
            "SELECT COUNT(*) FROM messages WHERE msg_id='msg-prune-keep99'"
        ).fetchone()[0]
        drop101 = con.execute(
            "SELECT COUNT(*) FROM messages WHERE msg_id='msg-prune-drop101'"
        ).fetchone()[0]
        ev_keep = con.execute(
            "SELECT COUNT(*) FROM events WHERE at >= ? AND kind='sample'",
            (before,)).fetchone()[0]
        ev_drop = con.execute(
            "SELECT COUNT(*) FROM events WHERE at < ? AND kind='sample'",
            (before,)).fetchone()[0]
        ev_all_drop = con.execute(
            "SELECT COUNT(*) FROM events WHERE at < ?", (before,)).fetchone()[0]
        g_keep = con.execute(
            "SELECT COUNT(*) FROM group_messages WHERE msg_id='g-prune-keep99'"
        ).fetchone()[0]
        g_drop = con.execute(
            "SELECT COUNT(*) FROM group_messages WHERE msg_id='g-prune-drop101'"
        ).fetchone()[0]
    finally:
        con.close()

    expect(keep99 == 1,
           f"prune 边界断言失败：第 99 天的归档消息应保留（保留期 100d），"
           f"实为 {keep99} 条")
    expect(drop101 == 0,
           f"prune 边界断言失败：第 101 天的归档消息应被删除，"
           f"实存 {drop101} 条")
    expect(ev_drop == 0,
           f"prune 边界断言失败：第 101 天的 sample 事件应被删除，"
           f"实存 {ev_drop} 条——本批 prune 必须放开含 sample"
           f"（原实现有 `AND kind != 'sample'`，sample 永不回收）")
    expect(ev_keep == 1,
           f"prune 边界断言失败：第 99 天的 sample 事件应保留，实存 {ev_keep} 条")
    expect(ev_all_drop == 0,
           f"prune 边界断言失败：第 101 天的事件（业务事件同窗同清，"
           f"口径②）应全删，实存 {ev_all_drop} 条")
    expect(g_del == 1,
           f"prune 边界断言失败：group_messages 第 101 天旧行应删 1 条，"
           f"实删 {g_del} 条（prune 必须同窗覆盖群聊表）")
    expect(g_keep == 1,
           f"prune 边界断言失败：group_messages 第 99 天行应保留，"
           f"实存 {g_keep} 条")
    expect(g_drop == 0,
           f"prune 边界断言失败：group_messages 第 101 天行应删除，"
           f"实存 {g_drop} 条")
    arch.db.close()           # v0.3.7 T-2a：Archive 进程内连接句柄必关
    #   （本批首跑 cleanup 清单点名 prune-boundary.db* 即此源）

    # ---------- (b) 定时路径行为断言（批69 R-8b：原源码 regex 改为行为实证） ----------
    # 用最小 stub 验证 DeliveryMixin.prune_daily() 实际联动 Archive.prune()（100d）
    # 与 Archive.prune_samples()（30d），且 sample 裁剪异常不阻断 archive_stale_seats()。
    from types import SimpleNamespace
    from webui_delivery import DeliveryMixin

    calls: list[tuple] = []
    daily_db = env.tmp / "prune-daily-behavior.db"
    d_arch = wui.Archive(daily_db)
    try:
        old_s = time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.localtime(now - 31 * 86400))
        new_s = time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.localtime(now - 5 * 86400))
        old_b = time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.localtime(now - 45 * 86400))
        d_arch.db.execute(
            "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
            (old_s, "sample", "mqtt-agent", '{"online_seats":1,"total_seats":1}'))
        d_arch.db.execute(
            "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
            (new_s, "sample", "mqtt-agent", '{"online_seats":1,"total_seats":1}'))
        d_arch.db.execute(
            "INSERT INTO events (at, kind, ns, detail) VALUES (?,?,?,?)",
            (old_b, "receive", "mqtt-agent", '{"msg":"keep"}'))
        d_arch.db.commit()

        class _DailyStub(DeliveryMixin):
            def __init__(self) -> None:
                self.archive = d_arch
                self.args = SimpleNamespace(prune_window=100, sample_retention_days=30)
                self._seat_archive_due = 0.0

            def archive_stale_seats(self, max_age_days=None):
                calls.append(("archive_stale_seats",))
                return 0

        res = _DailyStub().prune_daily()
        expect(isinstance(res, tuple) and len(res) == 3,
               f"prune_daily() 返回值须保持 3 元组，实为 {res!r}")
        expect(calls == [("archive_stale_seats",)],
               f"prune_daily() 到期后应联动 archive_stale_seats()，实为 {calls}")
        left_old_s = d_arch.db.execute(
            "SELECT COUNT(*) FROM events WHERE kind='sample' AND at=?",
            (old_s,)).fetchone()[0]
        left_new_s = d_arch.db.execute(
            "SELECT COUNT(*) FROM events WHERE kind='sample' AND at=?",
            (new_s,)).fetchone()[0]
        left_biz = d_arch.db.execute(
            "SELECT COUNT(*) FROM events WHERE kind='receive' AND at=?",
            (old_b,)).fetchone()[0]
        expect(left_old_s == 0 and left_new_s == 1 and left_biz == 1,
               f"prune_daily() 应仅裁超 30d sample 并保留 5d sample 与 45d 业务事件："
               f"old_s={left_old_s} new_s={left_new_s} biz={left_biz}")

        # 异常隔离：prune_samples 抛错不得阻断 archive_stale_seats()
        calls.clear()
        orig_ps = d_arch.prune_samples
        try:
            def _boom(*_a, **_kw):
                raise RuntimeError("injected prune_samples failure")
            d_arch.prune_samples = _boom
            res2 = _DailyStub().prune_daily()
        finally:
            d_arch.prune_samples = orig_ps
        expect(isinstance(res2, tuple) and len(res2) == 3
               and calls == [("archive_stale_seats",)],
               f"prune_samples 异常不得阻断 archive_stale_seats()：res={res2!r} calls={calls}")
    finally:
        d_arch.db.close()

    # ---------- (c) GatewayCore.run() 主循环调度行为断言（保住调度红锚） ----------
    import threading
    from webui_gateway import GatewayCore

    loop_events: list[str] = []

    class _StopOnce:
        def __init__(self) -> None:
            self._flag = threading.Event()
            self._ticks = 0

        def is_set(self) -> bool:
            return self._flag.is_set()

        def wait(self, _timeout: float) -> bool:
            self._ticks += 1
            if self._ticks >= 2:
                self._flag.set()
            return self._flag.is_set()

        def set(self) -> None:
            self._flag.set()

    class _LoopStub(GatewayCore):
        def __init__(self) -> None:
            self.args = SimpleNamespace(
                rescan=3600.0, heartbeat=3600.0, sample_every=3600.0,
                pending_scan=3600.0, prune_every=60.0)
            self._stop = _StopOnce()
            self._seat_archive_due = 0.0
            self._sample_needed = True
            self.wake = SimpleNamespace(tick=lambda: loop_events.append("wake"))

        def rescan(self) -> None:
            loop_events.append("rescan")

        def connect(self) -> int:
            return 0

        def sample(self) -> None:
            loop_events.append("sample")

        def prune_daily(self):
            loop_events.append("prune_daily")
            return (0, 0, 0)

        def archive_stale_seats(self, max_age_days=None) -> int:
            loop_events.append("archive_stale_seats")
            return 0

        def graceful_offline(self) -> None:
            loop_events.append("offline")

    rc_loop = _LoopStub().run()
    expect(rc_loop == 0 and "prune_daily" in loop_events
           and "sample" in loop_events and "archive_stale_seats" in loop_events,
           f"GatewayCore.run() 主循环应驱动 prune_daily/sample/archive_stale_seats："
           f"rc={rc_loop} events={loop_events}")




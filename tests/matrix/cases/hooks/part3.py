"""hooks 领域 case 第 3 块：b26-group-proto-and-cli（批66 保留协议/Store/wire 护栏，去旧 CLI 腿）。"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from matrix.core import expect
from matrix.env import Env, SeedMqtt


def case_b26_group_proto_and_cli(env: Env) -> None:
    """批26 群协议/mention 边界/Store 群表护栏 + 群与私聊 wire 信封（批66 去旧 group/send CLI 腿）。"""
    import sqlite3
    from common_config import load_config
    from common_proto import (build_group_message, build_message,
                              extract_mentions, group_topic_ns,
                              groups_wildcard_ns, inbox_topic, parse_group_topic,
                              validate_room)
    from common_store import Store

    ns = "b26-group"
    for aid in ("b26-ga", "b26-gb"):
        rc, out, err = env.register(aid, ns=ns)
        expect(rc == 0, f"B26 注册失败 {aid}: {out}{err}")
    cfg_path = env.central(ns, "b26-ga")
    cfg = load_config(str(cfg_path), mkdir=False)
    topic_default = group_topic_ns(ns)
    dev_topic = group_topic_ns(ns, "dev")
    wildcard = groups_wildcard_ns(ns)

    # ① topic 构造/解析（单一真源）
    expect(parse_group_topic(topic_default, ns) == "default", "B26 parse default 失败")
    expect(parse_group_topic(group_topic_ns(ns, "dev.room-1"), ns) == "dev.room-1",
           "B26 非默认 room topic 不符")
    expect(parse_group_topic(dev_topic, ns) == "dev", "B26 parse dev 失败")
    expect(wildcard.endswith("/messages") and "+" in wildcard,
           f"B26 群聊 wildcard 形态不符：{wildcard}")
    for bad_topic in (f"{ns}/groups/a/b/messages", f"{ns}/groups//messages",
                      f"{ns}/groups/default/other", "other/groups/default/messages"):
        expect(parse_group_topic(bad_topic, ns) is None,
               f"B26 非法 topic 应 None：{bad_topic}")
    # 房间名边界
    for bad in ("", "A", "a/b", "a+b", "a#b", "a b", ".", "..", "x" * 33):
        try:
            validate_room(bad)
            expect(False, f"B26 非法 room 未拒：{bad!r}")
        except ValueError:
            pass
    expect(validate_room("default") == "default", "B26 合法 room 被拒")

    # ② extract_mentions 全边界
    def _ext(body, **kw):
        return extract_mentions(body, **kw)

    ms, ma, tr = _ext("请 @zcode-main 看，@zcode-coord. 句末")
    expect(ms == ["zcode-main", "zcode-coord"] and not ma and not tr,
           f"B26 基本提及/句末标点失败：{ms} {ma} {tr}")
    ms, ma, tr = _ext("邮箱 a@b.com 与 foo@bar.org 不应命中")
    expect(ms == [] and not ma, f"B26 邮箱防误判失败：{ms} {ma}")
    ms, ma, tr = _ext("```\n@zcode-task 围栏内\n```\n行内 `@zcode-task` 与 @zcode-exp")
    expect(ms == ["zcode-exp"], f"B26 代码块剥离失败：{ms}")
    ms, ma, tr = _ext("请@zcode-exp，@ALL 以及 @All")
    expect(ms == ["zcode-exp"] and ma, f"B26 CJK 邻接/@all 大小写失败：{ms} {ma}")
    ms, ma, tr = _ext("@ZCode-Main 大写归一 @zcode-main")
    expect(ms == ["zcode-main"], f"B26 大写归一/去重失败：{ms}")
    body40 = " ".join(f"@seat-{i}" for i in range(40))
    ms, ma, tr = _ext(body40)
    expect(len(ms) == 32 and tr and ms[0] == "seat-0" and ms[-1] == "seat-31",
           f"B26 32 上限截断失败：len={len(ms)} tr={tr}")
    # S1 P2-1：`@all_`/`@all-` 绝不误升级为 @all；`@foo-`/`@foo_` 不被篡改
    ms, ma, tr = _ext("@all_ 与 @all- 以及 @all_foo")
    expect(ma is False and "all" not in ms,
           f"B26 @all_/@all- 误升级全群广播：{ms} {ma}")
    ms, ma, tr = _ext("@foo- 与 @foo_")
    expect(ms == ["foo-", "foo_"], f"B26 尾随 -/_ 被篡改：{ms}")
    ms, ma, tr = _ext("无提及", extra=["all", "zcode-main", "zcode-main"])
    expect(ms == ["zcode-main"] and ma, f"B26 extra 归一/去重失败：{ms} {ma}")
    try:
        _ext("x", extra=["bad!"])
        expect(False, "B26 非法 extra 未抛 ValueError")
    except ValueError:
        pass

    # ③ 私聊信封键集零变 + 扇出 chat 仅非空落键
    plain = build_message(cfg, "b26-gb", "hello")
    expect(set(plain) == {"id", "ts", "from", "to", "body", "reply_to", "from_ns"},
           f"B26 单发私聊信封键集被增改：{sorted(plain)}")
    fan = build_message(cfg, "b26-gb", "hello", chat="broadcast")
    expect(fan.get("chat") == "broadcast", "B26 扇出 chat 未落键")
    gm = build_group_message(cfg, "default", "hi @b26-gb", mentions=["b26-gb"])
    expect(gm["chat"] == "group" and gm["room"] == "default"
           and gm["mentions"] == ["b26-gb"] and gm["mention_all"] is False
           and "to" not in gm, f"B26 群聊信封形态不符：{sorted(gm)}")

    # ④ Store：独立表 + migrate=False 旧库零 DDL + 缺表安全降级
    unit_db = env.tmp / "b26-unit.db"
    st = Store(unit_db)
    names = {r[0] for r in st.db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    expect({"group_messages", "group_cursors"} <= names,
           f"B26 migrate=True 未懒建群聊表：{sorted(names)}")
    old_db = env.tmp / "b26-old.db"
    con = sqlite3.connect(str(old_db))
    con.execute("CREATE TABLE messages (id TEXT PRIMARY KEY)")
    con.commit()
    con.close()

    def _schema_snapshot(path) -> list:
        c = sqlite3.connect(str(path))
        try:
            return c.execute(
                "SELECT type, name FROM sqlite_master ORDER BY type, name").fetchall()
        finally:
            c.close()

    before = _schema_snapshot(old_db)
    st_old = Store(old_db, migrate=False)
    expect(st_old.get_group_cursor() == 0, "B26 旧库游标应 0")
    expect(st_old.group_messages_after("default", 0) == [], "B26 旧库增量应空")
    expect(st_old.group_history("default") == ([], 0), "B26 旧库历史应空")
    ok, seq0 = st_old.add_group_message({"id": "9" * 32, "body": "x"})
    expect((ok, seq0) == (False, 0), f"B26 旧库写入应安全降级：{ok} {seq0}")
    after = _schema_snapshot(old_db)
    expect(before == after, f"B26 V-1-2：migrate=False 触发 DDL：{before} -> {after}")
    st_old.db.close()          # 释放句柄，避免 Windows 清理时文件占用告警
    # QoS1 幂等 + seq 单调 + 游标 MAX 不回退
    m1 = {"id": "a" * 32, "ts": "2026-12-05T10:00:00+08:00", "from": "zcode-main",
          "from_ns": "mqtt-agent", "body": "one", "mentions": ["b26-ga"],
          "mention_all": False}
    ok1, s1 = st.add_group_message(m1, room="default")
    ok1b, s1b = st.add_group_message(m1, room="default")
    ok2, s2 = st.add_group_message(dict(m1, id="b" * 32, body="two"))
    expect(ok1 and not ok1b and s1 == s1b and s2 > s1,
           f"B26 幂等/单调失败：{ok1} {ok1b} {s1} {s1b} {s2}")
    expect(st.get_group_cursor("default") == 0, "B26 初始游标应 0")
    expect(st.advance_group_cursor("default", s2) == s2, "B26 游标推进失败")
    expect(st.advance_group_cursor("default", s1) == s2, "B26 游标 MAX 回退")
    hist, total = st.group_history("default", limit=1)
    expect(total == 2 and len(hist) == 1 and hist[0]["body"] == "two",
           f"B26 history 最新 N 口径失败：{total} {hist}")
    # S1 P2-2：缺 id 不得随机造 uuid 入库（返回 (False,0) 且行数不变）
    _rows_before_missing = st.db.execute(
        "SELECT COUNT(*) FROM group_messages").fetchone()[0]
    ok_missing, seq_missing = st.add_group_message({"body": "no-id"})
    _rows_after_missing = st.db.execute(
        "SELECT COUNT(*) FROM group_messages").fetchone()[0]
    expect((ok_missing, seq_missing) == (False, 0)
           and _rows_after_missing == _rows_before_missing,
           f"B26 缺 id 应 (False,0) 且不建行：{ok_missing} {seq_missing} "
           f"{_rows_before_missing}->{_rows_after_missing}")
    # ④b 群表与私聊/pending 隔离（替代原 CLI 落库腿）+ 历史升序口径
    hist_all, _tot_all = st.group_history("default")
    expect([r["body"] for r in hist_all] == ["one", "two"], f"B26 group_history 未按 seq 升序：{hist_all}")
    _g_cnt = st.db.execute("SELECT COUNT(*) FROM group_messages").fetchone()[0]
    _dm_cnt = st.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    _pd_cnt = st.db.execute("SELECT COUNT(*) FROM pending_outbox").fetchone()[0]
    expect(_g_cnt == 2 and _dm_cnt == 0 and _pd_cnt == 0,
           f"B26 群/私表隔离污染：g={_g_cnt} dm={_dm_cnt} pending={_pd_cnt}")
    st.db.close()          # 释放句柄

    # ⑤ 群消息 wire 投递 / topic / 信封字段 / retain=False（直连 mqtt_send_group 替代旧 group send CLI）
    from matrix.core import mqtt_send_group, mqtt_send_message
    sub = SeedMqtt("127.0.0.1", env.port, f"b26-sub-{os.getpid()}")
    sub.subscribe([wildcard])
    try:
        mqtt_send_group(env, cfg_path, "请 @b26-gb 看 @all",
                        mentions=["b26-gb"], mention_all=True)
        got = sub.read_messages(timeout=4.0)
        hit = [p for t, p in got if t == topic_default]
        expect(len(hit) == 1, f"B26 群聊未达 wire：{got}")
        payload = json.loads(hit[0].decode("utf-8"))
        expect(payload.get("chat") == "group" and payload.get("room") == "default",
               f"B26 群聊信封 chat/room 不符：{payload}")
        expect(payload.get("mentions") == ["b26-gb"] and payload.get("mention_all") is True
               and "to" not in payload, f"B26 群聊 mentions/mention_all/to 不符：{payload}")
        fresh = SeedMqtt("127.0.0.1", env.port, f"b26-ret-{os.getpid()}")
        fresh.subscribe([topic_default])
        try:
            leftover = fresh.read_messages(timeout=0.8)
            expect(not leftover, f"B26 群聊消息被 retained：{leftover}")
        finally:
            fresh.close()
        mqtt_send_group(env, cfg_path, "房间消息", room="dev")
        dev_hit = [p for t, p in sub.read_messages(timeout=3.0) if t == dev_topic]
        expect(len(dev_hit) == 1, "B26 room=dev 群消息未命中 dev topic")
    finally:
        sub.close()

    # ⑥ 私聊 wire 信封键集：单发无 chat、显式扇出 chat=broadcast（直连 mqtt_send_message）
    inbox_b = inbox_topic(cfg, "b26-gb")
    peer_sub = SeedMqtt("127.0.0.1", env.port, f"b26-peer-{os.getpid()}")
    peer_sub.subscribe([inbox_b])
    try:
        mqtt_send_message(env, cfg_path, "b26-gb", "single-plain", record=False)
        plain_wire = [p for t, p in peer_sub.read_messages(timeout=3.0) if t == inbox_b]
        expect(plain_wire, "B26 单发未达 wire")
        plain_payload = json.loads(plain_wire[-1].decode("utf-8"))
        expect(set(plain_payload) == {"id", "ts", "from", "to", "body",
                                      "reply_to", "from_ns", "kind"}
               and "chat" not in plain_payload,
               f"B26 单发信封键集变化：{sorted(plain_payload)}")
        mqtt_send_message(env, cfg_path, "b26-gb", "fanout-body",
                          record=False, chat="broadcast")
        fan_wire = [p for t, p in peer_sub.read_messages(timeout=3.0) if t == inbox_b]
        expect(fan_wire, "B26 扇出私信未达 wire")
        fan_payload = json.loads(fan_wire[-1].decode("utf-8"))
        expect(fan_payload.get("chat") == "broadcast",
               f"B26 扇出信封缺 chat=broadcast：{sorted(fan_payload)}")
    finally:
        peer_sub.close()
        print("    [b26-group-proto-and-cli] 协议/@边界/Store 幂等游标隔离/wire retain 全过（批66 去旧 group/send CLI 腿）")

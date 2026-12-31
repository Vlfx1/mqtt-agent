"""b27-group-retention-and-cli：D-4 群留存 + D-1 CLI 精简不变量（T3）。"""
from __future__ import annotations

import argparse
import contextlib
import io
import sqlite3

from matrix.core import expect
from matrix.db_seed import time_travel
from matrix.env import Env
from matrix.fixtures import _ensure_sender_fixture


def _fixture_path(env: Env) -> str:
    return str(_ensure_sender_fixture(env))


def _fixture_cfg(env: Env):
    from common_config import load_config
    return load_config(_fixture_path(env), mkdir=False)


def _seed_group(store, n: int, room: str = "default") -> None:
    for i in range(1, n + 1):
        store.add_group_message({"id": f"b27g{i}", "ts": "2026-12-05T00:00:00+08:00",
                                 "from": "probe", "body": f"m{i}", "room": room})


def case_b27_group_retention_and_cli(env: Env) -> None:
    """D-4 留存不变量 + D-1 CLI 终态。

    腿：① 条数清理保序/游标不动/seq 不复用；② 天数维 0 删除；③ migrate=False
    缺表零 DDL；④ cleanup-legacy-human rc2；⑤ group history --limit 1001 rc2；
    ⑥ peers --self --show-stale rc2；⑦ 空 --reply-to rc2；⑧ 批28 D-4：`outbox settle`
    唯一入口、顶层 `settle` 必 rc2（红锚，mid_b 不落核销）；⑨ group send 落库失败
    rc0+stderr（假 publish）。
    """
    from common_store import Store

    # ── ① 条数维：插 1..10 → 保留 5 条 → 新插 seq=11；游标 MAX 不回退 ──
    db = env.tmp / "b27-retention.db"
    st = Store(db)
    _seed_group(st, 10)
    st.advance_group_cursor("default", 10)
    expect(st.prune_group_messages(keep_days=0, keep_per_room=5) == 5,
           "条数清理应删 5 条（1..5）")
    seqs = [r["seq"] for r in st.group_messages_after("default", 0)]
    expect(seqs == [6, 7, 8, 9, 10],
           f"清理后应保留 seq 6..10，实得 {seqs}")
    expect(st.get_group_cursor("default") == 10,
           "清理不得改 group_cursors（应为 10）")
    st.add_group_message({"id": "b27g-new", "ts": "2026-12-05T00:00:00+08:00",
                          "from": "probe", "body": "new", "room": "default"})
    last_seq = st.group_messages_after("default", 0)[-1]["seq"]
    expect(last_seq == 11,
           f"AUTOINCREMENT 下新消息 seq 应为 11（非复用 6），实得 {last_seq}")
    expect(st.advance_group_cursor("default", 3) == 10,
           "advance_group_cursor 回退值应被 MAX 钳在 10")

    # ── ② 天数维：刚写入未过期 0 删；旧行（2020 年）按天删除且游标不动 ──
    expect(st.prune_group_messages(keep_days=1, keep_per_room=0) == 0,
           "keep_days=1 不应删除刚写入的行")
    st.add_group_message({"id": "b27g-old1", "ts": "2020-01-01T00:00:00+08:00",
                          "from": "probe", "body": "old1", "room": "default"})
    expect(time_travel(st.db, "group_messages", "received_at", "id=?",
                       ("b27g-old1",), "2020-01-01T00:00:00+08:00") == 1,
           "b27g-old1 received_at 时间回写应命中 1 行")
    expect(st.prune_group_messages(keep_days=30, keep_per_room=0) == 1,
           "keep_days=30 应删除 2020 年旧行（保留新行）")
    expect(st.get_group_cursor("default") == 10,
           "按天清理后 group_cursors 仍应为 10")

    # ── ③ migrate=False 旧库缺表：返回 0 且零 DDL ──
    legacy = env.tmp / "b27-legacy.db"
    con = sqlite3.connect(legacy)
    con.execute("CREATE TABLE messages(id TEXT)")
    con.commit()
    con.close()
    st2 = Store(legacy, migrate=False)
    expect(st2.prune_group_messages(30, 1000) == 0,
           "migrate=False 缺表应安全降级返回 0")
    con = sqlite3.connect(legacy)
    tables = [r[0] for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")]
    con.close()
    expect(tables == ["messages"],
           f"migrate=False 缺表不得建表（实得 {tables}）")

    cfg_path = _fixture_path(env)
    cfg = _fixture_cfg(env)

    # ── ④ cleanup-legacy-human 已退役 ⇒ argparse invalid choice rc2 ──
    rc, _out, err = env.cli("cleanup-legacy-human")
    expect(rc == 2 and "invalid choice" in err.lower(),
           f"cleanup-legacy-human 应 rc2 invalid choice，实得 rc={rc}：{err[:200]}")

    # ── 批66：原 group/peers/outbox settle/cmd_group/cmd_send/cmd_reply 腿随 CLI 退役移除；顶层 settle 仍须 rc2 ──
    sdb = env.tmp / "b27-settle.db"
    sst = Store(sdb)
    mid_b = "b" * 32
    sst.record_pending(mid_b, "ghost", "snippet-b")
    rc, _out, err = env.cli("settle", mid_b[:8], "--evidence", "unit-b", config=cfg_path)
    expect(rc == 2 and "invalid choice" in err.lower(),
           f"顶层 settle 已退役，应 rc2 invalid choice，实得 rc={rc}：{err[:200]}")
    con = sqlite3.connect(f"file:{sdb}?mode=ro", uri=True)
    unclosed = con.execute(
        "SELECT msg_id, settle_at FROM pending_outbox WHERE msg_id=?", (mid_b,)
    ).fetchone()
    con.close()
    expect(unclosed is not None and unclosed[1] is None,
           f"顶层 settle rc2 不得核销 mid_b，实得 {unclosed!r}")

    # ── ⑪ [daemon].group_keep_days/group_keep_per_room 严校验 + --help usage ──
    from common_config import load_config as _load_cfg
    base_toml = (
        '[broker]\nhost = "127.0.0.1"\nport = 1883\nnamespace = "b27-cfg"\n'
        '[agent]\nid = "c1"\nworktree = "master"\n'
    )
    ok_p = env.tmp / "b27-cfg-zero.toml"
    ok_p.write_text(
        base_toml + "[daemon]\ngroup_keep_days = 0\ngroup_keep_per_room = 0\n",
        encoding="utf-8",
    )
    c0 = _load_cfg(ok_p, mkdir=False)
    expect(c0.group_keep_days == 0 and c0.group_keep_per_room == 0,
           "group_keep_days/per_room=0 应合法（关闭留存）")
    for idx, bad_extra in enumerate((
        "[daemon]\ngroup_keep_days = true\n",
        "[daemon]\ngroup_keep_days = -1\n",
        "[daemon]\ngroup_keep_per_room = 1.5\n",
        "[agent]\ngroup_keep_days = 30\n",
        "[agent]\ngroup_keep_per_room = 100\n",
    )):
        bp = env.tmp / f"b27-cfg-bad-{idx}.toml"
        bp.write_text(
            (base_toml.replace('[agent]\n', '[agent]\n' + bad_extra.split('\n', 1)[1])
             if bad_extra.startswith('[agent]') else base_toml + bad_extra),
            encoding="utf-8",
        )
        failed = False
        try:
            _load_cfg(bp, mkdir=False)
        except ValueError:
            failed = True
        expect(failed, f"非法群留存配置应抛 ValueError：{bad_extra!r}")
    rc, hout, _herr = env.cli("--help")
    usage_head = hout.replace("\r\n", "\n").split("\n\n", 1)[0] if hout else ""
    import re as _re
    _m = _re.search(r"\{([^{}]+)\}", usage_head)
    cmd_names = {x.strip() for x in _m.group(1).split(",")} if _m else set()
    expect(rc == 0 and {"bus", "doctor"} <= cmd_names
           and not (cmd_names & {"send", "reply", "inbox", "peers", "outbox", "group", "settle",
                                 "daemon", "pull", "repull", "mcp-serve", "request"}),
           f"agentc --help 应含 bus/doctor 等 10 活跃命令且无 6 退役命令：{sorted(cmd_names)}")

    # 关闭本格自建的 Store 连接（Windows 下否则 tmp 清理会撞文件占用）。
    st.db.close()
    st2.db.close()
    sst.db.close()
    print("      · b27-group-retention-and-cli：留存/游标/零DDL/严校验与退役命令拒绝过")

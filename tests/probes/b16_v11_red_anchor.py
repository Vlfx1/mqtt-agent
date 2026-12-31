"""V-1-1 红锚基线（修复前留证）——batch16 T1 开工第一步。

spec §六-1 / §十一 + exp b4a10872 三步范式：
  ① 造他席 toml（遍历面入口）
  ② 经 load_config(toml).inbox_db() 定位造缺列态库（fixture 纪律）
  ③ janitor.run(...) 搭便车
  ④ 断言：修复前 delivered_at 出现 = True（缺陷复现 = 红锚）

⚠️⚠️ 关键纪律（本脚本 17:40 首跑踩到并修正）：
  fixture toml **必须显式写 `home = "<临时根>"`**。
  `load_config()` 的 home 只从 toml 的 `home` 键读（common_config.py:398-400），
  缺省回落 `DEFAULT_HOME` = **生产 home `~/.mqtt-agent`**。
  ⇒ 不写 home 键时，`cfg.inbox_db()` 解析到**生产路径**，janitor 会在生产
     home 下建库+迁移（本席 16:53 预研即因此污染了一次
     `~/.mqtt-agent/agents/ns-a/peer1/inbox.db`，已清理）。
  ⇒ 这不只是「忘写」的疏忽：spec §四-T1「fixture 纪律=经 load_config(toml)
     .inbox_db() 定位」**本身不充分**，必须补「toml 带 home 键指向临时根」。

运行：python -I tests/probes/b16_v11_red_anchor.py
修复后同一脚本应输出 DELIVERED_AT_PRESENT=False（腿翻绿）。
"""
from __future__ import annotations

import os
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

# ⚠️ 本机坑（batch16 T1 实测）：`python -I` **忽略 PYTHONIOENCODING**（隔离模式
#    不读环境变量），stdout 回落 gbk ⇒ 输出含中文/箭头时抛 UnicodeEncodeError，
#    矩阵格会误判为格失败。显式 reconfigure 保证 -I 下也能正常输出。
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

APP = Path(__file__).resolve().parents[2] / "code"
sys.path.insert(0, str(APP))


def main() -> int:
    import janitor
    from common_config import load_config, DEFAULT_HOME

    home = Path(tempfile.mkdtemp(prefix="b16-v11-anchor-"))
    try:
        # ① 他席 toml：命名空间 ns-a / 身份 peer1（janitor 遍历面入口）
        idns = home / "identities" / "ns-a"
        idns.mkdir(parents=True)
        toml = idns / "peer1.toml"
        # ⚠️ home 键是必须的：缺它 ⇒ inbox_db() 落生产 home（见模块 docstring）
        toml.write_text(
            'home = "%s"\n\n'
            '[broker]\nhost = "127.0.0.1"\nport = 1883\n'
            'namespace = "ns-a"\n\n'
            '[agent]\nid = "peer1"\nworktree = "selftest"\n'
            % str(home).replace("\\", "/"),
            encoding="utf-8")

        # ② fixture 纪律：库路径经 load_config().inbox_db() 求，绝不手拼
        #    （手拼会绕开 slugify_for_path ⇒ janitor 看不到 ⇒ 假绿）
        cfg = load_config(str(toml), mkdir=False)
        db = cfg.inbox_db()
        # 硬断言：fixture 库必须落在临时根内，否则立即中止——绝不写生产 home
        if not str(db).startswith(str(home)):
            print("✗ 致命：fixture 库解析到临时根之外：%s" % db)
            print("  生产 home = %s" % DEFAULT_HOME)
            return 2
        db.parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(db)
        con.execute(
            """CREATE TABLE messages (
                   id TEXT PRIMARY KEY, ts TEXT NOT NULL, sender TEXT NOT NULL,
                   recipient TEXT, body TEXT NOT NULL, reply_to TEXT,
                   via TEXT NOT NULL DEFAULT 'inbox',
                   received_at TEXT NOT NULL,
                   read INTEGER NOT NULL DEFAULT 0)""")
        con.execute(
            "INSERT INTO messages VALUES"
            " ('inc','2026-11-22T00:00:00','main',NULL,'body',NULL,'inbox',"
            "  '2026-11-22T00:00:00',1)")
        con.commit()
        con.close()
        before = sorted(r[1] for r in sqlite3.connect(db).execute(
            "PRAGMA table_info(messages)"))
        # ⚠️ batch16 T1 补：**journal_mode 必须一并快照**（五类副作用②=PRAGMA 写）。
        #   初版探针只比列/表/索引，漏了 journal_mode ⇒ 若 migrate=False 误走
        #   WAL 设置，本腿仍会绿（假绿）。独立复现脚本 b16_indep_anchor.py
        #   抓出该缺口：基线 delete->wal，定稿应为 delete->delete。
        before_journal = sqlite3.connect(
            "file:%s?mode=ro" % str(db).replace(os.sep, "/"),
            uri=True).execute("PRAGMA journal_mode").fetchone()[0]

        # ③ janitor 搭便车（pull.py:221-224 同路径）
        janitor.run(None, None, {}, {}, home_root=home)

        after_con = sqlite3.connect("file:%s?mode=ro" % str(db).replace(os.sep, "/"),
                                    uri=True)
        after = sorted(r[1] for r in after_con.execute(
            "PRAGMA table_info(messages)"))
        tables = sorted(r[0] for r in after_con.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"))
        idx = sorted(r[0] for r in after_con.execute(
            "SELECT name FROM sqlite_master WHERE type='index'"
            " AND name NOT LIKE 'sqlite_%'"))
        after_journal = after_con.execute("PRAGMA journal_mode").fetchone()[0]
        after_con.close()

        present = "delivered_at" in after
        # 五类副作用全套比对：列 / 表 / 索引 / **journal_mode**（PRAGMA 写）
        journal_same = (str(before_journal).lower()
                        == str(after_journal).lower())
        untouched = ((before == after) and tables == ["messages"] and not idx
                     and journal_same)
        print("=== V-1-1 锚（batch16 T1）===")
        print("home(临时): %s" % home)
        print("fixture db : %s" % db)
        print("columns before: %s" % before)
        print("columns after : %s" % after)
        print("tables after  : %s" % tables)
        print("indexes after : %s" % idx)
        print("JOURNAL_MODE  : %s -> %s (same=%s)"
              % (before_journal, after_journal, journal_same))
        print("DELIVERED_AT_PRESENT=%s" % present)
        print("SCHEMA_UNTOUCHED=%s" % untouched)
        print()
        expect_red = os.environ.get("B16_EXPECT_RED") == "1"
        if expect_red:
            # 红锚模式：修复前跑，断言缺陷存在（迁移发生了，含 PRAGMA 写）
            if present or not journal_same:
                print("=> 红锚成立：修复前 janitor 迁移了他席库"
                      "（+3 列 +1 表 +1 索引 + journal_mode delete->wal"
                      " = 五类副作用全套）")
                return 0
            print("!! 红锚未复现——检查 fixture 是否落在 janitor 遍历面")
            return 1
        # 绿腿模式（缺省）：修复后跑，断言 schema + journal_mode 零变化
        if untouched and not present:
            print("=> 绿腿成立：migrate=False 后他席库零变化"
                  "（无 DDL / 无 PRAGMA 写 / 无目录创建）")
            return 0
        print("!! 绿腿失败：他席库仍被改动"
              "（present=%s untouched=%s journal_same=%s）"
              % (present, untouched, journal_same))
        return 1
    finally:
        shutil.rmtree(home, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

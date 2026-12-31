"""T1 R-2 面验证：duplicate 零补跑 + 降级 SQL 三态（D-14⑤/D-15/D-13）。

三腿：
  ① duplicate 竞态窗 → 零 UPDATE 调用 + 事故态行保持 NULL（乙案）
  ② clean_expired_pending 三态（无表跳过/无列降级/有列主 SQL）
  ③ migrate=False 下 clean_expired_pending 在老库上不炸（降级生效）
"""
from __future__ import annotations

import os
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

WORK = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(WORK / "code"))

# ⚠️ 本机坑（batch16 T1 实测）：`python -I` 会**忽略 PYTHONIOENCODING**
#    （隔离模式不读环境变量），stdout 回落 gbk ⇒ 代码注释里的「⇒」等字符
#    在 print 时抛 UnicodeEncodeError。这里显式把 stdout 转 UTF-8，保证
#    `python -I` 下也能正常输出（探针自身健壮性，不改被测代码）。
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import common_store  # noqa: E402

FAILS: list[str] = []


def check(cond: bool, msg: str) -> None:
    print(("  [OK] " if cond else "  [FAIL] ") + msg)
    if not cond:
        FAILS.append(msg)


class StubDupPK:
    """PRAGMA 报无 delivered_at；ALTER 抛 duplicate（模拟对端抢先提交）。"""

    def __init__(self, real):
        self.real = real
        self.calls: list[str] = []

    def execute(self, sql, *params):
        u = sql.upper()
        head = u.split()[0] if u.split() else ""
        self.calls.append(head)
        if u.startswith("PRAGMA") and "DELIVERED_AT" not in u:
            return iter([("id", 0), ("ts", 1), ("sender", 2), ("recipient", 3),
                         ("body", 4), ("reply_to", 5), ("via", 6),
                         ("received_at", 7), ("read", 8)])
        if u.startswith("ALTER"):
            raise sqlite3.OperationalError(
                "duplicate column name: delivered_at")
        return self.real.execute(sql, *params)

    def commit(self):
        self.real.commit()


def leg_duplicate_no_compensation(tmp: Path) -> None:
    print("\n[leg 1] duplicate 竞态窗 → 零 UPDATE + 事故态保持 NULL")
    db = tmp / "dup.db"
    con = sqlite3.connect(db)
    con.execute(
        """CREATE TABLE messages (
               id TEXT PRIMARY KEY, ts TEXT NOT NULL, sender TEXT NOT NULL,
               recipient TEXT, body TEXT NOT NULL, reply_to TEXT,
               via TEXT NOT NULL DEFAULT 'inbox', received_at TEXT NOT NULL,
               read INTEGER NOT NULL DEFAULT 0)""")
    # incident = 事故态（read=1 且 delivered_at 应为 NULL）；normal = 普通已读
    for mid in ("incident", "normal"):
        con.execute("INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?)",
                    (mid, "2026-11-22T00:00:00", "main", None, "b", None,
                     "inbox", "2026-11-22T00:00:00", 1))
    con.commit()
    # 模拟「对端已 ALTER 成功」
    con.execute("ALTER TABLE messages ADD COLUMN delivered_at TEXT")
    con.commit()
    stub = StubDupPK(con)
    common_store._ensure_delivered_column(stub, sleep=lambda _s: None)
    rows = dict(con.execute(
        "SELECT id, delivered_at FROM messages ORDER BY id").fetchall())
    con.close()

    check("ALTER" in stub.calls, "stub 确实打进 ALTER（duplicate 分支路径）")
    check("UPDATE" not in stub.calls,
          f"duplicate 分支必须零 UPDATE（实得 calls={stub.calls}）")
    check(rows["incident"] is None,
          f"事故态行必须保持 NULL（兜底段可捞），实得 {rows['incident']!r}")
    check(rows["normal"] is None,
          f"普通已读行也必须保持 NULL（迁移链零补跑），实得 {rows['normal']!r}")


def leg_clean_three_states(tmp: Path) -> None:
    print("\n[leg 2] clean_expired_pending 三态")
    OLD = "2026-01-01T00:00:00"      # 远超 7 天

    # ① 无 pending_outbox 表 → 返回 0，不抛
    p1 = tmp / "no_table.db"
    con = sqlite3.connect(p1)
    con.execute("CREATE TABLE messages (id TEXT PRIMARY KEY)")
    con.commit()
    con.close()
    st = common_store.Store(p1, migrate=False)
    try:
        n = st.clean_expired_pending()
        check(n == 0, f"无表 ⇒ 返回 0（实得 {n}），不抛异常")
    except Exception as exc:                       # noqa: BLE001
        check(False, f"无表不应抛异常，实得 {type(exc).__name__}: {exc}")
    st.db.close()

    # ② 有表 + 无 settle_at → 降级 SQL 清理成功
    p2 = tmp / "no_settle.db"
    con = sqlite3.connect(p2)
    con.execute(
        """CREATE TABLE pending_outbox (
               msg_id TEXT PRIMARY KEY, recipient TEXT NOT NULL,
               body_snippet TEXT, sent_at TEXT NOT NULL,
               confirmed_at TEXT, warned_at TEXT)""")
    for i in range(3):
        con.execute("INSERT INTO pending_outbox VALUES (?,?,?,?,?,?)",
                    (f"m{i}", "x", "s", OLD, None, None))
    con.commit()
    con.close()
    st = common_store.Store(p2, migrate=False)
    try:
        n = st.clean_expired_pending()
        left = st.db.execute(
            "SELECT COUNT(*) FROM pending_outbox").fetchone()[0]
        check(n == 3, f"无 settle 列 ⇒ 降级 SQL 清 3 条（实得 {n}）")
        check(left == 0, f"降级后表内应为 0 行（实得 {left}）")
    except Exception as exc:                       # noqa: BLE001
        check(False, f"降级 SQL 不应抛异常，实得 {type(exc).__name__}: {exc}")
    st.db.close()

    # ③ 有表 + 有 settle_at → 主 SQL（settle 行保留）
    p3 = tmp / "with_settle.db"
    con = sqlite3.connect(p3)
    con.execute(
        """CREATE TABLE pending_outbox (
               msg_id TEXT PRIMARY KEY, recipient TEXT NOT NULL,
               body_snippet TEXT, sent_at TEXT NOT NULL,
               confirmed_at TEXT, warned_at TEXT,
               settle_at TEXT, settle_evidence TEXT, settle_source TEXT)""")
    con.execute("INSERT INTO pending_outbox VALUES"
                " ('old_machine','x','s',?,NULL,NULL,NULL,NULL,NULL)", (OLD,))
    con.execute("INSERT INTO pending_outbox VALUES"
                " ('old_settled','x','s',?,NULL,NULL,?, 'ev', 'cli-settle')",
                (OLD, OLD))
    con.commit()
    con.close()
    st = common_store.Store(p3, migrate=False)
    try:
        n = st.clean_expired_pending()
        left = {r[0] for r in st.db.execute(
            "SELECT msg_id FROM pending_outbox")}
        check(n == 1, f"有 settle 列 ⇒ 主 SQL 只清未核销行（实得 {n}）")
        check(left == {"old_settled"},
              f"settle 行必须保留（实得残留 {left}）")
    except Exception as exc:                       # noqa: BLE001
        check(False, f"主 SQL 不应抛异常，实得 {type(exc).__name__}: {exc}")
    st.db.close()


def leg_migrate_false_no_ddl(tmp: Path) -> None:
    print("\n[leg 3] migrate=False 五类副作用全跳（含目录创建）")

    # ③-1 父目录不存在：connect 本身失败（不 mkdir ⇒ 无可写路径）。
    #      这是正确行为：janitor 的 exists() 前置检查保证不会走到这里。
    p_missing = tmp / "deep" / "nested" / "fresh.db"
    try:
        st = common_store.Store(p_missing, migrate=False)
        st.db.close()
        check(False, "父目录缺失时不应成功打开（migrate=False 不建目录）")
    except sqlite3.OperationalError as exc:
        check("unable to open" in str(exc).lower(),
              f"父目录缺失 ⇒ connect 失败（预期），实得：{exc}")
    check(not p_missing.parent.exists(),
          "migrate=False 不得创建父目录（五类副作用①）")

    # ③-2 父目录在、库文件不存在：sqlite3 会静默建 0 字节空文件
    #      —— 这正是 janitor 必须保留 exists() 前置检查的原因（配套前提）。
    p_new = tmp / "parent_only" / "new.db"
    p_new.parent.mkdir(parents=True)
    st = common_store.Store(p_new, migrate=False)
    st.db.close()
    check(p_new.exists() and p_new.stat().st_size == 0,
          "父目录在+库不存在 ⇒ sqlite3 静默建 0 字节空文件"
          "（故 janitor 的 exists() 前置检查不可省）")

    # ③-3 已有库：schema/journal_mode 零变化（对照组会迁移）
    #      ⚠️ fixture 须带 read + received_at 两列——_ensure_delivered_column 的
    #      backfill WHERE 依赖 read、SET 依赖 received_at（过瘦 fixture 会炸
    #      「no such column: received_at」，那是 fixture 缺陷不是被测代码缺陷）。
    p2 = tmp / "existing.db"
    con = sqlite3.connect(p2)
    con.execute("CREATE TABLE messages (id TEXT PRIMARY KEY,"
                " read INTEGER NOT NULL DEFAULT 0, received_at TEXT NOT NULL)")
    con.commit()
    con.close()

    def snap():
        c = sqlite3.connect("file:%s?mode=ro" % str(p2).replace(os.sep, "/"),
                            uri=True)
        cols = sorted(r[1] for r in c.execute("PRAGMA table_info(messages)"))
        mode = c.execute("PRAGMA journal_mode").fetchone()[0]
        tables = sorted(r[0] for r in c.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"))
        c.close()
        return (cols, mode, tables)

    b = snap()
    st = common_store.Store(p2, migrate=False)
    st.db.close()
    a = snap()
    check(a == b, f"migrate=False 后 schema/journal_mode 零变化（{b} → {a}）")
    check(str(a[1]).lower() != "wal", f"journal_mode 不得被改成 WAL（实得 {a[1]}）")

    # 对照：migrate=True 会迁移
    st = common_store.Store(p2)
    st.db.close()
    c = snap()
    check(c != b, f"对照：migrate=True 应迁移（{b} → {c}）")


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="b16-t1-verify-"))
    try:
        leg_duplicate_no_compensation(tmp)
        leg_clean_three_states(tmp)
        leg_migrate_false_no_ddl(tmp)
        print()
        if FAILS:
            print(f"=== FAILED {len(FAILS)} 项 ===")
            for f in FAILS:
                print("  -", f)
            return 1
        print("=== ALL PASS ===")
        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

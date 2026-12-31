"""变异可红验证：把 duplicate 补偿 UPDATE 加回去，断言护栏翻红（D-15）。

这是 spec §六-4 的「验收工具自检」：V-2-2② stub 腿须变异证红
（加回补偿 UPDATE → 翻红）。本脚本用 monkeypatch 模拟「误改回」形态，
不改被测源码文件。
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

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import common_store  # noqa: E402


class StubDupPK:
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


def make_db(tmp: Path, name: str = "m.db") -> Path:
    db = tmp / name
    con = sqlite3.connect(db)
    con.execute(
        """CREATE TABLE messages (
               id TEXT PRIMARY KEY, ts TEXT NOT NULL, sender TEXT NOT NULL,
               recipient TEXT, body TEXT NOT NULL, reply_to TEXT,
               via TEXT NOT NULL DEFAULT 'inbox', received_at TEXT NOT NULL,
               read INTEGER NOT NULL DEFAULT 0, delivered_at TEXT)""")
    con.execute("INSERT INTO messages VALUES"
                " ('incident','2026-11-22T00:00:00','main',NULL,'b',NULL,"
                "  'inbox','2026-11-22T00:00:00',1,NULL)")
    con.commit()
    con.close()
    return db


def mutated_duplicate_with_compensation(con, **_kw):
    """变异版：duplicate 分支**保留**补偿 UPDATE（D-14⑤ 之前的老形态）。"""
    if "delivered_at" in {r[1] for r in con.execute(
            "PRAGMA table_info(messages)")}:
        return
    last = None
    for _ in range(20):
        try:
            con.execute("ALTER TABLE messages ADD COLUMN delivered_at TEXT")
            con.execute("UPDATE messages SET delivered_at = received_at"
                        " WHERE read = 1 AND delivered_at IS NULL")
            con.commit()
            return
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if "duplicate column" in msg:
                # ← 变异点：补偿 UPDATE 加回来了
                try:
                    con.execute("UPDATE messages SET delivered_at = received_at"
                                " WHERE read = 1 AND delivered_at IS NULL")
                    con.commit()
                except sqlite3.OperationalError:
                    pass
                return
            if "locked" in msg or "busy" in msg:
                last = exc
                continue
            raise


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="b16-mut-"))
    fails: list[str] = []
    try:
        # ── 当前实现（无补偿）：应零 UPDATE、事故态 NULL ──
        db = make_db(tmp)
        con = sqlite3.connect(db)
        stub = StubDupPK(con)
        common_store._ensure_delivered_column(stub, sleep=lambda _s: None)
        fixed_calls = list(stub.calls)
        fixed_val = con.execute(
            "SELECT delivered_at FROM messages WHERE id='incident'").fetchone()[0]
        con.close()
        print("[现实现] calls=%s  incident.delivered_at=%r" % (fixed_calls, fixed_val))
        if "UPDATE" in fixed_calls:
            fails.append("现实现不该有 UPDATE")
        if fixed_val is not None:
            fails.append("现实现事故态应为 NULL")

        # ── 变异实现（加回补偿）：护栏应能识别出 UPDATE + 事故态被抹 ──
        db2 = make_db(tmp, "m2.db")
        con = sqlite3.connect(db2)
        stub = StubDupPK(con)
        mutated_duplicate_with_compensation(stub)
        mut_calls = list(stub.calls)
        mut_val = con.execute(
            "SELECT delivered_at FROM messages WHERE id='incident'").fetchone()[0]
        con.close()
        print("[变异实现] calls=%s  incident.delivered_at=%r" % (mut_calls, mut_val))

        # 护栏判据（与矩阵格/case_b16_delivered_yian 同源断言）
        red = ("UPDATE" in mut_calls) and (mut_val is not None)
        print()
        if red:
            print("=> 变异可红成立：加回补偿 UPDATE ⇒ 断言 ['UPDATE' not in calls]"
                  " 与 [incident is NULL] 同时翻红")
            return 0
        print("!! 变异未翻红——护栏失效（D-15 的核心保障缺失）")
        return 1
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

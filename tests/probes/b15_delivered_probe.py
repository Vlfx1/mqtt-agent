"""批15 T1（R-1）呈递状态维度探针——V-1-1 / V-1-2 的**确定性注入点**实现。

为什么是「探针内注入」而不是「靠时序碰运气」：
  R-1 的原缺陷形态（信落库标读但会话未唤醒）在真实总线里是**竞态**——
  要复现得赌提交窗口，做不到确定性。本探针用 Store 直接构造四种状态行，
  对 `undelivered()` / `mark_delivered()` / backfill 迁移做**状态机级**断言，
  不依赖任何时序。

四态矩阵（这是 R-1 的语义契约本体，任何一条红即契约破）：
  ① read=1, delivered=1  ⇒ 已读已呈递，**不**进 undelivered（正常终态）
  ② read=1, delivered=0  ⇒ **批14 事故形态**，进 undelivered（唯一要捞的）
  ③ read=0, delivered=0  ⇒ 归 unread()（C-2 重放段既有语义），**不**进 undelivered
  ④ via='result'         ⇒ 回执留档，任何情况下都不进 undelivered

两条互斥断言（本批结构性修复的判据）：
  · undelivered() ∩ unread() == ∅  —— 消除启动路径顺序耦合
  · count_undelivered() 严格 0 或 N —— 与 undelivered() 同口径

变异可观测点（MUTATION 环境变量，供矩阵格証红）：
  MUTATION=backfill-removed  删掉迁移里的 backfill ⇒ 存量 read=1 行变「未呈递」
                              ⇒ 重放风暴（断言「存量不重放」必红）
  MUTATION=no-read-filter    去掉 undelivered() 谓词里的 read=1 ⇒ 与 unread 重叠
                              ⇒ 互斥断言必红
  MUTATION=overwrite-first   去掉 mark_delivered 的 IS NULL 保护 ⇒ 首次时刻被覆盖
                              ⇒ 幂等断言必红

用法：python tests/probes/b15_delivered_probe.py
  退出码 0 = 全绿；1 = 有断言失败；2 = 环境错误（import 失败等）
"""
from __future__ import annotations

import importlib
import os
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

# 批20 T4（R-3 三层）：**模块级** stdio 编码自护（勿删、勿下移）。
#
# 为什么必须模块级：本探针由矩阵以 `python -X utf8 -I` 拉起，也可被人手工直跑。
# `-I`（isolated）会**丢弃 PYTHONUTF8/PYTHONIOENCODING 环境变量** ⇒ stdio 编码
# 回落 locale 默认（Windows 中文环境 = gbk）⇒ 打印 ✓/✗/中文即 UnicodeEncodeError。
# 本机用户环境恰好设了 PYTHONUTF8=1，会**掩盖**这个雷——换机器/CI 必炸。
# 写在模块级（而非 __main__ 内）才能覆盖「被 import 后调用」的用法。
for _stream_name in ("stdout", "stderr"):
    try:
        getattr(sys, _stream_name).reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, OSError):
        pass

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
sys.path.insert(0, str(REPO / "code"))

MUTATION = os.environ.get("B15_MUTATION", "").strip()

_failures: list[str] = []
_checks = 0
_TEMP_DIRS: list[Path] = []
_STORES: list = []


def check(cond: bool, msg: str) -> None:
    global _checks
    _checks += 1
    if not cond:
        _failures.append(msg)


def _mkdtemp(prefix: str) -> Path:
    d = Path(tempfile.mkdtemp(prefix=prefix))
    _TEMP_DIRS.append(d)
    return d


def _store(common_store, path: Path):
    st = common_store.Store(path)
    _STORES.append(st)
    return st


def _fetchone(path: Path, sql: str, params: tuple = ()):
    con = sqlite3.connect(path)
    try:
        return con.execute(sql, params).fetchone()
    finally:
        con.close()


def _fetchall(path: Path, sql: str):
    con = sqlite3.connect(path)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _cleanup() -> None:
    for st in _STORES:
        try:
            st.db.close()
        except Exception:  # noqa: BLE001
            pass
    _STORES.clear()
    for d in _TEMP_DIRS:
        shutil.rmtree(d, ignore_errors=True)
    _TEMP_DIRS.clear()


def _fresh_store():
    """每个断言组用独立的临时库（互不污染）。"""
    import common_store
    importlib.reload(common_store)
    path = _mkdtemp("b15-probe-") / "inbox.db"
    return _store(common_store, path), path, common_store


def _add(s, mid: str, via: str = "inbox") -> None:
    s.add({"id": mid, "ts": f"2026-11-21T00:00:{mid[-1]}{mid[-1]}",
           "from": "probe-sender", "body": f"body-{mid}"}, via=via)


# ═══════════════════════════════ ① 四态矩阵 ═══════════════════════════════
def leg_four_states() -> None:
    s, _p, _m = _fresh_store()
    # ① 已读已呈递
    _add(s, "S1"); s.mark_read(["S1"]); s.mark_delivered(["S1"])
    # ② 事故形态：只读未呈递
    _add(s, "S2"); s.mark_read(["S2"])
    # ③ 未读未呈递
    _add(s, "S3")
    # ④ result 行
    _add(s, "S4", via="result")

    und = [r[0] for r in s.undelivered()]
    unr = [r[0] for r in s.unread()]

    check("S1" not in und, "①已读已呈递不该进 undelivered")
    check("S2" in und, "②事故形态（read=1 未呈递）必须进 undelivered")
    check("S3" not in und, "③未读（read=0）不该进 undelivered——那是 unread() 的职责")
    check("S4" not in und, "④result 行不该进 undelivered（回执留档不呈递）")
    check("S3" in unr, "③未读必须进 unread()（C-2 重放段既有语义）")
    check("S2" not in unr, "②已标读不该再进 unread()")


# ═══════════════════ ② 互斥性（消除顺序耦合——本批核心）═══════════════════
def leg_mutual_exclusion() -> None:
    s, _p, _m = _fresh_store()
    for i in range(1, 7):
        _add(s, f"M{i}")
    s.mark_read(["M1", "M2", "M3"])
    s.mark_delivered(["M1"])

    unr = {r[0] for r in s.unread()}

    if MUTATION == "no-read-filter":
        # 变异腿：用「只判 delivered_at IS NULL」的朴素谓词（去掉 read=1），
        # 这正是本批设计时被否决的写法。**预期互斥断言必红**——这是证明
        # 「互斥条件不是装饰」的可观测证据。
        with s._lock:   # noqa: SLF001  探针直查，模拟朴素谓词
            rows = s.db.execute(
                "SELECT id FROM messages"
                " WHERE delivered_at IS NULL AND via = 'inbox'").fetchall()
        und = {r[0] for r in rows}
        overlap = unr & und
        check(not overlap,
              f"〔变异 no-read-filter〕朴素谓词与 unread() 重叠={sorted(overlap)}"
              "——这证明 read=1 互斥条件是必需的（否则启动两段各打一次）")
        return

    und = {r[0] for r in s.undelivered()}
    check(not (unr & und),
          f"undelivered() 与 unread() 必须互斥（重叠={sorted(unr & und)}）"
          "——重叠会让启动路径两段各打一次，构成隐式顺序耦合")
    # 计数器与列表同口径
    check(s.count_undelivered() == len(und),
          f"count_undelivered()={s.count_undelivered()} 应与 undelivered() 长度 {len(und)} 一致")


# ═════════════════ ③ mark_delivered 幂等（不覆盖首次时刻）═════════════════
def leg_idempotent() -> None:
    s, path, _m = _fresh_store()
    _add(s, "I1"); s.mark_read(["I1"])

    if MUTATION == "overwrite-first":
        # 变异腿：用「无条件覆盖」的朴素 UPDATE（去掉 IS NULL 保护），
        # **预期幂等断言必红**。
        with s._lock:   # noqa: SLF001
            s.db.execute("UPDATE messages SET delivered_at = ? WHERE id = ?",
                         ("2000-01-01T00:00:00+00:00", "I1"))
            s.db.commit()
        first = _fetchone(path, "SELECT delivered_at FROM messages WHERE id='I1'")[0]
        with s._lock:   # noqa: SLF001
            s.db.execute("UPDATE messages SET delivered_at = ? WHERE id = ?",
                         ("2000-01-02T00:00:00+00:00", "I1"))
            s.db.commit()
        second = _fetchone(path, "SELECT delivered_at FROM messages WHERE id='I1'")[0]
        check(first == second,
              f"〔变异 overwrite-first〕朴素覆盖写会改掉首次呈递时刻"
              f"（{first} → {second}）——这证明 IS NULL 保护是必需的")
        return

    s.mark_delivered(["I1"])
    first = _fetchone(path, "SELECT delivered_at FROM messages WHERE id='I1'")[0]
    check(first is not None, "mark_delivered 后 delivered_at 应非 NULL")

    s.mark_delivered(["I1"])
    second = _fetchone(path, "SELECT delivered_at FROM messages WHERE id='I1'")[0]
    check(first == second,
          f"重复 mark_delivered 不得覆盖首次呈递时刻（{first} → {second}）")

    # 空列表安全
    s.mark_delivered([])


# ═════════════════ ④ 迁移 backfill（存量不重放风暴）═════════════════
def leg_backfill() -> None:
    """旧库（无 delivered_at 列）迁移后：read=1 存量必须被 backfill 为已呈递。

    ⭐ 这是 V-1-2 的「已呈递信不重放」在**升级场景**下的判据：
      本机实测两席 526/810 行存量全为 read=1 —— 不 backfill 即重放风暴。
    """
    import common_store
    importlib.reload(common_store)
    path = _mkdtemp("b15-probe-old-") / "old.db"
    con = sqlite3.connect(path)
    con.execute("""CREATE TABLE messages (
        id TEXT PRIMARY KEY, ts TEXT NOT NULL, sender TEXT NOT NULL,
        recipient TEXT, body TEXT NOT NULL, reply_to TEXT,
        via TEXT NOT NULL DEFAULT 'inbox', received_at TEXT NOT NULL,
        read INTEGER NOT NULL DEFAULT 0, kind TEXT)""")
    for i, rd in enumerate([1, 1, 0]):
        con.execute("INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (f"old{i}", f"2026-11-20T00:00:0{i}", "main", None,
                     f"b{i}", None, "inbox", f"2026-11-20T00:00:1{i}", rd, None))
    con.commit()
    con.close()

    if MUTATION == "backfill-removed":
        # 变异：跳过 Stack 迁移的 backfill 语义（直接 ALTER，不 UPDATE）
        con = sqlite3.connect(path)
        con.execute("ALTER TABLE messages ADD COLUMN delivered_at TEXT")
        con.commit(); con.close()
    else:
        _store(common_store, path)   # 触发迁移（含 backfill）

    rows = _fetchall(path,
                     "SELECT id, read, delivered_at FROM messages ORDER BY id")
    for mid, rd, dl in rows:
        if rd == 1:
            check(dl is not None,
                  f"存量已读信 {mid} 迁移后必须 backfill 为已呈递"
                  "（否则升级首挂载重放风暴）")
        else:
            check(dl is None, f"存量未读信 {mid} 迁移后 delivered_at 应保持 NULL")

    # 迁移幂等：二次开库不报错、不改变结果
    if MUTATION != "backfill-removed":
        _store(common_store, path)
        rows2 = _fetchall(path,
                          "SELECT id, delivered_at FROM messages ORDER BY id")
        check(rows2 == [(r[0], r[2]) for r in rows],
              "二次开库（迁移幂等）不得改变 delivered_at 值")


# ═════════════════ ⑤ 兜底重放语义（只标 delivered 不标 read）═════════════════
def leg_backfill_semantics() -> None:
    """兜底段打印后只标 delivered_at、read 保持 1（主裁 ae4b8667 批复）。"""
    s, path, _m = _fresh_store()
    _add(s, "B1"); s.mark_read(["B1"])
    und_before = [r[0] for r in s.undelivered()]
    check("B1" in und_before, "前置：B1 应处于「已读未呈递」")

    # 模拟兜底段动作：只标 delivered
    s.mark_delivered(["B1"])
    row = _fetchone(path, "SELECT read, delivered_at FROM messages WHERE id='B1'")
    check(row[0] == 1, "兜底段不得改 read（本就 read=1，语义是「人/会话已消费」）")
    check(row[1] is not None, "兜底段必须标 delivered_at")
    check("B1" not in [r[0] for r in s.undelivered()],
          "兜底后 B1 必须出列（否则会无限重放）")


def main() -> int:
    legs = [
        ("① 四态矩阵", leg_four_states),
        ("② 互斥性", leg_mutual_exclusion),
        ("③ 幂等性", leg_idempotent),
        ("④ 迁移 backfill", leg_backfill),
        ("⑤ 兜底语义", leg_backfill_semantics),
    ]
    print(f"=== b15 呈递状态探针（{len(legs)} 腿）"
          + (f"［变异={MUTATION}］" if MUTATION else "") + " ===")
    try:
        for name, fn in legs:
            before = len(_failures)
            try:
                fn()
            except Exception as exc:  # noqa: BLE001  探针自身异常=环境错
                print(f"  ✗ {name} 抛异常：{type(exc).__name__}: {exc}")
                return 2
            bad = len(_failures) - before
            print(f"  {'✓' if bad == 0 else '✗'} {name}"
                  + (f"（{bad} 条失败）" if bad else ""))
    finally:
        _cleanup()

    print(f"\n检查项 {_checks} 条，失败 {len(_failures)} 条")
    for f in _failures:
        print(f"  ✗ {f}")
    if _failures:
        print("\n结果：红（呈递语义契约被破坏）")
        return 1
    print("结果：全绿（呈递语义契约成立）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

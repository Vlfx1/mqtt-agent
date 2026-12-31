"""cli 领域 case 第 3 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import re
import shutil
import subprocess
import time
from matrix.core import CaseError, SCRATCH_NS, WAIT, _cfg_of, expect, wait_online
from matrix.fixtures import _ensure_sender_fixture, _inbox_db, _pair_await_pending, _pair_send_raw, _set_daemon_flag
from matrix.v2_test_receiver import _pair_drain, _pair_keep_sender_alive, _pair_receiver_pull, spawn_receiver
from matrix.paths import APP_DIR, HERE



def case_pairing_merge_window_acks(env: Env) -> None:
    """多封到达护栏：同批/补投多封 ⇒ **每封各得一条 ack**，逐条闭合。

    ★ 固化 coord 的排除实验（2026-11-07 实跑）：同窗口 2 封 / 离线补投 2 封 /
      补投 6 封，四种场景实测「一信一条 ack、pending 全闭」。
      ⇒ 本护栏防的是「多信只 ack 末条」这类回归。
    ★ 这是**否定式结论的固化**：当初为排除嫌疑而做的实验，
      正是防它日后悄悄回来的护栏。

    ── 批19 T1（R-1，A1）窗结构重排（spec §六-5 点名改写）──────────────
    本格断言**不变**（每封各得一条 ack + 逐条闭合），变的是「怎么让三封都
    被处理」：合并窗退役后 pull 呈递 1 封即退，逐条 `sleep(0.1)` 连发的第 2/3
    封可能落在进程已退出之后 ⇒ 它们在 broker 的持久会话里排队，须**再次挂载**
    才会被投递与 ack。故本格改为：
      ① 三封连发 → drain → 期望「本窗内已到的那批」闭合；
      ② 再重挂至多 N 次，直至三封 pending 全闭或超时；
      ③ 断言「每封各一条 ack」（不是「只末条 ack」——本格的本体判据）。
    ⇒ 关键：ack 在 `_claim_present()` 闸门**之前**发生（P-2 两列动作表），
       所以「未呈递」不影响 ack —— 若实现把 ack 挪到闸门之后，本格必红。
    """
    rc, _, _ = env.register("tmp-pair-s6")
    expect(rc == 0, "register 发送席失败")
    rc, _, _ = env.register("tmp-pair-r6")
    expect(rc == 0, "register 收信席失败")
    cfg_tx = _cfg_of(env, "tmp-pair-s6")
    cfg_rx = _cfg_of(env, "tmp-pair-r6")
    _set_daemon_flag(cfg_rx, "ack_on_receipt", "true")

    def _drain_until_all_acked(mids: list[str], rounds: int, tag: str) -> None:
        """重挂收信 pull 直至全部 pending 闭合（或轮次耗尽）。

        ⚠️ 批19 实测教训：不能直接用 `_pair_receiver_pull` 重挂——它内部
          `wait_online()` 要求席位进入 online，但**队列里有积压信时 pull
          挂上即呈递即退出**（单封制），`wait_online` 轮询 20s 全程抓不到
          online ⇒ CaseError「20s 内未上线」（本格第一版实测即此红）。
        ⇒ 这里改用**直接 subprocess 跑 pull + 等它自己退出**，不要求观察
          online。单封制下「队列非空 ⇒ rc0」「队列空 ⇒ rc4」就是排空判据。
        """
        def _one_pull(timeout_s: str) -> int:
            p = spawn_receiver(env, cfg_rx, timeout=timeout_s,
                               exit_on_message=True, quiet=True)
            try:
                return p.wait(timeout=40)
            except subprocess.TimeoutExpired:
                p.kill()
                return 4

        for _ in range(rounds):
            if all(_pair_await_pending(env, "tmp-pair-s6", m, timeout=1) is not None
                   for m in mids):
                break
            if _one_pull("4") == 4:          # rc4 = 队列已空，无需再挂
                break
            time.sleep(0.3)
        for mid in mids:
            cat = _pair_await_pending(env, "tmp-pair-s6", mid, timeout=12)
            expect(cat is not None,
                   f"{tag}：{mid[:8]} 应逐条闭合（一信一条 ack），实得 {cat!r}")

    # 三封投递给**在线**的收信席（同批突发）
    p = _pair_receiver_pull(env, "tmp-pair-r6", cfg_rx)
    _stop_tx: list = []
    _pair_keep_sender_alive(env, "tmp-pair-s6", cfg_tx, _stop_tx)
    mids: list[str] = []
    for i in range(3):
        mids.append(_pair_send_raw(env, "tmp-pair-s6", "tmp-pair-r6", f"pair-mw-{i}"))
        time.sleep(0.1)
    _pair_drain(p)
    _drain_until_all_acked(mids, rounds=4, tag="多封护栏")
    print(f"      · 多封护栏：{len(mids)} 封投递，逐条闭合")

    # 离线补投批：收信席离线时投 3 封 → 上线后逐窗补投 ⇒ 仍应逐条闭合
    time.sleep(0.5)
    mids2: list[str] = []
    for i in range(3):
        mids2.append(_pair_send_raw(env, "tmp-pair-s6", "tmp-pair-r6", f"pair-mw-offline-{i}"))
        time.sleep(0.1)
    time.sleep(0.5)
    _drain_until_all_acked(mids2, rounds=4, tag="多封护栏（离线补投批）")
    print(f"      · 多封护栏：离线补投 {len(mids2)} 封，逐条闭合")
    _stop_tx.append(1)




# ---------------------------------------------------------------- v0.3.4 配带小修格

def case_wal_pragma_concurrent(env: Env) -> None:
    """小修①（工单 §七-1）：journal_mode=WAL 并发开库锁护栏。

    背景（coord ③ 槽实测）：多进程/多线程同时首次开库时，`PRAGMA
    journal_mode=WAL` 抢写锁会抛 `database is locked` ⇒ Store 构造当场炸。
    修法 = _ensure_wal_journal_mode 短等重试（journal_mode 重复设置幂等）。

    三层断言（分支确定性 + 真并发 + 结构无损）：
      ① stub 分支锁：locked×2 ⇒ 重试 3 次短等 2 回后成功；非竞态错误 ⇒
         立即原样抛（判据⑪②：不许放行）；耗尽 ⇒ 抛（带 from 链）。
         分支测试口径沿 _ensure_full_body_column 家族（P2-1 a 案）。
      ② 真并发 N=6 线程同时构造 Store 开**同一**新库 ⇒ 零异常、
         journal_mode 终态 = wal（参考 coord ③ 槽 6 线程并发开库法）。
      ③ 并发后库结构无损：两表可写可读、settle 三列齐（迁移链没被竞态打断）。

    ⭐ 判据权重注记（槽① P3-2，exp 审查 + 主裁 01bde291 裁定）：**stub 分支
    锁为主判据，真并发为辅证**——② 的锁窗是亚秒级时序，单轮 6/6 全绿可能
    只是没撞上（假绿形态）；真正把「重试逻辑存在且分支正确」钉死的是 ① 的
    确定性注入（locked×2/非竞态抛/耗尽抛），错误修法（无重试）在 ① 必红。
    ② 要多轮或配错误变体才有区分度（coord 历史 wal 并发探针 5 轮口径同理）。
    """
    import sqlite3
    import threading
    from common_store import Store, _ensure_wal_journal_mode

    # ① stub 分支锁（与 _ensure_full_body_column 家族同款注入形态）
    class _StubCon:
        """execute 前 n 次抛指定错误、之后「成功」。"""
        def __init__(self, errors):
            self._errors = list(errors)
            self.calls = 0
        def execute(self, sql):
            self.calls += 1
            if self._errors:
                raise self._errors.pop(0)
            return iter([])

    st = _StubCon([sqlite3.OperationalError("database is locked")] * 2)
    waits: list = []
    _ensure_wal_journal_mode(st, sleep=waits.append)
    expect(st.calls == 3 and len(waits) == 2,
           f"locked 分支应重试 3 次共短等 2 回，实得 calls={st.calls} waits={len(waits)}")

    st = _StubCon([sqlite3.OperationalError("unable to open a file")])
    try:
        _ensure_wal_journal_mode(st, sleep=lambda _s: None)
        expect(False, "非竞态错误必须抛出（不许放行）")
    except sqlite3.OperationalError as exc:
        expect("unable to open" in str(exc), f"应原样抛真异常：{exc}")

    st = _StubCon([sqlite3.OperationalError("database is locked")] * 40)
    try:
        _ensure_wal_journal_mode(st, sleep=lambda _s: None, attempts=3)
        expect(False, "重试耗尽必须抛")
    except sqlite3.OperationalError as exc:
        expect("重试" in str(exc), f"耗尽应报重试窗口：{exc}")

    # ② 真并发：6 线程同时构造 Store 开同一新库（首次开库锁窗最宽）
    db_path = env.tmp / "wal-concurrent.db"
    errors: list = []
    barrier = threading.Barrier(6)
    stores: list = []
    lock = threading.Lock()

    def open_store():
        try:
            barrier.wait(timeout=10)
            s = Store(db_path)
            with lock:
                stores.append(s)
        except Exception as exc:            # noqa: BLE001 —— 就是要收全部异常
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=open_store) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    expect(not errors, f"N=6 并发开库应零异常，实得 {len(errors)} 个：{errors[:3]!r}")
    expect(len(stores) == 6, f"6 个 Store 应全部构造成功，实得 {len(stores)}")

    # ③ 结构无损：终态 journal_mode=wal；两表可写可读；settle 三列齐
    mode = stores[0].db.execute("PRAGMA journal_mode").fetchone()[0]
    expect(str(mode).lower() == "wal", f"并发后 journal_mode 应为 wal，实得 {mode!r}")
    stores[0].add({"id": "w" * 32, "from": "peer", "to": "me", "body": "wal-③"})
    stores[0].record_pending("w" * 32, "peer", "wal-③")
    cols = {r[1] for r in stores[0].db.execute("PRAGMA table_info(pending_outbox)")}
    expect({"full_body", "settle_at", "settle_evidence", "settle_source"} <= cols,
           f"并发开库后迁移列缺失：{sorted(cols)}")
    row = stores[0].db.execute(
        "SELECT body FROM messages WHERE id = ?", ("w" * 32,)).fetchone()
    expect(row and row[0] == "wal-③", f"并发后写入应可读，实得 {row!r}")
    for s in stores:
        s.db.close()












def case_pending_keep_days_floor(env: Env) -> None:
    """小修④（主裁 90f937c6 采 exp P 项）：clean_expired_pending keep_days≤0 拒绝。

    exp 实测隔离库 keep_days=-1 ⇒ deleted=1——负值让「sent_at 比 keep_days 天
    更旧」条件恒真，**未闭合的 pending 整表误删**（受害者连超时提醒都失去）。
    面板 --prune-window 已有 ≥1 护栏；本护栏补 Store 直调路径（纵深防御）。
    判定：
      ① keep_days=-1 ⇒ ValueError，且**一行未删**（账完好）；
      ② keep_days=0 ⇒ 同样拒绝（≤0 统一口径，0 也是条件恒真）；
      ③ 正常路径回归：keep_days=7 陈旧未闭行照删、settle 行保留（v0.3.3 语义）。
    """
    from common_store import Store

    db = env.tmp / "keep-floor.db"
    st = Store(db)
    st.record_pending("a" * 32, "peer", "open-1", sent_at="2020-01-01T00:00:00+08:00")
    st.record_pending("b" * 32, "peer", "settle-keep", sent_at="2020-01-01T00:00:00+08:00")
    st.settle_pending(["b" * 32], "floor-③凭证")

    for bad in (-1, 0, -0.5):
        try:
            st.clean_expired_pending(keep_days=bad)
            expect(False, f"keep_days={bad} 必须 ValueError 拒绝")
        except ValueError as exc:
            expect("keep_days" in str(exc), f"拒绝信息应点名 keep_days：{exc}")
    # ①② 拒绝后账完好：两行都在、settle 行凭证未动
    rows = st.db.execute(
        "SELECT msg_id, settle_at FROM pending_outbox ORDER BY msg_id").fetchall()
    expect(len(rows) == 2, f"拒绝路径不得删任何行，实得 {rows!r}")

    # ③ 正常回归：keep_days=7 删陈旧未闭行（a…），保留 settle 行（b…）
    deleted = st.clean_expired_pending(keep_days=7)
    expect(deleted == 1, f"正常路径应恰删 1 行（陈旧未闭），实得 {deleted}")
    left = st.db.execute("SELECT msg_id FROM pending_outbox").fetchall()
    expect(len(left) == 1 and left[0][0] == "b" * 32,
           f"settle 行必须保留（凭证侧档），实得 {left!r}")
    st.db.close()





"""cli 领域 case 第 1 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import stat
import subprocess
import sqlite3
import time
from matrix.core import CaseError, SCRATCH_NS, _cfg_of, _rmtree_collect, expect, wait_online
from matrix.fixtures import _ensure_sender_fixture
from matrix.v2_test_receiver import spawn_receiver

    #   inbox.db/-wal/-shm 占用报失败（本批首跑 18 项清单点名 tmp-a 席库即此源）


















# ---------------------------------------------------------------- v0.3.7 T-2 cleanup 注入两族
#
# spec T-2b（exp P2-5 采纳，消解 v1 自相矛盾）：两族分开两格各验各行为——
#   只读族 = **正向断言**（chmod 自愈后清理成功、零残留、零失败上报）；
#   句柄占用族 = **负向断言**（chmod 无效，失败必现清单；句柄释放后自愈）。
# 夹具在 env.tmp 下自建自清，进程内直调 _rmtree_collect（cleanup 的真实调用面）
# ——不真弄坏本矩阵自己的 tmp（那会让验收跑本身带失败，判读污染）。

def case_cleanup_readonly_selfheal(env: Env) -> None:
    """T-2b 只读族（正向）：树内文件全置只读 ⇒ _rmtree_collect 的 chmod 自愈
    应删净整树且**零失败上报**（v1 旧形态「只读注入报失败」被 T-2b 自愈消解，
    故改正向——测的是「自愈成功」而非「失败可见」，两族判据不同）。"""
    import tempfile as _tf
    d = Path(_tf.mkdtemp(prefix="cleanup-ro-", dir=str(env.tmp)))
    (d / "sub").mkdir()
    f1 = d / "ro.txt"
    f2 = d / "sub" / "ro2.txt"
    for f in (f1, f2):
        f.write_text("x", encoding="utf-8")
        f.chmod(stat.S_IREAD)                     # Windows 只读 object 源之一
    fails = _rmtree_collect(d)
    expect(fails == [], f"只读树应被 chmod 自愈删净（零失败上报），实得 {fails}")
    expect(not d.exists(), f"自愈后不应有残留：{d}")

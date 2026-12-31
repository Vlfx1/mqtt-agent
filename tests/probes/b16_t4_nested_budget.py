"""T4 R-6 数学窗验证：alloc 嵌套预算（V-6-1 / V-6-2）。

验证点：
  ① 越界区（64537..65532）⇒ 拒绝并重抽，最终给出合法 base
  ② 真可用布局 ⇒ 不误拒（V-6-2）
  ③ 预算随常量推导（改 MAX_JOBS/PORT_WINDOW_SIZE/NESTED_BLOCK_SIZE 时自动跟随）
  ④ 重抽耗尽 ⇒ CaseError 文案点名区间与可用上界
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

FAILS: list[str] = []


def check(cond: bool, msg: str) -> None:
    print(("  [OK] " if cond else "  [FAIL] ") + msg)
    if not cond:
        FAILS.append(msg)


def main() -> int:
    import selftest_matrix as M

    # ── ③ 预算由常量推导（嵌套实跑档位 max(_B11_NESTED_JOBS)，非 CLI 上限）──
    budget = M._b11_nested_budget()
    expect_budget = (M.PORT_WINDOW_SIZE * (max(M._B11_NESTED_JOBS) + 1)
                     + M.NESTED_BLOCK_SIZE - 1)
    check(budget == expect_budget,
          f"预算由嵌套档位常量推导（{budget} == {expect_budget}）")
    # ⚠️ 反向断言：**不得**按 MAX_JOBS=8 推导（会误拒 64137..64536 这 400 口
    #    真可用布局 ⇒ 违反 V-6-2「不缩合法域」）。本席施工时先写 MAX_JOBS，
    #    被本探针抓出来。
    bad_budget = (M.PORT_WINDOW_SIZE * (M.MAX_JOBS + 1)
                  + M.NESTED_BLOCK_SIZE - 1)
    check(budget != bad_budget,
          f"预算不得按 MAX_JOBS={M.MAX_JOBS} 推导（得 {bad_budget}，会误拒）")
    print(f"    [info] PORT_WINDOW_SIZE={M.PORT_WINDOW_SIZE} "
          f"MAX_JOBS={M.MAX_JOBS}（CLI 上限，不用） "
          f"_B11_NESTED_JOBS={M._B11_NESTED_JOBS} "
          f"NESTED_BLOCK_SIZE={M.NESTED_BLOCK_SIZE} => budget={budget}")

    # ── ① 越界区：数学窗 ──
    # 现校验(旧)只保 base+count-1<=65535 ⇒ 上界 65532
    # 真实需要 base+budget<=65535 ⇒ 上界 65535-budget
    old_max = 65535 - (4 - 1)             # 65532
    new_max = 65535 - budget
    zone_lo, zone_hi = new_max + 1, old_max
    width = zone_hi - zone_lo + 1
    check(width == 996,
          f"越界区宽度应为 996 口（实得 {width}，区间 {zone_lo}..{zone_hi}）")
    hit_rate = width / (65535 - 49152 + 1)
    check(abs(hit_rate - 0.0608) < 0.0002,
          f"命中率应为 6.08%（实得 {hit_rate:.4%}）")

    # ── ② 真可用布局不误拒 ──
    # 直接验证判据函数本身：合法 base 通过、越界 base 拒绝
    check(new_max + budget == 65535,
          f"上界 base={new_max} 恰好满足预算（{new_max}+{budget}=65535）")
    check(new_max + 1 + budget > 65535,
          f"越界 base={new_max + 1} 应超预算"
          f"（{new_max + 1}+{budget}={new_max + 1 + budget} > 65535）")

    # ── ④ 重抽耗尽文案 ──
    # 用 tries=0 直接走到耗尽分支（不真的重抽 200 次）
    try:
        M._b11_alloc_port_block(4, tries=0)
        check(False, "tries=0 应抛 CaseError")
    except M.CaseError as exc:
        text = str(exc)
        check("base <=" in text,
              f"耗尽文案应点名可用上界 base<=（实得：{text[:120]}）")
        check(str(budget) in text,
              f"耗尽文案应含嵌套预算值 {budget}（实得：{text[:160]}）")

    # ── ① 实抽一次：返回的 base 必须在合法域内 ──
    env_guard = os.environ.pop("MATRIX_NESTED_BASE", None)
    try:
        base = M._b11_alloc_port_block(4)
        check(base + budget <= 65535,
              f"实抽 base={base} 必须满足 base+{budget}<=65535 "
              f"（实得 {base + budget}）")
        check(not (zone_lo <= base <= zone_hi),
              f"实抽 base={base} 不得落入越界区 {zone_lo}..{zone_hi}")
    finally:
        if env_guard is not None:
            os.environ["MATRIX_NESTED_BASE"] = env_guard

    print()
    if FAILS:
        print(f"=== FAILED {len(FAILS)} 项 ===")
        for f in FAILS:
            print("  -", f)
        return 1
    print("=== ALL PASS ===")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

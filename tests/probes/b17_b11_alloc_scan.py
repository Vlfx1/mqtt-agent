"""批17 R-1 d) 探针：`_b11_alloc_port_block` 顺序分配器依赖（V-1-0 验收载体）。

批17 主裁 D-10 预裁（0d9231fb）+ exp f3781bdc 前置验证：
  · 注入点 = **形态 A**（模块级 monkey-patch `_free_port`，零签名变更）
  · 探针**只写探针不修本体**（D-9：修复本体等 spec 立条后槽内做）
  · 双模式沿批16 `b16_v11_red_anchor.py` 先例

════ 缺陷本体（批17 D-8 定性）════
Windows 临时端口是**顺序分配**（`bind(("127.0.0.1", 0))` 每次 +1）。原实现：

    for _ in range(tries):
        base = _free_port()
        if base > max_base:
            continue          # ← 在顺序分配器上不是「重抽」，是「前进到下一个号」

游标一旦越过 `max_base`（= 65535 - budget = 64536），200 次「重抽」= 直线
前进 200 步，**全部落在越界区** ⇒ 100% 失败。这不是概率假红，是确定性失败
（批16 串行验收因 bind 次数少、游标走得慢而未暴露；`--jobs 4` 下 4 worker +
嵌套子矩阵并发 bind(0) 把游标推高即触发）。

实测证据（exp f3781bdc）：真推游标 10003 次（54442 → 64537）后调
`_b11_alloc_port_block(4)` ⇒ CaseError（最近一次落越界区 base=64738）。

════ 四条腿 ════
  腿① 缺陷复现红锚：mock 200 个越界值 ⇒ **修复前**必抛 CaseError（红锚成立）
  腿② 修法验证绿腿：mock 同输入 ⇒ **修复后**应走 scan-path 返回合法 base
  腿③ 变异可红自证：monkey-patch 一个「去掉 break」的实现 ⇒ 必须复现 CaseError
      （防「修了但断言没判别力」——批16 T5 自证腿恒真案的同款纪律）
  腿④ 快路径不退化：mock 合法低段值 ⇒ 应走 fast-path 返回（不走 scan）

════ 双模式 ════
  绿腿模式（默认，spec 落条修复后应为绿）：
      python -I tests/probes/b17_b11_alloc_scan.py
      期望：四腿全过，=== ALL PASS ===，rc=0
  红锚模式（修复前留证）：
      B17_EXPECT_RED=1 python -I tests/probes/b17_b11_alloc_scan.py
      期望：腿① 通过（缺陷仍在=红锚成立）、腿② 失败（修法未落地）、
            腿③④ 通过，=== RED ANCHOR HOLDS ===，rc=0
  两模式下 rc 都是 0 表示「探针自身的判据自洽」；rc=1 表示探针发现不一致
  （修复前后都不该出现——出现即探针或代码有问题）。

⚠️ mock 生效断言（主裁 0d9231fb 采纳入腿①）：
  patch 后先调一次 `_free_port()` 确认返回 mock 值；不生效立即 fail。
  防「将来有人把 _free_port 改成默认参数绑定（def f(fp=_free_port)）」导致
  mock 静默失效、探针静默变绿的无声失效。

⚠️ 本机坑（批16 实测）：`python -I` 忽略 PYTHONIOENCODING ⇒ stdout 回落 gbk，
  中文输出抛 UnicodeEncodeError ⇒ 矩阵格误判。显式 reconfigure。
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
EXPECT_RED = os.environ.get("B17_EXPECT_RED") == "1"


def check(cond: bool, msg: str) -> None:
    print(("  [OK] " if cond else "  [FAIL] ") + msg)
    if not cond:
        FAILS.append(msg)


def note(label: str, msg: str) -> None:
    print(f"  [{label}] {msg}")


# ── mock 夹具：受控 _free_port ──────────────────────────────────────

class MockFreePort:
    """把模块级 `_free_port` 替换为受控序列的可重入上下文管理器。

    ⭐ `repeat=True`（默认）时序列**循环/无限延展**，语义与真实顺序分配器
    同构：游标越过 max_base 后，每次 bind(0) 都给越界值——**无限多**。
    这不是细节，是红锚判别力的关键：
      · 有限序列 ⇒ mock 先耗尽 ⇒ StopIteration ⇒ 测的是「夹具用完了」，
        不是「实现没有预算判定」——红锚会以错误的方式成立（本席首版即此误）。
      · 无限越界序列 ⇒ 实现若真的 continue 200 次，就会像真机一样抛 CaseError。
    `repeat=False` 仅供需要精确控制调用次数的腿④ 用。
    """

    def __init__(self, M, spec_vals: list[int], *, repeat: bool = True):
        assert spec_vals, "mock 序列不得为空"
        self.M = M
        self.vals = list(spec_vals)
        self.repeat = repeat
        self.calls = 0
        self._orig = None

    def __enter__(self):
        self._orig = self.M._free_port
        vals = self.vals

        def _mock() -> int:
            self.calls += 1
            if self.repeat:
                # 循环：模拟「顺序分配器越界后继续前进，仍越界」
                return vals[self.calls % len(vals)]
            if self.calls <= len(vals):
                return vals[self.calls - 1]
            raise StopIteration(f"mock 有限序列已耗尽（{len(vals)} 个）")

        self.M._free_port = _mock
        return self

    def __exit__(self, *exc):
        self.M._free_port = self._orig
        return False


def _alloc_raising(M, count: int) -> tuple[bool, str]:
    """调 _b11_alloc_port_block，返回 (是否抛 CaseError, 异常摘要或返回值)。"""
    try:
        base = M._b11_alloc_port_block(count)
        return False, f"返回 base={base}"
    except M.CaseError as exc:
        return True, str(exc)
    except StopIteration:
        # 只在腿④ 的有限序列路径出现（repeat=False），这里出现即夹具/config 误用
        return False, "StopIteration（mock 有限序列耗尽——夹具误用，见腿④）"


def main() -> int:  # noqa: C901 — 四腿线性展开，可读性优先
    import selftest_matrix as M

    budget = M._b11_nested_budget()
    max_base = 65535 - budget
    print("== 批17 R-1 d) 探针：_b11_alloc_port_block 顺序分配器依赖 ==")
    print(f"   budget={budget}  max_base={max_base}  "
          f"模式={'红锚（修复前）' if EXPECT_RED else '绿腿（修复后）'}")

    # 越界值序列：全部 > max_base（模拟游标已过线）
    over_vals = [max_base + 400 + i for i in range(200)]
    assert all(v > max_base for v in over_vals), "夹具自检：越界值必须全越界"

    # ── 腿① 缺陷复现红锚 + mock 生效断言 ──
    print("\n[腿①] 缺陷复现（mock 200 个越界值 ⇒ 修复前必抛 CaseError）")
    with MockFreePort(M, over_vals) as mock:
        # mock 生效断言（防无声失效）：先调一次确认返回 mock 值，
        # 随后重置计数——否则这次探测会被计入「实现调用了几次」。
        probe_val = M._free_port()
        effective = probe_val == over_vals[1]      # 第 1 次调用 → vals[1]
        check(effective,
              f"mock 必须生效（调用应返回受控越界值 {over_vals[1]}，实得 {probe_val}）"
              f" —— 不生效说明 `_free_port` 改为默认参数绑定等，mock 静默失效")
        if not effective:
            print("  ↳ 致命：mock 不生效，后续腿无意义，立即中止")
            return 1
        mock.calls = 0                              # 探测不计入实现调用数
        raised, detail = _alloc_raising(M, 4)
        calls_leg1 = mock.calls
    note("info", f"腿① 实现调用 _free_port {calls_leg1} 次；结果：{detail[:120]}")

    if EXPECT_RED:
        check(raised, f"红锚模式：修复前应抛 CaseError（实得：{detail[:100]}）")
    else:
        check(not raised,
              f"绿腿模式：修复后不应抛 CaseError（实得：{detail[:160]}）")

    # ── 腿② 修法验证：越界后应走 scan-path 拿到合法 base ──
    print("\n[腿②] 修法验证（同 mock 输入 ⇒ 修复后应走 scan-path 返回合法 base）")
    if EXPECT_RED:
        note("skip", "红锚模式下腿② 预期失败/不适用（修法未落地）")
    else:
        with MockFreePort(M, over_vals):
            raised2, detail2 = _alloc_raising(M, 4)
        if raised2:
            check(False, f"修复后应能 scan 出合法 base（实得 CaseError：{detail2[:160]}")
        else:
            base = int(detail2.split("=")[-1])
            check(base <= max_base,
                  f"scan-path base={base} 必须 <= max_base={max_base}")
            check(base + budget <= 65535,
                  f"scan-path base={base} + budget={budget} = "
                  f"{base + budget} 必须 <= 65535")
            check(M._b11_block_free(base, 4),
                  f"scan-path base={base} 起连续 4 口必须空闲")

    # ── 腿③ 变异可红自证：去掉 break 的实现必须复现缺陷 ──
    print("\n[腿③] 变异可红自证（monkey-patch「去掉 break」⇒ 必须复现 CaseError）")

    def alloc_no_break(count: int = 4, tries: int = 200) -> int:
        """**变异实现**：语义等同原缺陷版（越界后 continue 而非 break）。"""
        last_reject = None
        for _ in range(tries):
            base = M._free_port()
            if base > max_base:
                last_reject = base
                continue                     # ← 变异点：不 break，继续前进
            if base + count - 1 <= 65535 and M._b11_block_free(base, count):
                return base
        raise M.CaseError(
            f"[变异版] {tries} 次尝试未找到可用基址"
            f"（约束：base <= {max_base}；最近一次落越界区 base={last_reject}）")

    orig = M._b11_alloc_port_block
    M._b11_alloc_port_block = alloc_no_break
    try:
        with MockFreePort(M, over_vals):
            mutant_raised, mutant_detail = _alloc_raising(M, 4)
    finally:
        M._b11_alloc_port_block = orig
    check(mutant_raised,
          f"变异实现（无 break）必须复现缺陷（实得：{mutant_detail[:140]}）"
          f" —— 若此处通过，说明探针判据无判别力")

    # ── 腿④ 快路径不退化：合法低段值应直接返回（不走 scan）──
    print("\n[腿④] 快路径不退化（mock 合法低段值 ⇒ 应走 fast-path 直接返回）")
    good_vals = [21000, 21100, 21200]
    with MockFreePort(M, good_vals, repeat=False) as mock4:
        raised4, detail4 = _alloc_raising(M, 4)
        calls4 = mock4.calls
    if raised4:
        check(False, f"合法低段值不应失败（实得：{detail4[:160]}）")
    else:
        first = good_vals[0]
        got = int(detail4.split("=")[-1])
        check(got == first,
              f"快路径应返回首个合法值 {first}（实得 {got}）"
              f" —— 若返回别的值说明快路径被 scan 覆盖，属性能退化")
        check(calls4 == 1,
              f"快路径应只调用 _free_port 一次（实得 {calls4} 次）")

    # ── 汇总 ──
    print()
    if EXPECT_RED:
        # 红锚模式判据（三条同时成立才算红锚）
        #   ① 腿① 过了 ⇒ 缺陷在修复前确实可复现（红锚成立的核心）
        #   ② 腿② 被 skip（不是 fail）⇒ 修法确实未落地
        #   ③ 腿③④ 无失败 ⇒ 探针自身判据健康（不是靠断言失效「凑」出的红）
        leg1_ok = not any("红锚模式：修复前应抛 CaseError" in f for f in FAILS)
        healthy = not FAILS          # 红锚模式下腿② skip 不入 FAILS
        if not leg1_ok:
            print("=== 红锚不成立：修复前未复现 CaseError ===")
            print("    （若修复已落地，请去掉 B17_EXPECT_RED 用绿腿模式）")
            return 1
        if not healthy:
            print("=== 红锚不成立：腿③④ 有失败项（探针判据自身不健康）===")
            for f in FAILS:
                print("  -", f)
            return 1
        print("=== RED ANCHOR HOLDS（缺陷已复现，修法未落地）===")
        print("    腿① 红锚成立 / 腿② skip（修法未落地）/ 腿③④ 健康")
        return 0

    if FAILS:
        print(f"=== FAILED {len(FAILS)} 项 ===")
        for f in FAILS:
            print("  -", f)
        return 1
    print("=== ALL PASS ===")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

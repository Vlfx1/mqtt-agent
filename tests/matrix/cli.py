"""CLI：banner/入口守卫/clean-tree gate/参数解析/main。"""
from __future__ import annotations

import sys
from pathlib import Path
import argparse
import os
from matrix.core import check_clean_tree
from matrix.deps import CASES, CASE_DEPENDS, FIXTURE_PROVIDERS, resolve_case_order
from matrix.paths import APP_DIR, ASSETS_DIR, BANNER_PROBES, GUARD_REFUSAL_TAG, GUARD_ROUTE_ASSETS, GUARD_WEBUI_ASSETS, HERE, TESTS_DIR
from matrix.serial import _run_serial
from matrix.supervisor import MAX_JOBS, _run_parallel, _validate_jobs_layout
from matrix.worker import _run_worker
from matrix.tiers import FULL_ONLY_CASES, TIERS



def _entry_md5() -> str:
    """副本指纹：薄入口 + 全包 `tests/matrix/**/*.py` 的清单 md5（批27 T0）。

    坑 31 的判据从「单文件 md5」升级为「入口+拆分模块清单」——拆分后只 hash
    入口会把 99% 的判据面漏掉（同入口 md5 ≠ 同被测面）。失败不致命：打 '?'。
    """
    try:
        import hashlib
        h = hashlib.md5()
        entry = TESTS_DIR / "selftest_matrix.py"
        h.update(entry.read_bytes())
        for p in sorted((TESTS_DIR / "matrix").rglob("*.py")):
            h.update(p.relative_to(TESTS_DIR).as_posix().encode("utf-8"))
            h.update(p.read_bytes())
        return h.hexdigest()
    except OSError:
        return "?"




def _layout_complete() -> tuple[bool, list[str]]:
    """入口守卫判定：返回 (是否完整检出, 缺失项清单)。纯 Path stat，零副作用。"""
    missing = [str(p.relative_to(HERE)) for p in GUARD_WEBUI_ASSETS if not p.is_file()]
    if not any(p.is_file() for p in GUARD_ROUTE_ASSETS):
        missing.append("webui/js/pages/routes.js（或兼容名 route.js）")
    return (not missing), missing




def default_jobs(cpu_count=None) -> int:
    """批54 T2：自适应默认并行度（MATRIX_JOBS 优先，非法值抛 ValueError）。

    公式：min(6, max(1, (cpu_count or os.cpu_count() or 4) // 2))。
    """
    raw = os.environ.get("MATRIX_JOBS", "").strip()
    if raw:
        try:
            jobs = int(raw)
        except ValueError:
            raise ValueError(f"MATRIX_JOBS 非整数：{raw!r}（须 1..{MAX_JOBS}）") from None
        if not (1 <= jobs <= MAX_JOBS):
            raise ValueError(f"MATRIX_JOBS 越界：{jobs}（须 1..{MAX_JOBS}）")
        return jobs
    try:
        cpus = int(cpu_count or os.cpu_count() or 4)
    except (TypeError, ValueError):
        cpus = 4
    return min(6, max(1, cpus // 2))




def print_entry_banner(jobs: int | None = None, cpu_count: int | None = None) -> None:
    """v0.3.5 T1-2 副本自报 banner（每次运行 stdout）。
    形态纪律：清单用 [✓]/[✗]，**不用裸 ✓**——case 通过行是「  ✓ <name>」，
    裸符号会让「三无」断言与人工判读混淆（spec T1-2）。"""
    complete, _missing = _layout_complete()
    print("── 副本自报（坑 31 ✓ 形态）────────────────────────")
    print(f"  HERE   = {HERE}")
    print(f"  APP    = {APP_DIR}")
    print(f"  TESTS  = {TESTS_DIR}")
    print(f"  ASSETS = {ASSETS_DIR}")
    print(f"  python = {sys.executable}")
    print(f"  本体   = {(TESTS_DIR / 'selftest_matrix.py').name}  md5={_entry_md5()}")
    for label, probe in BANNER_PROBES:
        print(f"  [{'✓' if probe() else '✗'}] {label}")
    print(f"  判定   = {'完整检出根（含 webui/js/pages）' if complete else '非完整检出'}")
    if jobs is not None:
        cpus = cpu_count if cpu_count is not None else os.cpu_count()
        print(f"  jobs   = {jobs}  cpu_count={cpus}")
    print("────────────────────────────────────────────────────")




def guard_entry() -> int | None:
    """v0.3.5 T1-1 入口守卫：非完整检出 ⇒ 拒绝启动（rc=2，走 stderr）。

    返回 None=放行；返回 2=拒绝。位置即语义：main() 里排在 banner 之后、
    check_clean_tree 之前、Env/broker/夹具**一切副作用之前**——bundle 副本
    跑矩阵「产出 76/81 伪红」的事故形态（补遗二）从此被闸在门外：宁可拒绝
    也不产出带缺口的结果（主裁预裁，硬拒绝而非警告+跳过）。
    文案四要素：HERE 实际值 / 缺失清单 / 「非完整检出副本（bundle 分发态属
    预期）」判定 / 指路「从完整检出根运行」。
    """
    complete, missing = _layout_complete()
    if complete:
        return None
    print(f"✗ {GUARD_REFUSAL_TAG}：非完整检出副本（bundle 分发态属预期）",
          file=sys.stderr)
    print(f"  当前 HERE 解析值：{HERE}", file=sys.stderr)
    print(f"  缺失被测面（{len(missing)} 项）：" + "、".join(missing), file=sys.stderr)
    print("  判定：本副本不含 webui/js/pages 前端资源，五格前端断言必然假红——"
          "同 md5 ≠ 同被测面（判据页坑 31）。", file=sys.stderr)
    print("  ⇒ 请从完整检出根运行：python selftest_matrix.py"
          "（repo 根或 worktree 均可，bundle 分发态副本不可）", file=sys.stderr)
    return 2




def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="mqtt-agent 全链路自测矩阵",
        epilog=(
            "退出码族（v0.3.6 扩容 T0 饱和码；v0.3.5 契约 §五-14；槽① P2-2 勘误版）：0=全绿（失败0且skip0）｜"
            "1..96=失败格数逐格计数——恰 1 格失败=1（与 STRICT_WEBUI 终门禁同码）、"
            "恰 2 格失败=2（与用法/入口契约拒绝同码），同码歧义一律以文案指纹消解："
            "真跑失败走「结果：」汇总行、守卫拒绝含「矩阵拒绝启动」、零匹配含「无匹配用例」、"
            "STRICT 拒绝含「MATRIX_STRICT_WEBUI 拒绝」｜"
            "2=用法与入口契约拒绝（argparse/入口守卫/--case 零匹配同族）｜"
            "97=带缺口完成（failures=0 但 skips>0，「跳过」≠「通过」）｜"
            "98=失败饱和（97≤失败格数≤254，文案「失败格数…饱和」——计数通道封顶 96，"
            "与 97/99 互斥且各有独立指纹）｜255=失败格数≥255（min 边界）｜"
            "99=环境故障（broker 起不来/脏树被拦）。"))
    ap.add_argument("--port", type=int, default=None,
                    help="scratch broker 端口（仅 --jobs 1；缺省 18830，"
                         "勿与生产 1883 冲突）")
    ap.add_argument("--case", default=None, help="只跑名字含该关键词的 case（调试用）")
    ap.add_argument("--case-exact", default=None, help=argparse.SUPPRESS)
    ap.add_argument("--tier", choices=TIERS, default=None,
                    help="分层档位：fast=日常门禁（跳过 full-only 与变异子腿，≤8m）；"
                         "full=全量含历史变异。缺省：无 --case/--case-exact 时 fast，"
                         "带 --case/--case-exact 时 full（调试子集默认全量）")
    ap.add_argument("--list-only", action="store_true",
                    help="只列 CASES 清单与计数，不跑（CASES 数核对用；spec §十一）")
    ap.add_argument("-v", "--verbose", action="store_true")
    ap.add_argument("--keep", action="store_true", help="保留 scratch broker 临时目录")
    ap.add_argument("--allow-dirty", action="store_true",
                    help="跳过「工作区干净」前置检查（逃生口：脏树上的绿不是验收凭证）")
    ap.add_argument("--check-entry-only", action="store_true",
                    help="只打副本自报 banner + 过入口守卫即退（不建 Env/不起 broker/"
                         "不跑 case）——守卫自测格子进程专用模式（v0.3.5 T1-3）")
    # ── 批11 T2-③：worker 池（spec §四 T2 落点③）──
    ap.add_argument("--jobs", type=int, default=None,
                    help="并行 worker 数（缺省自适应 min(6, max(1, cpu_count//2))，"
                         "MATRIX_JOBS 可覆写 1..8；1=完全旧串行路径；"
                         "只给 --port 未给 --jobs 时按旧串行 1 处理）")
    ap.add_argument("--internal-worker", type=int, default=None,
                    help=argparse.SUPPRESS)      # supervisor→worker 专用
    ap.add_argument("--worker-spec", default=None, help=argparse.SUPPRESS)
    args = ap.parse_args(argv)
    # worker 模式：parse 后直接进入，不打印 banner / 不跑入口守卫 / 不跑
    # clean-tree gate（这些已由 supervisor 一次性完成，见 spec §四 T2）。
    if args.internal_worker is not None:
        if not args.worker_spec:
            ap.error("--internal-worker 必须与 --worker-spec 同用")
        return _run_worker(args.internal_worker, Path(args.worker_spec))
    if args.keep:
        os.environ["MATRIX_KEEP"] = "1"
    if args.list_only:
        # 批14 T4（spec §十一）：CASES 数核对通道——纯只读，不建 Env/不起 broker。
        fast_names = [n for n, _ in CASES if n not in FULL_ONLY_CASES]
        n_full_only = len(CASES) - len(fast_names)
        if args.tier == "fast":
            for _name in fast_names:
                print(_name)
            print(f"共 {len(fast_names)} 格（tier=fast；full-only {n_full_only} 格未列）")
        else:
            for _name, _fn in CASES:
                print(_name)
            if args.tier == "full":
                print(f"共 {len(CASES)} 格（tier=full）")
            else:
                print(f"共 {len(CASES)} 格（fast: {len(fast_names)} 格，"
                      f"full-only: {n_full_only} 格）")
        return 0

    # 批45 T1（R-1）：未传 --tier 时，全量门禁默认 fast；带 --case/--case-exact
    # 的调试子集默认 full（防既有子进程调用/单格调试被 full-only 过滤误伤）。
    if args.tier is None:
        args.tier = "full" if (args.case is not None
                               or args.case_exact is not None) else "fast"
    os.environ["MATRIX_TIER"] = args.tier
    if args.tier == "fast":
        os.environ["MATRIX_SKIP_MUTATIONS"] = "1"
    else:
        os.environ.pop("MATRIX_SKIP_MUTATIONS", None)

    # 批11 修复令② P1：--jobs>1 与 --port 互斥（并行基址走内部通道
    # MATRIX_BASE_PORT，仅嵌套/联调使用；公开 CLI 不再让两参数同给）。
    # 兼容口径：只给 --port 未显式给 --jobs ⇒ 旧串行语义（jobs=1），
    # 既保住 `--port` 历史命令，也避免把自适应缺省误判成用户并用。
    if args.jobs is None:
        if args.port is not None:
            args.jobs = 1
        else:
            try:
                args.jobs = default_jobs()
            except ValueError as exc:
                ap.error(str(exc))
    if args.jobs != 1 and args.port is not None:
        ap.error("--port 仅与 --jobs 1 同用；--jobs>1 的基址由内部 "
                 "MATRIX_BASE_PORT 决定（缺省 18830）——两参数不得并用")
    if args.jobs != 1:
        raw_base = os.environ.get("MATRIX_BASE_PORT")
        if raw_base is not None and str(raw_base).strip():
            try:
                args.port = int(str(raw_base).strip())
            except ValueError:
                ap.error(f"MATRIX_BASE_PORT 非整数：{raw_base!r}")
        else:
            args.port = 18830
    elif args.port is None:
        args.port = 18830

    # ⭐ v0.3.5 次序（裁定 2 + 槽① P2-1/P3-2 整改）：
    #   parse → banner → 守卫 → --check-entry-only → **零匹配** → clean-tree gate → Env → broker。
    #   守卫纯 stat 零副作用且先行于 gate：「完整检出与否」契约先行于树态
    #   （bundle 副本不论树脏净一律 rc=2；gate 要 spawn git，守卫不放行时连子进程都不起）。
    #   零匹配在 gate 与 Env 之前（槽① exp P2-1：Env() 后 return 2 会泄漏临时目录；
    #   P3-2：脏树上零匹配被 gate 抢成 99 与「2=用法拒绝」族冲突——命令行本身
    #   错误时，用法拒绝优先于环境故障，语义与 argparse 同层）。
    print_entry_banner(jobs=args.jobs, cpu_count=os.cpu_count())
    refused = guard_entry()
    if refused is not None:
        return refused
    if args.check_entry_only:
        print("（--check-entry-only：banner+守卫已通过，不跑 case）")
        return 0

    if args.case_exact:
        # 批11 T2：精确名子集（供 b11-parallel-equivalence 双跑）；不对外宣传。
        wanted = [s.strip() for s in args.case_exact.split(",") if s.strip()]
        known = {n for n, _ in CASES}
        missing = [w for w in wanted if w not in known]
        if missing:
            print(f"✗ --case-exact 有未命中格：{missing}（拼写检查）",
                  file=sys.stderr)
            return 2
        wanted_set = set(wanted)
        selected = [(n, f) for n, f in CASES if n in wanted_set]
    else:
        selected = [(n, f) for n, f in CASES
                    if args.case is None or args.case in n]
    if args.tier == "fast":
        selected = [(n, f) for n, f in selected if n not in FULL_ONLY_CASES]
    if not selected:
        # v0.3.5 T1-4 零匹配修复：现存「0/0 真跑通过」+rc=0 是假绿——
        # 「--case 关键词打错」与「全部通过」在退出码上不可区分。与守卫同族
        # 归入 rc=2 用法/入口契约拒绝，文案指纹「无匹配用例」。
        print(f"✗ 无匹配用例：--case {args.case!r} 未命中任何格（拼写检查；"
              f"零匹配不是「全部通过」）", file=sys.stderr)
        return 2

    # ── 批14 T4（V-3-2）：声明式依赖拓扑排序——全量=严格校验（缺供给者/环
    #    即 rc2）；--case/--case-exact 子集=告警放行（用例自给自足兜底）。
    try:
        selected = resolve_case_order(selected, CASE_DEPENDS, FIXTURE_PROVIDERS)
    except ValueError as exc:
        print(f"✗ 依赖声明无法满足：{exc}", file=sys.stderr)
        return 2

    # 批11 修复令② P3：布局校验前移到零匹配后、clean-tree gate 前——
    # 参数/布局错（rc2）优先于树态环境故障（rc99），与 argparse 同层。
    layout, nested_base = None, None
    if args.jobs != 1:
        layout, nested_base = _validate_jobs_layout(ap, args)

    # ⭐ B-1 前置断言：必须在**任何副作用之前**（起 broker / 写夹具 / 建隔离 home）。
    #   位置即语义：矩阵自身会往 HERE/agents/ 写 legacy 夹具，守卫放在后面就变成
    #   「检查自己刚弄脏的树」，永远红。返回 99 = 环境故障通道，与 case 失败计数
    #   （末尾 return min(len(failures), 255)）是两条互不相交的通道。
    gate = check_clean_tree(allow_dirty=args.allow_dirty)
    if gate is not None:
        return gate

    # ── 批11 T2-③：--jobs 1 走逐字旧串行路径；>1 走 worker 池 ──
    if args.jobs != 1:
        return _run_parallel(args, selected, layout, nested_base)
    # P-4 精确旧行为：不让外部继承的 worker 专有变量改变 _free_port 语义。
    os.environ.pop("MATRIX_PORT_WINDOW", None)
    os.environ.pop("MATRIX_NESTED_BASE", None)
    return _run_serial(args, selected)

"""旧串行执行体（--jobs 1 的精确等价路径）。"""
from __future__ import annotations

import sys
from pathlib import Path
import os
import time
from matrix.core import CaseSkip, _legacy_snapshot
from matrix.deps import CASES
from matrix.env import Env
from matrix.runner_support import _dedup_cleanup_failures, _passed_count, _render_cleanup_failures, _render_incidents, _render_run_fingerprint, _render_wallclock_guard, _saturation_rc
from matrix.supervisor import _split_case_failures
from matrix.tiers import tier_summary_line



def _run_serial(args, selected: list) -> int:
    """旧串行执行体（--jobs 1 的精确等价路径；从原 main 原样抽出）。

    P-4：行为/输出/退出码逐字不变——不掺并行逻辑、不设 MATRIX_PORT_WINDOW、
    不建 supervisor 临时目录。
    """
    env = Env(args.port, sys.executable)
    tier = getattr(args, "tier", "full")
    os.environ["MATRIX_TIER"] = tier
    if tier == "fast":
        os.environ["MATRIX_SKIP_MUTATIONS"] = "1"
    else:
        os.environ.pop("MATRIX_SKIP_MUTATIONS", None)
    env.subenv["MATRIX_TIER"] = tier
    if tier == "fast":
        env.subenv["MATRIX_SKIP_MUTATIONS"] = "1"
    else:
        env.subenv.pop("MATRIX_SKIP_MUTATIONS", None)
    # ⭐ 隔离 home 生效三件套：os.environ（本进程晚到的 import 读它）、
    #    common_config.DEFAULT_HOME 显式对齐、子进程 subenv。
    os.environ["MQTT_AGENT_HOME"] = str(env.home_root)
    import common_config as _common_config
    _common_config.DEFAULT_HOME = env.home_root
    failures: list[tuple[str, str]] = []
    skips: list[tuple[str, str]] = []
    cleanup_fails: list[tuple[str, str]] = []   # v0.3.7 T-2a 承载面 holder
    env.fails_sink = cleanup_fails              # 槽① exp P2-1（260c55a3 裁定）：
    #   主清单=共享 sink；主 Env 与嵌套 env2/env3 的 cleanup 全往这里累积，
    #   finally 的返回值 extend 若造成同项双计，由 _dedup_cleanup_failures 兜底。
    env_fatal: RuntimeError | None = None       # 99 路径延后返回（让 finally 的
    #   cleanup 结果一并进清单，渲染只在末尾发生一次）
    print(f"selftest_matrix：{len(selected)} 个 case @ scratch broker :{args.port}")
    t_start = time.monotonic()          # 批17 T1：墙钟护栏起点（含 broker 起停）

    try:
        env.start_broker()
        legacy_before = _legacy_snapshot()
        for name, fn in selected:
            t0 = time.monotonic()
            try:
                fn(env)
                print(f"  ✓ {name}  ({time.monotonic() - t0:.1f}s)")
            except CaseSkip as s:
                skips.append((name, str(s)))
                print(f"  ⊘ {name}  ({time.monotonic() - t0:.1f}s)  skip: {s}")
            except Exception as exc:  # noqa: BLE001 — 失败要计数不要中断
                if args.verbose:
                    import traceback
                    traceback.print_exc()
                failures.append((name, f"{type(exc).__name__}: {exc}"))
                print(f"  ✗ {name}  ({time.monotonic() - t0:.1f}s)  {exc}")
        # ⚠️ B3-②：after 快照必须在 **cleanup 之前**取。
        #   cleanup 会删掉整个 env.tmp——而隔离 legacy 目录就在 env.tmp 下 ⇒
        #   cleanup 之后再取快照，那个目录已不存在 ⇒ 快照字典少一个键 ⇒
        #   「前后不一致」⇒ legacy-integrity 假失败（实测踩到）。
        #   语义不变：两份快照都在「树还活着」时取，覆盖同样的用例窗口。
        legacy_after = _legacy_snapshot()
    except RuntimeError as exc:
        print(f"✗ 环境故障：{exc}", file=sys.stderr)
        env_fatal = exc
    finally:
        # v0.3.7 槽① exp P2-1：主 Env 挂了 sink，cleanup 内部已把失败累积进
        # cleanup_fails——此处不再 extend 返回值（否则同项双计；dedup 虽能兜底，
        # 但「不制造重复」比「事后收敛重复」更贴近案 A 的清单语义）。
        env.cleanup()

    if env_fatal is not None:
        _render_cleanup_failures(_dedup_cleanup_failures(cleanup_fails))
        return 99

    # 事故防线（4bbc24a3）：任何 case 都不得 rename/delete/add 真实 legacy toml——
    # 与快照不符即记为失败（隔离 home 内的变动不在此网内）。
    if legacy_after != legacy_before:
        changed = [f"{d}: {b} -> {legacy_after.get(d, [])}"
                   for d, b in legacy_before.items()
                   if legacy_after.get(d) != b]
        added = [d for d in legacy_after if d not in legacy_before]
        failures.append(("legacy-integrity",
                         f"真实 legacy 目录文件名集被用例改动：{changed or added}"))
        print("  ✗ legacy-integrity（真实 legacy 目录被用例改动）")

    # 批22 T1（R-3）：格失败 vs 事故条目分流——passed 只减**格**失败。
    _case_fails, _incidents = _split_case_failures(failures)
    passed = _passed_count(len(selected), len(_case_fails), len(skips))
    summary = f"\n结果：{passed}/{len(selected)} 真跑通过"
    if skips:
        summary += f"；跳过 {len(skips)} 个（非绿）"
    if _case_fails:
        summary += f"；失败 {len(_case_fails)} 个"
    if _incidents:
        summary += f"；事故 {len(_incidents)} 条（非格级）"
    print(summary)
    print(tier_summary_line(tier, len(selected), len(CASES)))
    _render_incidents(_incidents)
    for name, why in skips:
        print(f"  ⊘ {name}: {why}")
    for name, why in _case_fails:
        print(f"  ✗ {name}: {why}")
    # 批17 T1（R-1 b)：墙钟护栏行（不进 rc——失败/跳过计数已在上面定型）
    # 批21 T3 补修：两行共用同一份 `_wc`（防注入态分叉——coord P2）
    _wc = time.monotonic() - t_start
    _render_wallclock_guard(_wc, args.jobs)
    # 批21 T3（D-1）：轮次指纹行（同属日志面，不进 rc——P-7）
    # 批22 T1（R-3）：喂**格失败数**（事故不冒充格失败，指纹行 fail= 与结果行同源）
    _render_run_fingerprint(len(selected), len(skips), len(_case_fails), _wc)

    # P0-5 终门禁守卫：若开启 MATRIX_STRICT_WEBUI，WebUI 12 条不允许任何 skip！
    _rc: int | None = None
    if os.environ.get("MATRIX_STRICT_WEBUI"):
        webui_skips = [n for n, _ in skips if n.startswith("webui-")]
        if webui_skips:
            print(f"  ⚠️ MATRIX_STRICT_WEBUI 拒绝：WebUI 终门禁不允许任何 skip（现跳过 {len(webui_skips)} 条：{webui_skips}）",
                  file=sys.stderr)
            _rc = 1

    # v0.3.5 T3（§五-14「验收工具的退出码即契约」；裁定 4 coord 全局修案）：
    # skip 与 rc **同源派生**——failures==0 但 skips>0 ⇒ rc=97「带缺口完成」。
    # 旧形态「摘要写 跳过 N 个（非绿） 而 EXIT=0」是文档与契约分叉（coord 实测
    # coord-skip-rc-exp），本行消灭它。无旁路开关：97 只从 skips 派生。
    #
    # 批22 T1（R-3）：rc 仍用**总数**（格失败 + 事故）——事故必须继续让退出码
    # 变红（不降级是 D-A 授权的硬边界：只修数字口径，不放过问题本身）。
    # 但饱和文案区分两者，避免「事故 1 条」被读成「1 个格失败」。
    if _rc is None:
        if failures:
            _rc = _saturation_rc(len(failures))
            if _rc == 98:
                print(f"  ⚠️ rc=98 失败饱和：失败条目数 {len(failures)} 超过 96"
                      f"（格失败 {len(_case_fails)} + 事故 {len(_incidents)}；饱和码——"
                      "计数通道与 97/99 隔离，逐格/事故清单见上）", file=sys.stderr)
        elif skips:
            print("  ⚠️ rc=97 带缺口完成：全部真跑格通过，但存在 skip——"
                  "「跳过」不是「通过」，缺口清单见上（判读须逐条归因）", file=sys.stderr)
            _rc = 97
        else:
            _rc = 0

    # v0.3.7 T-2a 条件 1（案 A 承载面）：cleanup 失败清单在**退出码计算之后、
    # 返回之前**打印——卫生面告警与验证面判定分离：不进 failures、
    # 不改「结果：」行、不动 EXIT。
    _render_cleanup_failures(_dedup_cleanup_failures(cleanup_fails))
    return _rc

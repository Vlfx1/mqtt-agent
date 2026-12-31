"""runner 共用：RC 饱和/清理渲染/墙钟护栏/指纹。"""
from __future__ import annotations

import sys
from pathlib import Path
import os
import subprocess
from matrix.core import _git_cwd
from matrix.paths import HERE



def _saturation_rc(n_failures: int) -> int:
    """v0.3.6 T0（coord P1-6 采纳）：失败格数 → 退出码的饱和映射（纯函数，可测）。

    82+6 格逼近 97 时「失败计数」与「97=带缺口完成」可能撞码，一次解决：
      · failures ≤ 96   ⇒ rc=failures（逐格计数，现行）
      · 97 ≤ failures ≤ 254 ⇒ rc=98（饱和码，文案指纹「失败格数…饱和」）
      · failures ≥ 255  ⇒ rc=255（min 通道边界，语义不变——全灭仍报 255）
    98 与 97（skip）/99（环境故障）互斥且各有独立文案，判读先 grep 再看码。
    抽成纯函数是为了让矩阵能**确定性打进各分支**（真造 97 个失败格不现实）；
    它正是 main 末尾调用的那一个函数，测它=测真实退出码路径。
    """
    if n_failures <= 96:
        return n_failures
    if n_failures <= 254:
        return 98
    return 255




def _passed_count(selected_n: int, case_fails_n: int, skips_n: int) -> int:
    """`真跑通过` 格的**唯一**计算点（R-3 三处公式收敛于此）。

    口径（D-A 授权）：分母=选中格数，减**格失败数**（非条目数）与 skips。
    事故条目不进此公式——它们没有资格占用格分母。
    """
    return selected_n - case_fails_n - skips_n




def _render_incidents(incidents: list[tuple[str, str]]) -> None:
    """事故单列渲染（summary 之后、逐格清单之前）。

    空表零噪音；有事故则**必现**——事故的价值全在可见性（D-A 授权的前提是
    「事故仍可见」），静默吞掉等于把 R-3 修回成「数字对了但问题消失」。
    前缀 `‼` 与逐格 `✗` 区分：提示读者别去 CASES 里找它（它不是格）。
    """
    if not incidents:
        return
    print(f"  ‼ 事故 {len(incidents)} 条（非格级，不计入格分母）：")
    for name, why in incidents:
        print(f"    ‼ {name}: {why}")




def _dedup_cleanup_failures(items: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """条件 2+4 的收敛层：
    · 按路径精确去重保首个——cleanup 被调两次（except+finally）时，第二次对
      同一占住项再报一遍，同根因只留一条；
    · 父子目录收敛——Windows 句柄占用形态一次 rmtree 会报「文件 PermissionError
      + 各级父目录 OSError」（同一根因多条），祖先条目让位子孙（子孙才是根因位置）。
    """
    seen: set[str] = set()
    uniq: list[tuple[str, str]] = []
    for p, why in items:
        if p not in seen:
            seen.add(p)
            uniq.append((p, why))
    paths = [Path(p) for p, _ in uniq]
    out: list[tuple[str, str]] = []
    for i, (p, why) in enumerate(uniq):
        if any(j != i and paths[j] != paths[i] and paths[j].is_relative_to(paths[i])
               for j in range(len(uniq))):
            continue          # 有子孙条目 ⇒ 祖先条目是同一根因的连带，收敛掉
        out.append((p, why))
    return out




def _cleanup_failure_text(items: list[tuple[str, str]]) -> str:
    """条件 5 的纯函数层：固定文案指纹「⚠ cleanup 未完成 N 项」（验收 grep 锚）；
    ≤20 项 +「其余 N 项」限长。返回文本（不打印）——compile 格可确定性断言。"""
    n = len(items)
    lines = [f"  · {p}（{why}）" for p, why in items[:20]]
    if n > 20:
        lines.append(f"  · 其余 {n - 20} 项从略")
    return (f"⚠ cleanup 未完成 {n} 项（卫生面告警——不影响格数与 EXIT，案 A 口径）：\n"
            + "\n".join(lines))




def _render_cleanup_failures(items: list[tuple[str, str]]) -> None:
    """条件 5：空表零噪音；stdout+stderr 双路（收尾汇总可见面）。
    只报不判——不进 failures、不改「结果：」行、不动 EXIT（案 A 本体）。"""
    if not items:
        return
    text = _cleanup_failure_text(items)
    print(text)
    print(text, file=sys.stderr)




def _repo_legacy_snapshot() -> dict[str, list[str]]:
    """全局层 legacy 快照：只扫 repo 树，不含 _legacy_home()/worker iso_home。

    = HERE/agents + HERE 及其各级祖先的 `.agents/skills/*/scripts/agents`。
    与 worker 层 `_legacy_snapshot()` 的两点差异：①不扫子进程口径 home
    （worker 各自 iso_home 在 Env.tmp 下，生命周期随 cleanup；扫了会在删 tmp
    后少键假红——正是 spec 要求拆两层的原因）；②supervisor 在 spawn 前与
    全部 worker 结束后各取一次，覆盖跨 worker 的全局改动。
    """
    out: dict[str, list[str]] = {}
    roots = [HERE] + [p for p in list(HERE.parents)[:6] if p != HERE]
    for root in roots:
        base = root / ".agents" / "skills"
        if base.is_dir():
            for d in sorted(base.glob("*/scripts/agents")):
                if d.is_dir():
                    out[str(d)] = sorted(p.name for p in d.glob("*.toml"))
    agents = HERE / "agents"
    if agents.is_dir():
        out[str(agents)] = sorted(p.name for p in agents.glob("*.toml"))
    return out




_WC_WARNED = False      # 坏值告警去重（批21 T3 补修：两行各调一次，勿重复打）




def _resolve_wallclock(wallclock: float) -> tuple[float, bool]:
    """解析 `MATRIX_WALLCLOCK_DEBUG` 覆盖（**两行共用**，防注入态分叉）。

    批21 T3 补修（coord P2，主裁裁方案 A）：原实现把 DEBUG 解析写在
    `_render_wallclock_guard` **内部**，而 `_render_run_fingerprint` 只吃入参
    ⇒ 注入态下护栏行显示覆盖值、指纹行显示实测值，两行墙钟不一致
    （实测 `MATRIX_WALLCLOCK_DEBUG=2000` ⇒ 护栏 33:20 vs 指纹 00:07）。
    生产态两行同源（不设 env 时本函数原样返回），故该缺陷只在**证红注入通道**
    暴露——而那是批17 设计的唯一证红通道，留活口等于留一个审计陷阱。

    ⇒ 抽成单一解析点，两行都过它（幂等：已解析值再过一个无 env 的调用原样返回）。

    返回 `(解析后墙钟, 是否注入)`；非数值输入 ⇒ 告警 + 原样返回（**不抛**，
    沿原行为：注入写错不该让矩阵挂掉）。

    ⚠️ 坏值告警只打一次（`_WC_WARNED` 去重）：两行各调一次本函数，若不去重
    同一句告警会重复两遍（实测），读者会误以为有两处配置错误。
    """
    raw = os.environ.get("MATRIX_WALLCLOCK_DEBUG")
    if not raw:
        return wallclock, False
    try:
        return float(raw), True
    except ValueError:
        global _WC_WARNED
        if not _WC_WARNED:
            print(f"  ⚠️ MATRIX_WALLCLOCK_DEBUG 非数值（{raw!r}）—— 忽略，用实测墙钟",
                  file=sys.stderr)
            _WC_WARNED = True
        return wallclock, False




def _render_wallclock_guard(wallclock: float, jobs: int) -> None:
    """批17 T1（R-1 b)，V-1-2）：矩阵墙钟护栏行。

    **不进 rc 计算**（spec §四 T1 P-2 / §六 3「护栏与 rc 零联动」）：
    只打印一行提示，失败/跳过计数与退出码族（0/1..96/97/98/99/255）一律原样。

    两态文案指纹（批54 T2 口径同步：全量硬线 12min，默认自适应并行）：
      · 达标（≤12min）：`墙钟护栏：全量 <MM:SS>（≤12min 达标）`
      · 超限（>12min）：`墙钟护栏：全量 <MM:SS>（超 12min——默认自适应并行
        --jobs 6 上限；串行口径不计入本护栏）`

    ⚠️ 为什么串行要单独说：`--jobs 1`（或只给 `--port`，`:13910` 会强制 jobs=1）
    是逐字旧行为逃生口，串行全量 ~28-35min 必然超线——那不是回归，是范式差异。
    护栏只对并行缺省口径有意义（spec §四 T1 a)）。

    证红注入（V-1-2「须可证伪」）：`MATRIX_WALLCLOCK_DEBUG=<秒数>` 直接覆盖
    实测墙钟，用于在快跑中验证超限态文案与 rc 零联动。**仅测试用**，不写入
    任何生产路径，也不落 toml（临场 env）。

    ⚠️ 批21 T3 补修：解析逻辑已抽到 `_resolve_wallclock()`（两行共用），
    本函数不再自己读 env —— 否则注入态下指纹行会与护栏行分叉（coord P2）。
    """
    wallclock, injected = _resolve_wallclock(wallclock)

    limit = 12 * 60
    mm, ss = divmod(int(round(wallclock)), 60)
    clock = f"{mm:02d}:{ss:02d}"
    suffix = "  [MATRIX_WALLCLOCK_DEBUG 注入]" if injected else ""
    if wallclock <= limit:
        print(f"墙钟护栏：全量 {clock}（≤12min 达标）{suffix}")
        return
    if jobs == 1:
        # 串行逃生口：不进护栏判读（spec §六 2 明写「串行口径不计入本护栏」），
        # 但如实报数并说明为什么不计——避免读者误以为漏了判据。
        print(f"墙钟护栏：全量 {clock}（串行口径 --jobs 1，不计入本护栏；"
              f"并行缺省硬线 12min 见 runbook）{suffix}")
        return
    print(f"墙钟护栏：全量 {clock}（超 12min——默认自适应并行（--jobs 6 上限）；"
          f"串行口径不计入本护栏）{suffix}")




def _fingerprint_sha(cwd: Path | None = None) -> str:
    """本次跑的被测 commit 短 hash；**取不到一律 `-`，绝不抛、绝不改 rc**。

    为什么是 `git rev-parse` 而不是脚本 md5（spec §六-3 证伪项明列）：
      md5 锚的是「跑的是哪份副本」，rev-parse 锚的是「跑的是哪个 commit」——
      跨轮台账要回答的是后者（同 commit 不同副本应当等价；不同 commit 的绿不可比）。

    三档降级（沿 `check_clean_tree()` 的 `:14530` / 三档 docstring `:14540-14560` 范式）：
      · git 工作树 ⇒ 短 hash
      · 非 git / 不在工作树内 / git 不可用 ⇒ `-`
      · 命令超时或输出异常 ⇒ `-`

    ⚠️ 这里**不复用** `_b19_git`：那个是 b19 格的临时仓专用 helper（cwd 恒为临时 repo），
       语义面不同。本函数取的是「矩阵自己所在的树」，cwd 默认 `_git_cwd()`。
    """
    cwd = cwd or _git_cwd()
    try:
        r = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, cwd=str(cwd), timeout=10)
    except (OSError, subprocess.SubprocessError):
        return "-"
    if r.returncode != 0:
        return "-"
    sha = (r.stdout or "").strip()
    return sha or "-"




def _render_run_fingerprint(selected_n: int, skips_n: int, case_fails_n: int,
                            wallclock: float,
                            cwd: Path | None = None) -> None:
    """D-1（批21 T3）：矩阵**轮次指纹行**——一行锚定「这一轮跑的是什么」。

    **不进 rc 计算**（spec P-7 / §六-3）：只打印一行，失败/跳过计数与退出码族
    （0/1..96/97/98/99/255）一律原样。与 `_render_wallclock_guard` 同级同款——
    它是日志面，不是判据面。施工时最容易犯的错就是「顺手让它参与 rc」，
    故此处与相邻注释双重明写。

    四要素（V-2-2，缺一即失败）：
      · `sha`     —— `git rev-parse --short HEAD`；分发态/非 git ⇒ `-`（降级不红）
      · `CASES`   —— 本轮**选中**格数（`len(selected)`，非 `len(CASES)` 全集；
                      `--case` 子集跑时两者不等，民账要选中的那个）
      · `墙钟`    —— 与护栏行**同源变量**（`time.monotonic() - t_start`）
      · `结果`    —— `passed/selected`，并附 `skip`/`fail` 两计数
                     （spec：skip 信息从指纹行进，与 T2 的 skip 第四形态互补成双覆盖）

    ⚠️ 刻意**只放这四要素**（不放 jobs）：串行/并行是两类跑法，若把 jobs 纳入指纹，
       serial 与 parallel 的健康轮必然「不等」，分诊会天天喊假阳性。job 口径由
       墙钟护栏行（`_render_wallclock_guard` 的 jobs 分支）承担，两行各司其职。

    **可机械解析**是本行的唯一硬契约（P-7 分诊语义：两轮不等 ⇒ 立即逐格比对）：
    固定前缀 `指纹：` + 4 个 `key=value` 段 + 单空格分隔。因此——
      ⚠️ 任何新增要素都必须保持 `key=value` 且**不含空格**，否则分诊脚本解析失效。
      ⚠️ 文案一旦定稿，跨批比对就依赖它；改格式等于让历史台账不可比（须在收口单登记）。

    分诊语义（谁用、怎么用）：
      两轮指纹行**逐字段相等** ⇒ 该轮无需逐格比对，直接信绿；
      任一字段不等 ⇒ 立即判定需逐格比对，差异定位交 V-2-1 的 TSV 逐行（`tests/matrix_export.py`）。
      指纹行**不承担**定位职责——它只说「这两轮不是同一个东西」，不说「哪一格不同」。

    ⚠️ 批21 T3 补修（coord P2）：墙钟入参**也过 `_resolve_wallclock()`**。
    原实现只吃裸实测值 ⇒ 注入态下本行与护栏行分叉。过解析后：
      · 生产态（无 env）⇒ 原样返回，输出逐字不变
      · 注入态 ⇒ 与护栏行同值（两行都显示同一个覆盖后的墙钟）
      · 幂等：调用点若传的是已解析值，再过一个无 env 的解析仍原样

    ⚠️ 批22 T1（R-3）：`case_fails_n` 的语义是**格失败数**（不含事故条目）——
    参数名即契约（原 `failures_n` 名字诱使调用方喂总条目数，已改名防误用）。
    调用点已改为喂 `len(_case_fails)`；本行公式同步收敛到 `_passed_count()`
    （三处公式唯一实现点）。若有人把总条目数喂进来，`结果=` 会重新出现虚减——
    故此处不做「兼容旧调用」，口径只有一种（P-2 单点持有精神：别给两种喂法
    留活口）。事故条目由 summary 的「事故 N 条」行单列，指纹行刻意**不收**
    ——它是「跨轮可比」的四要素行，事故数波动会让健康轮互不相等（假阳性）。
    """
    wallclock, _ = _resolve_wallclock(wallclock)
    passed = _passed_count(selected_n, case_fails_n, skips_n)
    mm, ss = divmod(int(round(wallclock)), 60)
    clock = f"{mm:02d}:{ss:02d}"
    print(f"指纹：sha={_fingerprint_sha(cwd)} CASES={selected_n} "
          f"墙钟={clock} 结果={passed}/{selected_n} "
          f"skip={skips_n} fail={case_fails_n}")

"""supervisor 主路径（--jobs>1）：布局校验、切块、spawn/等待/聚合。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import os
import subprocess
import tempfile
import time
from matrix.core import _rmtree_collect
from matrix.deps import CASES, CASE_DEPENDS, FIXTURE_PROVIDERS
from matrix.job_guard import _JobGuard
from matrix.paths import HERE, TESTS_DIR
from matrix.runner_support import _dedup_cleanup_failures, _passed_count, _render_cleanup_failures, _render_incidents, _render_run_fingerprint, _render_wallclock_guard, _repo_legacy_snapshot, _saturation_rc
from matrix.weights import _CASE_WEIGHTS, _CASE_WEIGHTS_FAST, _DEFAULT_CASE_WEIGHT
from matrix.tiers import tier_summary_line



# ---------------------------------------------------------------- 批22 T1（R-3）结果口径承载面
#
# **缺陷本体（批22 R-3 / L-26，根因=虚减非虚增）**：
#   `passed = len(selected) - len(failures) - len(skips)` 隐含「失败列表条目数 =
#   格失败数」这一假设。但 `failures` 里混着**非格条目**——`legacy-integrity`
#   事故（真实 legacy toml 文件名集被用例改动）是全局防线的合成项，不是
#   CASES 里的某一格。它一旦 append 进 failures：
#     · `len(selected) - len(failures)` 用格分母减条目数 ⇒ **虚减 1**（格全过却
#       显示 157/158）；
#     · 指纹行 `fail=` 也承接同一污染 ⇒ 事故伪装成「某格变红」，跨轮分诊误判；
#     · 极端可负（事故条目多于格数时）。
#   ⇒ 修法（D-A 人裁授权①）：**事故条目走独立列表 incidents**，不参与格计数；
#      `passed = 格数 - 格失败数 - skips`；summary 与指纹行各自单列事故；
#      rc 仍因事故变红（不降级——事故是失败，只是不冒充格失败）。
#
# 承载面=纯函数三件套（沿 `_saturation_rc` 先例：测它们=测 main 真实路径，
# 且注入测试可在格内确定性打进，不真弄坏本矩阵的 tmp）。


def _split_case_failures(
    failures: list[tuple[str, str]],
) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """把 failures 拆成（格失败, 事故条目）。

    判据：**条目名是否是 CASES 里真实存在的格名**。是 ⇒ 格失败；否 ⇒ 事故。
    用格名比对而非「硬编码 legacy-integrity」的理由：
      · 硬编码只认识今天这一个合成项，明天加第二个（比如 janitor 泄漏、
        cleanup 致命化）就又漏 —— 那是同族缺陷的下一次复现；
      · 格名是**事实来源**（CASES 就是分母的定义），比对它不需要维护清单；
      · 副作用是正确的：任何未来新增的合成项自动归类为事故。
    用**全集** CASES 判名（非 `selected`）：`--case` 子集跑时分母变小，但
    「某名字是不是格」是全局事实，与本次选了哪些无关；用 selected 会让同一
    条目在子集跑时被判成事故、全量跑时判成格失败 ⇒ 口径随跑法漂移。

    ⚠️ **隐式前置（P3 明示）**：判据读**模块级 `CASES` 全集**，调用必须发生在
    `CASES` 定义完成之后（`main` 与各格均满足）。未来若把 `CASES` 改为延迟
    构造或挪动定义位置，本函数会 NameError 或判据名单不全——那不是无害重构。
    """
    known = {n for n, _ in CASES}
    case_fails = [f for f in failures if f[0] in known]
    incidents = [f for f in failures if f[0] not in known]
    return case_fails, incidents




# ---------------------------------------------------------------- 批11 T2-③ worker 池框架
#
# spec §四 T2 落点③：--jobs>1 时本进程退化为 supervisor——一次完成
# parse/banner/守卫/零匹配/clean-tree，再按 CASES 原序**连续切块**拉起 N 个
# **子进程** worker；每 worker 独立 Env + scratch broker + 隔离 home + tmp。
# 为什么必须是进程而非线程：_LEGACY_HOME / os.environ / common.DEFAULT_HOME
# 都是模块级状态，只有进程隔离才能让 N 个 Env 互不串写（req v2 R-3-2）。
# --jobs 1 不进本框架：_run_serial 是逐字保留的旧串行路径（P-4 逃生口）。

RESERVED_PORTS = (1883, 1884, 1886, 11883)   # 生产/隧道保留口（窗口不得含）


MAX_JOBS = 8                                  # 端口布局上限（spec：1..8）


PORT_WINDOW_SIZE = 100                        # worker i 动态窗口宽度


NESTED_BLOCK_SIZE = 500                       # 格内嵌套并行的预留块（coord 补令）


WORKER_TIMEOUT = 3600.0                       # 单 worker 全局上限（秒）


WORKER_START_TIMEOUT = 120.0                  # worker 等 start 文件的上限（秒）




def _worker_layout(base: int, jobs: int) -> list[dict]:
    """worker 端口布局：worker i broker=base+i；动态窗口=base+100*(i+1) 起 100 口。"""
    return [{
        "worker": i,
        "broker": base + i,
        "lo": base + PORT_WINDOW_SIZE * (i + 1),
        "hi": base + PORT_WINDOW_SIZE * (i + 1) + PORT_WINDOW_SIZE - 1,
    } for i in range(jobs)]




def _validate_jobs_layout(ap: argparse.ArgumentParser,
                          args) -> tuple[list[dict], int]:
    """并行布局前置校验（非法即 parser.error ⇒ rc2，文案点名冲突项）。

    校验面（spec §四 T2 落点③ + coord 补令）：
      · 1 <= jobs <= 8；
      · 每个 worker 的 broker 口与 100 口动态窗口都 <= 65535；
      · broker 口与窗口不得含保留口 {1883,1884,1886,11883}；
      · 嵌套并行预留块 MATRIX_NESTED_BASE=base+100*(jobs+1) 起 500 口 <= 65535。
    宁可拒绝不静默错位：端口布局错位在运行中会表现为「串台/被占」的假红，
    启动期一次点名比跑一半才发现便宜。
    """
    jobs = args.jobs
    if not (1 <= jobs <= MAX_JOBS):
        ap.error(f"--jobs 须在 1..{MAX_JOBS}（实得 {jobs}）")
    base = args.port
    if not (1 <= base <= 65535):
        ap.error(f"--port 须在 1..65535（实得 {base}）")
    reserved = sorted(RESERVED_PORTS)
    layout = _worker_layout(base, jobs)
    for item in layout:
        i, broker = item["worker"], item["broker"]
        lo, hi = item["lo"], item["hi"]
        if broker > 65535:
            ap.error(f"worker {i} broker 口 {broker} 越界（须 <=65535）")
        if broker in RESERVED_PORTS:
            ap.error(f"worker {i} broker 口 {broker} 与保留口冲突"
                     f"（保留：{reserved}）")
        if hi > 65535:
            ap.error(f"worker {i} 端口窗口 {lo}-{hi} 越界（须 <=65535）")
        hit = [p for p in reserved if lo <= p <= hi]
        if hit:
            ap.error(f"worker {i} 端口窗口 {lo}-{hi} 含保留口 {hit}"
                     f"（保留：{reserved}）")
    nested_base = base + PORT_WINDOW_SIZE * (jobs + 1)
    nested_hi = nested_base + NESTED_BLOCK_SIZE - 1
    if nested_hi > 65535:
        ap.error(f"嵌套并行预留块 {nested_base}-{nested_hi} 越界（须 <=65535）")
    return layout, nested_base




def _dep_no_cut_after(selected: list) -> set[str]:
    """依赖簇原子化（批14 T4 / V-3-2）：返回「其后禁止切块」的格名集。

    供给者与依赖者跨 worker=跨 env ⇒ 夹具缺失假红（_cfg_of 严格断言）。
    簇=依赖边并查集（与 resolve_case_order 同源）；相邻同簇格之间禁切。
    """
    pos = {name: i for i, (name, _fn) in enumerate(selected)}
    parent = {name: name for name, _ in selected}

    def _find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for dep_name, fixtures in CASE_DEPENDS.items():
        if dep_name not in pos:
            continue
        for fx in fixtures:
            provider = FIXTURE_PROVIDERS.get(fx)
            if provider in pos:
                ra, rb = _find(dep_name), _find(provider)
                if ra != rb:
                    parent[ra] = rb
    out: set[str] = set()
    for i in range(len(selected) - 1):
        if _find(selected[i][0]) == _find(selected[i + 1][0]):
            out.add(selected[i][0])
    return out




def _merge_dep_clusters(chunks: list[list], jobs: int) -> list[list]:
    """依赖簇原子化兜底（批14 T4 / V-3-2）：凡相邻段切开依赖簇即并回一段。

    跨 worker=跨 env=夹具缺失假红；并段只减不增 ⇒ 段数 ≤ jobs 恒成立，
    supervisor 只起非空 worker，空段无害。_split_cases 全部三条出段路径
    （n≤jobs 早退 / 权重贪心 / 均分回退）统一过此兜底。
    """
    flat = [c for ch in chunks for c in ch]
    no_cut = _dep_no_cut_after(flat)
    merged: list[list] = []
    for ch in chunks:
        if merged and ch and merged[-1][-1][0] in no_cut:
            merged[-1].extend(ch)
        else:
            merged.append(ch)
    return merged + [[] for _ in range(max(0, jobs - len(merged)))]




def _split_cases(selected: list, jobs: int, tier: str = "full") -> list[list]:
    """按 CASES 原序连续切块，**按当前 tier 的权重表均衡**（保序 + 最大块和最小）。

    为什么仍连续：既有 case 有夹具/状态顺序依赖；连续切块让依赖簇留在
    同一 worker，round-robin 会把依赖打散成跨进程假红。批14 T4 起：声明
    依赖（CASE_DEPENDS）的簇由 _dep_no_cut_after **原子化**（簇内相邻格禁
    切）——不再依赖权重布局运气；未声明的隐式夹具链（如 tmp-a 由
    register-landing 早期建立、janitor-latches/receive-loop 严格消费）仍是
    既有风险面（批14 交付信观察项登记）。
    为什么按权重：重档（b9/b10/pair/envelope 等）集中在尾部，按格数均分会
    全压到一个 worker（实测 jobs=4 时 worker3 10m32s > 8min 目标）。这里用
    二分求「最小可行最大块和」，再贪心落切点——O(n log sum)，确定性。
    """
    n = len(selected)
    if n == 0:
        return [[] for _ in range(jobs)]
    if n <= jobs:
        return _merge_dep_clusters([[c] for c in selected], jobs)
    table = _CASE_WEIGHTS_FAST if tier == "fast" else _CASE_WEIGHTS
    weights = [max(0.1, float(table.get(name, _DEFAULT_CASE_WEIGHT)))
               for name, _fn in selected]
    total = sum(weights)
    lo, hi = max(weights), total
    for _ in range(48):                    # 0.1s 精度足够（48 次 ≤ 2^-48 相对误差）
        mid = (lo + hi) / 2
        segs, cur = 1, 0.0
        ok = True
        for x in weights:
            if x > mid:
                ok = False
                break
            if cur and cur + x > mid:
                segs += 1
                cur = x
            else:
                cur += x
        if ok and segs <= jobs:
            hi = mid
        else:
            lo = mid
    out: list[list] = []
    cur: list = []
    cur_sum = 0.0
    no_cut = _dep_no_cut_after(selected)
    for item, x in zip(selected, weights):
        # 批14 T4（V-3-2）：依赖簇原子化——簇内相邻格之间禁止切（跨 worker=
        # 跨 env=夹具缺失假红）；禁切只会强制合并 ⇒ 段数只会更少，可行性不受破
        if cur and cur_sum + x > hi and cur[-1][0] not in no_cut:
            out.append(cur)
            cur = []
            cur_sum = 0.0
        cur.append(item)
        cur_sum += x
    if cur:
        out.append(cur)
    # 数值边界兜底：二分容差可能让最后一段略超，若段数 <jobs 仍合法
    # （supervisor 只起非空 worker）；段数 >jobs 属算法错误，显式回退均分。
    if len(out) > jobs:
        base, extra = divmod(n, jobs)
        out, pos = [], 0
        for i in range(jobs):
            size = base + (1 if i < extra else 0)
            out.append(selected[pos:pos + size])
            pos += size
    return _merge_dep_clusters(out, jobs)




def _run_parallel(args, selected: list, layout: list[dict],
                  nested_base: int) -> int:
    """supervisor 主路径（--jobs>1）：spawn/等待/聚合/渲染（spec §四 T2 落点③）。"""
    jobs = args.jobs
    tier = getattr(args, "tier", "full")
    os.environ["MATRIX_TIER"] = tier
    if tier == "fast":
        os.environ["MATRIX_SKIP_MUTATIONS"] = "1"
    else:
        os.environ.pop("MATRIX_SKIP_MUTATIONS", None)
    buckets = _split_cases(selected, jobs, tier)
    tempfile.tempdir = None              # 批69 T2：按当前 TEMP（run 私有根）重算
    # 极短前缀（Windows MAX_PATH）：run 根已唯一，压缩中间目录省 ~25 字符。
    _base_t = Path(tempfile.gettempdir())
    if os.environ.get("MATRIX_RUN_TEMP") and _base_t.resolve() == Path(os.environ["MATRIX_RUN_TEMP"]).resolve():
        sup_tmp = _base_t / "s"
        sup_tmp.mkdir(parents=True, exist_ok=True)
    else:
        sup_tmp = Path(tempfile.mkdtemp(prefix="s"))
    cdp_gate_dir = sup_tmp / "cdp-gate"
    cdp_gate_dir.mkdir(parents=True, exist_ok=True)
    print(f"selftest_matrix：{len(selected)} 个 case @ jobs={jobs}"
          f"（scratch broker {args.port}..{args.port + jobs - 1}）")
    t_start = time.monotonic()          # 批17 T1：墙钟护栏起点（含 spawn/聚合）
    cleanup_fails: list[tuple[str, str]] = []
    workers: list[dict] = []
    job = _JobGuard()
    repo_before = _repo_legacy_snapshot()
    spawn_error: tuple[int, BaseException] | None = None
    parsed: dict[int, dict] = {}
    results: dict[int, dict] = {}
    lost: list[tuple[dict, str]] = []
    fatals: list[tuple[dict, str]] = []

    try:
        for i, cases in enumerate(buckets):
            if not cases:
                continue
            wdir = sup_tmp / f"w{i}"
            wdir.mkdir(parents=True, exist_ok=True)
            # 批69 T2：每 worker 独立私有 TEMP/TMP/TMPDIR 根（直接复用 wdir，控路径长度）。
            wtmp = wdir
            spec = {
                "worker": i,
                "broker_port": layout[i]["broker"],
                "port_window": f"{layout[i]['lo']}-{layout[i]['hi']}",
                "nested_base": nested_base,
                "tier": tier,
                "cdp_gate_dir": str(cdp_gate_dir),
                "cases": [n for n, _ in cases],
                "result_path": str(wdir / "result.json"),
                "start_path": str(wdir / "start"),
                "log_path": str(wdir / "worker.log"),
                "tmp_dir": str(wtmp),
                # 修复令② P2-2：worker 建 Env 后立即落 tmp 路径旁路文件，
                # 失联/超时被硬杀时 supervisor 仍能尽力 rmtree 其残留。
                "tmp_path_file": str(wdir / "tmp_path"),
            }
            spec_path = wdir / "spec.json"
            spec_path.write_text(json.dumps(spec, ensure_ascii=False, indent=2),
                                 encoding="utf-8")
            log_fh = open(spec["log_path"], "wb")
            cenv = dict(os.environ)
            # 不把 supervisor 侧残留的窗口变量透传给 worker（worker 按 spec 设置）。
            cenv.pop("MATRIX_PORT_WINDOW", None)
            cenv.pop("MATRIX_NESTED_BASE", None)
            cenv["MATRIX_TIER"] = tier
            cenv["MATRIX_CDP_GATE_DIR"] = str(cdp_gate_dir)
            if tier == "fast":
                cenv["MATRIX_SKIP_MUTATIONS"] = "1"
            else:
                cenv.pop("MATRIX_SKIP_MUTATIONS", None)
            cenv["PYTHONUNBUFFERED"] = "1"   # worker 日志实时可读（失联时 tail 有用）
            # 批69 T2：worker 私有 temp 根（子进程 tempfile 全程不落系统 %TEMP%）。
            cenv["TEMP"] = str(wtmp)
            cenv["TMP"] = str(wtmp)
            cenv["TMPDIR"] = str(wtmp)
            try:
                proc = subprocess.Popen(
                    [sys.executable, str(TESTS_DIR / "selftest_matrix.py"),
                     "--internal-worker", str(i),
                     "--worker-spec", str(spec_path)],
                    stdout=log_fh, stderr=subprocess.STDOUT,
                    cwd=str(HERE), env=cenv)
            except OSError as exc:
                log_fh.close()
                spawn_error = (i, exc)
                break
            try:
                # spawn 后立刻 assign 到 Job，**再**写 start 文件——
                # worker 轮询到 start 才建 Env/起 broker，保证 broker 在 Job 内。
                assigned = job.assign(proc)
            except Exception as exc:  # noqa: BLE001 — JobGuard 实现不得阻断
                assigned = False
                job._last_error = exc    # 诊断面：保留 assign 异常
            if job.available and not assigned and proc.poll() is None:
                # Job 可用却挂不上 ⇒ 进程树兜底失效（父死会留孤儿）：按环境
                # 故障拒绝继续，不静默退化成「以为有保护、实际没挂上」。
                try:
                    proc.kill()
                except OSError:
                    pass
                log_fh.close()
                spawn_error = (i, RuntimeError(
                    f"worker {i} 加入 Job 失败（{job.last_error}）"))
                break
            (wdir / "start").write_text("1\n", encoding="utf-8")
            workers.append({
                "i": i, "cases": cases, "dir": wdir,
                "result_path": wdir / "result.json",
                "log_path": wdir / "worker.log",
                "tmp_path_file": wdir / "tmp_path",
                "proc": proc, "log_fh": log_fh,
                "deadline": time.monotonic() + WORKER_TIMEOUT,
            })
    except OSError as exc:
        # 建目录/写 spec/写 start 失败同样归环境故障（与 spawn 失败同通道）。
        spawn_error = (len(workers), exc)

    def _close_logs() -> None:
        for w in workers:
            try:
                w["log_fh"].close()
            except OSError:
                pass

    _job_finalized = False

    def _finalize_job() -> None:
        """收 job 全树并关句柄（幂等）；正常/异常路径都走这里。"""
        nonlocal _job_finalized
        if _job_finalized:
            return
        _job_finalized = True
        try:
            job.terminate()
        except Exception:  # noqa: BLE001 — JobGuard 实现不得阻断收尾
            pass
        try:
            job.close()
        except Exception:  # noqa: BLE001
            pass

    def _stop_workers() -> None:
        for w in workers:
            try:
                if w["proc"].poll() is None:
                    w["proc"].kill()
            except OSError:
                pass
        for w in workers:
            try:
                w["proc"].wait(timeout=5)
            except (subprocess.TimeoutExpired, OSError):
                pass
        _finalize_job()
        _close_logs()

    def _log_tail(path: Path, n: int = 15) -> str:
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            return ""
        return "\n".join(lines[-n:])

    if spawn_error is None:
        pending = list(workers)
        while pending:
            for w in list(pending):
                code = w["proc"].poll()
                if code is None:
                    if time.monotonic() > w["deadline"]:
                        lost.append((w, f"超时（>{WORKER_TIMEOUT:.0f}s 全局上限）"))
                        pending.remove(w)
                    continue
                pending.remove(w)
                if code != 0:
                    lost.append((w, f"退出码 {code}"))
                    continue
                try:
                    data = json.loads(w["result_path"].read_text(encoding="utf-8"))
                except (OSError, ValueError) as exc:
                    lost.append((w, "result 缺失/损坏"
                                    f"（{type(exc).__name__}: {exc}）"))
                    continue
                if not isinstance(data, dict):
                    lost.append((w, "result 协议不符（顶层不是 JSON 对象）"))
                    continue
                parsed[w["i"]] = data
                if data.get("fatal"):
                    # 环境故障（broker 起不来/端口窗口耗尽等）：results 可能为空
                    # 或部分——先判 fatal，不能按「result 缺格」误判成协议失联。
                    fatals.append((w, str(data["fatal"])))
                    continue
                expected = [n for n, _ in w["cases"]]
                try:
                    got = [r.get("name") for r in (data.get("results") or [])]
                except (TypeError, AttributeError):
                    lost.append((w, "result 协议不符（results 结构非法）"))
                    continue
                if data.get("worker") != w["i"] or got != expected:
                    lost.append((w, "result 协议不符"
                                    "（worker 标识或格序/格数不匹配）"))
                    continue
                results[w["i"]] = data
            if lost or fatals:
                break
            if pending:
                time.sleep(0.2)
        # 正常收尾也过一遍 job：Worker 自身 Env.cleanup 已收 broker，这里
        # 兜底清掉格内嵌套 matrix 等可能漏网的 job 成员（幂等）。
        _finalize_job()
        _close_logs()

    if spawn_error is not None:
        i, exc = spawn_error
        print(f"✗ 环境故障：worker {i} 启动失败"
              f"（{type(exc).__name__}: {exc}）", file=sys.stderr)
        _stop_workers()
        rc = 99
    elif lost or fatals:
        _stop_workers()
        for w, why in lost:
            print(f"✗ 环境故障：worker {w['i']} 失联"
                  f"（{why}；日志 {w['log_path']}）", file=sys.stderr)
            tail = _log_tail(w["log_path"])
            if tail:
                print(tail, file=sys.stderr)
        for w, why in fatals:
            print(f"✗ 环境故障：worker {w['i']}：{why}", file=sys.stderr)
            tail = _log_tail(w["log_path"])
            if tail:
                print(tail, file=sys.stderr)
        # 修复令② P2-2：异常路径尽力清 worker env.tmp（失联无 result ⇒ 读
        # 旁路 tmp_path 文件；fatal 有 result.tmp 优先）。只报不判；--keep 跳过。
        if not args.keep:
            tmp_root = Path(tempfile.gettempdir()).resolve()
            # 清 **全部** worker 的 env.tmp：lost/fatal 之外的 worker 是被
            # _stop_workers() 连带硬杀的，自身 cleanup 也不会有机会跑。
            for w in workers:
                raw = (parsed.get(w["i"]) or {}).get("tmp")
                if not raw:
                    try:
                        raw = Path(w["tmp_path_file"]).read_text(
                            encoding="utf-8").strip()
                    except OSError:
                        raw = ""
                if not raw:
                    continue
                p = Path(raw)
                try:
                    p.resolve().relative_to(tmp_root)
                except (OSError, ValueError):
                    continue           # 只清临时目录内路径（防越界）
                cleanup_fails.extend(_rmtree_collect(p))
        rc = 99
    else:
        _close_logs()
        # ── 聚合渲染：按 selected 的 CASES 原序统一打印（完成序不定）──
        recs: dict[str, dict] = {}
        for data in results.values():
            for r in data.get("results") or []:
                recs[r.get("name")] = r
        failures: list[tuple[str, str]] = []
        skips: list[tuple[str, str]] = []
        for name, _fn in selected:
            r = recs[name]
            try:
                dur = float(r.get("duration") or 0.0)
            except (TypeError, ValueError):
                dur = 0.0
            status = r.get("status")
            detail = r.get("detail") or ""
            if status == "pass":
                print(f"  ✓ {name}  ({dur:.1f}s)")
            elif status == "skip":
                skips.append((name, detail))
                print(f"  ⊘ {name}  ({dur:.1f}s)  skip: {detail}")
            else:
                failures.append((name, detail))
                print(f"  ✗ {name}  ({dur:.1f}s)  {detail}")

        # legacy-integrity 双层：worker before/after + supervisor 全局 repo 树。
        # 任一不一致只追加**一条**同族失败（与 serial 的计数口径一致）。
        legacy_bad: list[str] = []
        for i in sorted(results):
            data = results[i]
            before = data.get("legacy_before") or {}
            after = data.get("legacy_after") or {}
            if before != after:
                changed = [f"{d}: {b} -> {after.get(d, [])}"
                           for d, b in before.items() if after.get(d) != b]
                added = [d for d in after if d not in before]
                legacy_bad.append(f"worker {i}: {changed or added}")
        repo_after = _repo_legacy_snapshot()
        if repo_after != repo_before:
            changed = [f"{d}: {b} -> {repo_after.get(d, [])}"
                       for d, b in repo_before.items()
                       if repo_after.get(d) != b]
            added = [d for d in repo_after if d not in repo_before]
            legacy_bad.append(f"repo 树: {changed or added}")
        if legacy_bad:
            failures.append(("legacy-integrity",
                             "真实 legacy 目录文件名集被用例改动："
                             + "；".join(legacy_bad)))
            print("  ✗ legacy-integrity（真实 legacy 目录被用例改动）")

        # 批22 T1（R-3）：与 serial 同款——格失败 vs 事故分流，passed 只减格失败。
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
        # 批17 T1（R-1 b)：墙钟护栏行（不进 rc——与 serial 同款，P-2 零联动）
        # 批21 T3 补修：两行共用同一份 `_wc`（防注入态分叉——coord P2）
        _wc = time.monotonic() - t_start
        _render_wallclock_guard(_wc, jobs)
        # 批21 T3（D-1）：轮次指纹行（同属日志面，不进 rc——P-7；与 serial 同款）
        # 批22 T1（R-3）：喂格失败数（与 serial 同源口径）
        _render_run_fingerprint(len(selected), len(skips), len(_case_fails), _wc)

        # P0-5 / 97 / 98 逻辑与 serial 逐字一致（复用 _saturation_rc）。
        _rc: int | None = None
        if os.environ.get("MATRIX_STRICT_WEBUI"):
            webui_skips = [n for n, _ in skips if n.startswith("webui-")]
            if webui_skips:
                print(f"  ⚠️ MATRIX_STRICT_WEBUI 拒绝：WebUI 终门禁不允许任何 skip（现跳过 {len(webui_skips)} 条：{webui_skips}）",
                      file=sys.stderr)
                _rc = 1
        if _rc is None:
            if failures:
                _rc = _saturation_rc(len(failures))
                if _rc == 98:
                    print(f"  ⚠️ rc=98 失败饱和：失败条目数 {len(failures)} 超过 96"
                          f"（格失败 {len(_case_fails)} + 事故 {len(_incidents)}；饱和码——"
                          "计数通道与 97/99 隔离，逐格/事故清单见上）", file=sys.stderr)
            elif skips:
                print("  ⚠️ rc=97 带缺口完成：全部真跑格通过，但存在 skip——"
                      "「跳过」不是「通过」，缺口清单见上（判读须逐条归因）",
                      file=sys.stderr)
                _rc = 97
            else:
                _rc = 0
        rc = _rc

    # worker 侧 cleanup 失败（含 fatal worker 已写出的部分）合并去重后统一渲染；
    # 只报不判（不进 failures、不改结果行/EXIT）。
    for data in parsed.values():
        for item in data.get("cleanup_failures") or []:
            if isinstance(item, (list, tuple)) and len(item) == 2:
                cleanup_fails.append((str(item[0]), str(item[1])))
    if not args.keep:
        cleanup_fails.extend(_rmtree_collect(sup_tmp))
    _render_cleanup_failures(_dedup_cleanup_failures(cleanup_fails))

    if args.keep:
        print("--keep：worker 临时目录与日志（均保留）：")
        for w in workers:
            data = parsed.get(w["i"]) or {}
            print(f"  worker {w['i']}: {data.get('tmp') or '（worker 未上报）'}")
            print(f"           日志 {w['log_path']}")
        print(f"  supervisor: {sup_tmp}")
    try:
        job.close()          # LEAD：路线 A 的 Job 实现关闭句柄（占位 no-op）
    except Exception:  # noqa: BLE001 — 替换实现不得影响退出码
        pass
    return rc

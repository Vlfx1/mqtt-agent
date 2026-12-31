"""worker 子进程入口（--internal-worker）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import os
import time
from matrix.core import CaseSkip, _legacy_snapshot
from matrix.deps import CASES
from matrix.env import Env
from matrix.supervisor import WORKER_START_TIMEOUT



def _write_json_atomic(path: Path, data) -> None:
    """result JSON 原子落盘（先写 .tmp 再 os.replace，避免半截 JSON）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2),
                   encoding="utf-8")
    os.replace(tmp, path)




def _run_worker(worker: int, spec_path: Path) -> int:
    """worker 子进程入口（--internal-worker）：读 spec→等 start→跑格→写 result。

    时序纪律（spec §四 T2 落点③）：supervisor 先 spawn 并 assign 到 Job，
    再写 start 文件；worker 必须等到 start 才建 Env/起 broker——否则 broker
    可能在 assign 之前就起来，Job 关不掉它（进程树兜底失效）。
    结果契约：有 case 失败也写 result 并 exit 0（失败在 result 内计数）；
    只有「写 result 之前崩溃」才让 supervisor 判失联（非 0/缺文件/坏 JSON）。
    """
    try:
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        broker_port = int(spec["broker_port"])
        window = str(spec["port_window"])
        start_path = Path(spec["start_path"])
        result_path = Path(spec["result_path"])
        tmp_path_file = spec.get("tmp_path_file")
        case_names = list(spec.get("cases") or [])
        nested_base = spec.get("nested_base")
        cdp_gate_dir = spec.get("cdp_gate_dir")
        tier = str(spec.get("tier") or os.environ.get("MATRIX_TIER") or "full")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(f"worker {worker}：spec 读取失败：{type(exc).__name__}: {exc}",
              file=sys.stderr)
        return 3
    if tier not in ("fast", "full"):
        tier = "full"

    deadline = time.monotonic() + WORKER_START_TIMEOUT
    while not start_path.exists():
        if time.monotonic() > deadline:
            print(f"worker {worker}：等待 start 文件超时"
                  f"（{WORKER_START_TIMEOUT:.0f}s，{start_path}）", file=sys.stderr)
            return 3
        time.sleep(0.05)

    result: dict = {
        "worker": worker,
        "broker_port": broker_port,
        "tmp": "",
        "legacy_before": {},
        "legacy_after": {},
        "cleanup_failures": [],
        "results": [],
        "fatal": None,
    }
    cleanup_fails: list[tuple[str, str]] = []
    legacy_before: dict = {}
    legacy_after: dict = {}
    env: Env | None = None

    # worker 环境：端口窗口 + 嵌套并行预留基址（后者供格内嵌套 matrix 继承）。
    os.environ["MATRIX_PORT_WINDOW"] = window
    if nested_base is not None:
        os.environ["MATRIX_NESTED_BASE"] = str(nested_base)
    os.environ["MATRIX_TIER"] = tier
    if cdp_gate_dir:
        os.environ["MATRIX_CDP_GATE_DIR"] = str(cdp_gate_dir)
    else:
        os.environ.pop("MATRIX_CDP_GATE_DIR", None)
    if tier == "fast":
        os.environ["MATRIX_SKIP_MUTATIONS"] = "1"
    else:
        os.environ.pop("MATRIX_SKIP_MUTATIONS", None)

    try:
        env = Env(broker_port, sys.executable)
        result["tmp"] = str(env.tmp)
        # 修复令② P2-2：先落 tmp 路径旁路文件（失联硬杀时 supervisor
        # 仍能读到并尽力 rmtree；result.json 只在收尾才写）。
        if tmp_path_file:
            try:
                Path(tmp_path_file).write_text(str(env.tmp), encoding="utf-8")
            except OSError:
                pass
        # 隔离 home 三件套（与 serial 同口径）：os.environ 供晚到 import、
        # common_config.DEFAULT_HOME 显式对齐、子进程 subenv 由 Env 构造时注入。
        os.environ["MQTT_AGENT_HOME"] = str(env.home_root)
        import common_config as _common_config
        _common_config.DEFAULT_HOME = env.home_root
        env.fails_sink = cleanup_fails
        # 子进程继承：端口窗口（_free_port 用）与嵌套并行基址（T6 等价格用）。
        env.subenv["MATRIX_PORT_WINDOW"] = window
        if nested_base is not None:
            env.subenv["MATRIX_NESTED_BASE"] = str(nested_base)
        env.subenv["MATRIX_TIER"] = tier
        if cdp_gate_dir:
            env.subenv["MATRIX_CDP_GATE_DIR"] = str(cdp_gate_dir)
        else:
            env.subenv.pop("MATRIX_CDP_GATE_DIR", None)
        if tier == "fast":
            env.subenv["MATRIX_SKIP_MUTATIONS"] = "1"
        else:
            env.subenv.pop("MATRIX_SKIP_MUTATIONS", None)
        legacy_before = _legacy_snapshot()
        try:
            env.start_broker()
        except RuntimeError as exc:
            result["fatal"] = f"{type(exc).__name__}: {exc}"
        else:
            case_map = dict(CASES)
            for name in case_names:
                fn = case_map.get(name)
                t0 = time.monotonic()
                if fn is None:
                    result["fatal"] = f"spec 含未知 case：{name!r}"
                    break
                try:
                    fn(env)
                except CaseSkip as exc:
                    dur = time.monotonic() - t0
                    result["results"].append({
                        "name": name, "status": "skip",
                        "duration": round(dur, 3), "detail": str(exc)})
                    print(f"  ⊘ {name}  ({dur:.1f}s)  skip: {exc}")
                except RuntimeError as exc:
                    msg = str(exc)
                    if ("端口窗口耗尽" in msg
                            or ("MATRIX_PORT_WINDOW" in msg
                                and "worker 环境故障" in msg)):
                        # 运行中端口窗口耗尽/非法（_free_port/_parse_port_window）
                        # = 环境故障：不进 failures 计数，置 fatal 并停掉本
                        # worker 剩余格；supervisor 按 rc99 处理。
                        result["fatal"] = f"{type(exc).__name__}: {msg}"
                        break
                    dur = time.monotonic() - t0
                    detail = f"{type(exc).__name__}: {exc}"
                    result["results"].append({
                        "name": name, "status": "fail",
                        "duration": round(dur, 3), "detail": detail})
                    print(f"  ✗ {name}  ({dur:.1f}s)  {exc}")
                except Exception as exc:  # noqa: BLE001 — 失败计数不中断
                    dur = time.monotonic() - t0
                    detail = f"{type(exc).__name__}: {exc}"
                    result["results"].append({
                        "name": name, "status": "fail",
                        "duration": round(dur, 3), "detail": detail})
                    print(f"  ✗ {name}  ({dur:.1f}s)  {exc}")
                else:
                    dur = time.monotonic() - t0
                    result["results"].append({
                        "name": name, "status": "pass",
                        "duration": round(dur, 3), "detail": ""})
                    print(f"  ✓ {name}  ({dur:.1f}s)")
        # ⚠️ after 快照必须在 cleanup 之前（cleanup 会删 env.tmp 及其 iso legacy）。
        legacy_after = _legacy_snapshot()
    except Exception as exc:  # noqa: BLE001 — Env 构造等环境故障也要写 result
        if result["fatal"] is None:
            result["fatal"] = f"{type(exc).__name__}: {exc}"
        try:
            legacy_after = _legacy_snapshot()
        except Exception:  # noqa: BLE001
            pass

    if env is not None:
        # 批11 T2 审计二（收尾面）：in-process 夹具（如 b9 G1 的 Gateway/Store）
        # 可能在用例返回后仍由引用环持有 SQLite 句柄；Windows 上 cleanup 的
        # rmtree 会因 WinError 32 失败（实测 b9-g1-data 六件）。worker 退出前
        # 先强制回收一轮，再走 cleanup；清不掉仍按卫生面失败上报。
        try:
            import gc
            gc.collect()
        except Exception:  # noqa: BLE001 — GC 失败不阻断 cleanup
            pass
        try:
            env.cleanup()
        except Exception as exc:  # noqa: BLE001 — cleanup 崩溃按卫生面失败上报
            cleanup_fails.append((str(env.tmp),
                                  f"{type(exc).__name__}: {exc}"))

    result["legacy_before"] = legacy_before
    result["legacy_after"] = legacy_after
    result["cleanup_failures"] = [[p, why] for p, why in cleanup_fails]
    try:
        _write_json_atomic(result_path, result)
    except OSError as exc:
        print(f"worker {worker}：写 result 失败：{type(exc).__name__}: {exc}",
              file=sys.stderr)
        return 3
    return 0

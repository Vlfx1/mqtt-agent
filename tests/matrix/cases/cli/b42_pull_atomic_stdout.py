"""b42-pull-atomic-stdout：共享入站核 stdout 原子写（批65 T1 改写：旧 pull/agentd_receiver 已退役，保留断言迁移到 bus_receiver）。

**为什么必须有注入式对照**（批42 预审 task 实测结论）：
  · `print(x, flush=True)` 在 CPython 里发**两次** write（`x` 与 `"\\n"`）
    + 一次 flush ⇒ 线程切换点落在两次 write 之间时必然撕裂；
  · 但**默认参数下高并发压测常 0 粘连**（GIL 很少恰好切在那两个 write 之间）：
    批42 预审实测 4 组压测（2/4 线程 × 2000~20000 行、含 4KB~30KB 长行、
    含慢速阻塞读端）全部 0 粘连。⇒ **只靠「压 200 次没粘」是假绿判据**。
  · 真证伪靠注入：`sys.setswitchinterval(1e-6)` + write 前 `time.sleep(0)`
    ⇒ 未加锁裸 print 实测 237/6000 行粘连；加锁整块写必须 0 粘连。

本格三段：
  ① **对照基线（证伪力自检）**：注入下用旧写法（逐行 `print`）复现粘连。
     这里若 0 粘连 ⇒ 注入力度不足，后面的「0 粘连」就是假绿，直接 fail。
  ② **并发压测**：同等注入下多线程并发 `emit_block` / `pull.log` ≥200 轮，
     断言 0 粘连 + 每块行序完整。
  ③ **真实模块行为红锚**：`bus_receiver.emit_block` 可调用，且在独立
     子进程多线程并发下逐块整行输出、零撕裂/零截断/零粘连（旧 pull/
     agentd_receiver 文件已物理退役，断言迁移到唯一在役实现）。
"""
from __future__ import annotations

import io
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR

_SWITCH_INTERVAL = 1e-6      # 与批42 预审复现实验一致
_ROUNDS = 60                 # 每线程轮数；4 线程 × 60 = 240 ≥ 200
_THREADS = 4
_END = "END-OF-BLOCK"        # 块尾哨兵：粘连时它会与前/后行错位
_ISO = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")


class _SlowWriter(io.TextIOBase):
    """write 前 `time.sleep(0)` 强制让出 GIL —— 把低频竞态放大成必现。

    只实现 `emit_block`/`print` 实际用到的 write/flush。
    """

    def __init__(self) -> None:
        self._parts: list[str] = []
        self._lock = threading.Lock()

    def write(self, s: str) -> int:
        time.sleep(0)
        with self._lock:
            self._parts.append(s)
        return len(s)

    def flush(self) -> None:
        return None

    def text(self) -> str:
        with self._lock:
            return "".join(self._parts)


class _Injection:
    """临时降 switchinterval（异常安全复原）。"""

    def __enter__(self):
        self.prev = sys.getswitchinterval()
        sys.setswitchinterval(_SWITCH_INTERVAL)
        return self

    def __exit__(self, *exc):
        sys.setswitchinterval(self.prev)
        return False


class _Capture:
    """临时替换 `sys.stdout`（`emit_block` 在调用时解析，故生效）。"""

    def __init__(self, writer: _SlowWriter) -> None:
        self.writer = writer

    def __enter__(self):
        self.prev = sys.stdout
        sys.stdout = self.writer
        return self.writer

    def __exit__(self, *exc):
        sys.stdout = self.prev
        return False


def _merged_end_lines(text: str) -> list[str]:
    """块尾哨兵未独占一行的行集合（= 被粘/被插队的证据）。"""
    return [ln for ln in text.splitlines() if _END in ln and ln.strip() != _END]


def _legacy_block(tag: str, idx: int) -> None:
    """旧写法等价物：逐行 `print(..., flush=True)`（两次 write + flush）。"""
    print(f"[ts] {tag}-{idx} from -> to", flush=True)
    print("    body-line", flush=True)
    print(_END, flush=True)


def _run_concurrent(fn, threads: int, rounds: int) -> None:
    def worker(tid: int) -> None:
        for i in range(rounds):
            fn(tid, i)

    ts = [threading.Thread(target=worker, args=(t,)) for t in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()


def case_b42_pull_atomic_stdout(env: Env) -> None:
    """V-3-1：stdout 块原子性（对照必红 + 并发 0 粘连 + 静态红锚）。"""
    import bus_receiver

    # ── ① 对照基线：注入下旧写法必须复现粘连（证伪力自检） ──────────────
    legacy = _SlowWriter()
    with _Injection(), _Capture(legacy):
        _run_concurrent(lambda t, i: _legacy_block(chr(ord("A") + t), i),
                        _THREADS, _ROUNDS)
    legacy_bad = _merged_end_lines(legacy.text())
    expect(legacy_bad,
           f"注入力度不足：旧写法（逐行 print）在 {_THREADS}×{_ROUNDS} 轮下"
           f"仍 0 粘连 —— 本格的「0 粘连」断言将失去证伪力；"
           f"先确认 _SlowWriter 与 setswitchinterval 生效")

    # ── ② 并发压测：emit_block 必须 0 粘连、块内行序完整 ────────────────
    new = _SlowWriter()

    def _block(tid: int, i: int) -> None:
        tag = chr(ord("A") + tid)
        bus_receiver.emit_block([
            f"[ts] {tag}-{i} from -> to",
            "    body-line",
            _END,
        ])

    with _Injection(), _Capture(new):
        _run_concurrent(_block, _THREADS, _ROUNDS)
    text = new.text()

    bad = _merged_end_lines(text)
    expect(not bad, f"emit_block 并发撕裂 {len(bad)} 处：{bad[:3]}")

    # 每个块的三行必须连续且顺序固定（块内不许被插行）
    for tid in range(_THREADS):
        tag = chr(ord("A") + tid)
        for i in (0, _ROUNDS - 1):
            pat = re.compile(
                rf"^\[ts\] {tag}-{i} from -> to\n    body-line\n{_END}$", re.M)
            expect(pat.search(text) is not None,
                   f"块 {tag}-{i} 行序被破坏（块内插行或顺序错乱）")

    total_blocks = len(re.findall(r"^\[ts\] [A-D]-\d+ from -> to$", text, re.M))
    expect(total_blocks == _THREADS * _ROUNDS,
           f"块数不符：{total_blocks} != {_THREADS * _ROUNDS}（块被撕裂/丢失）")

    # ── ②b pull.log 必须与 emit_block 共用同一把锁（不能各写各的） ──────
    log_w = _SlowWriter()
    log_path = env.tmp / "b42-atomic-stdout.log"

    class _Cfg:
        def log_path(self) -> Path:
            return log_path

    cfg = _Cfg()

    # bus_receiver.log 写 cfg.log_path()，并发下同样经 _OUT_LOCK 保护。
    def _log(tid: int, i: int) -> None:
        bus_receiver.log(cfg, f"t{tid}i{i}")

    with _Injection(), _Capture(log_w):
        _run_concurrent(_log, _THREADS, _ROUNDS)

    log_lines = log_w.text().splitlines()
    double_ts = [ln for ln in log_lines if len(_ISO.findall(ln)) > 1]
    expect(not double_ts,
           f"bus_receiver.log stdout 并发粘连 {len(double_ts)} 行（同一行含两个时间戳）："
           f"{double_ts[:2]}")
    logger_text = "\n".join(log_lines)
    logged = len(re.findall(r"t\d+i\d+$", logger_text, re.M))
    expect(logged == _THREADS * _ROUNDS,
           f"bus_receiver.log stdout 行数不符：{logged} != {_THREADS * _ROUNDS}")

    # ── ③ 真实模块行为红锚（唯一在役共享入站核）────────────────────────
    expect(callable(getattr(bus_receiver, "emit_block", None)),
           "bus_receiver 未导出可调用 emit_block（整块输出入口缺失）")
    probe = env.tmp / "b42-emit-block-subproc.py"
    probe.write_text(
        "import sys, threading\n"
        f"sys.path.insert(0, {str(APP_DIR)!r})\n"
        "import bus_receiver\n"
        "sys.setswitchinterval(1e-6)\n"
        "def work(tid):\n"
        "    for i in range(80):\n"
        "        bus_receiver.emit_block([f'[ts] {tid}-{i} from -> to',"
        " '    body-line', 'END-OF-BLOCK'])\n"
        "ts = [threading.Thread(target=work, args=(t,)) for t in range(4)]\n"
        "for t in ts: t.start()\n"
        "for t in ts: t.join()\n",
        encoding="utf-8")
    pr = subprocess.run([env.python, "-B", str(probe)],
                        capture_output=True, text=True, encoding="utf-8",
                        errors="replace", timeout=120, env=env.subenv)
    expect(pr.returncode == 0,
           f"子进程 emit_block 并发探针失败：rc={pr.returncode} {pr.stderr[-400:]}")
    plines = (pr.stdout or "").splitlines()
    n_blocks = 4 * 80
    expect(len(plines) == n_blocks * 3,
           f"子进程 emit_block 行数不符（截断/撕裂）：{len(plines)} != {n_blocks * 3}")
    seen_heads = set()
    for i in range(0, len(plines), 3):
        head, body, end = plines[i:i + 3]
        expect(head.startswith("[ts] ") and head.endswith(" from -> to")
               and body == "    body-line" and end == _END,
               f"子进程 emit_block 块撕裂/插行 @{i}：{plines[i:i + 3]!r}")
        expect(head not in seen_heads, f"子进程 emit_block 重复/错位块头：{head!r}")
        seen_heads.add(head)
    expect(len(seen_heads) == n_blocks,
           f"子进程 emit_block 块数不符：{len(seen_heads)} != {n_blocks}")

    print(f"[b42-pull-atomic-stdout] 对照红锚 {len(legacy_bad)} 处粘连（证伪力成立）；"
          f"emit_block/log 并发 {_THREADS}×{_ROUNDS} 轮 0 粘连；"
          f"子进程 emit_block 并发 {n_blocks} 块逐行零撕裂")

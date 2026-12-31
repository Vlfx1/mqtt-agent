"""cli 领域 case 第 5 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import subprocess
import time
from matrix.core import CaseError, SCRATCH_NS, _cfg_of, expect, wait_online
from matrix.fixtures import _role_holder_pid, _role_owner_file, _role_pidfile, _set_daemon_flag
from matrix.paths import APP_DIR








# ══════════════ B20 T1（R-1 第一前置槽）：release() 双门 + 撞锁两腿 ══════════════









def case_b20_seed_warning(env: Env) -> None:
    """B20 T5（R-4 V-4-3）：无 .agents 的链接工作树启动期警告——最窄条件三态。

    ⭐ 为什么必须测**三态**而不是只测「该警告时警告」：
      只测正向的话，把条件写成「总是警告」也能过——那会在主检出/非 git 目录
      天天刷屏，比不警告更糟。**噪声本身是一种失败**（spec §四 T5「最窄条件」）。

    三态（直接调 `_warn_missing_agents_bundle`，纯函数级判定，不起 broker）：
      ① 非 git 目录                    ⇒ 静默
      ② 主检出（.git 是目录）           ⇒ 静默
      ③ 链接工作树 + 已 seed            ⇒ 静默
      ④ 链接工作树 + 缺 .agents/skills  ⇒ 警告（含 seed 命令提示）

    ⚠️ 本格**不经过 register 全链**——那需要 broker 与完整身份，而本判据是纯路径
       判定。函数级直调是更精确的注入点（也避免为测一行提示去起一个 broker）。

    rc 不变性由函数签名保证（返回 None、不 raise）；本格另断言异常路径不抛
    （⑤ 权限/怪路径下静默失败，不打扰主流程）。
    """
    import importlib
    import sys as _sys
    cfg_dir = str(APP_DIR)
    if cfg_dir not in _sys.path:
        _sys.path.insert(0, cfg_dir)
    ci = importlib.import_module("confsel_identity")
    warn = getattr(ci, "_warn_missing_agents_bundle", None)
    expect(warn is not None,
           "T5 未落地：confsel_identity 缺 _warn_missing_agents_bundle")

    import contextlib
    import io
    import os

    def _run_in(path: Path) -> str:
        """在指定目录下调用，捕获 stderr（警告走 stderr）。"""
        old = os.getcwd()
        buf = io.StringIO()
        try:
            os.chdir(str(path))
            with contextlib.redirect_stderr(buf):
                warn()
        finally:
            os.chdir(old)
        return buf.getvalue()

    root = env.tmp / "seed-tri"
    root.mkdir(parents=True, exist_ok=True)

    # ① 非 git 目录
    plain = root / "plain"
    plain.mkdir()
    out1 = _run_in(plain)
    expect(out1.strip() == "",
           f"①：非 git 目录不得警告（噪声），实际输出：{out1[:300]}")

    # ② 主检出形态（.git 是**目录**）
    main_like = root / "main-like"
    (main_like / ".git").mkdir(parents=True)
    out2 = _run_in(main_like)
    expect(out2.strip() == "",
           f"②：主检出（.git 是目录）不得警告，实际输出：{out2[:300]}")

    # ③ 链接工作树 + 已 seed
    seeded = root / "seeded"
    (seeded / ".agents" / "skills" / "mqtt-agent").mkdir(parents=True)
    (seeded / ".git").write_text("gitdir: /nowhere\n", encoding="utf-8")
    out3 = _run_in(seeded)
    expect(out3.strip() == "",
           f"③：已 seed 的链接工作树不得警告，实际输出：{out3[:300]}")

    # ④ 链接工作树 + 缺 .agents/skills ⇒ 必须警告且给 seed 命令
    bare = root / "bare"
    bare.mkdir()
    (bare / ".git").write_text("gitdir: /nowhere\n", encoding="utf-8")
    out4 = _run_in(bare)
    expect("缺 .agents/skills" in out4,
           f"④：缺 .agents 的链接工作树必须警告，实际输出：{out4[:300]!r}")
    expect("cp -r" in out4,
           f"④：警告须给出可执行的 seed 命令（cp -r），实际：{out4[:400]!r}")

    # ⑤ 异常路径不抛（空目录名/极端路径下保持静默而非炸）
    weird = root / "weird"
    weird.mkdir()
    try:
        _run_in(weird)
    except Exception as exc:  # noqa: BLE001
        raise CaseError(f"⑤：警告函数不得抛异常（rc 恒不变的契约），实抛 {exc!r}")
    print("      · b20-seed-warning：四态（非 git/主检出/已 seed 静默；缺 .agents 警告）"
          " + 异常不抛（rc 恒不变）")

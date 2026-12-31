"""b33-slim-guard：批33 减法退役的四道守门（V-3-1 / V-3-2 可证伪锚）。

① 物理退役文件不存在：`code/relay.py`、`code/mcp/`、`tests/mcp/`、
   `docs/guides/remote-mcp.md`；
② 墓碑命令 rc2 且零 publish：`send --all`、`send --no-reply`、`request`、`mcp`；
③ **分发完整性硬守门**：`BUNDLE_MANIFEST` 里每个顶层 `.py` 必须被
   `deploy/Dockerfile` COPY——防「manifest 有、镜像没有」的启动期
   `ModuleNotFoundError`（批33 实测就抓出 `agentc_crossns.py` 与
   `occupancy.py` 两个漏拷，前者是 T1 回退留下的空窗）；
④ 真行为变异红锚：在临时副本复建退役文件 / 删 Dockerfile 一行 ⇒ 守门必红。

模块顶层**不 import code/ 业务模块**（hermetic copy-tree 只拷 tests/）；
需要产品内部判据时起子进程或直读文本/目录。
"""
from __future__ import annotations

import ast
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from matrix.core import CaseError, expect
from matrix.env import Env
from matrix.paths import APP_DIR, REPO_ROOT

# ① 必须不存在的退役物（相对仓库根）
RETIRED_PATHS = (
    "code/relay.py",
    "code/mcp",
    "tests/mcp",
    "docs/guides/remote-mcp.md",
)

# ② 墓碑：argv 片段 + 期望零 publish（靠「不连 broker 也 rc2」间接证明）
TOMBSTONES = (
    ("send", ["send", "--all", "x"]),
    ("send-no-reply", ["send", "peer-x", "--no-reply", "x"]),
    ("request", ["request", "peer-x", "x"]),
    ("mcp", ["mcp", "brief"]),
)


def _manifest_py(manifest: dict) -> list[str]:
    """manifest 里的顶层 `.py`（hooks/ 子目录走整树 COPY，不逐文件比对）。"""
    out = []
    for rel in manifest.values():
        if not rel.startswith("code/") or not rel.endswith(".py"):
            continue
        tail = rel[len("code/"):]
        if "/" in tail:
            continue
        out.append(tail)
    return sorted(out)


def _logical_lines(text: str) -> list[str]:
    """Dockerfile 逻辑行：跳过注释/空行，拼接行尾 `\\` 续行。

    批34 T3（V-4-5）：注释行 `# COPY code/fake.py` 必须先剥离再拼行——
    Docker 允许注释夹在续行之间，注释内容不参与指令解析。
    """
    out: list[str] = []
    buf = ""
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("#"):
            continue
        if not line:
            continue
        if line.endswith("\\"):
            buf += line[:-1].rstrip() + " "
            continue
        buf += line
        if buf.strip():
            out.append(buf)
        buf = ""
    if buf.strip():
        out.append(buf)
    return out


def _dockerfile_copies(dockerfile: Path) -> set[str]:
    """仅解析非注释 `COPY` 指令（含 `\\` 续行）源路径中的 `code/xxx.py`。

    批34 T3（V-4-5）：旧实现用全文正则，`# COPY code/fake.py` 会被误计；
    新实现按 Docker 逻辑行解析，并排除 COPY 的最后一个参数（目标路径）。
    """
    copied: set[str] = set()
    for line in _logical_lines(dockerfile.read_text(encoding="utf-8")):
        parts = line.split()
        if not parts or parts[0].upper() != "COPY":
            continue
        args = [p for p in parts[1:] if not p.startswith("--")]
        for src in args[:-1]:
            m = re.fullmatch(r"(?:\./)?code/([\w.\-]+\.py)", src)
            if m:
                copied.add(m.group(1))
    return copied


def _manifest_dup_keys(path: Path) -> list[str]:
    """AST 查 `BUNDLE_MANIFEST` 字面量的重复键（dict 静默去重会掩盖登记错误）。"""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in tree.body:
        if (isinstance(node, ast.Assign)
                and any(getattr(t, "id", "") == "BUNDLE_MANIFEST"
                        for t in node.targets)
                and isinstance(node.value, ast.Dict)):
            keys = [k.value for k in node.value.keys
                    if isinstance(k, ast.Constant)]
            return sorted({k for k in keys if keys.count(k) > 1})
    return []


def _check_retired_absent(root: Path) -> list[str]:
    """返回该 root 下仍存在的退役物（① 与 ④a 共用同一实现，绝不内联复写）。"""
    return [rel for rel in RETIRED_PATHS if (root / rel).exists()]


def _check_dispatch_integrity(root: Path) -> list[str]:
    """返回「manifest 有、Dockerfile 未 COPY」的顶层 .py 清单。

    `sys.path` / `sys.modules` 在 finally 里**完整恢复**——本函数会被变异腿
    用不同 root 反复调用，残留的 path 前缀会让后续 import 拿到错误模块。
    """
    saved_path = list(sys.path)
    try:
        sys.path.insert(0, str(root / "code"))
        sys.modules.pop("confsel_bundle", None)
        from confsel_bundle import BUNDLE_MANIFEST  # noqa: E402
        copied = _dockerfile_copies(root / "deploy" / "Dockerfile")
        return [f for f in _manifest_py(BUNDLE_MANIFEST) if f not in copied]
    finally:
        sys.path[:] = saved_path
        sys.modules.pop("confsel_bundle", None)


def case_b33_slim_guard(env: Env) -> None:
    # ── ① 物理退役 ──
    still = _check_retired_absent(REPO_ROOT)
    expect(not still, f"退役物仍在：{still}（批33 D-1=A 要求彻底移除）")

    # ── ② 墓碑 rc2 零 publish ──
    #   注意：墓碑必须在**参数解析/命令分发**阶段就拒绝，早于身份解析——
    #   因此这里注册一个 scratch 身份并把 `-c` 放在子命令前（否则会先撞
    #   「未指定 -c」的身份选择，测不到墓碑本身）。
    rc, out, err = env.register("b33-slim-seat", ns="b33-slim")
    expect(rc == 0, f"b33-slim-guard 注册夹具失败：{out}{err}")
    cfg_path = str(env.central("b33-slim", "b33-slim-seat"))
    for tag, argv in TOMBSTONES:
        r = subprocess.run(
            [env.python, str(APP_DIR / "agentc.py"), "-c", cfg_path, *argv],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=60, cwd=str(APP_DIR), env=env.subenv)
        expect(r.returncode == 2,
               f"墓碑 `{tag}` 应 rc2（零投递），实得 {r.returncode}："
               f"{(r.stdout + r.stderr)[:300]}")
        blob = (r.stdout + r.stderr)
        expect(any(x in blob for x in ("退役", "已由", "改用", "unrecognized arguments",
                                       "invalid choice")),
               f"退役命令 `{tag}` 应 rc2 显式拒绝（argparse/退役提示）：{blob[:300]}")

    # ── ③ 分发完整性 ──
    missing = _check_dispatch_integrity(REPO_ROOT)
    expect(not missing,
           f"BUNDLE_MANIFEST 有、Dockerfile 未 COPY（容器启动即 ImportError）："
           f"{missing}")
    # ③b manifest 字面量不得有重复键（dict 静默去重会掩盖真实登记错误）
    dup = _manifest_dup_keys(REPO_ROOT / "code" / "confsel_bundle.py")
    expect(not dup, f"BUNDLE_MANIFEST 存在重复键（后者静默覆盖前者）：{dup}")

    # ── ③c V-4-5：COPY 逻辑行解析（注释不计、续行计入）──
    df_dir = Path(tempfile.mkdtemp(prefix="b33-copy-", dir=env.tmp))
    df = df_dir / "Dockerfile"
    df.write_text(
        "# COPY code/fake_only_comment.py /app/\n"
        "RUN echo code/run_fake.py\n"
        "COPY code/real_a.py \\\n"
        "     code/real_b.py /app/\n",
        encoding="utf-8")
    got = _dockerfile_copies(df)
    expect(got == {"real_a.py", "real_b.py"},
           f"V-4-5 COPY 逻辑行解析错（注释/续行）：{got}")
    df_comment = df_dir / "Dockerfile.comment"
    df_comment.write_text("# COPY code/fake_only_comment.py /app/\n",
                          encoding="utf-8")
    expect(_dockerfile_copies(df_comment) == set(),
           "V-4-5 注释行 `# COPY` 被误计为真 COPY")
    real_copies = _dockerfile_copies(REPO_ROOT / "deploy" / "Dockerfile")
    expect("agentc.py" in real_copies and "agentc_cmds_bus.py" in real_copies
           and "agentc_wake_wait.py" in real_copies,
           "V-4-5 真 Dockerfile 的 COPY 未解析出 agentc.py/agentc_cmds_bus.py/agentc_wake_wait.py："
           f"{sorted(real_copies)[:6]}")

    # ── ③d R-3 3c：COPY 选项伪源/多源续行/目标似源 三组单测 ──
    df_flags = df_dir / "Dockerfile.flags"
    df_flags.write_text(
        "COPY --from=builder code/from_a.py \\\n"
        "     code/from_b.py /app/\n"
        "COPY --from=code/fake_option.py code/only_real.py /app/\n"
        "COPY other_src.py code/dest_only.py\n",
        encoding="utf-8")
    got_flags = _dockerfile_copies(df_flags)
    expect(got_flags == {"from_a.py", "from_b.py", "only_real.py"},
           f"3c COPY 选项/续行/目标解析错：{got_flags}")
    expect("fake_option.py" not in got_flags,
           "3c `--from=` 选项值被误计为源文件")
    expect("dest_only.py" not in got_flags,
           "3c COPY 最后一个参数（目标）被误计为源文件")

    # ── ⑤ 批65 T1：旧守护拆分件已退役；保留身份模块存在性与公开符号自证 ──
    for name in ("agentd.py", "agentd_hook.py", "hooks/wake_retry.py"):
        expect(not (REPO_ROOT / "code" / name).is_file(),
               f"旧守护拆分件仍存在（v2.0.0 已退役）：{name}")
    for name in ("confsel_identity.py", "confsel_register.py"):
        p = REPO_ROOT / "code" / name
        expect(p.is_file(), f"身份模块缺失：{name}")
    syms = (
        "import sys; sys.path.insert(0, sys.argv[1])\n"
        "from confsel_identity import register, register_oneshot, find_identity\n"
        "assert all((register, register_oneshot, find_identity))\n"
        "print('ok')\n")
    r = subprocess.run([env.python, "-c", syms, str(REPO_ROOT / "code")],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=60, env=env.subenv)
    expect(r.returncode == 0,
           f"R-2 公开符号导入失败：{(r.stdout + r.stderr)[:400]}")

    # ── ④ 真行为变异红锚（两路，均真跑守门函数本体）──
    mut = Path(tempfile.mkdtemp(prefix="b33-slim-mut-", dir=env.tmp))
    try:
        # ④a 复建退役文件 ⇒ **真跑** _check_retired_absent 必报出（禁内联复写）
        fake = mut / "rebuilt"
        (fake / "code" / "mcp").mkdir(parents=True)
        (fake / "code" / "mcp" / "server.mjs").write_text("// revived\n",
                                                          encoding="utf-8")
        got = _check_retired_absent(fake)
        expect(got == ["code/mcp"],
               f"复建 code/mcp/ 后守门未报出（假锚）：{got}")
        (mut / "clean").mkdir(parents=True)
        expect(_check_retired_absent(mut / "clean") == [],
               "空目录被误报退役物（守门过严）")

        # ④b 删 Dockerfile 一行 ⇒ ③ 必红
        d2 = mut / "dispatch"
        (d2 / "code").mkdir(parents=True)
        (d2 / "deploy").mkdir(parents=True)
        shutil.copy(REPO_ROOT / "code" / "confsel_bundle.py",
                    d2 / "code" / "confsel_bundle.py")
        df = (REPO_ROOT / "deploy" / "Dockerfile").read_text(encoding="utf-8")
        _dfl = df.splitlines(keepends=True)
        victim = next((ln for ln in _dfl
                       if re.fullmatch(r"\s+code/[A-Za-z0-9_]+\.py\s*\\(?:\r?\n)?", ln)), None)
        if victim is None:
            victim = next(ln for ln in _dfl
                          if ln.lstrip().startswith("COPY")
                          and len(re.findall(r"code/[A-Za-z0-9_]+\.py\b", ln)) == 1)
        vm = re.search(r"code/([A-Za-z0-9_]+\.py)\b", victim).group(1)
        (d2 / "deploy" / "Dockerfile").write_text(df.replace(victim, "", 1), encoding="utf-8")
        broken = _check_dispatch_integrity(d2)
        expect(vm in broken,
               f"删 Dockerfile 模块 COPY 后守门未翻红（假锚）：{broken}")
    finally:
        shutil.rmtree(mut, ignore_errors=True)

    print("[b33-slim-guard] 4 退役物缺席 / 4 墓碑 rc2 / 分发完整性零缺口 / "
          "COPY 选项·续行·目标三组 / R-2 文件存在性与符号导入 / 两路变异真翻红")


if __name__ == "__main__":
    raise SystemExit("b33_slim_guard 是矩阵格模块，不可直接运行")

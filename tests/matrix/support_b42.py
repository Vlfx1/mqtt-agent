"""support_b42.py —— 批 42 T2 / c3-bundle-check 的 4 个辅助函数（批 43 T3 抽取）。

仅服务 `tests/matrix/cases/core/part1.py` 的 `case_c3_bundle_check`：
`_seed_user_bundle` / `_unseed_user_bundle` / `_matrix_rows` / `_assert_user_column_clean`。
"""
from __future__ import annotations

import shutil
from pathlib import Path

from matrix.core import expect
from matrix.paths import HERE


def _seed_user_bundle(dest: Path) -> None:
    """按 `BUNDLE_MANIFEST` 精确播种一份 user 级 bundle 副本（批42 T2 / V-2-2）。

    **为什么要播种而不是 skip**：纯净 worktree（无 `.agents/`，且 `.gitignore:4`
    已忽略 `.agents/skills/`）里 `discover_bundle_anchors` 双锚皆空 ⇒
    `bundle_check` 走 `confsel_bundle.py:357` 的 rc2「基准缺失」。这是产品侧的
    **合法契约**，但旧用例只断言 `rc in (0,1)` ⇒ 纯净树必然误红（批42 预审实测
    `EXIT=2` 复现）。改 `CaseSkip` 能让它不红，但等于在纯净树上放弃这条覆盖
    ——而 c3 正是靠它抓过「repo 列恒 MISSING」的真缺陷。

    播种只复制 `BUNDLE_MANIFEST` 现有键 ⇒ 副本既不会多出文件（无 EXTRA），
    也不会因漏登记而假绿：漏登记的新文件会以 `DIFF <新文件> … MISSING` 报红。
    """
    from confsel_bundle import BUNDLE_MANIFEST

    for key, rel in BUNDLE_MANIFEST.items():
        dst = dest / "scripts" / key
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(HERE / rel, dst)
    (dest / "references").mkdir(parents=True, exist_ok=True)
    ref_dir = HERE / "references"
    ref_docs = sorted(p.name for p in ref_dir.glob("*.md") if p.is_file())
    if "README.md" not in ref_docs:
        ref_docs.insert(0, "README.md")
    for name in ref_docs:
        shutil.copyfile(ref_dir / name, dest / "references" / name)
    shutil.copyfile(HERE / "SKILL.md", dest / "SKILL.md")


def _unseed_user_bundle(dest: Path) -> None:
    """清掉播种产物，保留矩阵 fakehome 自带的 `scripts/agents` 骨架。

    不整目录删除：骨架（`iso_legacy`）是 `case_migrate_guard_refusal` 等格的
    夹具，删掉会污染同 worker 的后续用例。
    """
    from confsel_bundle import BUNDLE_MANIFEST

    for key in BUNDLE_MANIFEST:
        (dest / "scripts" / key).unlink(missing_ok=True)
    ref_dir = dest / "references"
    if ref_dir.is_dir():
        for p in ref_dir.glob("*.md"):
            p.unlink(missing_ok=True)
    (dest / "SKILL.md").unlink(missing_ok=True)


def _matrix_rows(out: str) -> dict[str, list[str]]:
    """把 `bundle-check` 的比对表解析成 `{文件名: [状态, repo, proj, user]}`。

    行形如 `OK   pull.py   4cc44e20  4cc44e20  598fbbfa` / `DIFF … MISSING …`，
    首列是 4 字符状态（`OK ` / `DIFF`），随后是文件名与三个 8 位哈希列。
    只认**恰好 5 列**的表行，表头（`file repo proj user`）与 EXTRA/UNLISTED/
    `drift=` 行天然不匹配，不会被误收。
    """
    rows: dict[str, list[str]] = {}
    for line in out.splitlines():
        cols = line.split()
        if len(cols) != 5 or cols[0] not in ("OK", "DIFF"):
            continue
        rows[cols[1]] = cols[1:]
    return rows


def _assert_user_column_clean(out: str, *, expect_drift_row: str | None = None) -> None:
    """断言「user 列与 repo 列逐行一致」——不依赖 proj 列是否 stale。

    **为什么不能硬断言 `rc == 0 / drift=0`**（S2 互审 P2-1 实证）：仓根带
    `.agents/` 且未 `agentc sync` 时（W2 合流后、sync 前，或主检出直跑），
    `proj` 列会落后于 repo/user ⇒ `bundle-check` 合法返回 `rc=1`。硬断言
    `rc==0` 会在这种**正常过渡态**误红，卡住全量矩阵。
    本函数只锁「user 副本与 repo 同源」这个 c3 真正要守的东西：
      · 每行 `repo_col == user_col`（user 级副本零漂移）；
      · 显式排除 MISSING/ERR（副本缺失仍必须报红，不放松）。
    传入 `expect_drift_row` 时，额外断言该行 `repo_col != user_col`（漂移态）。
    """
    rows = _matrix_rows(out)
    expect(rows, f"bundle-check 输出无可解析的比对表行：\n{out[-800:]}")
    for name, cols in rows.items():
        _, repo_col, _proj_col, user_col = cols
        if expect_drift_row is not None and name == expect_drift_row:
            expect(repo_col != user_col,
                   f"漂移态 {name} 的 repo/user 列应不同（实际 {repo_col}/{user_col}）")
            continue
        expect(user_col not in ("MISSING", "ERR"),
               f"{name} 的 user 列不应为 {user_col}（副本缺失必须报红）")
        expect(repo_col == user_col,
               f"{name} 的 user 列与 repo 列漂移：repo={repo_col} user={user_col}"
               f"—— user 级副本与仓库不同源")
    if expect_drift_row is not None:
        expect(expect_drift_row in rows,
               f"漂移态输出未出现 {expect_drift_row} 行：\n{out[-800:]}")

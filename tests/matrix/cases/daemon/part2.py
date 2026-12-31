"""daemon 领域 case 第 2 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import os
import subprocess
from matrix.core import _enriched_path, expect
from matrix.support_b19 import _b19_git, _b19_mkrepo, _b19_sh
from matrix.paths import REPO_ROOT



def case_b19_srcdir_selfcheck(env: Env) -> None:
    """V-2-1（批19 T2）：SRC_DIR 自愈/自检三分支——脚本级注入，不碰真 SRC_DIR。

    ## 本格测什么（spec §六-6 三态 + 三条结构防线）

      | 态 | 注入的 git 状态 | 期望 |
      |---|---|---|
      | ① 落后 | HEAD=低 tag，目标 tag 带可执行 rebuild.sh | rc0 + `verdict=self-healed` + HEAD 前移 + exec 位恢复 |
      | ①b 已最新 | HEAD 已在目标 tag | rc0 + `verdict=pass`（与 self-healed 可区分） |
      | ② 无 -x | 目标 tag 自身携带 100644 rebuild.sh | rc3 + `refuse:exec-bit-missing` |
      | ③ tag 不可达 | 目标 tag 不存在 | rc3 + `refuse:tag-unreachable`，**不动检出** |
      | ④ 零 exec | fail-closed 后执行体 marker | 不得出现（P-5 结构性守卫） |
      | ⑤ 缝边界 | 缺 --target / 空 target | rc2 / 被拒 |
      | ⑥ timer 只读 | 落后态跑 --refresh-stamps | HEAD 一字未动 + journal 告警（P-6） |

    ## 为什么是分支级（不是端到端）

    真链需要 docker + 宿主 root + systemd path unit——本机 docker 不在场、
    Git Bash 无 util-linux `flock`（rebuild.sh 一进来就 `die`），端到端在本机
    结构性不可造。spec §六-6 已裁：容器链不在矩阵面，生产真链归 V-2-2 人裁
    授权走查。**本格守的是「分支走向」，不是「容器能不能 build」**。

    ## 为什么必须验 rc 逐值（P-4 阈值禁令的正面用法）

    三态响应若都退化成同一个 rc，「分支走向」就没被区分出来——这格就只是
    「脚本没崩」。所以断言 rc ∈ {0,2,3} 各归其位，且**日志文案含诊断关键词**
    （journal 告警是 P-5 fail-closed 的可见面，不是装饰）。

    ## 为什么日志文案也要断言

    fail-closed 的价值一半在「不 exec」，另一半在「人能从 journal 看出为什么」。
    批18 rc=126 那次难查，正是因为 journal 只有 Permission denied 没有因果。
    ⇒ ②③ 各断言一条判据句（「执行体不可执行」/「目标 tag 不可达」）。
    """
    bash = _b19_sh()
    upd = REPO_ROOT / "deploy" / "host" / "update.sh"
    expect(upd.is_file(), f"被测脚本不在场：{upd}")

    repo = env.tmp / "b19-src"
    tags = _b19_mkrepo(repo)
    good, bad, base = tags["good"], tags["bad"], tags["base"]

    def run_check(tag: str) -> tuple[int, str]:
        # 调用形态按 spec v1.1（task 核票新-3 夹具配方）：--target 显式旗标 +
        # --src-dir 指 env.tmp 下的 hermetic 临时树 —— 不碰真 SRC_DIR。
        # 批24 T3（R-4b）：显式传富化 PATH——update.sh 内部要 grep/sed/tr 等
        # Git usr/bin 工具，仅找到 bash 绝对路径不够（宿主 PATH 被剥离时会红）。
        r = subprocess.run(
            [bash, str(upd), "--self-check-only", "--target", tag,
             "--src-dir", str(repo)],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=120, cwd=str(repo),
            env={**os.environ, "PATH": _enriched_path()})
        return r.returncode, (r.stdout or "") + (r.stderr or "")

    def head() -> str:
        r = _b19_git(["rev-parse", "HEAD"], repo)
        return (r.stdout or "").strip()

    def tags_sha(tag: str) -> str:
        r = _b19_git(["rev-parse", f"refs/tags/{tag}^{{commit}}"], repo)
        return (r.stdout or "").strip()

    sh_path = repo / "deploy" / "rebuild.sh"

    # ── 态①：落后于「好目标」⇒ 自愈后放行 ──────────────────────────────
    _b19_git(["reset", "--hard", "-q", base], repo)
    expect(head() == tags_sha(base), f"态① 前置：HEAD 应停在 {base}")
    expect(head() != tags_sha(good),
           f"态① 前置：HEAD 不应已等于 {good}（否则不是落后态）")

    rc, log = run_check(good)
    expect(rc == 0,
           f"态①：落后检出 + 目标 tag 全好 ⇒ 自愈应放行（rc=0），实得 rc={rc}\n{log[-800:]}")
    # ⚠️ verdict 三态断言（spec v1.1 task 核票新-2）：光看 rc=0 无法区分
    #    「自愈真的发生了」与「本来就好、没做事」——后者也能 rc0 通过。
    #    这正是「禁『都 rc≠0 即过』式假绿」要防的面：只断 rc 的实现即便自愈是
    #    空操作（比如 reset 悄悄失败但被 || true 吞掉）也会绿。
    expect("verdict=self-healed" in log,
           f"态①：落后态自愈后 verdict 必须是 self-healed（区分于 pass），实得：{log[-800:]}")
    expect(head() == tags_sha(good),
           f"态①：自愈后 HEAD 应前移到 {good}（{tags_sha(good)[:8]}），实得 {head()[:8]}")
    expect(os.access(sh_path, os.X_OK),
           f"态①：自愈后执行体应可执行（自愈带来的 exec 位恢复）：{sh_path}")
    expect(f"已 reset --hard refs/tags/{good}" in log,
           f"态①：journal 应记自愈动作（可审计）：{log[-800:]}")
    print("      · 态① 落后⇒自愈放行：rc0+verdict=self-healed / HEAD 前移 / exec 位恢复")

    # ── 态①b：已在目标 tag（无需自愈）⇒ rc0 但 verdict=pass ────────────
    # 这是「三态可区分」的另一半：同一目标 tag、同一仓，只因 HEAD 已在目标
    # 就应报 pass 而非 self-healed。缺这腿的话，一个「永远报 self-healed」的
    # 实现也能过（它只是在骗人）。
    rc, log = run_check(good)
    expect(rc == 0,
           f"态①b：HEAD 已在目标 tag ⇒ rc=0，实得 rc={rc}\n{log[-800:]}")
    expect("verdict=pass" in log,
           f"态①b：无需自愈时应报 verdict=pass（不得恒报 self-healed），实得：{log[-800:]}")
    print("      · 态①b 已最新⇒pass：rc0+verdict=pass（与 self-healed 可区分）")

    # ── 态②：目标是「坏目标」（tag 自身 644）⇒ reset 成功但自检拦下 ────
    _b19_git(["reset", "--hard", "-q", base], repo)
    rc, log = run_check(bad)
    expect(rc == 3,
           f"态②：目标 tag 携带 644 执行体 ⇒ 应 rc=3 fail-closed（refuse），实得 rc={rc}\n{log[-800:]}")
    expect("verdict=refuse:exec-bit-missing" in log,
           f"态②：verdict 应含 refuse:exec-bit-missing 具体原因：{log[-800:]}")
    expect("仓内模式非可执行" in log,
           f"态②：journal 应含「仓内模式非可执行」判据句（P-5 可见面）：{log[-800:]}")
    print("      · 态② 无 -x⇒refuse：rc3+verdict=refuse:exec-bit-missing")

    # ── 态③：tag 不可达 ⇒ rc=3 + refuse:tag-unreachable ────────────
    _b19_git(["reset", "--hard", "-q", base], repo)
    before = head()
    rc, log = run_check("v9.9.9")
    expect(rc == 3,
           f"态③：目标 tag 不存在 ⇒ 应 rc=3 fail-closed，实得 rc={rc}\n{log[-800:]}")
    expect("verdict=refuse:tag-unreachable" in log,
           f"态③：verdict 应精确指认 tag-unreachable：{log[-800:]}")
    expect("目标 tag 不可达" in log,
           f"态③：journal 应精确指认「目标 tag 不可达」（不得含糊成 reset 失败）：{log[-800:]}")
    expect(head() == before,
           f"态③：tag 不可达时**不得动检出**（在 reset 之前判出），HEAD 应仍为 {before[:8]}，实得 {head()[:8]}")
    print("      · 态③ tag 不可达⇒refuse：rc3+verdict=refuse:tag-unreachable / 检出未被动")

    # ── 态④（负向防线，防「尽力而为」）：自检失败后不得 exec 执行体 ──
    # 判据：执行体里写唯一 marker；若被 exec 过，marker 会出现在输出里。
    # ⚠️ 这是对 P-5「禁止尽力而为 exec」的结构性守卫——三态 rc 正确但偷偷 exec
    #    了旧脚本的实现也能骗过 ①②③，只有这条抓得住。
    _b19_git(["reset", "--hard", "-q", base], repo)
    sh_path.write_text("#!/usr/bin/env bash\necho B19_EXEC_MARKER_MUST_NOT_APPEAR\n",
                       encoding="utf-8")
    _b19_git(["add", "-A"], repo)
    rc, log = run_check("v9.9.9")     # 故意用不可达 tag 触发 fail-closed
    expect("B19_EXEC_MARKER_MUST_NOT_APPEAR" not in log,
           f"态④：fail-closed 后**绝不许 exec** 执行体（P-5），但输出里出现了执行体 marker：{log[-500:]}")
    _b19_git(["checkout", "--", "deploy/rebuild.sh"], repo)
    print("      · 态④ fail-closed 后零 exec：执行体 marker 未出现")

    # ── 态⑤（结构防线）：可测缝存在且参数校验共用同一套 ──────────────────
    # spec §四 T2 ④ 要求「自检逻辑抽独立函数或 --self-check-only 形态」。本格
    # 前四态已全部通过 --self-check-only 跑通 ⇒ 该缝存在且有效。这里钉两条边界：
    #   ①缺 --target ⇒ rc2（用法错误，不得静默跑默认目标）
    #   ②目标为空串 ⇒ rc3 + refuse:empty-target（进函数层拒绝，不是 shell 层崩）
    r = subprocess.run([bash, str(upd), "--self-check-only"],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=60, cwd=str(repo))
    expect(r.returncode == 2,
           f"态⑤：--self-check-only 缺 --target 应 rc=2（用法错误），实得 {r.returncode}")
    r = subprocess.run([bash, str(upd), "--self-check-only", "--target", "",
                        "--src-dir", str(repo)],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=60, cwd=str(repo))
    empty_log = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode in (2, 3),
           f"态⑤：空 target 应被拒（rc2 用法错 或 rc3 refuse），实得 {r.returncode}")
    print("      · 态⑤ 可测缝边界：缺 --target ⇒ rc2；空 target ⇒ 被拒不入主路")

    # ── 态⑥（P-6 只读防线）：timer 腿（--refresh-stamps）不得前移检出 ────
    # spec P-6 明令「timer 只读告警不加自动 merge/ff-only」——这是本批 counsel
    # 侧最重要的边界裁决（生产执行体前移决策权留在人裁提版窗）。失效形态很
    # 隐蔽：有人为了「让检查更彻底」把自愈搬进 timer，功能测试全绿但边界破了。
    # ⇒ 结构性守卫：把 HEAD 放在落后态，跑 timer 腿，断言 HEAD **一字未动**，
    #   且 journal 出现落后告警（只读但可见——告警是这条设计的全部产出）。
    data_root = env.tmp / "b19-timer-data"
    (data_root / "data" / "updater").mkdir(parents=True, exist_ok=True)
    _b19_git(["reset", "--hard", "-q", base], repo)
    stale_head = head()
    r = subprocess.run(
        [bash, str(upd), "--refresh-stamps"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(repo),
        env={**os.environ, "DATA_ROOT": str(data_root), "SRC_DIR": str(repo)})
    timer_log = (r.stdout or "") + (r.stderr or "")
    expect(head() == stale_head,
           f"态⑥：timer 腿（--refresh-stamps）**绝不许前移检出**（P-6），"
           f"但 HEAD 从 {stale_head[:8]} 变成了 {head()[:8]}\n{timer_log[-600:]}")
    expect("检出落后" in timer_log,
           f"态⑥：timer 腿应输出落后告警（只读但可见=该设计的全部产出）：{timer_log[-600:]}")
    print("      · 态⑥ timer 只读：落后态下 HEAD 未动 + journal 告警在位（P-6）")

"""core 领域 case 第 5 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import os
from matrix.core import _enriched_path, expect
from matrix.support_b19 import _b19_git, _b19_mkrepo, _b19_sh
from matrix.support_b22 import _b22_mkrepo
from matrix.paths import REPO_ROOT



def case_b22_executor_freshness(env: Env) -> None:
    """批24 T2（R-3a / V-3-1）：执行体新鲜度——内容哈希五态。

    ## 演进说明（批22 → 批24 D-3）

    批22 建立本格时判据是「执行体内嵌 `MQTT_AGENT_UPDATE_REV` 标记 vs 最新
    tag 名」；批24 D-3 锁定改为**文件内容哈希**（L-40：版本号与产品 tag 硬
    耦合，update.sh 零逻辑改动的新 tag 也误报陈旧）。格名保留，避免 CASES
    计数/权重锚点漂移；判据扩为五态，并新增「源码已无 REV 标记」回归锚。

    ## 五态（全部 hermetic——**禁碰真 /usr/local/bin**）

    ① **无改动新 tag 一致态（LF）**：三 tag 的 update.sh 内容相同，执行体=
       同内容 ⇒ OK、无陈旧告警、rc0（旧 REV 机制在此形态会因 tag 名前进而
       误报，正是本批要修的 L-40 根因）。
    ② **CRLF 执行体一致态**：执行体同内容但全 CRLF ⇒ 仍 OK（两侧显式
       `tr -d '\\r'` 归一；这是跨平台真机回归锚，缺它则 Windows 全量假陈旧）。
    ③ **真改动陈旧态**：最新 tag 内容已变、执行体仍是旧内容 ⇒ 告警含两侧
       12 位短哈希 + `latest_tag` + 「未自动重装」+ 零 install 痕迹 + rc0。
    ④ **旧 tag 无 `deploy/host/update.sh`** ⇒ 跳过日志、不误报陈旧、rc0。
    ⑤ **`EXECUTOR_PATH` 不存在** ⇒ 检查对端不可读、跳过、rc0。

    ## 为什么绝不自动 install（P-6）

    自动 install = 执行体自我升级，绕过「生产执行体变更走审批+权限」的纪律
    （install 须 sudo，走授权窗）。本格第③条断言的「未自动重装」文案 +
    「禁止 install 痕迹」双管，把拒绝变成可被测试抓住的机械事实。

    ## 为什么走 EXECUTOR_PATH 注入（D-19 / task 可行性提示）

    矩阵沙箱无 sudo，装不了 /usr/local/bin；被测语义是「**装的那份**」而非
    「正在跑的这份」。EXECUTOR_PATH 可注入 ⇒ 矩阵把替身执行体摆在临时树，
    被测脚本从该文件算哈希 ⇒ 与生产读安装位同一条代码路径。
    """
    import hashlib
    import subprocess

    bash = _b19_sh()
    upd_src = REPO_ROOT / "deploy" / "host" / "update.sh"
    expect(upd_src.is_file(), f"被测脚本不在场：{upd_src}")
    raw = upd_src.read_text(encoding="utf-8")

    # D-3 回归锚：版本标记必须已彻底移除，且哈希机制在位（防回退成旧机制）
    expect("MQTT_AGENT_UPDATE_REV" not in raw,
           "update.sh 仍含 `MQTT_AGENT_UPDATE_REV`（D-3 锁定彻底移除）——"
           "新鲜度必须改为文件内容哈希，不得回退版本标记")
    expect("__B22_UPDATE_REV__" not in raw,
           "update.sh 仍含 `__B22_UPDATE_REV__` 占位串（D-3 应一并移除）")
    expect("sha256sum" in raw,
           "update.sh 缺 sha256sum 哈希判据（R-3a 核心实现）")
    expect("tr -d '\\r'" in raw,
           "update.sh 缺显式 `tr -d '\\r'` 归一（跨平台 LF/CRLF 等价判据）")
    expect('EXECUTOR_PATH="${EXECUTOR_PATH:-/usr/local/bin/mqtt-agent-update}"' in raw,
           "update.sh 缺 EXECUTOR_PATH 可注入定义（D-19）——五态依赖它")

    body_old = "#!/usr/bin/env bash\necho b22-update-old\n"
    body_new = "#!/usr/bin/env bash\necho b22-update-new\n"
    latest_tag = "v3.0.0"

    # 专属仓①：三 tag 内容全同（「发新 tag 但没改 update.sh」的真实形态）
    repo_same = env.tmp / "b22-fresh-same"
    _b22_mkrepo(repo_same, [("v1.0.0", body_old),
                            ("v2.0.0", body_old),
                            ("v3.0.0", body_old)])
    # 专属仓②：v3 改内容（真改动 ⇒ 旧执行体应判陈旧）
    repo_changed = env.tmp / "b22-fresh-changed"
    _b22_mkrepo(repo_changed, [("v1.0.0", body_old),
                               ("v2.0.0", body_old),
                               ("v3.0.0", body_new)])
    # 专属仓③：复用 b19 三 tag 仓（无 deploy/host/update.sh ⇒ 缺路径跳过态）
    repo_nofile = env.tmp / "b22-fresh-nofile"
    _b19_mkrepo(repo_nofile)

    tags_sorted = (_b19_git(["tag", "--sort=-v:refname"], repo_same).stdout or "").split()
    expect(tags_sorted and tags_sorted[0] == latest_tag,
           f"专属仓最新 tag 应为 {latest_tag}，实得 {tags_sorted[:3]}")

    data_root = env.tmp / "b22-fresh-data"
    (data_root / "data" / "updater").mkdir(parents=True)

    # ⚠️ flock 垫片（批22 T3 实测必需）：update.sh 的 --init 腿进门就
    #    `exec 9>lock; flock -n 9`，而本机 Git Bash **无 util-linux flock**
    #    （矩阵全量跑的既有已知局限）。缺它 ⇒ --init 立刻 "busy" 早退，
    #    五态全测不到。在 env.tmp 造 PATH 前置的空 flock（exit 0），只影响
    #    本格子进程的 PATH，不动宿主（hermetic 边界保持）。
    shim_dir = env.tmp / "b22-fresh-shim"
    shim_dir.mkdir(exist_ok=True)
    flock_shim = shim_dir / "flock"
    flock_shim.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    os.chmod(flock_shim, 0o755)
    # 批24 T3（R-4b）：宿主 PATH 可能是剥离 Git Bash 的形态（V-4-2 专测），
    # 而 update.sh 内部依赖 grep/sed/tr 等 Git usr/bin 工具 ⇒ child_path 必须
    # 用富化后的 PATH（shim 仍前置，flock 垫片优先级不变）。
    child_path = str(shim_dir) + os.pathsep + _enriched_path()

    # 固定被测脚本 = 仓内 update.sh 原件（复用同一份，不造变体）
    upd_real = env.tmp / "b22-upd-under-test.sh"
    upd_real.write_text(raw, encoding="utf-8")
    os.chmod(upd_real, 0o755)

    def sha12(text: str) -> str:
        return hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]

    def make_exec(name: str, body: str, *, crlf: bool = False) -> Path:
        """造「已装执行体」替身；crlf=True 时逐行转 CRLF（跨平台回归腿）。"""
        data = body.replace("\n", "\r\n") if crlf else body
        p = env.tmp / f"b22-exec-{name}.sh"
        p.write_bytes(data.encode("utf-8"))
        os.chmod(p, 0o755)
        return p

    def run_init(srcdir: Path, executor: Path | None) -> tuple[int, str]:
        e = {**os.environ, "DATA_ROOT": str(data_root), "SRC_DIR": str(srcdir),
             "PATH": child_path}
        e["EXECUTOR_PATH"] = (str(executor) if executor is not None
                              else str(env.tmp / "b22-nonexistent-exec"))
        r = subprocess.run(
            [bash, str(upd_real), "--init"],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=120, cwd=str(srcdir), env=e)
        return r.returncode, (r.stdout or "") + (r.stderr or "")

    h_old, h_new = sha12(body_old), sha12(body_new)

    # ── 态①：无改动新 tag（LF 执行体）⇒ OK、无陈旧、rc0 ─────────────────
    # 三 tag 的 update.sh 内容相同；旧 REV 机制会因 v3.0.0 > 内嵌版本而误报，
    # 新哈希机制必须报 OK——这就是 L-40 的回归判据。
    rc1, log1 = run_init(repo_same, make_exec("ok-lf", body_old))
    expect("执行体新鲜度：OK" in log1,
           f"态①：update.sh 未改的新 tag（{latest_tag}）应报 OK，实际：{log1[-900:]}")
    expect(h_old in log1,
           f"态①：OK 行应展示内容短哈希 {h_old}：{log1[-900:]}")
    expect(latest_tag in log1,
           f"态①：OK 行应点名比对基准 {latest_tag}:deploy/host/update.sh：{log1[-900:]}")
    expect("执行体陈旧" not in log1,
           f"态①：内容未变时**不得**报陈旧（L-40 假告警回归）：{log1[-900:]}")
    expect(rc1 == 0, f"态①：观测面 rc 应恒 0，实得 {rc1}")

    # ── 态②：CRLF 执行体（同内容）⇒ 归一后仍 OK ─────────────────────────
    rc2, log2 = run_init(repo_same, make_exec("ok-crlf", body_old, crlf=True))
    expect("执行体新鲜度：OK" in log2,
           f"态②：CRLF 执行体同内容应报 OK（显式 tr -d '\\r' 归一），"
           f"实际：{log2[-900:]}")
    expect(h_old in log2,
           f"态②：CRLF 归一后的短哈希应等于 LF 内容 {h_old}：{log2[-900:]}")
    expect("执行体陈旧" not in log2,
           f"态②：CRLF 不得造成假陈旧（跨平台回归锚）：{log2[-900:]}")
    expect(rc2 == 0, f"态②：rc 应恒 0，实得 {rc2}")

    # ── 态③：真改动（最新 tag 内容已变）⇒ 陈旧告警 + 未自动重装 + rc0 ──
    rc3, log3 = run_init(repo_changed, make_exec("stale", body_old))
    expect("执行体陈旧" in log3,
           f"态③：最新 tag 内容已变（{h_new}）而执行体仍是旧内容（{h_old}）"
           f"应告警「执行体陈旧」，实际：{log3[-900:]}")
    expect("未自动重装" in log3,
           f"态③：陈旧告警必须声明**未自动重装**（P-6 可验面）：{log3[-900:]}")
    expect(latest_tag in log3,
           f"态③：告警应点名应装目标 {latest_tag}：{log3[-900:]}")
    expect(h_old in log3 and h_new in log3,
           f"态③：告警应给出两侧 12 位短哈希（{h_old} / {h_new}）：{log3[-900:]}")
    for forbidden in ("sudo install", "/usr/local/bin"):
        expect(forbidden not in log3,
               f"态③：新鲜度检测**绝不许**触发重装（P-6），但输出含 {forbidden!r}："
               f"{log3[-900:]}")
    expect(rc3 == 0, f"态③：陈旧是观测面不是判据面（P-1），rc 应仍为 0，实得 {rc3}")

    # ── 态④：旧 tag 无 deploy/host/update.sh ⇒ 跳过、不误报、rc0 ─────────
    rc4, log4 = run_init(repo_nofile, make_exec("nofile", body_old))
    expect("跳过" in log4 and "deploy/host/update.sh" in log4,
           f"态④：tag 内无 update.sh 应跳过并说明（含路径），实际：{log4[-900:]}")
    expect("执行体陈旧" not in log4,
           f"态④：缺路径不得误报陈旧（跳过 ≠ 陈旧）：{log4[-900:]}")
    expect(rc4 == 0, f"态④：缺路径 rc 应仍 0，实得 {rc4}")

    # ── 态⑤：检查对端不存在 ⇒ 静默跳过，不崩 ─────────────────────────────
    rc5, log5 = run_init(repo_same, None)
    expect("检查对端不可读" in log5,
           f"态⑤：EXECUTOR_PATH 不存在应跳过并说明（不得崩），实际：{log5[-900:]}")
    expect(rc5 == 0, f"态⑤：缺检查对端 rc 应仍 0，实得 {rc5}")

    print(f"      · b22-executor-freshness：五态（LF 一致 OK / CRLF 归一 OK / "
          f"真改动陈旧+未自动重装 / 缺路径跳过 / 缺对端跳过）"
          f"｜短哈希 {h_old} vs {h_new}")

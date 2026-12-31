"""b19 批夹具：burst publish/shell/mkrepo/verdict 归一 + 单封呈递制共享腿。"""
from __future__ import annotations

import io
import sys
import tarfile
import threading
from pathlib import Path
import re
import subprocess
import time
from matrix.core import (CaseError, CaseSkip, _enriched_path, expect,
                         wait_online)
from matrix.fixtures import _b18_ro_query, _pair_keep_sender_alive, receiver_command
from matrix.paths import APP_DIR, HERE


def _b19_burst_publish(env: Env, cfg_sender: Path, cfg_receiver: Path,
                       bodies: list[str], ns: str = "b19sp") -> list[str]:
    """批19 T1（V-1-4）：一次连接**突发**发多封，返回 msg_id 列表。

    ⚠️ 为什么不能用 `env.cli("send", ...)` 逐条发：每条 CLI 调用约 0.5–1s
      （子进程启动 + 连接握手），而单封制下 pull 呈递 1 封**立即退出**——
      第 2/3 封会落在进程已退出之后，于是它们根本没到达过进程，测到的
      是「重挂后补投」而不是「同窗多封的处理面」（P-2 两列动作表要测的
      正是「未呈递的信是否仍完成了 add/confirm/ack」）。
    一次连接连发三封 ⇒ 毫秒级全部送达同一个活着的收件进程。

    走与 `agentc send` 相同的路径：build_message + inbox topic + record_pending
    （与 `_pair_send_raw` 同款，区别只在这里一次连接发多封）。
    """
    import paho.mqtt.client as mqtt
    from common_config import load_config as _lc2
    from common_proto import build_message, dumps, inbox_topic
    from common_store import Store
    cs = _lc2(str(cfg_sender), mkdir=False)
    cr = _lc2(str(cfg_receiver), mkdir=False)
    cs.instance_id = getattr(cs, "instance_id", "") or getattr(env, "instance_id", "local")
    st = Store(cs.inbox_db())
    mids: list[str] = []
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                    client_id=f"b19-burst-{int(time.time() * 1000) % 100000}")
    try:
        c.connect(cs.host, cs.port, 30)
        c.loop_start()
        for body in bodies:
            msg = build_message(cs, cr.agent_id, body)
            st.record_pending(msg["id"], cr.agent_id, body)
            c.publish(inbox_topic(cs, cr.agent_id), dumps(msg), qos=1)
            mids.append(msg["id"])
        deadline = time.monotonic() + 10
        while c.want_write() and time.monotonic() < deadline:
            time.sleep(0.02)
        time.sleep(0.3)
    finally:
        c.loop_stop()
        c.disconnect()
        st.db.close()
    return mids


def _b19_sh() -> str:
    """定位 bash（矩阵格跑 shell 分支需要真 bash，不能用 cmd/powershell）。

    为什么不复用 sys.executable：被测对象是 `.sh` 脚本，必须有 POSIX shell。
    Windows 上 Git Bash 的 bash.exe 随 git 进来；找不到就 skip（不是失败——
    环境不具备不是代码缺陷，沿 deploy_smoke「运行位置=服务器侧」同款口径）。

    批24 T3（R-4b/L-42）：查找用 `_enriched_path()`——宿主 PATH 缺
    `Git\\bin`/`Git\\usr\\bin` 时（如 PowerShell 只有 `Git\\cmd`），由
    `which("git")` 祖先上溯定位 Git 根后追加；仍找不到才 CaseSkip。
    """
    import shutil
    search_path = _enriched_path()
    for cand in ("bash", r"C:\Program Files\Git\bin\bash.exe",
                 r"C:\Program Files\Git\usr\bin\bash.exe"):
        found = (shutil.which(cand, path=search_path)
                 if not cand.startswith("C:") else
                 (cand if Path(cand).is_file() else None))
        if found:
            return found
    raise CaseSkip("未找到 bash（Git Bash 不在场）——本格需要 POSIX shell")


def _b19_git(args: list[str], cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], cwd=str(cwd), capture_output=True,
                          text=True, encoding="utf-8", errors="replace", timeout=60)


def _b19_mkrepo(root: Path) -> dict[str, str]:
    """构造三 tag 的临时仓，覆盖 V-2-1 需要的三种 git 态。

    | tag | rebuild.sh 模式 | 用途 |
    |---|---|---|
    | v1.0.0 | 100755（可执行） | 「落后」态的起点（HEAD 停在这里） |
    | v2.0.0 | 100755（可执行） | 自愈的**好目标**（态①：落后 ⇒ 自愈后放行） |
    | v3.0.0 | 100644（不可执行） | 自愈的**坏目标**（态②：reset 成功但 -x 无 ⇒ 拒绝） |

    ⚠️ 为什么必须有「坏目标」这个独立 tag，而不是拿 v2 兼任：
      若把「目标 tag」和「644 那个 tag」设成同一个，态①（期望放行）与态②
      （期望拒绝）就在抢同一个对象——本格首版正是这么写的，结果态① 拿到
      rc=2 直接红。**三态必须落在互不重叠的对象上，判据才互斥。**

    ⚠️⚠️ 为什么必须用 `git update-index --chmod`（不能只 chmod 工作区文件）：
      本机（Windows + Git Bash）git 通常 core.filemode=false ⇒ 工作区 chmod 不被
      git 记录；而自愈动作是 `git reset --hard`，它**从索引/对象恢复模式**——
      只 chmod 工作区的话 reset 一跑就回到库内模式，态②构造失败、本格假绿
      （批17「+x 坑」同源，第 3 例教训）。
      ⇒ 用 update-index 把模式写进索引，tag 才携带正确的 100755/100644。
    """
    root.mkdir(parents=True, exist_ok=True)
    _b19_git(["init", "-q", "."], root)
    _b19_git(["config", "user.email", "b19@selftest"], root)
    _b19_git(["config", "user.name", "b19-selftest"], root)
    (root / "deploy").mkdir(exist_ok=True)
    sh = root / "deploy" / "rebuild.sh"

    def commit_tag(version: str, body: str, executable: bool) -> None:
        sh.write_text(body, encoding="utf-8")
        _b19_git(["add", "-A"], root)
        _b19_git(["update-index", f"--chmod={'+x' if executable else '-x'}",
                  "deploy/rebuild.sh"], root)
        _b19_git(["commit", "-qm", version], root)
        _b19_git(["tag", version], root)

    commit_tag("v1.0.0", "#!/usr/bin/env bash\necho b19-rebuild-v1\n", True)
    commit_tag("v2.0.0", "#!/usr/bin/env bash\necho b19-rebuild-v2\n", True)
    # 批18 eeb3112 形态：有内容但丢 exec 位（内容带 shebang 也无用——无 -x 即拒）
    commit_tag("v3.0.0", "#!/usr/bin/env bash\necho b19-rebuild-v3\n", False)
    return {"base": "v1.0.0", "good": "v2.0.0", "bad": "v3.0.0"}


# ── 批21 T1（R-1/P-4）：结论行判据时刻剥离 ────────────────────────────────
# 为什么必须剥离：`peers --self` / exit5 的结论行自批21 起带行尾判据时刻
# `[HH:MM:SS]`。`_verdict()` 取「⇒ 结论：」之后整串作返回值，被 4 处
# **判别力不等式**消费（va≠vb / vf≠vr / vc∉{va,vb} / v_A≠v_B）。
# 不剥离 ⇒ 两场景因秒数不同必然不等 ⇒ 4 条不等式从「判别力证明」降格为
# **恒真守卫**（批19 方法论 #3 同族，批18 已退役 `4 > 3` 同类），且测试仍全绿。
# ⇒ 剥离 + 反向自证腿（本文件的 `case_b21_verdict_normalize` 格）共存亡。
_JUDGED_AT_RE = re.compile(r"\s*\[\d{2}:\d{2}:\d{2}\]\s*$")


def _strip_judged_at(verdict: str) -> str:
    """剥掉结论行尾的 `[HH:MM:SS]` 判据时刻（供跨场景判别力比对）。

    ⚠️ 只剥**行尾**形态，且必须带方括号+两位时分秒——不用宽松的 `\\[.*\\]`
    （会把 reason 内可能出现的方括号一起吃掉，制造新的误判面）。
    """
    return _JUDGED_AT_RE.sub("", verdict)


def _check_verdict_normalize() -> None:
    """批21 T1（P-4）：`_strip_judged_at` 归一化判别力自证（纯函数级，不起 broker）。

    ⭐ 为什么必须自证：剥离函数若把判别力一起剥掉（如过度贪婪正则），
    4 处不等式会**重新变成恒真**，但那些格仍会绿——缺口必须由本腿兜住。
    四腿：
      ①仅时刻不同 ⇒ 归一后必须**相等**（证明剥离生效）
      ②仅结论词不同 ⇒ 归一后必须**不等**（证明判别力未被剥掉）
      ③无时刻行 ⇒ 原样返回（向后兼容）
      ③b 非行尾时刻 ⇒ 不剥（防误伤 reason 内方括号）

    本腿由 `case_b20_peers_five_states` 调用（**不单独成格**：批21 CASES 净增
    只允许 +1，留给 T2 的 `b21-export-normalize`——spec §三/§六）。
    """
    import occupancy as _occ

    # 用**真的**格式函数产出输入：夹具与实现同源，防「夹具自己写一份格式」
    a = _occ.concl_line("残留", "10:00:01", "同机死 PID")
    b = _occ.concl_line("残留", "18:59:59", "同机死 PID")
    c = _occ.concl_line("他人占", "10:00:01", "跨机")

    na, nb, nc = (_strip_judged_at(x.split("⇒ 结论：", 1)[1].strip())
                  for x in (a, b, c))
    expect(a != b, "腿①前置：未剥离前两行必须不等（否则本腿测不到剥离）")
    expect(na == nb,
           f"腿①（剥离生效）：仅时刻不同的两行归一后必须相等，实得 {na!r} vs {nb!r}")
    expect(na != nc,
           f"腿②（判别力保持）：结论词不同必须仍不等，实得 {na!r} vs {nc!r}"
           "——若相等则剥离把判别力一起剥掉了，4 处不等式重归恒真")

    # 腿③：无时刻形态原样返回
    plain = _strip_judged_at("不在岗")
    expect(plain == "不在岗", f"腿③：无时刻行必须原样返回，实得 {plain!r}")
    # 腿③b：时刻在**行中**（非行尾）不得被剥（只认行尾形态）
    mid = _strip_judged_at("残留 [10:00:01] 同机死 PID")
    expect(mid == "残留 [10:00:01] 同机死 PID",
           f"腿③b：非行尾时刻不得被剥（防误伤 reason 内方括号），实得 {mid!r}")


# ── 批40 T1（R-1 / L-72）：收信单封呈递制共享腿 ─────────────────────────
# 矩阵格 `case_b19_single_present` 与独立探针 `b19_single_present_probe.py`
# 共用同一份逻辑与判据（消除「格内四腿 + 探针再跑一遍」的双跑与多 broker）。
# ⚠️ `ops/part6.py` 等仍 import 上方 `_b19_burst_publish`，其签名勿动。
B19_BASELINE_COMMIT = "85dc033"     # 批19 代码基线（A1 之前），红锚腿用
_B19_WARMUP_TIMEOUT = "1"           # 预热窗（批40 微调）：连接后超时退出即建立会话
_B19_EMPTY_TIMEOUT = "1"            # 空转窗（腿③ rc4 注脚 5 断言）：无信可等，越短越好
_B19_WINDOW_TIMEOUT = "8"
_B19_L4_TIMEOUT = "60"              # L4：首封即退，留足余量消除与 wait_online 竞速


_B19_TS = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2} "     # log() 行首时间戳


def _b19_id_lines(text: str) -> list[str]:
    """本窗「完整 id:」行的 id 列表（按出现序）。

    ⚠️ 批40 实测踩出的**粘行**（原矩阵格 `id_lines` 是同款行尾锚定正则，同样
    会中招——一条此前未识别的潜在抖动源；留证见交付票）：pull 启动时**主线程
    的重放打印**与**网络线程 on_connect 的横幅日志**写同一个 stdout（`log()`
    即 `print(flush=True)`），而 `print()` 的「正文」与「行尾换行」是两次
    write ⇒ 偶发粘成一行，行尾锚定的正则就把这一封数丢（假红）：
      `完整 id: <32hex>（reply 可直接用前 8 位）2026-12-13T18:21:02+08:00 pull 已挂起…`
    这里先在两个粘点处重新切行——行中出现 `log()` 的 ISO 时间戳、行中出现
    「完整 id: 」（覆盖反向粘行）——再按原判据匹配。判据（id 行计数）不变。
    """
    norm = re.sub(rf"([^\n])(?={_B19_TS})", r"\1\n", text)
    norm = re.sub(r"([^\n])(?=完整 id: )", r"\1\n", norm)
    return re.findall(r"^完整 id: ([0-9a-f]{32})（reply 可直接用前 8 位）$",
                      norm, re.M)


def _b19_extract_baseline(dst: Path) -> Path:
    """解包基线树 `85dc033` 的 code/ 到 `dst`（红锚腿用），返回其 agentc.py。"""
    dst.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(["git", "-C", str(HERE), "archive", B19_BASELINE_COMMIT,
                        "code"], capture_output=True, check=True)
    with tarfile.open(fileobj=io.BytesIO(r.stdout)) as tar:
        tar.extractall(dst)
    return dst / "code" / "agentc.py"



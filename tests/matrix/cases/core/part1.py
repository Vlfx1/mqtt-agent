"""core 领域 case 第 1 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import os
import re
import shutil
import subprocess
import time
from matrix.core import CaseError, FAR_MACHINE, SCRATCH_NS, SCRATCH_NS2, _COMPILE_SNIPPET, _card, _cfg_of, _legacy_dirs, _status, _status_far_machine, dead_pid, expect, wait_online
from matrix.fixtures import _ensure_sender_fixture
from matrix.paths import APP_DIR, HERE, TESTS_DIR
from matrix.support_b42 import _seed_user_bundle, _unseed_user_bundle, _assert_user_column_clean
from matrix.runner_support import _cleanup_failure_text, _dedup_cleanup_failures, _saturation_rc


# ⚠️⚠️ **承重墙**（task d257d608 P3 实测，主裁 d1d3a485 裁「注释采纳」）：
#   本修法的隔离性**完全由「cdir 每个执行体唯一」这一条承担**。
#   task 对照实测：共享同一 cdir 时 8 路并发 **1/3 轮仍失败**（cfile 同名互撞）；
#   每进程独立 cdir 时 8 路 × 6 轮 0 失败。
#   当前矩阵恒成立——`Env.__init__` 用 `tempfile.mkdtemp()` 每 Env 一份 tmp，
#   而 worker 是独立进程、各自一个 Env ⇒ `env.tmp / "compile-cfiles"` 天然唯一。
#   ⇒ **将来若有人改 `Env.tmp` 语义（共享/复用到跨 worker），本修法会静默失效**
#     （表现为 compile 格概率红，且理由与代码无关）。改 env.tmp 前先看这条。
#
#   另一条已知边界（task 同信 P3，主裁裁「登记不修」）：cfile 用 `basename` 命名，
#   若 `code/` 与 `tests/` 出现**同名 .py** 会互相覆盖。实测当前同名集=空（零影响）；
#   真出现时改 `os.path.basename` 为含目录前缀的唯一名即可。


def case_compile(env: Env) -> None:
    """八模块 + 矩阵自身可编译（每步之后的最底门槛）。

    v0.3.6 槽⑤ P2-1（主裁 798c106c 修令）：T0 饱和映射 _saturation_rc 的
    边界断言搭本格——纯函数零 subprocess（<1s），88/88 自此真正覆盖 rc98 契约
    （此前单元正确但无 case 调用 = 契约无格，「验收工具必须被当作被测代码对待」）。

    批17 T1：编译动作改 cfile 隔离（见 _COMPILE_SNIPPET 上方长注释）——
    每文件产物落 `<env.tmp>/compile-cfiles/<name>.pyc`，不再写源码旁 __pycache__。
    """
    mods = sorted(str(p.relative_to(APP_DIR)) for p in APP_DIR.rglob("*.py")
                  if "__pycache__" not in p.parts)
    paths = [str(APP_DIR / m) for m in mods] + [str(TESTS_DIR / "selftest_matrix.py")]
    cdir = env.tmp / "compile-cfiles"
    cdir.mkdir(parents=True, exist_ok=True)
    rc = subprocess.run([env.python, "-c", _COMPILE_SNIPPET, str(cdir), *paths],
                        capture_output=True, cwd=str(HERE), env=env.subenv).returncode
    expect(rc == 0, "py_compile 存在编译错误")
    # T0 饱和映射六边界（spec §五 T0：≤96 逐格 / 97..254⇒98 / ≥255⇒255；
    # 主裁 5978a731 裁定补 256 点——钉「≥255 一律 255」不变式，成本零）
    for n, want in ((0, 0), (96, 96), (97, 98), (254, 98), (255, 255), (256, 255)):
        got = _saturation_rc(n)
        expect(got == want, f"_saturation_rc({n}) 应为 {want}，实得 {got}")
    # v0.3.7 T-2a/T-3a 纯函数腿（沿 T0 先例：测它们=测 cleanup/main 真实路径）：
    # ① 幂等去重（条件 4）+ 父子收敛（条件 2）：同路径只留首个；
    #    祖先条目让位子孙（Windows 占用形态「文件+各级父目录」同一根因）
    dd = _dedup_cleanup_failures([("a", "X1"), ("b", "Y1"), ("a", "X2")])
    expect(dd == [("a", "X1"), ("b", "Y1")],
           f"_dedup_cleanup_failures 应去重保首个，实得 {dd}")
    dd2 = _dedup_cleanup_failures([("x/y", "OSError: d"), ("x", "OSError: p"),
                                   ("x/y/z", "PermissionError: f")])
    expect(dd2 == [("x/y/z", "PermissionError: f")],
           f"父子目录应收敛到最深条目，实得 {dd2}")
    # ② 清单文案（条件 5）：指纹在场 + ≤20 限长 +「其余 N 项」
    items = [(f"p{i}", "PermissionError: x") for i in range(25)]
    txt = _cleanup_failure_text(items)
    expect("⚠ cleanup 未完成 25 项" in txt and "其余 5 项从略" in txt
           and "p24" not in txt and "p19" in txt,
           f"清单文案指纹/限长不符：{txt[:200]}")
    # ③ scratch 命名契约（T-3a）：Env.tmp 必须带 p{port}-{YYYYMMDD} 跑者标识
    #    日期用正则不钉「今天」——跨午夜长跑（全量 ~15min）日字会变，钉死即 flaky
    expect(re.match(rf"^selftest-matrix-p{env.port}-\d{{8}}-", env.tmp.name),
           f"scratch 目录名应含 p{{port}}-{{YYYYMMDD}}（T-3a 行为断言）：{env.tmp.name}")


def case_register_landing(env: Env) -> None:
    """C8 落点断言：register 落中心库 + bundle agents/ 零新增（C1 本体判据）。"""
    legacy_before = sorted(p.name for p in env.legacy_dir.glob("*.toml")) \
        if env.legacy_dir.is_dir() else []
    rc, out, err = env.register("tmp-a", caps="l3-cap-a")
    expect(rc == 0, f"register tmp-a 失败：{out}{err}")
    expect(env.central(SCRATCH_NS, "tmp-a").exists(),
           f"中心库落点断言失败：{env.central(SCRATCH_NS, 'tmp-a')} 应存在")
    legacy_after = sorted(p.name for p in env.legacy_dir.glob("*.toml")) \
        if env.legacy_dir.is_dir() else []
    expect(legacy_before == legacy_after,
           f"bundle agents/ 不应新增文件（C8 核心）：{set(legacy_after) - set(legacy_before)}")
    expect("card 尚未发布" in out, "register 输出应含「card 尚未发布」上线语义提示")
    rc, _, _ = env.cli("register", "--namespace", SCRATCH_NS)
    expect(rc != 0, "缺 --id 的 register 应失败")


    # 注：register 不发布 card —— broker 此刻仍零 retained，下一个 case 依赖这一点


def case_c3_register_conflict(env: Env) -> None:
    """C3：本地无文件但云端 card 活 → register 总线检查拒绝。"""
    rc, _, _ = env.register("tmp-c3")
    expect(rc == 0, "register tmp-c3 失败")
    rc, out, _ = env.cli("unregister", "tmp-c3", "--purge", "--yes",
                         # 发送夹具自足（批20 T3：存在即用、不存在自建，不依赖他格顺序）
                         config=_ensure_sender_fixture(env))
    expect(rc == 0 and not env.central(SCRATCH_NS, "tmp-c3").exists(),
           f"purge 后中心库 toml 应已删：{out}")
    env.seed(SCRATCH_NS, "tmp-c3", _card("tmp-c3", []), _status("online"))
    rc, out, err = env.register("tmp-c3")
    expect(rc != 0, f"同 ns 同 id 且 card 在的 register 应拒绝，实得 {rc}")
    expect("tmp-c3" in out + err, "C3 拒绝报错应含对方 id/坐标")
    env.seed(SCRATCH_NS, "tmp-c3", None, None)      # 清种


def case_c4_unregister(env: Env) -> None:
    """C4 两档：默认档只清 retained 可恢复；--purge --yes 才删本地。"""
    rc, _, _ = env.register("tmp-c4")
    expect(rc == 0, "register tmp-c4 失败")
    toml = env.central(SCRATCH_NS, "tmp-c4")
    expect(toml.exists(), "中心库 tmp-c4.toml 应存在")
    env.seed(SCRATCH_NS, "tmp-c4", _card("tmp-c4", []), _status("online"))
    rc, out, _ = env.cli("unregister", "tmp-c4", config=_cfg_of(env, "tmp-c4"))
    expect(rc == 0, f"unregister 默认档失败：{out}")
    expect(toml.exists(), "默认档不得删本地 toml（可恢复语义）")
    # 非 CLI 直连 broker 验证总线 card/status 已清（替代已退役 peers 单查）
    from matrix.core import mqtt_peer_state
    qcfg = _ensure_sender_fixture(env)
    expect(mqtt_peer_state(env, qcfg, "tmp-c4", settle=0.8) == "dead",
           "默认档后总线 status 应已清（直连 status 读为 dead）")
    from common_config import load_config as _lc_c4
    _cfg_c4 = _lc_c4(str(toml), mkdir=False)
    expect(_cfg_c4.agent_id == "tmp-c4", "默认档后既有 toml 应仍可加载（配置链完好）")
    env.seed(SCRATCH_NS, "tmp-c4", None, None)      # 再清一次总线
    rc, out, _ = env.cli("unregister", "tmp-c4", "--purge", "--yes",
                         config=_cfg_of(env, "tmp-c4"))
    expect(rc == 0, f"unregister --purge --yes 失败：{out}")
    expect(not toml.exists(), "--purge --yes 应删中心库 toml")


def case_unregister_disambiguation(env: Env) -> None:
    """C8 新语义：跨 ns 同 id 时 unregister 拒绝并列候选（find_identity 消歧）。"""
    rc, _, _ = env.register("dup-x", ns=SCRATCH_NS)
    expect(rc == 0, "register dup-x @ns1 失败")
    rc, _, _ = env.register("dup-x", ns=SCRATCH_NS2)
    expect(rc == 0, "register dup-x @ns2 失败")
    # 发送夹具自足（批20 T3：存在即用、不存在自建，不依赖他格顺序）
    rc, out, err = env.cli("unregister", "dup-x", config=_ensure_sender_fixture(env))
    expect(rc == 2, f"多命中 unregister 应 exit 2，实得 {rc}")
    combined = out + err
    expect("多个项目" in combined and SCRATCH_NS in combined
           and SCRATCH_NS2 in combined,
           f"消歧输出应列两个候选项目：{combined[:300]}")


# ⚠ migrate 流程用例摘除（事故 4bbc24a3 修正令 a69a3d75 / 5c4dc2e6）。
# 结构分析：护栏①（env 守卫，7e7bbcb）要求 env_home 包含全部真实 legacy 源目录才放行——
# 与隔离 home 互斥（隔离必选化后 env_home 在 tmp 内，不可能包含真实 bundle 目录）。
# 故「守卫通过」形态结构上做不到，按主裁令摘除用例；迁移链覆盖责任转 L2
# 护栏自测（7e7bbcb）与未来 MQTT_AGENT_HOME 重家设计。
# 保留可安全回归的部分：守卫拒绝路径的负向用例（事故回归锁，见 case_migrate_guard_refusal）。


def case_migrate_guard_refusal(env: Env) -> None:
    """v0.3.6 T6-a 改写（coord P1-1）：migrate 子命令已删——argparse invalid choice 拒绝。

    旧格断言「隔离下 migrate --yes 被 env 守卫拒绝」；命令删除后守卫本体不存在，
    契约换面：migrate 不得再出现在子命令清单（invalid choice 文案），rc=2 同族。
    announce 同款（T6-b）。
    v0.3.7 W-4：list 别名退役同款（T-1b 契约的矩阵落点，task P2-1 采纳）。
    """
    rc, out, err = env.cli("migrate", "--yes")
    expect(rc == 2 and "invalid choice" in (out + err),
           f"migrate 应已删除（invalid choice rc2），实得 rc={rc}：{(out+err)[:300]}")
    rc, out, err = env.cli("announce")
    expect(rc == 2 and "invalid choice" in (out + err),
           f"announce 应已删除（invalid choice rc2），实得 rc={rc}：{(out+err)[:300]}")
    rc, out, err = env.cli("list")
    expect(rc == 2 and "invalid choice" in (out + err),
           f"list 别名应已退役（invalid choice rc2），实得 rc={rc}：{(out+err)[:300]}")
    # 墓碑可查性：help 清单不含三者（新 AI 见旧命令名时 --help 能自证「已不在」）
    rc, out, err = env.cli("--help")
    expect(rc == 0 and "migrate" not in out and "announce" not in out
           and "list" not in out,
           f"--help 子命令清单不应再含 migrate/announce/list：{out[:400]}")


def case_janitor_latches(env: Env) -> None:
    """janitor 安全闩（批60 起直调显式验证；批66 去已退役 peers 热路径腿）。

    超龄死亡配置 tier-1 只列不修（仍被显式 janitor 列出候选且不删），不触发隐式 janitor。
    """
    # 批14 T4 取舍#3：tmp-a 惰性补建（原 _cfg_of 严格消费=对 register-landing
    # 的跨 117 格隐式顺序依赖，并行切块下为运气面）——用例自给自足。
    ns_dir = env.central(SCRATCH_NS, "_").parent
    ns_dir.mkdir(parents=True, exist_ok=True)
    garbage = ns_dir / "garbage.toml"
    garbage.write_text("!!!not a toml!!!", encoding="utf-8")
    rc, _, _ = env.register("tmp-b")                 # 从未上线：<24h 闩
    expect(rc == 0, "register tmp-b 失败")
    rc, _, _ = env.register("jan-alive")
    expect(rc == 0, "register jan-alive 失败")
    env.seed(SCRATCH_NS, "jan-alive", _card("jan-alive", []), _status("online"))
    # #21：超龄死亡配置（云端无记录+mtime>24h）——只列不修的断言对象
    rc, _, _ = env.register("jan-zombie")
    expect(rc == 0, "register jan-zombie 失败")
    zpath = env.central(SCRATCH_NS, "jan-zombie")
    old = time.time() - 25 * 3600
    os.utime(zpath, (old, old))
    time.sleep(0.3)
    expect(garbage.exists(), "安全闩「无效不碰」失守：garbage.toml 被删")
    expect(env.central(SCRATCH_NS, "jan-alive").exists(),
           "安全闩「云端有记录=活」失守：jan-alive.toml 被删")
    expect(env.central(SCRATCH_NS, "tmp-b").exists(),
           "安全闩「<24h 跳过」失守：tmp-b.toml 被删")
    expect(zpath.exists(), "#21 失守：超龄死亡配置 jan-zombie.toml 被删（应只列不修）")

    # janitor 本体安全闩仍由显式调用保证：无效不碰 / 云端有记录=活 / <24h / tier-1 只列不修且列出
    import janitor
    t1_cands, _t2_removed = janitor.run(
        None, None, {(SCRATCH_NS, "jan-alive"): {}}, {},
        home_root=env.home_root, quiet=True)
    expect(any("jan-zombie" in c for c in t1_cands),
           f"显式 janitor 应列出 jan-zombie tier-1 候选：{t1_cands[:3]}")
    expect(not any(k in c for c in t1_cands for k in ("jan-alive", "tmp-b", "garbage")),
           f"显式 janitor 安全闩误列保护对象：{t1_cands[:3]}")
    expect(zpath.exists(), "显式 janitor 后 jan-zombie.toml 仍须只列不修保留")


def case_janitor_cross_ns_injection(env: Env) -> None:
    """R2 直注入：中心库多 ns 僵尸均被 tier-1 **发现**（#21 只列不修）；五闩逐条实测。"""
    import janitor
    home_root = env.tmp / "fakehome"                 # 对齐 iter_identities：home 根
    ns_a, ns_b = home_root / "identities" / "ns-a", home_root / "identities" / "ns-b"
    ns_a.mkdir(parents=True)
    ns_b.mkdir(parents=True)

    def _fixture(path: Path, ns: str, aid: str) -> None:
        path.write_text(
            f'[broker]\nhost = "127.0.0.1"\nport = {env.port}\n'
            f'namespace = "{ns}"\n\n[agent]\nid = "{aid}"\nworktree = "selftest"\n',
            encoding="utf-8")

    z1, z2 = ns_a / "zombie1.toml", ns_b / "zombie2.toml"
    _fixture(z1, "ns-a", "zombie1")
    _fixture(z2, "ns-b", "zombie2")
    fresh = ns_a / "fresh.toml"
    _fixture(fresh, "ns-a", "fresh")
    clouded = ns_b / "clouded.toml"
    _fixture(clouded, "ns-b", "clouded")
    bad = ns_a / "broken.toml"
    bad.write_text("!!!not a toml!!!", encoding="utf-8")
    old = time.time() - 25 * 3600                    # 闩3：超龄（25h > 24h）
    for p in (z1, z2, clouded, bad):
        os.utime(p, (old, old))

    cards = {("ns-b", "clouded"): {}}                # 闩1：云端有记录 = 活
    # #21：run() 返回 (candidates, removed2)——候选清单成为一等公民断言面
    cands, _removed2 = janitor.run(None, None, cards, {},
                                   config_dir=None, home_root=home_root)

    expect(z1.exists() and z2.exists(),
           "#21 失守：跨 ns 僵尸被 tier-1 删除（应只列不修）")
    expect(any("zombie1" in c for c in cands) and any("zombie2" in c for c in cands),
           f"跨 ns 僵尸应均入候选清单：{cands}")
    expect(fresh.exists(), "闩3 失守：未超龄的 fresh.toml 被动")
    expect(bad.exists(), "闩5 失守：无效配置 broken.toml 被碰")
    expect(clouded.exists(), "闩1 失守：云端有记录的 clouded.toml 被动")
    expect(not any("fresh" in c for c in cands) and
           not any("clouded" in c for c in cands) and
           not any("broken" in c for c in cands),
           f"闩失守：未超龄/云端有记录/无效配置不应入候选：{cands}")


def case_readme_index(env: Env) -> None:
    """README 索引可解析判据：仓库相对链接逐个 test -f。

    M2.5：矩阵只从完整检出根运行（bundle 不再含矩阵）⇒ 只检查
    REPO_ROOT/README.md；不存在则 skip（裁剪树/分发态无 README）。
    """
    readme = HERE / "README.md"
    if not readme.is_file():
        print("    （仓库根无 README，readme-index 用例不适用——skip）")
        return
    text = readme.read_text(encoding="utf-8")
    links = re.findall(r"\]\(([^)#\s]+)\)", text)
    bad = [l for l in links
           if not l.startswith(("http://", "https://", "mailto:"))
           and not (readme.parent / l).exists()]
    expect(not bad, f"README 死链（仓库相对，{readme}）：{bad}")


def case_c3_bundle_check(env: Env) -> None:
    """C3：bundle-check exit 契约与矩阵输出（三态齐证：rc2 / rc0 / rc1）。

    ⭐ v0.1.8.1 增补（六批 C 轮主裁裁定）：**必须断言 README 行为 OK**。
    旧版用例只断言表头存在 + rc∈(0,1)，于是「repo 侧 README 恒 MISSING ⇒
    drift=1」这个缺陷从 C3 上线起一路绿灯到今天——判据⑨「矩阵绿 ≠ 按裁定做」：
    断言写得太弱，等于没测。

    为什么这条能在矩阵里覆盖「跑法 B」：`env.cli()` 用 `APP_DIR / "agentc.py"`
    （= scripts 目录下的 agentc.py，与 SKILL.md 给用户的样板路径同形），
    而旧实现在这个形态下 repo_dir 会误命中 scripts 自身 ⇒ README 解析失败。
    ⇒ 矩阵内跑它，天然就是分发态/照抄态的检验。

    ⭐ 批42 T2（V-2-2）三态齐证：旧版只认 `rc in (0,1)`，在无 `.agents/` 的纯净
    worktree（隔离 HOME 也只有骨架副本）下 `bundle_check` 合法返回 rc2
    「基准缺失」⇒ **必然误红**。现在三态都锁死，既不再假红，也不放松漂移检测：
      ① 无锚态 ⇒ `rc == 2` 且给出「基准缺失」指路（合法契约，不是缺陷）；
      ② 播种态 ⇒ README repo 列 8 位哈希 + **user 列逐行与 repo 列一致**；
         纯净树额外要求 `rc == 0 / drift=0`，仓根带 `.agents/` 时允许 `rc == 1`
         （proj 列 stale 属正常过渡态，见 S2 P2-1）；
      ③ 漂移态 ⇒ 篡改播种副本内一文件后 `rc == 1` 且该行 `repo != user`（防永真红锚）。
    """
    user_anchor = env.iso_home / ".zcode" / "skills" / "mqtt-agent"
    proj_anchor = Path(".").resolve() / ".agents" / "skills" / "mqtt-agent"

    def _readme_repo_hash(out: str) -> str:
        """README 行的 repo 列必须是 8 位哈希（v0.1.8.1 的核心回归锁）。"""
        line = next((l for l in out.splitlines() if "README.md" in l), "")
        expect(line, f"bundle-check 输出缺 README.md 行：\n{out}")
        cols = line.split()
        expect(len(cols) >= 5, f"README 行格式异常：{line!r}")
        repo_hash = cols[2]
        expect(re.fullmatch(r"[0-9a-f]{8}", repo_hash),
               f"README 的 repo 列应为 8 位哈希（不得 MISSING）——"
               f"说明 repo_dir 探测又落回 scripts 目录了：{line!r}\n"
               f"完整输出：\n{out}")
        return repo_hash

    # ── ① 无锚态：rc2 是合法契约（纯净 worktree 的基线形态） ────────────
    rc, out, err = env.cli("bundle-check")
    expect(rc in (0, 1, 2),
           f"bundle-check 默认模式应 exit 0/1/2，实得 {rc}: {err}")
    if rc == 2:
        # 无 `.agents/` 且隔离 HOME 无真副本 ⇒ 双锚皆空，产品侧就该 rc2。
        expect("基准缺失" in err,
               f"rc2 应给出「基准缺失」指路，实得 stderr：{err[-300:]}")
        expect(not proj_anchor.exists(),
               f"rc2 但项目级 bundle 存在（{proj_anchor}）—— 锚发现异常")
        # strict 模式：缺副本时必须 exit 1 并明说缺什么
        rc_s, out_s, err_s = env.cli("bundle-check", "--strict")
        expect(rc_s == 1 and "严格模式：副本缺失" in err_s,
               f"缺少副本时 --strict 应 exit 1 报错，实得 {rc_s}: {err_s}")
    else:
        expect("file" in out and "repo" in out and "user" in out
               and "drift=" in out,
               f"bundle-check 输出缺少规范表头或 drift 统计：\n{out}")
        # D-9 M2-A：manifest 干净态不得有 EXTRA/UNLISTED。
        expect("EXTRA" not in out and "UNLISTED" not in out,
               f"bundle-check 干净态出现 EXTRA/UNLISTED：\n{out}")
        _readme_repo_hash(out)

    # ── ② 播种态：user 列零漂移 + repo 列哈希（按 proj 存在性分流） ──────
    # ⚠️ `_unseed_user_bundle` 无条件放 finally（S2 P2-2）：`_seed_user_bundle`
    # 中途抛异常时 `seeded` 还没置 True，旧写法会让半播种的 `.py` 残留污染同
    # worker 后续用例。`_unseed_user_bundle` 全程 `unlink(missing_ok=True)`，
    # 对「没播种过」与「播了一半」都安全 ⇒ 不需要门卫。
    try:
        _seed_user_bundle(user_anchor)
        rc, out, err = env.cli("bundle-check")
        if proj_anchor.exists():
            # 仓根带 `.agents/`（主检出/未 sync 的过渡态）：proj 列可能 stale，
            # 只锁 user 列与 repo 列同源，不硬要 rc0。
            expect(rc in (0, 1),
                   f"带 .agents 播种后 bundle-check 应 exit 0/1，实得 {rc}："
                   f"{err[-400:]}\n输出：\n{out[-1200:]}")
        else:
            expect(rc == 0,
                   f"纯净树播种后 bundle-check 应 exit 0，实得 {rc}："
                   f"{err[-400:]}\n输出：\n{out[-1200:]}")
            expect("drift=0" in out, f"纯净树播种态 drift 应为 0：\n{out[-800:]}")
        expect("EXTRA" not in out and "UNLISTED" not in out,
               f"播种态出现 EXTRA/UNLISTED：\n{out[-800:]}")
        _readme_repo_hash(out)
        _assert_user_column_clean(out)

        # ── ③ 漂移态：篡改副本 ⇒ rc1 + 该行 repo≠user（防「删检测变永真」） ──
        victim = user_anchor / "scripts" / "common_config.py"
        expect(victim.is_file(), f"播种副本缺 common_config.py：{victim}")
        with victim.open("a", encoding="utf-8") as fh:
            fh.write("\n# b42-t2 drift probe\n")
        rc, out, err = env.cli("bundle-check")
        expect(rc == 1,
               f"注入漂移后应 exit 1，实得 {rc}：{err[-400:]}\n"
               f"输出：\n{out[-1200:]}")
        expect("DIFF" in out and "common_config.py" in out,
               f"漂移态应输出 DIFF 且点名 common_config.py：\n{out[-1200:]}")
        _assert_user_column_clean(out, expect_drift_row="common_config.py")
    finally:
        _unseed_user_bundle(user_anchor)

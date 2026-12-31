"""core 领域 case 第 2 块（按 CASES 原序切分）。"""
from __future__ import annotations

import matrix.core as _core

import sys
from pathlib import Path
import re
import shutil
import socket
import subprocess
import time
from matrix.core import CaseError, SCRATCH_NS, UTF8_ENV, WAIT, _LEGACY_HOME, _card, _cfg_of, _status, check_clean_tree, expect, skip
from matrix.env import Env, SeedMqtt
from matrix.fixtures import _ensure_machine_fixture, _ensure_sender_fixture
from matrix.paths import APP_DIR, GUARD_REFUSAL_TAG, HERE, TESTS_DIR, REPO_ROOT
from matrix.ports import _free_port


def _copy_matrix_pkg(dst_tests: Path) -> None:
    """把薄入口 + `tests/matrix/` 整包复制到 hermetic 树（批27 T0 拆分后 E2E 必需）。

    拆分前 E2E 只复制 selftest_matrix.py 即可自包含；拆分后薄入口依赖 matrix
    包，只复制入口会 ImportError（守卫/gate 的 rc 契约被环境故障抢跑）。
    """
    dst_tests.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(TESTS_DIR / "selftest_matrix.py",
                    dst_tests / "selftest_matrix.py")
    dst = dst_tests / "matrix"
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(TESTS_DIR / "matrix", dst,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))


def _copy_code_tree(src: Path, dst: Path) -> None:
    """整树拷贝运行时源码（含 code/hooks/ 子目录；跳过 __pycache__/pyc）。"""
    for p in src.rglob("*"):
        if not p.is_file() or "__pycache__" in p.parts or p.suffix == ".pyc":
            continue
        out = dst / p.relative_to(src)
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(p, out)


def _copy_bundle_scripts(scripts: Path) -> None:
    """按 BUNDLE_MANIFEST 的 scripts 相对键铺分发副本（含 hooks/** 子路径）。"""
    import confsel_bundle as _cb
    for key, rel in _cb.BUNDLE_MANIFEST.items():
        out = scripts / key
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO_ROOT / rel, out)


def case_bundle_check_repo_root(env: Env) -> None:
    """D-9 Step B：双锚+manifest+三向 diff 的仓库根探测与干净态契约。

    夹具形态（code/ 布局）：root/code 放 runtime 9 py+config，
    root/deploy 放 mosquitto.conf；root/.agents/.../scripts 放扁平分发副本 11 件；
    proj 侧 references/README.md 与根同内容。从深层 scripts 执行 bundle-check，
    断言 README repo 列命中仓库根、drift=0、且无 EXTRA/UNLISTED 行。
    """
    import tempfile as _tf
    root = Path(_tf.mkdtemp(prefix="bc-root-", dir=str(env.tmp)))
    skill = root / ".agents" / "skills" / "mqtt-agent"
    scripts = skill / "scripts"
    code = root / "code"
    deploy = root / "deploy"
    code.mkdir(parents=True)
    deploy.mkdir()
    scripts.mkdir(parents=True)
    _copy_code_tree(APP_DIR, code)
    _copy_bundle_scripts(scripts)
    shutil.copyfile(REPO_ROOT / "deploy" / "mosquitto.conf", deploy / "mosquitto.conf")
    (root / "references").mkdir()
    (root / "references" / "README.md").write_text("root-readme-marker\n", encoding="utf-8")
    (skill / "references").mkdir()
    (skill / "references" / "README.md").write_text("root-readme-marker\n", encoding="utf-8")
    (skill / "SKILL.md").write_text("fixture-skill\n", encoding="utf-8")
    for cmd in (["init", "-q"], ["add", "-A"],
                ["-c", "user.email=t@e.invalid", "-c", "user.name=t",
                 "commit", "-q", "-m", "base"]):
        subprocess.run(["git", *cmd], cwd=str(root), capture_output=True,
                       text=True, timeout=20)

    r = subprocess.run([sys.executable, str(scripts / "agentc.py"), "bundle-check"],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", cwd=str(scripts), env=env.subenv, timeout=60)
    out = r.stdout + r.stderr
    line = next((l for l in out.splitlines() if "README.md" in l), "")
    expect(line, f"深层 scripts 目录执行应产出 README 行：\n{out[:600]}")
    cols = line.split()
    expect(len(cols) >= 3, f"README 行格式异常：{line!r}")
    repo_col = cols[2] if len(cols) > 2 else ""
    import hashlib
    want = hashlib.md5((root / "references" / "README.md").read_bytes()).hexdigest()[:8]
    expect(repo_col == want,
           f"repo 列应命中仓库根 references/README.md（{want}），实得 {repo_col!r}"
           f" —— repo_dir 探测仍落在 scripts 目录：\n{line!r}")
    expect("drift=0" in out, f"夹具干净态应 drift=0：\n{out}")
    expect("EXTRA" not in out and "UNLISTED" not in out,
           f"夹具干净态不应有 EXTRA/UNLISTED：\n{out}")




def case_b13_flat_root_rc2(env: Env) -> None:
    """V-2-1（批13 R-2）：flat 根布局（无 code/）⇒ bundle-check rc=2 基准缺失。

    证伪：批13 删 flat 回退后，_looks_like_repo_root 只认 code/ 布局。夹具造
    「批12 之前的旧根布局」——根下直接放 agentc.py + config.example.toml，
    **不建 code/**，另配一份可用 bundle 副本（确保 rc2 不是「无副本」另一路径）。

    断言：
      ① rc=2（基准缺失）——rc=0/1 = flat 回退复活，失败；
      ② stderr 含「基准缺失」且含 code/ 布局探测条件（指路）；
      ③ 反例腿：同夹具补 code/ 后 rc 不为 2（证明本格敏感性，排除恒 rc2 假绿）。
    """
    import tempfile as _tf
    root = Path(_tf.mkdtemp(prefix="b13-flat-", dir=str(env.tmp)))
    # 旧根布局：agentc.py + config.example.toml 平铺在根（无 code/）
    for f in ("agentc.py", "config.example.toml"):
        shutil.copyfile(APP_DIR / f, root / f)
    # 可用 bundle 副本（避免 rc2 走「无任何可比副本」另一条路径）
    skill = root / ".agents" / "skills" / "mqtt-agent"
    scripts = skill / "scripts"
    scripts.mkdir(parents=True)
    _copy_bundle_scripts(scripts)
    (skill / "SKILL.md").write_text("fixture-skill\n", encoding="utf-8")
    (root / "references").mkdir()
    (root / "references" / "README.md").write_text("x\n", encoding="utf-8")
    (skill / "references").mkdir()
    (skill / "references" / "README.md").write_text("x\n", encoding="utf-8")
    subprocess.run(["git", "init", "-q"], cwd=str(root),
                   capture_output=True, text=True, timeout=20)

    r = subprocess.run([sys.executable, str(scripts / "agentc.py"), "bundle-check"],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", cwd=str(scripts), env=env.subenv, timeout=60)
    out = r.stdout + r.stderr
    expect(r.returncode == 2,
           f"flat 根布局（无 code/）必须 rc=2 基准缺失；实得 rc={r.returncode}"
           f"（rc0/rc1 = flat 回退未删净）：\n{out[:800]}")
    expect("基准缺失" in out,
           f"rc2 必须走「基准缺失」文案（非其它 rc2 路径）：\n{out[:500]}")
    expect("code/" in out,
           f"错误文案应指路 code/ 布局探测条件：\n{out[:500]}")

    # 反例腿：同一棵树补出 code/ ⇒ 不再 rc2（证明断言确实锚在 code/ 探测上）
    code = root / "code"
    code.mkdir()
    _copy_code_tree(APP_DIR, code)
    (root / "deploy").mkdir()
    shutil.copyfile(REPO_ROOT / "deploy" / "mosquitto.conf",
                    root / "deploy" / "mosquitto.conf")
    r2 = subprocess.run([sys.executable, str(scripts / "agentc.py"), "bundle-check"],
                        capture_output=True, text=True, encoding="utf-8",
                        errors="replace", cwd=str(scripts), env=env.subenv, timeout=60)
    out2 = r2.stdout + r2.stderr
    expect(r2.returncode != 2,
           f"反例腿：补 code/ 后不得仍 rc2（否则本格对布局不敏感，恒红假绿）："
           f"\n{out2[:800]}")




def case_c5_register_ttl_sweep(env: Env) -> None:
    """C5：register --ttl 绝对时间写入 + janitor tier-1（test-* 前缀+ttl 过期双条件快速出清）。"""
    import time
    # 1. 非正数 ttl 拒绝
    rc, out, err = env.cli("register", "--id", "ttl-neg", "--namespace", "test-sweep",
                           "--worktree", "wt", "--port", str(env.port), "--ttl", "-1")
    expect(rc == 2 and "必须大于 0" in err, f"--ttl 负数应拒绝 exit 2: {err}")

    # 2. 注册 test-* 前缀身份，ttl=0.0001h (0.36s)
    rc, out, err = env.cli("register", "--id", "ttl-fast", "--namespace", "test-sweep",
                           "--worktree", "wt", "--port", str(env.port), "--ttl", "0.0001")
    expect(rc == 0, f"register ttl-fast 失败: {err}")
    p_fast = env.central("test-sweep", "ttl-fast")
    expect(p_fast.exists(), "ttl-fast 配置文件未生成")
    import tomllib
    _doc = tomllib.loads(p_fast.read_text(encoding="utf-8"))
    expect(any("ttl_expires_at" in d for d in (_doc, _doc.get("agent", {}), _doc.get("broker", {}))),
           f"toml 缺少 ttl_expires_at 字段：{p_fast.read_text(encoding='utf-8')}")

    # 3. 注册非 test-* 前缀身份，同样短 ttl
    rc, out, err = env.cli("register", "--id", "ttl-prod", "--namespace", "prod-sweep",
                           "--worktree", "wt", "--port", str(env.port), "--ttl", "0.0001")
    expect(rc == 0, f"register ttl-prod 失败: {err}")
    p_prod = env.central("prod-sweep", "ttl-prod")
    expect(p_prod.exists(), "ttl-prod 配置文件未生成")

    # 4. 注册 test-* 前缀但无 ttl（未过期）身份
    rc, out, err = env.cli("register", "--id", "ttl-not-expired", "--namespace", "test-sweep",
                           "--worktree", "wt", "--port", str(env.port), "--ttl", "100")
    expect(rc == 0, f"register ttl-not-expired 失败: {err}")
    p_safe = env.central("test-sweep", "ttl-not-expired")
    expect(p_safe.exists(), "ttl-not-expired 配置文件未生成")

    # 等待 0.5s 确保 0.36s 的 ttl 到期
    time.sleep(0.5)

    # 触发 janitor 扫描（#21：只列不修，候选清单为返回值）
    import janitor
    cands, _r2 = janitor.run(None, None, {}, {}, home_root=env.home_root)

    # 断言：
    # ① test-* 且 ttl 到期的 ttl-fast 被快速**列为候选**（#21：不删文件）
    expect(p_fast.exists(), "#21 失守：ttl 过期的 test-* 配置被删除（应只列不修）")
    expect(any("ttl-fast" in c for c in cands),
           f"test-* 前缀且 ttl 过期的配置应入 tier-1 候选：{cands}")
    # ② 非 test-* 前缀的 ttl-prod 得到保护（ttl 快速通道不适用，需等 24h 年龄闩）
    expect(p_prod.exists(), "非 test-* 前缀的配置文件被误动（应满足 24h 年龄闩）")
    expect(not any("ttl-prod" in c for c in cands),
           f"非 test-* 前缀不应经 ttl 通道入候选：{cands}")
    # ③ 未到期的 ttl-not-expired 得到保护
    expect(p_safe.exists(), "未到期的 test-* 身份被误动")
    expect(not any("ttl-not-expired" in c for c in cands),
           f"未到期身份不应入候选：{cands}")




def case_c4_pending_outbox(env: Env) -> None:
    """C4：发信成功后本地 pending_outbox 记账/确认/超时抽取/清理生命周期。"""
    from common_config import load_config
    from common_store import Store
    # 发送夹具自足（批20 T3）：原 try/except + 手工 register 的四行，语义正是
    # _ensure_sender_fixture 内已实现的「存在即用、不存在自建」——化简为单出口。
    cfg_a_path = _ensure_sender_fixture(env)
    cfg_a = load_config(str(cfg_a_path), mkdir=False)
    store = Store(cfg_a.inbox_db())

    # 1. 写入 pending 记录（批66：agentc send 退役，改 Store 写口 + MQTT 实发夹具）
    from matrix.core import mqtt_send_message
    _mid_send = mqtt_send_message(env, cfg_a_path, "tmp-a", "pending-self-test")
    store.record_pending(_mid_send, "tmp-a", "pending-self-test")
    # 查找刚才写入的 pending
    with store._lock:
        rows = store.db.execute(
            "SELECT msg_id, recipient, body_snippet, sent_at, confirmed_at, warned_at"
            " FROM pending_outbox WHERE recipient = 'tmp-a'"
            " ORDER BY sent_at DESC LIMIT 1"
        ).fetchall()
    expect(rows, "send 成功后未在本地 pending_outbox 查到发信记录")
    mid, rec, snip, sat, cat, wat = rows[0]
    expect(rec == "tmp-a" and "pending-self-test" in snip, f"pending 记录内容错位：{rows[0]}")
    expect(cat is None and wat is None, f"初始状态 confirmed_at 与 warned_at 应为 NULL：{rows[0]}")

    # 2. 超时抽取与标记
    unconfirmed = store.get_unconfirmed_pending(warn_after_seconds=0.0)
    expect(any(r[0] == mid for r in unconfirmed), "warn_after_seconds=0 未命中刚发出的 pending")
    store.mark_pending_warned([mid])
    unconfirmed_after = store.get_unconfirmed_pending(warn_after_seconds=0.0)
    expect(not any(r[0] == mid for r in unconfirmed_after), "标记 warned 后仍被 get_unconfirmed_pending 命中")

    # 3. 确认回执标记
    confirmed_count = store.confirm_pending([mid])
    expect(confirmed_count == 1, f"confirm_pending 应返回确认 1 条，实得 {confirmed_count}")
    with store._lock:
        row = store.db.execute("SELECT confirmed_at FROM pending_outbox WHERE msg_id = ?", (mid,)).fetchone()
    expect(row and row[0] is not None, "confirmed_at 未被设置时间戳")
    store.db.close()          # v0.3.7 T-2a：句柄必关——否则 cleanup 删 tmp 时




def case_clean_tree_gate(env: Env) -> None:
    """B-1：脏树被真拦下（拒绝类行为也要验收输出——坑 9）。

    ⚠️ 用例**不得污染真实工作区**：全部在 env.tmp 下临时建 git 仓库验证，
       真实 repo 的 git 状态全程不碰（脏树检查本身若拿真实树测，用例会把
       自己变成「弄脏工作区的人」，自相矛盾）。
    """
    import tempfile as _tf

    def _mkrepo(name: str) -> Path:
        d = Path(_tf.mkdtemp(prefix=f"{name}-", dir=str(env.tmp)))
        run = lambda *a: subprocess.run(["git", *a], cwd=str(d),
                                        capture_output=True, text=True, timeout=20)
        run("init", "-q")
        run("config", "user.email", "selftest@example.invalid")
        run("config", "user.name", "selftest")
        (d / "tracked.txt").write_text("base\n", encoding="utf-8")
        run("add", "tracked.txt")
        run("commit", "-q", "-m", "base")
        return d

    # ① 干净树 ⇒ 放行（None），且不打印拦下文案
    clean = _mkrepo("gate-clean")
    expect(check_clean_tree(allow_dirty=False, cwd=clean) is None,
           "干净树应放行（check_clean_tree 返回非 None）")

    # ② 脏树 ⇒ rc=99（核心判据）
    dirty = _mkrepo("gate-dirty")
    (dirty / "tracked.txt").write_text("changed\n", encoding="utf-8")
    rc = check_clean_tree(allow_dirty=False, cwd=dirty)
    expect(rc == 99, f"脏树应被拦下并返回 99，实际 {rc!r}")

    # ③ 脏树 + --allow-dirty ⇒ 放行（逃生口真的能逃生）
    expect(check_clean_tree(allow_dirty=True, cwd=dirty) is None,
           "--allow-dirty 应放行脏树")

    # ④ 非 git 目录 ⇒ 跳过（分发态不能因无 .git 而拒绝运行）
    plain = Path(_tf.mkdtemp(prefix="gate-nogit-", dir=str(env.tmp)))
    expect(check_clean_tree(allow_dirty=False, cwd=plain) is None,
           "非 git 目录应按分发态跳过检查")

    # ⑤ 端到端：真跑一次 main()，断言 rc=99 且 stderr 含 porcelain 证据
    #    （拒绝类行为的输出也是契约——坑 9）
    #    ⚠️ 关键：check_clean_tree 判的是 HERE（被测仓库根；拷贝树分支下即
    #       脚本所在根），不是进程 cwd。⇒ 必须把脚本**复制进**脏仓库，让 HERE
    #       就是那棵脏树，否则测的是真实 repo（干净），用例会假绿。
    #    ⚠️ v0.3.5 入口守卫（裁定 2 的 coord 反例消解）：e2e 树没有 assets ⇒
    #       守卫先于 gate 会 rc=2 而非 99。补**守卫桩**（空 space/app/routes +
    #       code/agentc.py/config 占位，只为放行布局判定；gate 判的是 git 树态，
    #       与文件内容无关）⇒ 守卫放行、gate 照旧拦 99。两契约各测各的。
    e2e = _mkrepo("gate-e2e")
    (e2e / "tests").mkdir()
    (e2e / "code").mkdir()
    (e2e / "code" / "agentc.py").write_text("", encoding="utf-8")
    (e2e / "code" / "config.example.toml").write_text("", encoding="utf-8")
    _copy_matrix_pkg(e2e / "tests")
    for stub in (e2e / "code" / "webui" / "js" / "pages" / "space.js",
                 e2e / "code" / "webui" / "js" / "app.js",
                 e2e / "code" / "webui" / "js" / "compose.js",
                 e2e / "code" / "webui" / "js" / "pages" / "routes.js",
                 e2e / "code" / "webui" / "js" / "pages" / "space_render.js",
                 e2e / "code" / "webui" / "js" / "pages" / "space_threads.js"):
        stub.parent.mkdir(parents=True, exist_ok=True)
        stub.write_text("/* 守卫桩：空文件仅满足布局存在性 */\n", encoding="utf-8")
    (e2e / "tracked.txt").write_text("dirty for e2e\n", encoding="utf-8")
    r = subprocess.run(
        [sys.executable, str(e2e / "tests" / "selftest_matrix.py"),
         "--port", str(_free_port())],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(e2e), timeout=WAIT * 3, env=env.subenv)
    expect(r.returncode == 99, f"脏树上跑 main() 应 rc=99，实际 {r.returncode}")
    combined = (r.stdout or "") + (r.stderr or "")
    expect("porcelain" in combined, f"拦下文案应含 porcelain 证据：{combined[:400]}")
    expect("环境故障" in combined, f"拦下文案应走环境故障措辞：{combined[:400]}")
    expect("allow-dirty" in combined, f"拦下文案应给出逃生口提示：{combined[:400]}")
    # porcelain 只报**文件名**不报内容 ⇒ 断言文件名，别断言写入的内容
    expect("tracked.txt" in combined, f"拦下文案应回显具体脏文件：{combined[:400]}")
    # 反向断言：拦下时**不得**出现「结果：」汇总行——证明矩阵真的没跑
    expect("结果：" not in combined,
           f"被拦下时不应进入 case 执行（出现结果汇总行）：{combined[:400]}")

    # ⑥ 端到端反向：同一脏树加 --allow-dirty ⇒ 前置断言放行（不再 rc=99）
    #    用 --case compile 限定范围：放行后会因缺模块而 case 失败（rc=1），
    #    但只要不是 99 就证明前置断言确实被 flag 放行。
    r2 = subprocess.run(
        [sys.executable, str(e2e / "tests" / "selftest_matrix.py"),
         "--port", str(_free_port()), "--allow-dirty", "--case", "compile"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(e2e), timeout=WAIT * 3, env=env.subenv)
    expect(r2.returncode != 99,
           f"--allow-dirty 后不应再被干净树检查拦下（rc={r2.returncode}）："
           f"{(r2.stdout or '')[-400:]}{(r2.stderr or '')[-400:]}")
    expect("跳过干净树检查" in ((r2.stdout or "") + (r2.stderr or "")),
           "--allow-dirty 应打印「跳过干净树检查」")




# ---------------------------------------------------------------- v0.3.5 入口守卫自测

def _light_parallel_equiv(env: Env) -> None:
    """批45 T1（退役 b11 替代）：轻量并发等价 + --jobs>1/--port rc2 负面校验。

    抽两个亚秒纯静态格（compile / b27-line-budget）跑 --jobs 1 vs 2/4
    逐格判定一致（同时覆盖 spec 轻量 1-vs-2 与 req V-1-1 的 1-vs-4 口径；
    替代原 64.3s 嵌套 5-broker 双跑）。
    """
    script = TESTS_DIR / "selftest_matrix.py"

    def _clean_env() -> dict:
        cenv = dict(env.subenv)
        for k in ("MATRIX_TIER", "MATRIX_SKIP_MUTATIONS", "MATRIX_PORT_WINDOW",
                  "MATRIX_NESTED_BASE", "MATRIX_KEEP"):
            cenv.pop(k, None)
        return cenv

    def _free_base_block(count: int = 2) -> int:
        for base in range(23000, 60000, 100):
            socks = []
            ok = True
            for p in range(base, base + count):
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                try:
                    s.bind(("127.0.0.1", p))
                    socks.append(s)
                except OSError:
                    ok = False
                    s.close()
                    break
            for s in socks:
                try:
                    s.close()
                except OSError:
                    pass
            if ok:
                return base
        raise CaseError("轻量并发等价：找不到空闲端口块")

    r_neg = subprocess.run(
        [sys.executable, str(script), "--jobs", "4", "--port", str(_free_port()),
         "--case-exact", "compile", "--allow-dirty"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=_clean_env(), timeout=30)
    neg_text = (r_neg.stdout or "") + (r_neg.stderr or "")
    expect(r_neg.returncode == 2
           and ("仅与 --jobs 1 同用" in neg_text or "不得并用" in neg_text),
           f"轻量并发等价：--jobs 4 --port 应 rc2：{r_neg.returncode}: {neg_text[-400:]}")

    def _run(jobs: int) -> subprocess.CompletedProcess:
        cenv = _clean_env()
        base = _free_base_block(4)
        if jobs == 1:
            argv = [sys.executable, str(script), "--jobs", "1", "--port", str(base),
                    "--case-exact", "compile,b27-line-budget", "--allow-dirty"]
        else:
            cenv["MATRIX_BASE_PORT"] = str(base)
            argv = [sys.executable, str(script), "--jobs", str(jobs),
                    "--case-exact", "compile,b27-line-budget", "--allow-dirty"]
        return subprocess.run(argv, capture_output=True, text=True, encoding="utf-8",
                              errors="replace", cwd=str(HERE), env=cenv, timeout=60)

    def _verdicts(text: str) -> dict[str, str]:
        out = {}
        for line in text.splitlines():
            m = re.match(r"^\s+([✓⊘✗])\s+(\S+)\s+\(", line)
            if m:
                out[m.group(2)] = m.group(1)
        return out

    runs = {j: _run(j) for j in (1, 2, 4)}
    verdicts = {j: _verdicts(r.stdout or "") for j, r in runs.items()}
    expect(all(r.returncode == 0 and "结果：2/2 真跑通过" in (r.stdout or "")
               for r in runs.values()),
           f"轻量并发等价：jobs1/2/4 应 EXIT=0 且 2/2："
           f"{[(j, r.returncode, (r.stderr or '')[-200:]) for j, r in runs.items()]}")
    expect(all(set(v) == {"compile", "b27-line-budget"} and v == verdicts[1]
               for v in verdicts.values()),
           f"轻量并发等价：逐格判定不一致：{verdicts}")
    print("      · 轻量并发等价：--jobs 4 --port rc2 + compile/b27 "
          "jobs1==jobs2==jobs4 一致")


def case_copy_contract_guard(env: Env) -> None:
    """T1-5 守卫自测格（hermetic 双腿，无 skip 分支；§七裁定 3：task 合成布局案）。

    主腿（恒跑）：env.tmp 内构造 hermetic 树（git init 干净树 + 仅复制
    selftest_matrix.py，**不放 webui/**）→ 子进程 --check-entry-only ⇒
    断言 rc=2 + 文案指纹 + 三无。
    ⚠️ 为什么不用真 bundle 副本做主腿（预审 P2-1，裁定 3 采纳）：守卫若失效，
    真副本会跑成**完整矩阵**（起 broker 写夹具 30 分钟）——一格测试炸成全量
    运行；且 bundle 与 repo md5 漂移时测的是旧脚本，红绿都不可信。hermetic 树
    「无 webui/ 即被仿真形态」，--check-entry-only 本身就是保险丝：万一守卫
    漏放，子进程打 banner 后即 rc=0 退出，绝不抵达 Env/broker。
    bundle 腿（恒跑边界断言）：bundle=runtime-only（S-1）⇒
    `scripts/selftest_matrix.py` **必须不存在**；存在即打包/manifest 违规直接红。
    旧「bundle md5 与 repo 全等核对」随矩阵移出分发包一并退役（批12 M2-A）。
    """
    import hashlib
    import tempfile as _tf

    def _md5(p: Path) -> str:
        return hashlib.md5(p.read_bytes()).hexdigest()

    def _run(script: Path, cwd: Path) -> subprocess.CompletedProcess:
        # T1-3：子进程独立 env（UTF8_ENV 是模块加载期快照，先于 main 设
        # MQTT_AGENT_HOME 隔离域 ⇒ 不继承父隔离域；守卫路径本就不读 env）
        return subprocess.run(
            [sys.executable, str(script), "--check-entry-only"],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            cwd=str(cwd), timeout=WAIT, env=dict(UTF8_ENV))

    # ── 主腿：hermetic 无 assets 树（tests/ 布局）⇒ 守卫必拒 ──
    htree = Path(_tf.mkdtemp(prefix="guard-hermetic-", dir=str(env.tmp)))
    run = lambda *a: subprocess.run(["git", *a], cwd=str(htree),
                                    capture_output=True, text=True, timeout=20)
    run("init", "-q")
    run("config", "user.email", "selftest@example.invalid")
    run("config", "user.name", "selftest")
    (htree / "tests").mkdir()
    _copy_matrix_pkg(htree / "tests")
    run("add", "tests")
    run("commit", "-q", "-m", "base")
    r = _run(htree / "tests" / "selftest_matrix.py", htree)
    err = r.stderr or ""
    out = r.stdout or ""
    expect(r.returncode == 2,
           f"主腿：无 webui/ 副本跑 --check-entry-only 应 rc=2，实得 {r.returncode}：{err[:300]}")
    expect(GUARD_REFUSAL_TAG in err,
           f"主腿：拒绝必须走 stderr 且含指纹「{GUARD_REFUSAL_TAG}」（三合一断言之文案项）：{err[:300]}")
    expect(str(htree.resolve()) in err or str(htree) in err,
           f"主腿：拒绝文案应含 HERE 实际解析值（四要素之一）：{err[:300]}")
    expect("完整检出" in err and "selftest_matrix.py" in err,
           f"主腿：拒绝文案应含「非完整检出」判定与「从完整检出根运行」指路：{err[:300]}")
    # 三无：守卫拒绝必须闸在一切 case 副作用之前（无启动行/无 ✓ case 行/无结果行）
    expect("selftest_matrix：" not in out,
           f"主腿：拒绝时不得出现 case 启动行：{out[:300]}")
    expect("  ✓ " not in out,
           f"主腿：拒绝时不得出现 case 通过行（banner 用 [✓] 括号形态不冲突）：{out[:300]}")
    expect("结果：" not in out,
           f"主腿：拒绝时不得进入汇总：{out[:300]}")

    # ── bundle 腿：S-1 边界断言——矩阵不再进入分发包 ──
    bundle = HERE / ".agents" / "skills" / "mqtt-agent" / "scripts" / "selftest_matrix.py"
    expect(not bundle.is_file(),
           "bundle 腿：bundle scripts/ 不应再含 selftest_matrix.py"
           "（S-1 bundle=runtime-only；存在即 manifest/打包违规）")
    print("      （bundle 腿：矩阵不在分发包内——S-1 边界断言通过）")

    # ── 反向控制：完整检出根（=本树）同 flag ⇒ rc=0（守卫不误伤合法布局；
    #    --check-entry-only 无副作用，不建 Env 不起 broker，可放心直跑）──
    rp = _run(TESTS_DIR / "selftest_matrix.py", HERE)
    expect(rp.returncode == 0,
           f"反向控制：完整检出根跑 --check-entry-only 应 rc=0，实得 {rp.returncode}："
           f"{(rp.stderr or '')[:300]}")
    expect("完整检出根" in (rp.stdout or ""),
           f"反向控制：banner 应判定「完整检出根」：{(rp.stdout or '')[:300]}")

    _light_parallel_equiv(env)




def case_machine_id_register(env: Env) -> None:
    """C-1 ①：register 后身份 toml 含 machine 快照，且与 common_config.machine_id() 一致。"""
    rc, _, err = env.register("mach-a")
    expect(rc == 0, f"register mach-a 失败：{err}")
    cfg_path = _cfg_of(env, "mach-a")
    import tomllib
    with open(cfg_path, "rb") as fh:
        snap = (tomllib.load(fh).get("agent") or {}).get("machine")
    expect(bool(snap), "machine 快照为空")
    import common_config as _c
    expect(snap == _c.machine_id(),
           f"快照 {snap!r} 应等于本机 machine_id() {_c.machine_id()!r}")
    expect(re.fullmatch(r"[0-9a-f]{8}", str(snap)),
           f"machine 快照应为 8 字符小写 hex，实得 {snap!r}")




def case_machine_id_lazy_migrate(env: Env) -> None:
    """C-1 ②：旧 toml（无 machine 字段）加载后自动补写，且不破坏其它字段。

    构造方式：拿一份真注册的 toml，删掉 machine 行模拟旧版本，再走对账入口。
    """
    from confsel_identity import reconcile_machine_snapshot
    cfg_path = _ensure_machine_fixture(env)
    lines = [l for l in cfg_path.read_text(encoding="utf-8").splitlines()
             if not l.strip().startswith("machine")]
    cfg_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    import tomllib as _tl
    _pre_a = (_tl.loads(cfg_path.read_text(encoding="utf-8")).get("agent") or {})
    expect("machine" not in _pre_a, "夹具失败：未能移除 machine 行")

    reconcile_machine_snapshot(cfg_path)
    _post_a = (_tl.loads(cfg_path.read_text(encoding="utf-8")).get("agent") or {})
    expect(bool(_post_a.get("machine")), "旧 toml 加载后未补写 machine 快照")
    # 其它字段必须原样保留（重写整个文件会抹掉用户手工内容——已实测防过）
    expect(_post_a.get("id") == "mach-a", "补写破坏了 id 字段")
    expect(bool(_post_a.get("worktree")), "补写破坏了 worktree 字段")




def case_machine_id_mismatch(env: Env) -> None:
    """C-1 ③：快照 ≠ 根文件 ⇒ 以根文件为准 + 回写（模拟 toml 被拷到别的机器）。"""
    from confsel_identity import reconcile_machine_snapshot
    import tomllib
    cfg_path = _ensure_machine_fixture(env)
    text = cfg_path.read_text(encoding="utf-8")
    bogus = "deadbeef"
    new_lines = [f'machine = "{bogus}"' if l.strip().startswith("machine") else l
                 for l in text.splitlines()]
    cfg_path.write_text("\n".join(new_lines) + "\n", encoding="utf-8")

    reconcile_machine_snapshot(cfg_path)
    with open(cfg_path, "rb") as fh:
        snap = (tomllib.load(fh).get("agent") or {}).get("machine")
    import common_config as _c
    expect(snap == _c.machine_id(),
           f"不一致时应以根文件为准回写，实得 {snap!r}")
    expect(snap != bogus, "不一致时未回写（仍是被篡改的值）")




# 批66 退役：原 case_machine_id_legacy_card（纯已退役 peers 判读输出格）




# 批66 退役：原 case_machine_id_discrimination（纯已退役 peers 判读输出格）




def case_matrix_broker_occupancy_guard(env: Env) -> None:
    """小修⑤锚格（主裁 362e3646 采 coord 提案 + e0b486d3 红基线令）：
    start_broker 端口占用显式失败。

    缺陷（coord 实测坐实，基线 20cf086 逐字同源）：旧「起来了没」探测 =
    create_connection 成功即返回——端口被**他人 broker** 占用时探测同样立刻
    成功 ⇒ 矩阵全程跑在残留 broker 上 ⇒ 判据跑在错误对象上（判据页方法论
    第 1 条「无声失效」家族）。

    ⭐ 夹具形态必须贴真实缺陷（task A/B 实测 2026-11-08，本格两版演进）：
    占位者用**真 mosquitto**（coord 探针同款），不用裸 listen socket——
    Windows 下 mosquitto 监听带 SO_REUSEADDR，裸 bind 探测**抓不到它**
    （bind 成功、自家 spawn 也「成功」，双监听分流 accept）；而裸 listen
    口无此选项，bind 层就能拒——用裸口当夹具会让「bind 探测=修法」假成立，
    真缺陷形态（残留 mosquitto）反而测不到。⇒ 主判据=**起前 connect 探测**
    （端口有人应答即拒），bind 层为 POSIX 快速失败保留，pid/回声层为竞态
    窗兜底（注：占位者本身就是可用 broker，回声对它照过——pid 检查才是
    回声层里抓「自家 broker 没起来」的那条腿，且有死法竞态，不可单独依赖）。

    区分度（坑 28 三档口径）：
      · 基线形态（只连不验）：占用态探测「成功」⇒ ① 红——修前必红的真锚；
      · 正确修法（connect 探测显式失败，不 spawn）：① 绿；
      · 错误修法（占用时静默改端口）：① 同样红——主裁明令不得改端口。
      ② 空闲对照：正常起 + 环回活性（失败确由占用引起，不误伤）。

    ⚠️ 夹具纪律：临时 Env 会改写模块级 _LEGACY_HOME（Env.__init__ 的全局
    交接）⇒ 必须用后还原，否则主循环 legacy-integrity 前后快照键集漂移
    （假失败，本批 B3-② 同族坑）。
    """
    prev_legacy_home = _core._LEGACY_HOME
    try:
        # ① 占用态（真缺陷形态）：起一个占位 mosquitto ⇒ start_broker 必须
        #    显式失败且不 spawn 自家 broker
        exe = shutil.which("mosquitto") or next(
            (p for p in (r"C:\Program Files\mosquitto\mosquitto.exe",
                         "/usr/sbin/mosquitto", "/usr/local/sbin/mosquitto")
             if Path(p).exists()), None)
        if not exe:
            skip("找不到 mosquitto，无法构造真占用形态（裸口夹具会假成立）")
            return
        port = _free_port()
        conf = env.tmp / "occupier.conf"
        conf.write_text(f"listener {port}\nallow_anonymous true\n"
                        f"persistence false\n", encoding="utf-8")
        occupier = subprocess.Popen([exe, "-c", str(conf)],
                                    stdout=subprocess.DEVNULL,
                                    stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 8
            busy = False
            while time.monotonic() < deadline:
                try:
                    s = socket.create_connection(("127.0.0.1", port), timeout=0.8)
                    s.close()
                    busy = True
                    break
                except OSError:
                    if occupier.poll() is not None:
                        break
                    time.sleep(0.3)
            expect(busy and occupier.poll() is None,
                   f"占位 mosquitto 未起（端口 {port} 无应答）——夹具失效")

            with Env(port, env.python) as env2:
                env2.fails_sink = env.fails_sink    # v0.3.7 槽① exp P2-1：清理失败
                #   累积主清单（旧形态返回值丢弃=「自报已清理」盲点）
                raised: RuntimeError | None = None
                try:
                    env2.start_broker()
                except RuntimeError as exc:
                    raised = exc
                expect(raised is not None,
                       f"① 端口 {port} 被他人 mosquitto 占用时 start_broker 必须"
                       "显式失败——基线形态是探测连上占位者就「成功」（无声失效本体）")
                expect("占用" in str(raised) or "应答" in str(raised),
                       f"① 失败信息应点名端口被占/有服务应答：{raised}")
                expect(env2.broker is None,
                       "① 显式失败（起前探测）不应已 spawn 自家 mosquitto")
        finally:
            occupier.terminate()
            try:
                occupier.wait(timeout=8)
            except subprocess.TimeoutExpired:
                occupier.kill()
            time.sleep(0.5)          # 让 OS 收回监听口，对照段不被残余干扰

        # ② 空闲端口：正常起——起前探测放行 + pid/回声深度验证不误伤
        free = _free_port()
        with Env(free, env.python) as env3:
            env3.fails_sink = env.fails_sink        # v0.3.7 槽① exp P2-1：同 env2
            env3.start_broker()
            expect(env3.broker is not None and env3.broker.poll() is None,
                   "② 空闲端口应正常起 broker 且进程存活")
            m = SeedMqtt("127.0.0.1", free, "guard-check")
            try:
                ok = m.subscribe_and_echo("guard-check/t", b"ping", timeout=5.0)
            finally:
                m.close()
            expect(ok, "② broker 应环回订阅消息（转发活性=回声验证的判据本体）")
    finally:
        _core._LEGACY_HOME = prev_legacy_home

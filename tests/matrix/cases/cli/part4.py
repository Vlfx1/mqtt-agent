"""cli 领域 case 第 4 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import os
import re
import secrets
import stat
import subprocess
import time
import uuid
from matrix.core import CaseError, SCRATCH_NS, _cfg_of, expect, wait_online
from matrix.env import SeedMqtt
from matrix.fixtures import _ensure_sender_fixture, _set_daemon_flag, _set_section_flag
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.webui_support import _a6a_http, _acquire_webui, _auth_headers, _seed_webui_auth, _webui_ready







def case_b7_toml_section_rc2(env: Env) -> None:
    """v0.5.3 批7 R-1（T3）：toml [daemon] 段位 rc2 六腿 + 枚举容错。

    六腿（V-1-1）：①[agent].pull_timeout ②[broker].deliver ③顶层裸键
    ④[daemon]+误段双写 ⑤[daemon] 正例 rc0 ⑥顶层 stale_policy/home 合法 rc0。
    嵌套 [agent.daemon] 按 req v2 §六 known-gap，不测。
    枚举容错（V-1-2）：rc2 toml 在 agentc/prune/janitor/webui 枚举面不崩溃。
    """
    import contextlib
    import io
    import tomllib

    def _raw(p: Path) -> dict:
        return tomllib.loads(p.read_text(encoding="utf-8"))

    def _rc2_probe(cfg: Path, label: str, *tokens: str) -> None:
        # inbox --keep：经统一 load_config 入口（load_config_reconciled→
        # common_config.load_config，mkdir=True），立即返回；基线 8f1e174 上 rc0
        # 静默回落（=V-1-1 证伪方式），T1 合流后 rc2。
        rc, out, err = env.cli("doctor", "--json", config=cfg, timeout=20)
        blob = out + err
        expect(rc == 2, f"{label} 应 load rc2（段位校验）：rc={rc} {blob[:300]}")
        expect("配置有问题" in blob,
               f"{label} rc2 应走配置错误通道：{blob[:300]}")
        for tok in tokens:
            expect(tok in blob, f"{label} rc2 文案缺 {tok!r}：{blob[:400]}")

    # ① [agent].pull_timeout（值合法 ⇒ rc2 只能来自段位）
    rc, _, err = env.register("b7s1")
    expect(rc == 0, f"register b7s1 失败：{err[:200]}")
    cfg = _cfg_of(env, "b7s1")
    expect(str(cfg).startswith(str(env.home_root)),
           f"身份夹具必须落在隔离 home（不得触真实中心库）：{cfg}")
    _set_section_flag(cfg, "agent", "pull_timeout", "30")
    raw = _raw(cfg)
    expect(raw["agent"]["pull_timeout"] == 30 and "pull_timeout" not in raw,
           f"夹具自证：[agent].pull_timeout 落段错误：{raw}")
    _rc2_probe(cfg, "①[agent].pull_timeout",
               "[agent]", "pull_timeout", "[daemon]", "只能写在")
    rc, out, err = env.cli("doctor", "--json", config=cfg, timeout=20)
    expect(rc == 2 and "[agent]" in out + err and "[daemon]" in out + err,
           f"① doctor 入口也应 rc2：rc={rc} {(out + err)[:300]}")

    # ② [broker].deliver（布尔值合法 ⇒ rc2 只能来自段位）
    rc, _, err = env.register("b7s2")
    expect(rc == 0, f"register b7s2 失败：{err[:200]}")
    cfg = _cfg_of(env, "b7s2")
    _set_section_flag(cfg, "broker", "deliver", "true")
    raw = _raw(cfg)
    expect(raw["broker"].get("deliver") is True,
           f"夹具自证：[broker].deliver 落段错误：{raw}")
    _rc2_probe(cfg, "②[broker].deliver",
               "[broker]", "deliver", "[daemon]", "只能写在")

    # ③ 顶层裸键（必须落在任何 [section] 之前，否则会变成某段键）
    rc, _, err = env.register("b7s3")
    expect(rc == 0, f"register b7s3 失败：{err[:200]}")
    cfg = _cfg_of(env, "b7s3")
    _set_section_flag(cfg, None, "pull_timeout", "30")
    raw = _raw(cfg)
    expect(raw.get("pull_timeout") == 30
           and "pull_timeout" not in raw.get("agent", {}),
           f"夹具自证：顶层 pull_timeout 落段错误：{raw}")
    _rc2_probe(cfg, "③顶层 pull_timeout",
               "顶层", "pull_timeout", "[daemon]", "只能写在")

    # ④ [daemon] 正位 + [agent] 双写（正位存在也不得为误置放行）
    rc, _, err = env.register("b7s4")
    expect(rc == 0, f"register b7s4 失败：{err[:200]}")
    cfg = _cfg_of(env, "b7s4")
    _set_section_flag(cfg, "daemon", "pull_timeout", "2")
    _set_section_flag(cfg, "agent", "pull_timeout", "30")
    raw = _raw(cfg)
    expect(raw["daemon"].get("pull_timeout") == 2
           and raw["agent"].get("pull_timeout") == 30,
           f"夹具自证：双写落段错误：{raw}")
    _rc2_probe(cfg, "④双写",
               "[agent]", "pull_timeout", "[daemon]", "只能写在")

    # ⑤ [daemon] 正例：load rc0 + 值真生效（load_config 读回校验）
    rc, _, err = env.register("b7s5")
    expect(rc == 0, f"register b7s5 失败：{err[:200]}")
    cfg = _cfg_of(env, "b7s5")
    _set_section_flag(cfg, "daemon", "pull_timeout", "30")
    _set_section_flag(cfg, "daemon", "deliver", "true")
    raw = _raw(cfg)
    expect(raw["daemon"].get("pull_timeout") == 30
           and raw["daemon"].get("deliver") is True,
           f"夹具自证：[daemon] 正位落段错误：{raw}")
    from common_config import load_config
    cfg_loaded = load_config(str(cfg), mkdir=False)
    expect(cfg_loaded.pull_timeout == 30,
           f"⑤ [daemon].pull_timeout 应读为 30：{cfg_loaded.pull_timeout!r}")
    expect(cfg_loaded.deliver is True,
           f"⑤ [daemon].deliver 应读为 True：{cfg_loaded.deliver!r}")
    cfg_a = _ensure_sender_fixture(env)
    logp = env.tmp / "b7s5-rx.log"
    from matrix.v2_test_receiver import spawn_receiver
    p = spawn_receiver(env, cfg, timeout="40", exit_on_message=True,
                       out_path=logp)
    wait_online(env, cfg, "b7s5")
    from matrix.core import mqtt_send_message
    mqtt_send_message(env, cfg_a, "b7s5", "b7s5-marker")
    try:
        p.wait(timeout=45)
    except subprocess.TimeoutExpired:
        p.kill()
        raise CaseError("⑤ receiver 40s 未因收信退出")
    log = logp.read_text(encoding="utf-8", errors="replace")
    expect(p.returncode == 0,
           f"⑤ receiver 收信应 rc0：rc={p.returncode} {log[-300:]}")
    expect(log.strip() != "", "⑤ receiver 日志不得为空")
    expect("b7s5-marker" in log, f"⑤ receiver 未收到 marker：{log[-300:]}")

    # ⑥ 顶层合法键（stale_policy/stale_after_days/home）不得误伤
    rc, _, err = env.register("b7s6")
    expect(rc == 0, f"register b7s6 失败：{err[:200]}")
    cfg = _cfg_of(env, "b7s6")
    home = env.tmp / "b7s6-home"
    _set_section_flag(cfg, None, "stale_policy", '"none"')
    _set_section_flag(cfg, None, "stale_after_days", "30")
    _set_section_flag(cfg, None, "home", f'"{home.as_posix()}"')
    raw = _raw(cfg)
    expect(raw.get("stale_policy") == "none"
           and raw.get("stale_after_days") == 30
           and Path(raw.get("home", "")) == home,
           f"夹具自证：顶层合法键落点错误：{raw}")
    load_config(str(cfg), mkdir=True)
    expect((home / SCRATCH_NS / "b7s6").is_dir(),
           f"⑥ 顶层 home 未生效（data_dir 未落自定义根）：{home}")

    # ⑦ 枚举容错：rc2 toml 不得拖垮 agentc/prune/janitor/webui 枚举面
    rc, _, err = env.register("b7-enum-bad", ns="b7-enum-ns")
    expect(rc == 0, f"register b7-enum-bad 失败：{err[:200]}")
    bad = _cfg_of(env, "b7-enum-bad", ns="b7-enum-ns")
    _set_section_flag(bad, "agent", "pull_timeout", "30")
    expect(_raw(bad)["agent"]["pull_timeout"] == 30,
           "夹具自证：坏 toml 未落 [agent] 段")
    own = _ensure_sender_fixture(env)
    try:
        # ⑦a 原 agentc peers --local 枚举腿随 peers 退役移除；下方 prune/janitor/webui 枚举容错保留

        # ⑦b prune：候选层标 invalid + CLI 空出清不崩
        import prune as _prune
        cands = _prune.collect_candidates([bad], probe=lambda ns: {})
        expect(len(cands) == 1 and cands[0].status == "invalid",
               f"⑦ prune 候选层应标 invalid：{cands}")
        rc, out, err = env.cli("prune", "--namespace", "b7-enum-ns",
                               config=own, timeout=60)
        expect(rc == 0 and "没有需要出清的 agent" in out + err,
               f"⑦ prune 遇 rc2 toml 应 rc0 空出清：rc={rc} {(out + err)[:300]}")

        # ⑦c janitor：无效配置正常跳过（非兜底吞异常）
        import janitor as _jan
        from common_config import Config as _Cfg
        errbuf = io.StringIO()
        with contextlib.redirect_stderr(errbuf):
            _own = _Cfg()
            _own.namespace = "b7-jan-own"
            _own.agent_id = "b7-own"
            _own.home = bad.parent / "agents"
            t1, t2 = _jan.run(_own, None, {}, {}, config_dir=bad.parent,
                              home_root=bad.parent)
        expect(t1 == [] and t2 == [],
               f"⑦ janitor 应把 rc2 toml 当无效跳过：{t1} {t2}")
        expect("自动出清跳过" not in errbuf.getvalue(),
               f"⑦ janitor 枚举崩溃被兜底吞掉：{errbuf.getvalue()[:300]}")

        # ⑦d webui：跳过不展示、进程不崩（真实枚举入口 webui_server.py:780-783）
        if _webui_ready():
            port = _free_port()
            pw, port, _wd = _acquire_webui(env, port=port)
            try:
                st, text = _a6a_http(port, "/api/namespaces",
                                     headers=_auth_headers(port))
                expect(st == 200,
                       f"⑦ webui /api/namespaces 应 200：{st} {text[:200]}")
                payload = json.loads(text)
                ns_list = {n.get("ns") for n in payload.get("namespaces", [])}
                expect("b7-enum-ns" not in ns_list,
                       f"⑦ webui 不得把 rc2 toml 的 ns 当枚举源：{sorted(ns_list)}")
                expect(pw.poll() is None,
                       "⑦ webui 在 rc2 toml 存在时进程退出")
                wlog = (env.tmp / f"webui-{port}.log").read_text(
                    encoding="utf-8", errors="replace")
                expect("Traceback" not in wlog,
                       f"⑦ webui 日志出现 Traceback：{wlog[-400:]}")
                expect(bad.exists(), "⑦ 枚举面不得删除 rc2 toml")
            finally:
                pw.terminate()
                try:
                    pw.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pw.kill()
    finally:
        bad.unlink(missing_ok=True)




# ---------------------------------------------------------------- v0.5.2 批6 W2 S-G 真进程格

def case_s_g_env_subprocess(env: Env) -> None:
    """v0.5.2 批6 W2（S-G 真进程格）：env 三通道/优先级——**真 webui 子进程**实测。

    批5 缺格根因 P-01：只测纯函数映射（_auth_env_mode），没起进程 ⇒ 通道接线
    断掉也全绿。本格每场景独立端口 + 独立 data_dir，起真 webui_server.py 后从
    /api/health 与受保护端点 401/200 观察行为：
      A) WEBUI_AUTH=1（fresh data，无 marker/token）⇒ env/on、has_token=False、
         无 token GET /api/overview 401（env 通道真生效）；
      B) WEBUI_AUTH=0（fresh data）⇒ env/off，无 token 200（off 短路）；
      C) marker(off) > env(1) ⇒ panel/off（marker 压过 env）；
      D1) CLI --auth-mode off > env(1)：marker by=cli，随后进程 panel/off；
      D2) CLI --auth-mode on --password-stdin > env(0)：64hex token（输出无明文）、
          panel/on/has_token，带 token 200；
      E) WEBUI_AUTH=yes（非法）⇒ rc≠0 且含「鉴权初始化失败」（fail-fast 不回落）。
    """
    _saved_env = env.subenv.get("WEBUI_AUTH")

    def _restore_auth_env() -> None:
        if _saved_env is None:
            env.subenv.pop("WEBUI_AUTH", None)
        else:
            env.subenv["WEBUI_AUTH"] = _saved_env

    def _stop(p: subprocess.Popen) -> None:
        p.terminate()
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:        # 理论不达：防杀进程慢挂住场景
            p.kill()
            p.wait(timeout=5)

    def _health_auth(port: int, tag: str) -> dict:
        st, body = _a6a_http(port, "/api/health")
        expect(st == 200, f"{tag}：GET /api/health 应 200，实得 {st}: {body[:160]}")
        try:
            return (json.loads(body).get("auth") or {})
        except ValueError:
            raise CaseError(f"{tag}：/api/health 非 JSON：{body[:200]!r}")

    obs: list[str] = []

    # ── A：WEBUI_AUTH=1（fresh data，无 marker/token）──
    port_a = _free_port()
    data_a = env.tmp / "s-g-env-a-on"
    data_a.mkdir(parents=True, exist_ok=True)
    env.subenv["WEBUI_AUTH"] = "1"
    try:
        p_a, port_a, _ = _acquire_webui(env, port=port_a, data_dir=data_a, auth_mode=None)
    finally:
        _restore_auth_env()
    try:
        a = _health_auth(port_a, "A env=1")
        expect(a.get("enabled") is True and a.get("source") == "env"
               and a.get("has_token") is False,
               f"A env=1：health.auth 应 enabled=True/source=env/has_token=False，实得 {a}")
        st, body = _a6a_http(port_a, "/api/overview")
        expect(st == 401,
               f"A env=1：无 token GET /api/overview 应 401，实得 {st}: {body[:160]}")
        obs.append(f"A env=1 health={a} no_token_overview={st}")
    finally:
        _stop(p_a)

    # ── B：WEBUI_AUTH=0（fresh data）──
    port_b = _free_port()
    data_b = env.tmp / "s-g-env-b-off"
    data_b.mkdir(parents=True, exist_ok=True)
    env.subenv["WEBUI_AUTH"] = "0"
    try:
        p_b, port_b, _ = _acquire_webui(env, port=port_b, data_dir=data_b, auth_mode=None)
    finally:
        _restore_auth_env()
    try:
        a = _health_auth(port_b, "B env=0")
        expect(a.get("enabled") is False and a.get("source") == "env",
               f"B env=0：health.auth 应 enabled=False/source=env，实得 {a}")
        st, body = _a6a_http(port_b, "/api/overview")
        expect(st == 200,
               f"B env=0：无 token GET /api/overview 应 200（off 短路），"
               f"实得 {st}: {body[:160]}")
        obs.append(f"B env=0 health={a} no_token_overview={st}")
    finally:
        _stop(p_b)

    # ── C：marker(off) > env(1) ──
    port_c = _free_port()
    data_c = env.tmp / "s-g-env-c-marker"
    data_c.mkdir(parents=True, exist_ok=True)
    _seed_webui_auth(data_c, "off")             # 预写 marker {"enabled": false}
    env.subenv["WEBUI_AUTH"] = "1"
    try:
        p_c, port_c, _ = _acquire_webui(env, port=port_c, data_dir=data_c, auth_mode=None)
    finally:
        _restore_auth_env()
    try:
        a = _health_auth(port_c, "C marker>env")
        expect(a.get("enabled") is False and a.get("source") == "panel",
               f"C marker(off)>env(1)：health.auth 应 enabled=False/source=panel，实得 {a}")
        obs.append(f"C marker>env health={a}")
    finally:
        _stop(p_c)

    # ── D1：CLI --auth-mode off > env(1) ──
    d1 = env.tmp / "s-g-env-d1-cli-off"
    d1.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(d1), "--auth-mode", "off"],
        cwd=str(HERE), env=env.subenv, capture_output=True,
        text=True, encoding="utf-8", errors="replace", timeout=60)
    expect(r.returncode == 0,
           f"D1 CLI --auth-mode off 应 rc=0，实得 {r.returncode}: {r.stderr[-200:]!r}")
    marker_file = d1 / "auth-mode.json"
    expect(marker_file.is_file(), f"D1 CLI off 应写 {marker_file}")
    marker = json.loads(marker_file.read_text(encoding="utf-8"))
    expect(marker.get("enabled") is False and marker.get("by") == "cli",
           f"D1 CLI 应写 marker enabled=False/by=cli，实得 {marker}")
    port_d1 = _free_port()
    env.subenv["WEBUI_AUTH"] = "1"
    try:
        p_d1, port_d1, _ = _acquire_webui(env, port=port_d1, data_dir=d1, auth_mode=None)
    finally:
        _restore_auth_env()
    try:
        a = _health_auth(port_d1, "D1 cli-off>env=1")
        expect(a.get("enabled") is False and a.get("source") == "panel",
               f"D1 CLI off marker 应压过 env=1（panel/off），实得 {a}")
        obs.append(f"D1 cli_rc={r.returncode} marker={marker} health={a}")
    finally:
        _stop(p_d1)

    # ── D2：CLI --auth-mode on --password-stdin > env(0) ──
    d2 = env.tmp / "s-g-env-d2-cli-on"
    d2.mkdir(parents=True, exist_ok=True)
    password = "b6w2-env-pass-123456"
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(d2),
         "--auth-mode", "on", "--password-stdin"],
        cwd=str(HERE), env=env.subenv, capture_output=True,
        text=True, encoding="utf-8", errors="replace",
        input=password + "\n", timeout=60)
    expect(r.returncode == 0,
           f"D2 CLI --auth-mode on 应 rc=0，实得 {r.returncode}: {r.stderr[-200:]!r}")
    tok_path = d2 / "admin-token"
    expect(tok_path.is_file(), f"D2 CLI on 应写 {tok_path}")
    tok = tok_path.read_text(encoding="utf-8").strip()
    expect(re.fullmatch(r"[0-9a-f]{64}", tok) is not None,
           f"D2 密码派生 token 应为 64 位十六进制，实得 len={len(tok)} 前缀 {tok[:20]!r}")
    expect(password not in (r.stdout or "") and password not in (r.stderr or ""),
           "D2 CLI stdout/stderr 不得含密码明文")
    port_d2 = _free_port()
    env.subenv["WEBUI_AUTH"] = "0"
    try:
        p_d2, port_d2, _ = _acquire_webui(env, port=port_d2, data_dir=d2, auth_mode=None)
    finally:
        _restore_auth_env()
    try:
        a = _health_auth(port_d2, "D2 cli-on>env=0")
        expect(a.get("enabled") is True and a.get("source") == "panel"
               and a.get("has_token") is True,
               f"D2 CLI on marker 应压过 env=0（panel/on/has_token），实得 {a}")
        st, body = _a6a_http(port_d2, "/api/overview",
                             headers={"Authorization": f"Bearer {tok}"})
        expect(st == 200,
               f"D2 带 token GET /api/overview 应 200，实得 {st}: {body[:160]}")
        obs.append(f"D2 cli_rc={r.returncode} token_len={len(tok)} "
                   f"health={a} bearer_overview={st}")
    finally:
        _stop(p_d2)

    # ── E：非法 WEBUI_AUTH ⇒ 启动失败（fail-fast，不静默回落）──
    d3 = env.tmp / "s-g-env-e-invalid"
    d3.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--port", str(_free_port()),
         "--data", str(d3), "--broker-host", "127.0.0.1", "--broker-port", str(env.port)],
        env={**env.subenv, "WEBUI_AUTH": "yes"},
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30)
    blob = (r.stdout or "") + (r.stderr or "")
    expect(r.returncode != 0,
           f"E 非法 WEBUI_AUTH 应启动失败（rc≠0），实得 rc={r.returncode}: {blob[-300:]!r}")
    expect("鉴权初始化失败" in blob,
           f"E 启动失败应含指纹「鉴权初始化失败」（不得静默回落），实得：{blob[-300:]!r}")
    obs.append(f"E invalid_env_rc={r.returncode} fingerprint=鉴权初始化失败")

    print("[s-g-env] " + " | ".join(obs)
          + "｜真进程：5×gateway Popen+2×CLI+1×非法env")




def case_s_g_migration_subprocess(env: Env) -> None:
    """v0.5.2 批6 W2（S-G 真进程格）：存量迁移场景真 subprocess + 前后对照。

    批5 缺格根因 P-02：迁移分支只在纯函数层被测。本格用真 webui_server.py 启动：
      M1) fresh data + legacy admin-token（无 marker）⇒ 启动即一次性迁移：
          health=panel/on/has_token；marker 出现且 enabled=True/by=migration
          （POSIX 0600）；token 文件字节 hash 前后一致（迁移不改钥匙）；
          无 token 401 / 带 legacy token 200（迁移后 on 态真生效）。
      M2) legacy token + 显式 marker(off) ⇒ 显式 marker 不被迁移覆盖：
          文件字节前后**完全一致**（by 不得变 migration），health=panel/off/has_token。
    """
    import hashlib

    def _stop(p: subprocess.Popen) -> None:
        p.terminate()
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:        # 理论不达：防杀进程慢挂住场景
            p.kill()
            p.wait(timeout=5)

    def _health_auth(port: int, tag: str) -> dict:
        st, body = _a6a_http(port, "/api/health")
        expect(st == 200, f"{tag}：GET /api/health 应 200，实得 {st}: {body[:160]}")
        try:
            return (json.loads(body).get("auth") or {})
        except ValueError:
            raise CaseError(f"{tag}：/api/health 非 JSON：{body[:200]!r}")

    obs: list[str] = []

    # ── M1：fresh data + legacy token（无 marker）⇒ 一次性迁移 on ──
    d1 = env.tmp / "s-g-migration-legacy"
    d1.mkdir(parents=True, exist_ok=True)
    legacy_tok = secrets.token_urlsafe(32)       # 43 字符，A-6a 形状
    tok_path = d1 / "admin-token"
    tok_path.write_text(legacy_tok + "\n", encoding="utf-8")
    try:
        os.chmod(tok_path, 0o600)
    except OSError:
        pass
    marker_path = d1 / "auth-mode.json"
    expect(not marker_path.exists(), f"M1 迁移前不应有 marker：{marker_path}")
    hash_before = hashlib.sha256(tok_path.read_bytes()).hexdigest()
    port1 = _free_port()
    p1, port1, _ = _acquire_webui(env, port=port1, data_dir=d1, auth_mode=None)
    try:
        a = _health_auth(port1, "M1 migration")
        expect(a == {"enabled": True, "source": "panel", "has_token": True},
               f"M1 迁移后 health.auth 应 panel/on/has_token，实得 {a}")
        expect(marker_path.is_file(), f"M1 启动后应出现 {marker_path}")
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
        expect(marker.get("enabled") is True and marker.get("by") == "migration",
               f"M1 marker 应 enabled=True/by=migration，实得 {marker}")
        if os.name != "nt":
            mode = stat.S_IMODE(marker_path.stat().st_mode)
            expect(mode == 0o600, f"M1 marker 权限应 0600，实得 {oct(mode)}")
        hash_after = hashlib.sha256(tok_path.read_bytes()).hexdigest()
        expect(hash_after == hash_before,
               f"M1 迁移不得改钥匙：bytes hash {hash_before} → {hash_after}")
        st, body = _a6a_http(port1, "/api/overview")
        expect(st == 401,
               f"M1 无 token GET /api/overview 应 401，实得 {st}: {body[:160]}")
        st_no_token = st
        st, body = _a6a_http(port1, "/api/overview",
                             headers={"Authorization": f"Bearer {legacy_tok}"})
        expect(st == 200,
               f"M1 带 legacy token 应 200（迁移后 on 真生效），实得 {st}: {body[:160]}")
        obs.append(f"M1 health={a} marker={marker} hash_before={hash_before[:12]} "
                   f"hash_after={hash_after[:12]} overview={st_no_token}/{st}")
    finally:
        _stop(p1)

    # ── M2：legacy token + 显式 marker(off) ⇒ 不覆盖 ──
    d2 = env.tmp / "s-g-migration-explicit-off"
    d2.mkdir(parents=True, exist_ok=True)
    tok2_path = d2 / "admin-token"
    tok2_path.write_text(secrets.token_urlsafe(32) + "\n", encoding="utf-8")
    try:
        os.chmod(tok2_path, 0o600)
    except OSError:
        pass
    _seed_webui_auth(d2, "off")                  # 显式 marker {"enabled": false}
    marker2_path = d2 / "auth-mode.json"
    marker_before = marker2_path.read_bytes()
    port2 = _free_port()
    p2, port2, _ = _acquire_webui(env, port=port2, data_dir=d2, auth_mode=None)
    try:
        a = _health_auth(port2, "M2 explicit-off")
        expect(a == {"enabled": False, "source": "panel", "has_token": True},
               f"M2 health.auth 应 panel/off/has_token，实得 {a}")
        marker_after = marker2_path.read_bytes()
        expect(marker_after == marker_before,
               f"M2 显式 marker 不得被迁移覆写：{marker_before!r} → {marker_after!r}")
        expect(json.loads(marker_after.decode("utf-8")).get("by") != "migration",
               "M2 marker 的 by 不得变成 migration")
        obs.append(f"M2 health={a} marker_bytes_unchanged="
                   f"{marker_after == marker_before}")
    finally:
        _stop(p2)

    print("[s-g-migration] " + " | ".join(obs)
          + "｜真进程：2×gateway Popen")

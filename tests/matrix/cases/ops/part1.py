"""ops 领域 case 第 1 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import os
import time
from matrix.core import CaseError, SCRATCH_NS, _cfg_of, dead_pid, expect, skip
from matrix.db_seed import seed_event
from matrix.paths import HERE
from matrix.ports import _free_port
from matrix.webui_support import _a6a_http, _a6a_token, _a6b_json, _acquire_webui, _auth_headers, _http_get_json, _seed_card, _spawn_webui, _webui_ready, _spawn_webui_port


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))

def _b62_v2leg(obj):
    e = obj.get("error") if isinstance(obj, dict) else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return d.get("legacy_error")




def case_b16_addr_ns_unknown(env: Env) -> None:
    """V-5-1/V-5-2（R-5，批16 T3）：显式寻址第五分 ns-unknown——三态腿。

    批15 R-2 的显式分支（`id@ns`）对「ns 不存在」与「ns 在但无此席」同报
    no-card（人裁走查 badid@badspace 登记批16 P2）。本格钉死第五分判据：
    `target_ns ∈ (self._known_ns | set(self.pool))`（与 _resolve_target_ns
    自动猜步枚举同源）——不在 ⇒ 409 ns-unknown；在 ⇒ 维持 409 no-card。
    既有四分码值零变化（400 bad-format / 409 no-card / 409 ambiguous /
    格式非法=400），本格只测新增第五分与二分可辨性。

    三态腿（均在 rescan 稳定态下测；60s 双向窗=已知边界，不入断言）：
      ① 真未知 ns：`badid@no-such-ns` ⇒ 409 ns-unknown + ns 字段回显目标 ns；
      ② 空 Space：显式创建（space_create 只进观测集，不建池不建席）⇒
         `badid@<新 ns>` ⇒ 409 no-card（**非** ns-unknown）；
      ③ hidden 墓碑：同一 ns 走 DELETE 默认档 hide（墓碑 + _known_ns 摘除）⇒
         `badid@<该 ns>` ⇒ 409 ns-unknown——墓碑 ns 已不在已知集合，被判
         「不存在」。这是登记过的 60s rescan 双向窗边界（窗②：Space 已消失但
         集合未收 ⇒ 反向误报 no-card；窗①：新建未收 ⇒ 误报 ns-unknown）——
         两窗均为已知边界，本格只在稳定态下断言。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    import urllib.error
    import urllib.request

    def call(port: int, path: str, payload: dict | None = None,
             method: str = "POST",
             timeout: float = 5) -> tuple[int, dict]:
        """带 Bearer + CSRF 打 webui，返回 (status, json)（形态沿 b15-addr-free）。"""
        data = (json.dumps(payload).encode("utf-8")
                if payload is not None else None)
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}", data=data, method=method,
            headers=_auth_headers(port, {"Content-Type": "application/json",
                                         "X-WebUI": "1",
                                         "Origin": f"http://127.0.0.1:{port}"}))
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    empty_ns = "b16-empty-ns"     # 腿②/③ 共享（同一 ns 的状态迁移即断言面）
    port = _free_port()           # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, _data_dir = _spawn_webui_port(env, port=port)
    try:
        # ① 真未知 ns。选择理由：本格 webui 数据目录全新（archive seats 空、
        #    created/hidden 持久文件皆空）⇒ enumerate_ns 三源全空，
        #    `no-such-ns` 不会被他源带入已知集合（否则本腿假绿）。
        st, body = call(port, "/api/send",
                        {"ns": "mqtt-agent", "to": "badid@no-such-ns",
                         "body": "b16-ns-unknown"})
        expect(st == 404 and _b62_v2e(body, "not_found", "ns-unknown"),
               f"未知 ns 的显式目标应 404 not_found（原 ns-unknown）：{st} {body}")
        expect((body["error"].get("details") or {}).get("ns") == "no-such-ns",
               f"ns-unknown 响应 details 应回显目标 ns：{body}")

        # ② 空 Space（已知但无此席）。POST /api/spaces 走 broker 扫描
        #    （scan_settle），首次创建实测秒级 ⇒ timeout 放宽到 30s（沿
        #    _a6b_json 的既有注记：8s 会假红）。创建后 ns 只进 _known_ns /
        #    _created_ns，不建池、不建席 ⇒ 显式寻址应判 no-card。
        st, body = call(port, "/api/spaces", {"name": empty_ns}, timeout=30)
        empty_id = str(body.get("space_id") or "")
        expect(st == 201 and empty_id.startswith("sp_") and body.get("ns") == empty_id
               and body.get("name") == empty_ns,
               f"空 Space 显式创建应 201 + sp_8hex（新建非复活）：{st} {body}")
        st, body = call(port, "/api/send",
                        {"ns": "mqtt-agent", "to": f"badid@{empty_id}",
                         "body": "b16-empty-space"})
        expect(st == 404 and _b62_v2e(body, "not_found", "no-card"),
               f"已知空 Space 的显式目标应 404 not_found（原 no-card）：{st} {body}")
        expect(_b62_v2leg(body) != "ns-unknown",
               f"已知空 Space 不得误报 ns-unknown（二分可辨性）：{body}")
        expect((body["error"].get("details") or {}).get("ns") == empty_id,
               f"no-card 响应 details 应回显目标 space_id：{body}")

        # ③ hidden 墓碑。DELETE 默认档 hide：_hidden_ns 落墓碑 + _known_ns
        #    摘除 + _created_ns 剔除（webui_pool.space_hide）⇒ 该 ns 从已知
        #    集合消失 ⇒ 显式寻址落第五分。⚠️ 断言注释：墓碑 ns 被判「不存在」
        #    是**登记过的 60s rescan 双向窗边界**（req D-9 三票合议：两窗
        #    ≤60s、方向对称、文案差异不影响投递，可接受不加复杂度）。
        st, body = call(port, f"/api/spaces/{empty_id}", method="DELETE")
        expect(st == 200 and body.get("mode") == "hide"
               and body.get("reversible") is True,
               f"hide 墓碑应 200 mode=hide reversible=true：{st} {body}")
        st, body = call(port, "/api/send",
                        {"ns": "mqtt-agent", "to": f"badid@{empty_id}",
                         "body": "b16-hidden-space"})
        expect(st == 404 and _b62_v2e(body, "not_found", "ns-unknown"),
               f"墓碑 ns（已不在已知集合）应 404 not_found（原 ns-unknown）：{st} {body}")
        expect((body["error"].get("details") or {}).get("ns") == empty_id,
               f"墓碑腿 ns-unknown 应回显目标 space_id：{body}")
    finally:
        p.terminate()




def case_janitor_tier1_readonly(env: Env) -> None:
    """tier-1 只列不修：只读 peers 或搭车 janitor 巡检绝不静默删除超龄离线配置文件（P2-21）。"""
    stale_toml = env.central("mqtt-agent", "stale-zombie")
    stale_toml.parent.mkdir(parents=True, exist_ok=True)
    stale_toml.write_text(
        '[broker]\n'
        'host = "127.0.0.1"\n'
        f'port = {env.port}\n'
        'namespace = "mqtt-agent"\n\n'
        '[agent]\n'
        'id = "stale-zombie"\n'
        'worktree = "stale-tree"\n',
        encoding="utf-8"
    )
    past_ts = time.time() - (50 * 3600)
    os.utime(str(stale_toml), (past_ts, past_ts))

    rc, _, _ = env.register("w-tier1-watcher", ns="mqtt-agent")
    expect(rc == 0, "register w-tier1-watcher 失败")
    _seed_card(env, "mqtt-agent", "w-tier1-watcher")
    cfg_w = _cfg_of(env, "w-tier1-watcher", ns="mqtt-agent")

    rc, out, err = env.cli("prune", config=cfg_w)
    expect(rc == 0, f"prune dry-run 运行失败：{out}{err}")

    expect(stale_toml.exists(),
           "P2-21 修复未实证：peers 搭车 tier-1 巡检不得静默删除本地配置文件（必须只列不修）")

    import janitor
    # 显式调用扫描入口（对齐真实契约，绝不吞未定义属性异常）
    res = janitor.run(None, None, {}, {}, home_root=env.home_root)
    expect(isinstance(res, tuple) and len(res) == 2,
           f"P2-21 契约断言：janitor.run() 必须返回 (candidates, removed) 元组，实为 {type(res)}")
    candidates, _ = res
    expect(any("stale-zombie" in c for c in candidates),
           f"P2-21 修复未实证：超龄 50h 死亡配置必须被识别为 tier-1 发现候选：{candidates}")

    expect(stale_toml.exists(),
           "P2-21 修复未实证：janitor.run() 执行后配置文件必须完好保留（只列不修）")




def case_b8_events_paging(env: Env) -> None:
    """B8 R-4（V-4-1 契约）：events_page anchor/offset/total/exclude 与兼容性。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import sqlite3

    port = _free_port()
    p, port, data_dir = _spawn_webui_port(env, port=port)   # 批18 T2 P2-2 裁 A：入豁免（P-6 逐字不动，第 20 格）
    try:
        arch_db = data_dir / "archive.db"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if arch_db.exists():
                break
            time.sleep(0.2)
        expect(arch_db.exists(), f"archive.db 未就绪：{arch_db}")
        tok = _a6a_token(data_dir)

        now = time.time()
        con = sqlite3.connect(str(arch_db))
        try:
            for i in range(30):  # sample 先行（id 小）
                at = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                                   time.localtime(now - 3000 - i))
                seed_event(con, "sample", "mqtt-agent",
                           '{"online_ai":1,"total_ai":1}', at=at)
            for i in range(230):  # 业务事件（id 大）
                at = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                                   time.localtime(now - 2000 + i))
                seed_event(con, "receive", "mqtt-agent",
                           f'{{"from":"p","to":"q","msg_id":"b8-{i}"}}', at=at)
            con.commit()
        finally:
            con.close()
        # gateway 启动期自身事件（online/admin）可能在 connected 后异步落库；
        # 静置后再实读期望集，避免 anchor/total 与快照竞态（子代理复核 P2）。
        time.sleep(0.6)
        con = sqlite3.connect(str(arch_db))
        try:
            # 期望集从 DB 实读：gateway 启动本身也会写非 sample 事件，不能按造数假设。
            expected = [int(r[0]) for r in con.execute(
                "SELECT id FROM events WHERE kind != 'sample' ORDER BY id DESC")]
            anchor = int(con.execute("SELECT MAX(id) FROM events").fetchone()[0])
            receive_total = int(con.execute(
                "SELECT COUNT(*) FROM events WHERE kind='receive'").fetchone()[0])
        finally:
            con.close()

        total = len(expected)

        st, page1 = _a6b_json(
            port, "/api/events?limit=100&offset=0&exclude=sample", tok, timeout=15)
        expect(st == 200, f"B8 R-4 页1 应 200，实得 {st}: {page1}")
        ids1 = [int(e["id"]) for e in page1.get("events") or []]
        expect(ids1 == expected[:100], "B8 R-4 页1 切片不符（exclude=sample/total/排序）")
        expect(int(page1.get("total") or -1) == total,
               f"B8 R-4 total 应为 {total}，实得 {page1.get('total')}")
        expect(int(page1.get("anchor_used") or -1) == anchor,
               f"B8 R-4 anchor_used 应=当前 max id {anchor}，实得 {page1.get('anchor_used')}")
        expect(bool(page1.get("has_more")) is True,
               f"B8 R-4 has_more 不符：{page1.get('has_more')}")

        st, page2 = _a6b_json(
            port, f"/api/events?anchor={anchor}&limit=100&offset=100&exclude=sample",
            tok, timeout=15)
        expect(st == 200, f"B8 R-4 页2 应 200，实得 {st}")
        ids2 = [int(e["id"]) for e in page2.get("events") or []]
        expect(ids2 == expected[100:200], "B8 R-4 页2 切片不符（anchor+offset 未钉住快照）")

        st, page3 = _a6b_json(
            port, f"/api/events?anchor={anchor}&limit=100&offset=200&exclude=sample",
            tok, timeout=15)
        expect(st == 200, f"B8 R-4 页3 应 200，实得 {st}")
        ids3 = [int(e["id"]) for e in page3.get("events") or []]
        expect(ids3 == expected[200:], "B8 R-4 页3 切片不符（末页）")
        expect(page3.get("has_more") is False, "B8 R-4 末页 has_more 应为 false")
        union = ids1 + ids2 + ids3
        expect(len(union) == total and len(set(union)) == total,
               f"B8 R-4 三页并集应无重无漏：len={len(union)} uniq={len(set(union))} total={total}")

        # 不带 exclude：sample 仍可查（审计路径零变化；按 kind 直查，避免被最新
        # 业务事件挤出首页造成假红）
        st, raw = _a6b_json(port, "/api/events?kind=sample&limit=5", tok)
        expect(st == 200, f"B8 R-4 兼容腿应 200，实得 {st}")
        kinds = {str(e.get("kind")) for e in raw.get("events") or []}
        expect(kinds == {"sample"},
               f"B8 R-4 兼容腿：不带 exclude 时 sample 应仍可查（实得 kinds={kinds}）")
        for key in ("events", "next_before", "has_more"):
            expect(key in raw, f"B8 R-4 兼容腿缺字段 {key}（旧调用方契约破坏）")

        # kind 过滤与 total 同源
        st, by_kind = _a6b_json(
            port, "/api/events?kind=receive&limit=5&exclude=sample", tok)
        expect(st == 200, f"B8 R-4 kind 过滤应 200，实得 {st}")
        expect(int(by_kind.get("total") or -1) == receive_total,
               f"B8 R-4 kind=receive 的 total 应={receive_total}，实得 {by_kind.get('total')}")
    finally:
        p.terminate()




def case_b8_janitor_bad_toml(env: Env) -> None:
    """B8 R-6（V-6-1）：tier-2 对伴生坏 toml 目录豁免 rmtree；无 toml 孤儿照删。"""
    import contextlib
    import io
    import shutil
    import janitor

    old_home = janitor.DEFAULT_HOME
    root = env.home_root
    agents = root / "agents"
    bad_dir = agents / "b8bad" / "b8bad-a"
    orphan_dir = agents / "b8orphan" / "b8-orphan"
    good_dir = agents / SCRATCH_NS / "b8-janitor-ok"
    for d in (bad_dir, orphan_dir, good_dir):
        d.mkdir(parents=True, exist_ok=True)

    bad_toml = env.home_root / "identities" / "b8bad" / "b8bad-a.toml"
    bad_toml.parent.mkdir(parents=True, exist_ok=True)
    bad_toml.write_text("broken = [ this is not toml\n", encoding="utf-8")

    rc, out, err = env.register("b8-janitor-ok")
    expect(rc == 0, f"B8 R-6 register 正常席失败：{out}{err}")

    old = time.time() - 8 * 86400
    for d in (bad_dir, orphan_dir, good_dir):
        os.utime(d, (old, old))

    janitor.DEFAULT_HOME = root
    try:
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            res = janitor.run(None, None, {}, {}, home_root=env.home_root)
        expect(isinstance(res, tuple) and len(res) == 2,
               f"B8 R-6 janitor.run 应返回 (tier1, removed)，实得 {type(res)}")
        cands, removed = res
        text = buf_out.getvalue() + buf_err.getvalue()
        expect("自动出清跳过" not in buf_err.getvalue(),
               f"B8 R-6 janitor 不应走异常兜底：{buf_err.getvalue()[:200]}")
        expect(bad_dir.is_dir(),
               "B8 R-6 伴生坏 toml 的目录被 tier-2 误删（V-6-1 失败）")
        expect(bad_toml.exists(), "B8 R-6 坏 toml 文件被删（tier-1 只列不修被破坏）")
        expect(not orphan_dir.exists(),
               "B8 R-6 无 toml 孤儿目录应照删（保护面不得扩大到误保）")
        expect(any("b8orphan" in str(r) for r in removed),
               f"B8 R-6 removed 清单应含 b8orphan 孤儿（实得 {removed}）")
        expect(not any("b8bad" in str(r) for r in removed),
               f"B8 R-6 removed 清单不得含受保护的坏 toml 目录（实得 {removed}）")
        expect(good_dir.is_dir(), "B8 R-6 有效 toml 目录被误删（referenced 判定回归）")
        expect("坏 toml" in text,
               f"B8 R-6 缺「坏 toml 保护」警告输出：{text[:300]}")
    finally:
        janitor.DEFAULT_HOME = old_home
        for p in (bad_dir.parent, orphan_dir.parent, good_dir, bad_toml.parent):
            shutil.rmtree(p, ignore_errors=True)
        (env.home_root / "identities" / SCRATCH_NS / "b8-janitor-ok.toml").unlink(missing_ok=True)




def case_b8_updater_keep_gate(env: Env) -> None:
    """B8 R-5（V-5-1 端点面）：retention 配置端点 admin token+CSRF 双门 + 域 1~10。

    起点=webui 无 --updater-sock（边车不可达）：
      ① 无 token POST → 401（先鉴权）；② 有 token 缺 CSRF → 403；
      ③ token+CSRF 非法 keep_n（0/11/true/"3"/3.0）→ 422 且不转发；
      ④ token+CSRF 合法 3 → 过门后代理不可达 → 502 updater-unreachable；
      ⑤ GET 同门（无 token 401 / 有 token 502）；⑥ admin 事件留痕 update_retention_set。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")

    # ── R-5 纯函数面（T2-5 清单；只读导入 T1 deploy/updater.py，不改其文件）──
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "b8_updater_pure", HERE / "deploy" / "updater.py")
    upd = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(upd)

    if (not hasattr(upd, "validate_keep_n")
            or not hasattr(upd, "auto_cleanup_candidates")
            or not hasattr(upd, "should_auto_cleanup")):
        expect(False, "B8 R-5 基线缺 validate_keep_n/auto_cleanup_candidates/"
                      "should_auto_cleanup（R-5 纯函数未实现）——基线红即可")
        return

    for good in (1, 3, 10):
        expect(upd.validate_keep_n(good), f"R-5 validate_keep_n({good}) 应 True")
    for bad in (0, 11, True, 3.0, "3", None):
        expect(not upd.validate_keep_n(bad), f"R-5 validate_keep_n({bad!r}) 应 False")

    imgs = [(f"rollback-2026111{i}-120000", "", "") for i in range(1, 6)]
    imgs.append(("v0.5.3", "", ""))
    tags = [c["tag"] for c in upd.auto_cleanup_candidates(imgs, 3)]
    expect(tags == ["rollback-20261112-120000", "rollback-20261111-120000"],
           f"R-5 保留最新 3 应删最旧 2，实得 {tags}")
    expect("v0.5.3" not in json.dumps(tags),
           f"R-5 版本镜像零动作（负向）被破坏：{tags}")
    expect([c["tag"] for c in upd.auto_cleanup_candidates(imgs, 0)]
           == ["rollback-20261112-120000", "rollback-20261111-120000"],
           "R-5 keep_n 非法应回落缺省 3")
    expect(upd.should_auto_cleanup("rebuild", "succeeded") is True,
           "R-5 rebuild 成功应触发清理")
    expect(upd.should_auto_cleanup("rollback", "succeeded") is False,
           "R-5 rollback 成功不应触发清理")
    expect(upd.should_auto_cleanup("rebuild", "failed") is False,
           "R-5 rebuild 失败不应触发清理（失败不清）")

    # state 持久化 + audit 字段（沙箱 DATA_DIR/STATE_FILE/AUDIT_FILE）
    state_dir = env.tmp / "b8-updater-state"
    state_dir.mkdir(parents=True, exist_ok=True)
    old_globals = (upd.DATA_DIR, upd.STATE_FILE, upd.AUDIT_FILE)
    upd.DATA_DIR = str(state_dir)
    upd.STATE_FILE = str(state_dir / "state.json")
    upd.AUDIT_FILE = str(state_dir / "audit.jsonl")
    try:
        upd.save_keep_n(5)
        expect(upd.load_keep_n() == 5, "R-5 save/load keep_n 往返失败")
        Path(upd.STATE_FILE).write_text('{"state":"idle","keep_n":0}',
                                        encoding="utf-8")
        expect(upd.load_keep_n() == 3, "R-5 坏 keep_n 应回落 3")
        Path(upd.STATE_FILE).write_text('{"state":"idle"}', encoding="utf-8")
        expect(upd.load_keep_n() == 3, "R-5 缺 keep_n 应回落 3")

        calls: list = []
        class _R:
            def __init__(self, rc: int):
                self.returncode = rc
                self.stderr = ""
        seq = iter([_R(1), _R(0)])       # 第一删失败、第二删成功：失败不中断
        old_list, old_docker = upd.list_rollback_images, upd._docker
        upd.list_rollback_images = lambda: imgs
        upd._docker = lambda *a, **k: (calls.append(a), next(seq))[1]
        try:
            removed, results = upd.run_auto_cleanup(3)
        finally:
            upd.list_rollback_images, upd._docker = old_list, old_docker
        expect(len(results) == 2 and len(removed) == 1,
               f"R-5 两次 rmi 应都尝试且失败不中断：removed={removed} results={results}")
        expect(all("rollback-" in " ".join(map(str, c)) for c in calls)
               and not any("v0.5.3" in " ".join(map(str, c)) for c in calls),
               f"R-5 清理调用越界到版本镜像：{calls}")
        lines = Path(upd.AUDIT_FILE).read_text(encoding="utf-8").splitlines()
        rec = json.loads(lines[-1])
        expect(rec.get("action") == "auto_cleanup" and rec.get("result") == "partial",
               f"R-5 audit action/result 不符：{rec}")
        expect((rec.get("detail") or {}).get("keep_n") == 3
               and (rec.get("detail") or {}).get("candidates") == 2,
               f"R-5 audit 缺 keep_n/candidates：{rec}")
        expect("token" not in json.dumps(rec).lower(),
               "R-5 audit 不得含 token 明文")
    finally:
        upd.DATA_DIR, upd.STATE_FILE, upd.AUDIT_FILE = old_globals

    port = _free_port()
    p, port, data_dir = _acquire_webui(env, port=port)      # 不传 --updater-sock ⇒ 代理必 502
    try:
        tok = _a6a_token(data_dir)
        origin = f"http://127.0.0.1:{port}"
        csrf = {"X-WebUI": "1", "Origin": origin, "Content-Type": "application/json"}
        path = "/api/admin/update/retention"
        body_ok = json.dumps({"keep_n": 3}).encode()

        st, _ = _a6a_http(port, path, method="POST", headers=csrf, body=body_ok)
        expect(st == 401, f"B8 R-5 无 token POST retention 应 401，实得 {st}")
        st, _ = _a6a_http(port, path, method="POST",
                          headers={"Authorization": f"Bearer {tok}",
                                   "Content-Type": "application/json"},
                          body=body_ok)
        expect(st == 403, f"B8 R-5 缺 CSRF POST retention 应 403，实得 {st}")

        for bad in ({"keep_n": 0}, {"keep_n": 11}, {"keep_n": True},
                    {"keep_n": "3"}, {"keep_n": 3.0}):
            st, resp = _a6b_json(port, path, tok, method="POST", csrf=True, body=bad)
            expect(st == 400 and _b62_v2e(resp, "invalid_args")
                   and "keep_n" in str(resp["error"].get("message", "")),
                   f"B8 R-5 非法 keep_n {bad!r} 应 400 invalid_args（keep_n 校验），实得 {st}: {resp}")

        st, resp = _a6b_json(port, path, tok, method="POST", csrf=True,
                             body={"keep_n": 3})
        expect(st == 502 and _b62_v2e(resp, "internal_error") and resp["error"]["retryable"] is True,
               f"B8 R-5 合法 3 过门后 updater 不可达应 502 internal_error(retryable=true)，实得 {st}: {resp}")

        st, _ = _a6a_http(port, path, method="GET")
        expect(st == 401, f"B8 R-5 无 token GET retention 应 401，实得 {st}")
        st, resp = _a6b_json(port, path, tok, method="GET")
        expect(st == 502 and _b62_v2e(resp, "internal_error") and resp["error"]["retryable"] is True,
               f"B8 R-5 有 token GET retention 边车不可达应 502 internal_error(retryable=true)，实得 {st}: {resp}")

        st, data = _a6b_json(port, "/api/events?kind=admin&limit=50", tok)
        expect(st == 200, f"B8 R-5 admin 审计查询应 200，实得 {st}")
        details = [str(e.get("detail")) for e in (data.get("events") or [])]
        expect(any("update_retention_set" in d and "updater-unreachable" in d
                   and "keep_n" in d for d in details),
               "B8 R-5 合法 502 腿未落 update_retention_set/updater-unreachable 审计")
        expect(any("update_retention_set" in d and "bad-keep-n" in d for d in details),
               "B8 R-5 非法 422 腿未落 update_retention_set/bad-keep-n 审计")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）




def case_a5_pid_ns_ghost(env: Env) -> None:
    """v0.3.8 批2（A-5 稳健档）：ghost 判定加 PID namespace 门——三态回归。

    spec §二 批2 回归格两例 + 旧版回退腿：
    ① 同机 + 同 pid_ns + 死 holder + 心跳 fresh ⇒ ghost **True**（现行判死保留）；
    ② 同机 + pid_ns **不等**（跨 namespace，容器 vs 宿主的生产实证形态：
       cloud 心跳 fresh 却不被计入在线）+ 死 holder ⇒ ghost **False**
       （门关不启用 PID 判死，回退心跳——「同机+PID 不可见+fresh ⇒ False」）；
    ③ 旧版席位（status 无 pid_ns 字段）⇒ 平台分叉如实断言：
       Windows（双 None 相等）⇒ 门开判死 True（现行逐字节保留）；
       Linux（网关 inode ≠ None）⇒ 门关回退 False（不因缺字段误判）。
    夹具的 pid_ns 值取测试进程自身 pid_namespace()——与 gateway（矩阵 spawn 的
    子进程）同 namespace ⇒ ① 的「相等」判定跨平台成立。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    from common_config import machine_id as _mid, now_iso as _now
    from common_proto import pid_namespace as _pns
    port = _free_port()
    _p, port, _data = _spawn_webui_port(env, port=port)
    ns = "mqtt-agent"
    own_ns = _pns()                     # None on Windows；inode int on Linux
    local_mid = _mid()                  # 隔离 home 与宿主共享 machine-id（Env 已种）

    def seed_status(aid: str, st: dict | None):
        env.seed(ns, aid, {"id": aid, "name": aid, "worktree": "selftest",
                           "machine": local_mid, "capabilities": []}, st)

    def ghost_of(aid: str) -> tuple[bool, bool] | None:
        """(online, ghost) ——席位未进归档时 None。"""
        data = _http_get_json(port, f"/api/ns/{ns}/seats")
        for s in data.get("seats") or []:
            if s.get("id") == aid:
                return bool(s.get("online")), bool(s.get("ghost"))
        return None

    def ghost_after_online(aid: str, timeout: float = 10) -> bool | None:
        """轮询到席位 **online=True**（status 已归档且 retained 说在线）再读 ghost。

        ⚠️ 必须先等 online 归档：status 未落库时 seat_view 给出 online=False、
        ghost=False——直接读 ghost 会把「还没归档」误读成「门关回退」（②假绿通道）。
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            got = ghost_of(aid)
            if got is not None and got[0]:
                return got[1]
            time.sleep(0.3)
        return None

    # ① 同 ns + 死 holder ⇒ ghost True（判死保留）
    a1 = "a5-samen"
    seed_status(a1, {"status": "online", "agent": a1, "machine": local_mid,
                     "pid_ns": own_ns, "holder": f"{dead_pid()}-a1",
                     "timestamp": _now()})
    g = ghost_after_online(a1)
    expect(g is True, f"①同机+同pid_ns+死holder 应 ghost=True，实得 {g}")

    # ② 跨 ns（哨兵值必不等）+ 死 holder + 心跳 fresh ⇒ ghost False（门关回退）
    a2 = "a5-xns"
    sentinel = "sentinel-other-pidns" if own_ns is None else own_ns + 987654321
    seed_status(a2, {"status": "online", "agent": a2, "machine": local_mid,
                     "pid_ns": sentinel, "holder": f"{dead_pid()}-a2",
                     "timestamp": _now()})
    g2 = ghost_after_online(a2)
    expect(g2 is False, f"②跨 pid_ns（容器形态）应 ghost=False（回退心跳），实得 {g2}")

    # ③ 旧版席位无 pid_ns 字段：Windows 双 None 相等⇒True（现行保留）；
    #    Linux inode≠None⇒False（不因缺字段误判）——平台分叉如实入账
    a3 = "a5-legacy"
    seed_status(a3, {"status": "online", "agent": a3, "machine": local_mid,
                     "holder": f"{dead_pid()}-a3", "timestamp": _now()})  # 无 pid_ns 键
    g3 = ghost_after_online(a3)
    import sys as _sys
    want3 = True if _sys.platform == "win32" else False
    expect(g3 is want3,
           f"③旧版无字段腿平台分叉：{_sys.platform} 应 ghost={want3}，实得 {g3}")




def case_a5_legacy_stale_ghost(env: Env) -> None:
    """v0.3.8 批2（A-5 P1① 旧版真幽灵兜底）：**心跳 stale + PID 死 ⇒ ghost True**。

    spec §二批2 第二回归格（「心跳 stale+PID 死 ⇒ ghost True」）——双平台同断言：
    · Windows：旧版无字段 ⇒ None==None 门开 ⇒ PID 死 ⇒ True（现行保留）；
    · Linux：门关（None ≠ inode）⇒ P1① 回退支 `ns_gate is None and tier != fresh`
      ⇒ True（旧版真幽灵不再被放行到 TTL）。
    对照 leg 已由 a5-pid-ns-ghost ③ 钉住：同形态 **fresh** 时 Linux⇒False
    （不因缺字段误判）——两格合起来 = 五格 b/c 全覆盖。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    from datetime import datetime, timedelta, timezone
    from common_config import machine_id as _mid
    port = _free_port()
    _p, port, _data = _acquire_webui(env, port=port)
    ns = "mqtt-agent"
    aid = "a5-legacy-stale"
    mid = _mid()
    # stale 档 = age ∈ [3×hb, 8h)：取 20 分钟前（hb 默认 300s ⇒ 15min 起 stale）
    stale_ts = (datetime.now(timezone.utc) - timedelta(minutes=20)
                ).astimezone().isoformat(timespec="seconds")
    env.seed(ns, aid,
             {"id": aid, "name": aid, "worktree": "selftest",
              "machine": mid, "capabilities": []},
             {"status": "online", "agent": aid, "machine": mid,
              "holder": f"{dead_pid()}-stale", "timestamp": stale_ts})  # 无 pid_ns 键

    deadline = time.monotonic() + 10
    g = None
    while time.monotonic() < deadline:
        data = _http_get_json(port, f"/api/ns/{ns}/seats")
        hit = [s for s in data.get("seats") or [] if s.get("id") == aid]
        if hit and hit[0].get("online"):
            g = bool(hit[0].get("ghost"))
            break
        time.sleep(0.3)
    expect(g is True, f"旧版无字段+stale 心跳+死 holder 应 ghost=True（双平台），实得 {g}")




def case_a2_edge_events(env: Env) -> None:
    """v0.3.8 批2（A-2 边沿检测）：online/offline 跃迁落事件 + 空 payload 清位记
    offline 边沿 + 心跳级重复不刷屏。

    路径（全走被测方公开面）：
    ① seed card + offline status ⇒ 基线不产事件；
    ② seed online status（fresh）⇒ 跃迁记 1 条 kind=online；
    ③ 再 seed 同态 online status（心跳级重复）⇒ **不新增** online 事件（边沿
       检测防刷屏主断言）；
    ④ seed 空 payload status（retained-clear 形态，人裁裁的补 3 行落点）⇒
       记 1 条 kind=offline（detail 带 via=retained-clear）；
    ⑤ sample 红线：本格全程不产 sample 事件。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    from common_config import machine_id as _mid, now_iso as _now
    port = _free_port()
    _p, port, _data = _spawn_webui_port(env, port=port)   # 批18 T2 豁退：事件精确计数格（跃迁恰 1）
    ns = "mqtt-agent"
    aid = "a2-edge"
    mid = _mid()

    def events_of(kind: str) -> int:
        data = _http_get_json(port, f"/api/events?kind={kind}&ns={ns}&limit=200")
        return len([e for e in data.get("events") or []
                    if isinstance(e.get("detail"), str) and aid in e["detail"]])

    def wait_event(kind: str, at_least: int, timeout: float = 12) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if events_of(kind) >= at_least:
                return
            time.sleep(0.3)
        raise CaseError(f"{kind} 事件未在 {timeout}s 内达 {at_least} 条："
                        f"现 {events_of(kind)} 条")

    # ① 基线：card + offline status ⇒ 无 online/offline 事件
    env.seed(ns, aid, {"id": aid, "name": aid, "worktree": "selftest",
                       "machine": mid, "capabilities": []},
             {"status": "offline", "agent": aid, "machine": mid,
              "timestamp": _now()})
    time.sleep(1.0)
    expect(events_of("online") == 0 and events_of("offline") == 0,
           f"①基线 offline 态不应产事件：online={events_of('online')} "
           f"offline={events_of('offline')}")

    # ② offline→online 跃迁 ⇒ 恰 1 条 online
    env.seed(ns, aid, None,
             {"status": "online", "agent": aid, "machine": mid,
              "holder": f"{os.getpid()}-a2", "timestamp": _now()})
    wait_event("online", 1)
    expect(events_of("online") == 1,
           f"②跃迁应恰 1 条 online，实得 {events_of('online')}")

    # ③ 心跳级重复 online ⇒ 不新增（边沿检测主断言）
    env.seed(ns, aid, None,
             {"status": "online", "agent": aid, "machine": mid,
              "holder": f"{os.getpid()}-a2", "timestamp": _now()})
    time.sleep(1.2)
    expect(events_of("online") == 1,
           f"③重复 online 心跳不得刷屏：应仍 1 条，实得 {events_of('online')}")

    # ④ 空 payload 清位 ⇒ ≥1 条 offline（via=retained-clear）
    env.seed(ns, aid, None, None)
    wait_event("offline", 1)
    data = _http_get_json(port, f"/api/events?kind=offline&ns={ns}&limit=50")
    hit = [e for e in data.get("events") or []
           if isinstance(e.get("detail"), str) and aid in e["detail"]
           and "retained-clear" in e["detail"]]
    expect(len(hit) >= 1, f"④清位事件应带 via=retained-clear：{data}")

    # ⑤ sample 红线：本格全程不产 sample
    expect(events_of("sample") == 0,
           f"⑤A-2 不得触碰 sample 路径：出现 {events_of('sample')} 条 sample")




def case_a6a_auth_401(env: Env) -> None:
    """A-6a ①：无 token ⇒ 除 /api/health 外全部 401（人裁 2026-11-12 全保护）。

    验收条款：「无 token 写端点 401」「读端点无鉴权照常」——**后者已按人裁
    改为全保护**：读端点也须 token，health 是唯一豁免。
    """
    port = _free_port()
    _p, port, data_dir = _acquire_webui(env, port=port)
    tok = _a6a_token(data_dir)
    expect(len(tok) == 43, f"token 应为 token_urlsafe(32)=43 字符，实得 {len(tok)}")

    # ① health 豁免
    st, body = _a6a_http(port, "/api/health")
    expect(st == 200, f"/api/health 必须免鉴权，实得 {st}: {body[:120]}")

    # ② 受保护读端点无 token ⇒ 401（全保护口径）
    for path in ("/api/overview", "/api/namespaces", "/api/metrics",
                 "/api/events", "/api/ns/mqtt-agent/seats",
                 "/api/ns/mqtt-agent/messages"):
        st, body = _a6a_http(port, path)
        expect(st == 401, f"无 token GET {path} 应 401，实得 {st}: {body[:120]}")

    # ③ 未知 /api 路径也 401（fail-closed：未来新增端点默认受保护）
    st, _ = _a6a_http(port, "/api/no-such-thing")
    expect(st == 401, f"未知 /api 路径无 token 应 401（fail-closed），实得 {st}")

    # ④ 带 token ⇒ 读端点 200
    h = {"Authorization": f"Bearer {tok}"}
    st, body = _a6a_http(port, "/api/overview", headers=h)
    expect(st == 200, f"带 Bearer GET /api/overview 应 200，实得 {st}: {body[:120]}")

    # ⑤ 错误 token ⇒ 401（不区分「缺失/错误」）
    st, _ = _a6a_http(port, "/api/overview",
                      headers={"Authorization": "Bearer wrong-token-xxx"})
    expect(st == 401, f"错 token 应 401，实得 {st}")

    # ⑥ 401 带 WWW-Authenticate（前端可据此弹注入框）
    import urllib.error
    import urllib.request
    try:
        urllib.request.urlopen(
            urllib.request.Request(f"http://127.0.0.1:{port}/api/overview"),
            timeout=3)
        raise CaseError("无 token 请求竟然成功")
    except urllib.error.HTTPError as exc:
        expect(exc.headers.get("WWW-Authenticate", "").startswith("Bearer"),
               f"401 应带 WWW-Authenticate: Bearer，实得 {exc.headers.get('WWW-Authenticate')!r}")

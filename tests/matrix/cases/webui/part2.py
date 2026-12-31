"""webui 领域 case 第 2 块（按 CASES 原序切分）。"""
from __future__ import annotations
import sys
from pathlib import Path
import json
import time
from matrix.core import CaseError, _cfg_of, expect, skip, wait_online
from matrix.db_seed import seed_event, seed_message, seed_seat
from matrix.fixtures import spawn_receiver
from matrix.paths import ASSETS_DIR
from matrix.ports import _free_port
from matrix.webui_support import _a6a_http, _a6a_token, _a6b_json, _acquire_webui, _auth_headers, _seed_card, _space_js_text, _spawn_webui, _wait_card_archived, _webui_ready, _spawn_webui_port
from matrix.support_b10 import B69_DOM_STUB_JS, _b69_js_result, _b69_run_node
def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))
def case_webui_replyto_full_id(env: Env) -> None:
    """reply_to 全 id：席位以短 id 前缀 reply 后，发送及归档中的 reply_to 必须回填为 32 位全量 id（P1-2）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import sqlite3
    rc, _, _ = env.register("w-full-alice", ns="mqtt-agent")
    expect(rc == 0, "register w-full-alice 失败")
    rc, _, _ = env.register("w-full-bob", ns="mqtt-agent")
    expect(rc == 0, "register w-full-bob 失败")
    _seed_card(env, "mqtt-agent", "w-full-alice")
    _seed_card(env, "mqtt-agent", "w-full-bob")
    cfg_alice = _cfg_of(env, "w-full-alice", ns="mqtt-agent")
    cfg_bob = _cfg_of(env, "w-full-bob", ns="mqtt-agent")
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        _wait_card_archived(port, "mqtt-agent", "w-full-alice")
        _wait_card_archived(port, "mqtt-agent", "w-full-bob")
        pull_out = env.tmp / "w-full-bob-rx.log"
        pull_p = spawn_receiver(env, cfg_bob, timeout="12", out_path=pull_out)
        wait_online(env, cfg_bob, "w-full-bob")
        from matrix.core import mqtt_send_message
        mqtt_send_message(env, cfg_alice, "w-full-bob", "msg-for-reply-test")
        pull_p.wait(timeout=15)
        ptext = pull_out.read_text(encoding="utf-8", errors="replace")
        expect("msg-for-reply-test" in ptext, f"bob pull 未收到原信：{ptext[:300]}")
        bob_inbox = env.home_root / "agents" / "mqtt-agent" / "w-full-bob" / "inbox.db"
        con = sqlite3.connect(str(bob_inbox))
        try:
            row = con.execute("SELECT id FROM messages WHERE body='msg-for-reply-test'").fetchone()
            expect(row and row[0], "bob inbox.db 未找到原信记录")
            full_mid = row[0]
            expect(len(full_mid) == 32, f"原信 msg_id 长度应为 32：{full_mid}")
        finally:
            con.close()
        short_id = full_mid[:8]
        mqtt_send_message(env, cfg_bob, "w-full-alice", "reply-using-short-prefix",
                          reply_to=full_mid, record=False, kind="reply")
        arch_db = data_dir / "archive.db"
        deadline = time.monotonic() + 10
        found_reply_to = None
        while time.monotonic() < deadline:
            if arch_db.exists():
                con = sqlite3.connect(str(arch_db))
                try:
                    r = con.execute(
                        "SELECT reply_to FROM messages WHERE from_id='w-full-bob' "
                        "AND body='reply-using-short-prefix'").fetchone()
                    if r and r[0]:
                        found_reply_to = r[0]
                        break
                finally:
                    con.close()
            time.sleep(0.3)
        expect(found_reply_to is not None, "gateway 归档中未找到 bob 的回信记录")
        expect(len(found_reply_to) == 32,
               f"P1-2 修复未实证：归档中 reply_to 必须回填为 32 位全量 id，实为 {len(found_reply_to)} 位（{found_reply_to}）")
        expect(found_reply_to == full_mid,
               f"归档 reply_to ({found_reply_to}) 必须严格匹配原信完整 id ({full_mid})")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）
def case_webui_dedup_optimistic(env: Env) -> None:
    """发送乐观行去重：归档 1 条消息在 API 与时间线中严格对应 1 行，不存在重复或未清理 local 行（P1-3）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import urllib.request
    rc, _, _ = env.register("w-dedup-seat", ns="mqtt-agent")
    expect(rc == 0, "register w-dedup-seat 失败")
    _seed_card(env, "mqtt-agent", "w-dedup-seat")
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _spawn_webui_port(env, port=port)
    try:
        _wait_card_archived(port, "mqtt-agent", "w-dedup-seat")
        payload = json.dumps({"ns": "mqtt-agent", "to": "w-dedup-seat", "body": "dedup-test-body"}).encode("utf-8")
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/send",
            data=payload,
            headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"})
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            mid = data.get("msg_id")
        expect(mid, f"发信必须返回 msg_id：{data}")
        req_msgs = urllib.request.Request(f"http://127.0.0.1:{port}/api/ns/mqtt-agent/messages",
                                          headers=_auth_headers(port))   # A-6a：受保护端点
        with urllib.request.urlopen(req_msgs, timeout=3) as resp:
            msgs_data = json.loads(resp.read().decode("utf-8"))
        msgs = msgs_data.get("messages") or []
        matches = [m for m in msgs if m.get("msg_id") == mid]
        expect(len(matches) == 1,
               f"P1-3 契约断言：同一 msg_id ({mid}) 在归档列表中严格只能有 1 条，实有 {len(matches)} 条")
        # 前端去重断言（v1.0.1 单流口径改写）：
        # 原实现靠 onComposeSent 里 `!m._local` 收敛乐观行；v1.0.1 统一单流后
        # 乐观行由 space_stream.js 的 mergeRows 按 msg_id 幂等 upsert（同 msg_id
        # 只保留一行，SSE 回显与 POST 响应先后到达都不会双行）——断言随之等价迁移：
        # 必须存在「按 msg_id 查重后合并/更新」的实现，而非无条件 push。
        stext = _space_js_text()
        expect(stext, "未找到 space.js 文件")
        has_upsert = ("byId.has(key)" in stext and "rows.findIndex" in stext)
        expect(has_upsert,
               "P1-3 修复未实证（可证伪性断言）：统一单流必须按复合键幂等 upsert"
               "（byId.has(key) + findIndex 合并），否则同 msg_id 会双行")
    finally:
        p.terminate()
def case_webui_limit_param_error(env: Env) -> None:
    """limit/window 非整数参数守卫：请求返回 400 JSON 错误，且 gateway 工作线程平稳存活不崩溃（P1-4）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import urllib.request
    import urllib.error
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        endpoints = [
            f"http://127.0.0.1:{port}/api/ns/mqtt-agent/messages?limit=abc",
            f"http://127.0.0.1:{port}/api/events?limit=xyz",
            f"http://127.0.0.1:{port}/api/metrics?window=invalid_win",
        ]
        for url in endpoints:
            req = urllib.request.Request(url, headers=_auth_headers(port))   # A-6a：受保护端点
            try:
                with urllib.request.urlopen(req, timeout=3) as resp:
                    raise CaseError(f"端点 {url} 传入非法非整数参数应返回 400，却返回 {resp.status}")
            except urllib.error.HTTPError as exc:
                expect(exc.code == 400,
                       f"P1-4 修复未实证：端点 {url} 非整数参数必须返回 HTTP 400，实为 {exc.code}")
                err_body = exc.read().decode("utf-8")
                try:
                    err_json = json.loads(err_body)
                    expect("error" in err_json, f"HTTP 400 响应体必须为包含 error 的 JSON：{err_body}")
                except json.JSONDecodeError:
                    raise CaseError(f"HTTP 400 响应体非合法 JSON：{err_body}")
            except Exception as exc:
                raise CaseError(f"端点 {url} 请求异常（可能是连接被 reset，说明工作线程崩溃）：{type(exc).__name__}: {exc}")
        expect(p.poll() is None, "gateway 进程在遇到非法参数后意外退出")
        req_health = urllib.request.Request(f"http://127.0.0.1:{port}/api/health")
        with urllib.request.urlopen(req_health, timeout=3) as resp:
            expect(resp.status == 200, f"/api/health 状态码异常：{resp.status}")
            hdata = json.loads(resp.read().decode("utf-8"))
            expect(hdata.get("ok") is True or hdata.get("mqtt") == "connected",
                   f"gateway health 异常：{hdata}")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）
def case_webui_contract_dual_name(env: Env) -> None:
    """字段分层契约：DB 列为 from_id/to_id，API JSON 字段为 from/to，双名正式并存契约实证（P1-5）。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import sqlite3
    import urllib.request
    rc, _, _ = env.register("w-dual-sender", ns="mqtt-agent")
    expect(rc == 0, "register w-dual-sender 失败")
    rc, _, _ = env.register("w-dual-receiver", ns="mqtt-agent")
    expect(rc == 0, "register w-dual-receiver 失败")
    _seed_card(env, "mqtt-agent", "w-dual-sender")
    _seed_card(env, "mqtt-agent", "w-dual-receiver")
    cfg_s = _cfg_of(env, "w-dual-sender", ns="mqtt-agent")
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        _wait_card_archived(port, "mqtt-agent", "w-dual-sender")
        _wait_card_archived(port, "mqtt-agent", "w-dual-receiver")
        from matrix.core import mqtt_send_message
        mqtt_send_message(env, cfg_s, "w-dual-receiver", "test-dual-name-contract")
        time.sleep(1.0)
        arch_db = data_dir / "archive.db"
        expect(arch_db.exists(), f"archive.db 不存在：{arch_db}")
        con = sqlite3.connect(str(arch_db))
        try:
            cols = [row[1] for row in con.execute("PRAGMA table_info(messages)").fetchall()]
            expect("from_id" in cols and "to_id" in cols,
                   f"P1-5 DB 列名契约：messages 表列必须包含 from_id 和 to_id（实为 {cols}）")
            expect("from" not in cols and "to" not in cols,
                   "P1-5 DB 列名契约：messages 表不应存在 SQL 保留字列名 from/to")
        finally:
            con.close()
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api/ns/mqtt-agent/messages",
                                     headers=_auth_headers(port))   # A-6a：受保护端点
        with urllib.request.urlopen(req, timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        msgs = data.get("messages") or []
        target = next((m for m in msgs if m.get("body") == "test-dual-name-contract"), None)
        expect(target is not None, "API 返回的消息列表中未找到目标测试信件")
        expect("from" in target and "to" in target,
               f"P1-5 API 契约：API 输出必须显式包含 from 和 to 字段（实为 keys={list(target.keys())}）")
        expect(target["from"] == "w-dual-sender" and target["to"] == "w-dual-receiver",
               f"API from/to 内容不匹配：from={target.get('from')}, to={target.get('to')}")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）
def case_webui_route_edge_lifecycle(env: Env) -> None:
    """R1 路由星图：Canvas 静态契约 + 30d 轻元数据/单条正文只读 API + 真 SSE 私信/群聊闭环。"""
    header = (
        "import fs from 'node:fs';\n"
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        f"const JS_DIR = {json.dumps(str(ASSETS_DIR / 'js'))};\nconst PAGES = path.join(JS_DIR, 'pages');\n"
        + B69_DOM_STUB_JS + "\n"
    )
    r = _b69_run_node(env, "routes-canvas", header + r'''function lex(src) {
  const idents = [];
  const strings = [];
  let i = 0;
  while (i < src.length) {
    const ch = src[i];
    const nx = src[i + 1];
    if (ch === '/' && nx === '/') {
      i += 2;
      while (i < src.length && src[i] !== '\n') i += 1;
      continue;
    }
    if (ch === '/' && nx === '*') {
      i += 2;
      while (i < src.length && !(src[i] === '*' && src[i + 1] === '/')) i += 1;
      i += 2;
      continue;
    }
    if (ch === "'" || ch === '"' || ch === '`') {
      const q = ch;
      i += 1;
      let val = '';
      while (i < src.length) {
        if (src[i] === '\\') { val += src[i + 1] || ''; i += 2; continue; }
        if (src[i] === q) { i += 1; break; }
        val += src[i];
        i += 1;
      }
      strings.push(val);
      continue;
    }
    if (/[A-Za-z_$]/.test(ch)) {
      let j = i + 1;
      while (j < src.length && /[A-Za-z0-9_$]/.test(src[j])) j += 1;
      idents.push(src.slice(i, j));
      i = j;
      continue;
    }
    i += 1;
  }
  return { idents, strings };
}
const failures = []; function check(c, m) { if (!c) failures.push(m); }
const routesMod = await import(pathToFileURL(path.join(PAGES, 'routes.js')).href);
const canvasMod = await import(pathToFileURL(path.join(PAGES, 'routes_canvas.js')).href);
check(typeof routesMod.mount === 'function', 'routes.js 缺 mount 导出');
check(typeof canvasMod.createRoutesCanvas === 'function',
  'routes_canvas.js 缺 createRoutesCanvas 导出');
let gotCtx = null;
const fakeCanvas = makeNode('canvas');
const fakeCtx = new Proxy({}, {
  get(_t, p) {
    if (p === 'canvas') return fakeCanvas;
    if (p === 'measureText') return () => ({ width: 10 });
    if (p === 'createLinearGradient' || p === 'createRadialGradient') {
      return () => ({ addColorStop() {} });
    }
    return () => {};
  },
  set() { return true; },
});
fakeCanvas.getContext = (type) => { gotCtx = type; return fakeCtx; };
try {
  const cv = canvasMod.createRoutesCanvas({ canvas: fakeCanvas, hoverCard: makeNode('div') });
  check(gotCtx === '2d', 'routes_canvas 未使用原生 Canvas 2D getContext: ' + gotCtx);
  check(cv && typeof cv.setPlanets === 'function'
    && typeof cv.getDebugState === 'function', 'createRoutesCanvas 返回结构异常');
  check(cv && cv.getDebugState() && Boolean(cv.getDebugState().theme),
    'Canvas 调试态异常');
  cv.destroy();
} catch (e) {
  failures.push('createRoutesCanvas 行为异常: ' + String(e && e.stack || e));
}
const container = makeNode('div');
const ctx = {
  state: { localInstanceId: 'local', namespaces: [], route: {} },
  markDataFresh() {}, openCompose() {}, refreshNamespaces: async () => {},
};
let view = null;
try {
  view = routesMod.mount(container, ctx, 'ns1');
  check(view && typeof view.onSseGroupMessage === 'function',
    'routes.js mount 未暴露 onSseGroupMessage 群聊星环钩子');
  check(view && typeof view.onSseMessage === 'function',
    'routes.js mount 未暴露 onSseMessage');
  await new Promise((r) => setTimeout(r, 20));
} catch (e) {
  failures.push('routes.js mount 异常: ' + String(e && e.stack || e));
} finally {
  if (view && typeof view.destroy === 'function') view.destroy();
}
const rlx = lex(fs.readFileSync(path.join(PAGES, 'routes.js'), 'utf8')
  + '\n' + fs.readFileSync(path.join(PAGES, 'routes_canvas.js'), 'utf8'));
if (!rlx.idents.includes('received_at') && !rlx.strings.includes('received_at')) {
  failures.push('routes 数据口径缺 received_at');
}
if (!rlx.strings.includes('send') || !rlx.strings.includes('inbox')) {
  failures.push('routes 数据口径缺 send/inbox');
}
const alx = lex(fs.readFileSync(path.join(JS_DIR, 'app.js'), 'utf8'));
if (!alx.idents.includes('routes') && !alx.strings.some((s) => s.includes('路由') || s.includes('routes'))) {
  failures.push('app.js 未注册路由页入口');
}
console.log('__B69_ROUTES__=' + JSON.stringify({ ok: failures.length === 0, failures }));
process.exit(0);''')
    res = _b69_js_result(r.stdout, "__B69_ROUTES__=")
    expect(res.get("ok") is True,
           f"R1 路由星图 Canvas 2D/SSE 钩子/数据口径 DOM 行为断言失败：{res.get('failures')}")
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import sqlite3, urllib.parse, urllib.request
    from datetime import datetime, timedelta, timezone
    ns = "mqtt-agent"
    seats = ("w-route-alice", "w-route-bob", "w-route-cold", "w-route-zero")
    for sid in seats:
        rc, out, err = env.register(sid, ns=ns); expect(rc == 0, f"register {sid} 失败：{out}{err}"); _seed_card(env, ns, sid)
    cfg_alice = _cfg_of(env, "w-route-alice", ns=ns)
    port = _free_port()
    p, port, data_dir = _spawn_webui_port(env, port=port)
    try:
        for sid in seats:
            _wait_card_archived(port, ns, sid)
        def get(path, auth=True):
            st, text = _a6a_http(port, path, headers=_auth_headers(port) if auth else {})
            try: return st, json.loads(text or "{}")
            except ValueError: return st, {"_raw": text}
        qns = urllib.parse.quote(ns, safe="")
        gpath, mpath = f"/api/ns/{qns}/routes/graph", f"/api/ns/{qns}/messages"
        expect(get(gpath, False)[0] == 401, "routes/graph 未鉴权应 401")
        expect(get(mpath + "/b53hot-0001", False)[0] == 401, "messages/<msg_id> 未鉴权应 401")
        for q in ("?days=99", "?days=abc", "?days=7&days=30"):
            st, body = get(gpath + q); expect(st == 400 and _b62_v2e(body, "invalid_args", "invalid_days"), f"graph {q} 应 400 invalid_args（invalid_days）：{st} {body}")
        for q in ("?limit=-1", "?limit=999", "?limit=abc"):
            st, body = get(gpath + q); expect(st == 400 and _b62_v2e(body, "invalid_args", "invalid_limit"), f"graph {q} 应 400 invalid_args（invalid_limit）：{st} {body}")
        from matrix.core import mqtt_send_message
        mqtt_send_message(env, cfg_alice, "w-route-bob", "msg-for-route-test")
        now = datetime.now(timezone.utc).astimezone()
        iso = lambda m: (now - timedelta(minutes=m)).isoformat(timespec="seconds")
        mk = lambda mid, d, to, body, m: (mid, ns, f"v2/local/{ns}/tasks/x/inbox", d, "w-route-alice", to, body, None, iso(m), iso(m))
        rows = [mk(f"b53hot-{i:04d}", "send", "w-route-bob", ("line1\nline2\r\n" + "长" * 100) if i == 1 else f"hot-{i}", i) for i in range(1, 9)]
        rows += [mk("b53cold-0001", "inbox", "w-route-cold", "cold-marker", 2880), mk("b53old-0001", "inbox", "w-route-bob", "old-10d", 14400), mk("b53res-0001", "result", "w-route-bob", "result-marker", 1), mk("b53sync-0001", "sync-result", "w-route-bob", "sync-marker", 1), mk("b53self-0001", "inbox", "w-route-alice", "self-marker", 1)]
        mkf = lambda mid, f, d, to, body, m: (mid, ns, f"v2/local/{ns}/tasks/x/inbox", d, f, to, body, None, iso(m), iso(m))
        rows += [mkf("b53comma-0001", "w-route-alice", "send", "w-route-bob,w-route-cold", "comma-marker", 1),
                 mkf("b53arch-0001", "w-route-archived", "inbox", "w-route-bob", "arch-marker", 1),
                 mkf("b53ext-0001", "webui-gateway", "inbox", "w-route-bob", "ext-marker", 1)]
        con = sqlite3.connect(str(data_dir / "archive.db"), timeout=5)
        try:
            for r in rows:
                seed_message(con, msg_id=r[0], ns=r[1], topic=r[2], direction=r[3],
                             from_id=r[4], to_id=r[5], body=r[6], reply_to=r[7],
                             ts=r[8], received_at=r[9], from_ns=ns, insert_ignore=True)
            seed_seat(con, ns, "w-route-archived", kind="card", payload={},
                      archived_at=iso(1), ts=iso(1), sync_map=False)
        finally:
            con.close()
        hdr = {**_auth_headers(port), "Content-Type": "application/json", "X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"}
        st, gtext = _a6a_http(port, "/api/group/send", method="POST", headers=hdr, body=json.dumps({"ns": ns, "body": "route-group-marker"}).encode())
        expect(st == 200, f"group/send 失败：{st} {gtext[:200]}")
        gmid = json.loads(gtext).get("msg_id"); expect(gmid, f"group/send 未返回 msg_id：{gtext[:200]}")
        got_msg = got_group = False
        sse_req = urllib.request.Request(f"http://127.0.0.1:{port}/api/events/stream", headers=_auth_headers(port))
        with urllib.request.urlopen(sse_req, timeout=6) as sse:
            deadline, buf = time.monotonic() + 6.0, ""
            while time.monotonic() < deadline and not (got_msg and got_group):
                line = sse.readline().decode("utf-8", "replace")
                if not line: break
                buf += line
                if not buf.endswith("\n\n"): continue
                block, buf = buf.strip(), ""
                ev = "group_message" if "event: group_message" in block else ("message" if "event: message" in block else "")
                if not ev: continue
                for bl in block.split("\n"):
                    if not bl.startswith("data:"): continue
                    d = json.loads(bl[5:].strip()); m = d.get("msg") or {}
                    if ev == "message" and m.get("body") == "msg-for-route-test":
                        expect(d.get("ns") == ns and m.get("received_at") and m.get("from") == "w-route-alice" and m.get("to") == "w-route-bob", f"SSE message 契约不符：{d}")
                        got_msg = True
                    elif ev == "group_message" and m.get("msg_id") == gmid:
                        expect(d.get("ns") == ns and d.get("room") == "default" and m.get("from") == "webui-gateway", f"SSE group_message 契约不符：{d}")
                        got_group = True
        expect(got_msg and got_group, f"SSE 未收到私信/群聊闭环：msg={got_msg} group={got_group}")
        st, graph = get(gpath)
        expect(st == 200 and graph.get("ns") == ns and graph.get("days") == 30 and graph.get("limit") == 600 and graph.get("window_start"), f"graph 默认响应不符：{st} {graph}")
        expect(graph.get("total_in_window") == 11 and graph.get("truncated") is False, f"graph 30d 统计不符：{graph.get('total_in_window')}/{graph.get('truncated')}")
        items = graph.get("items") or []
        keys = {"msg_id", "from", "to", "ts", "received_at", "via", "preview"}
        expect(len(items) == 11 and all(set(it) == keys for it in items), f"graph items/字段集不符：{len(items)}")
        expect(all("body" not in it and len(it["preview"]) <= 80 and "\n" not in it["preview"] and "\r" not in it["preview"] for it in items), "graph 响应不得含 body 键且 preview 单行 ≤80 字")
        ids = {it["msg_id"] for it in items}
        expect(not ({"b53res-0001", "b53sync-0001", "b53self-0001"} & ids), f"graph 未过滤 result/sync-result/from==to：{sorted(ids)}")
        expect(all(it["via"] in ("send", "inbox") and it["from"] != it["to"] for it in items), "graph item 方向/自消息过滤失败")
        stats = graph.get("seat_stats") or {}; zero = stats.get("w-route-zero") or {}
        expect(zero.get("total") == 0 and "online" in zero and "liveness" in zero, f"seat_stats 未补齐零消息活跃席位/canonical 状态：{zero}")
        expect((stats.get("w-route-alice") or {}).get("sent") == 11 and (stats.get("w-route-bob") or {}).get("received") == 10 and (stats.get("w-route-cold") or {}).get("received") == 1, f"seat_stats 聚合不符：{stats}")
        dirty_ids = {"b53comma-0001", "b53arch-0001", "b53ext-0001"}
        expect(not (dirty_ids & ids), f"graph 未过滤逗号群发/软归档/跨 Space 脏样例：{sorted(dirty_ids & ids)}")
        dirty_seats = {"w-route-bob,w-route-cold", "w-route-archived", "webui-gateway"}
        expect(not (dirty_seats & set(stats)), f"graph seat_stats 混入非法席位：{sorted(dirty_seats & set(stats))}")
        expect(graph.get("total_in_window") == 11, f"脏样例污染 total_in_window：{graph.get('total_in_window')}")
        st, g5 = get(gpath + "?limit=5"); g5_items = g5.get("items") or []
        expect(st == 200 and g5.get("limit") == 5 and g5.get("truncated") is True and len(g5_items) == 5 and g5.get("total_in_window") == 11 and len({it["msg_id"] for it in g5_items}) == 5, f"graph limit=5 响应不符：{st} {g5}")
        expect("b53cold-0001" in {it["msg_id"] for it in g5_items}, f"按席保底配额未保住冷门席：{g5_items}")
        st, g7 = get(gpath + "?days=7")
        expect(st == 200 and g7.get("days") == 7 and g7.get("total_in_window") == 10 and "b53old-0001" not in {it["msg_id"] for it in g7.get("items") or []}, f"graph days=7 窗口/排除旧信失败：{g7.get('days')}/{g7.get('total_in_window')}")
        st, m = get(mpath + "/b53hot-0001")
        mkeys = {"msg_id", "ns", "from", "to", "from_ns", "via", "body", "reply_to",
                 "ts", "received_at", "origin_instance", "sender_name", "to_name", "from_ns_name"}
        expect(st == 200 and set(m) == mkeys and m.get("from") == "w-route-alice" and m.get("to") == "w-route-bob"
               and m.get("from_ns") == ns and m.get("via") == "send" and m.get("body") == "line1\nline2\r\n" + "长" * 100
               and m.get("sender_name") == "w-route-alice" and m.get("to_name") == "w-route-bob"
               and m.get("from_ns_name") == ns, f"messages/<msg_id> 不符：{st} {m}")
        st_x, bx = get("/api/ns/b53-other/messages/b53hot-0001"); st_n, bn = get(mpath + "/nope-0001")
        expect(st_x == 404 and st_n == 404 and bx == bn and _b62_v2e(bx, "not_found", "message_not_found"), f"跨 ns/不存在 404 同形且为 v2 not_found 信封：{st_x} {bx} / {st_n} {bn}")
        st_i, bi = get(mpath + "/bad")
        expect(st_i == 400 and _b62_v2e(bi, "bad_request", "invalid_msg_id"), f"非法 msg_id 应 400 bad_request（invalid_msg_id）：{st_i} {bi}")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）
def case_webui_dashboard_param_matrix(env: Env) -> None:
    """R4 看板增强参数矩阵与零填充：1d/7d/30d+hour/day 合法组合 200、30d+hour 显式 400、非法参数 400、零填充与回显。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import urllib.request
    import urllib.error
    import sqlite3
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        # 1. 种子数据：插入 1 条归档消息，用于检验 buckets 零填充
        arch_db = data_dir / "archive.db"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if arch_db.exists():
                break
            time.sleep(0.2)
        expect(arch_db.exists(), f"archive.db 未就绪：{arch_db}")
        now_t = time.time()
        past_iso = time.strftime("%Y-%m-%dT%H:00:00+08:00", time.localtime(now_t - 7200))
        con = sqlite3.connect(str(arch_db))
        try:
            seed_message(con, msg_id="msg-dash-001", ns="mqtt-agent", topic="test",
                         direction="send", from_id="w-dash-a", to_id="w-dash-b",
                         body="dash-test", reply_to=None, ts=past_iso,
                         received_at=past_iso, insert_ignore=True)
        finally:
            con.close()
        # 2. 合法组合断言 200 + window_echo + granularity 回显 + 零填充验证
        valid_matrix = [
            ("1d", "hour", "1d", "hour"),
            ("1d", "day", "1d", "day"),
            ("7d", "day", "7d", "day"),
            ("30d", "day", "30d", "day"),
            ("24h", "hour", "24h", "hour"),
            # B8 R-1：补 7d+hour（后端本就合法）与 auto 全档（V-1-1 组合合法性）。
            ("7d", "hour", "7d", "hour"),
            ("1d", "auto", "1d", "hour"),
            ("7d", "auto", "7d", "day"),
            ("30d", "auto", "30d", "day"),
        ]
        for win, gran, exp_win, exp_gran in valid_matrix:
            url = f"http://127.0.0.1:{port}/api/metrics?window={win}&granularity={gran}"
            req = urllib.request.Request(url, headers=_auth_headers(port))   # A-6a：受保护端点
            try:
                with urllib.request.urlopen(req, timeout=3) as resp:
                    expect(resp.status == 200, f"端点 {url} 预期 200，实为 {resp.status}")
                    data = json.loads(resp.read().decode("utf-8"))
            except Exception as exc:
                raise CaseError(f"端点 {url} 请求异常：{type(exc).__name__}: {exc}")
            expect(data.get("window_echo") == exp_win,
                   f"R4 契约断言：window_echo 必须原样回显传入 window={exp_win}，实为 {data.get('window_echo')}")
            expect(data.get("granularity") == exp_gran,
                   f"R4 契约断言：granularity 必须回显 {exp_gran}，实为 {data.get('granularity')}")
            buckets = data.get("buckets") or []
            expect(isinstance(buckets, list) and len(buckets) > 0,
                   f"端点 {url} buckets 必须返回非空数组：{buckets}")
            if gran == "auto":
                # auto 全档：回显已断（exp_gran），桶数与对应显式粒度同口径。
                if exp_gran == "hour":
                    expect(len(buckets) >= 24,
                           f"B8 auto({win})→hour 桶数应≥24，实为 {len(buckets)}")
                elif win == "7d":
                    expect(len(buckets) == 8,
                           f"B8 auto(7d)→day 桶数应=8，实为 {len(buckets)}")
                elif win == "30d":
                    expect(len(buckets) == 31,
                           f"B8 auto(30d)→day 桶数应=31，实为 {len(buckets)}")
            elif win == "1d" and gran == "hour":
                expect(len(buckets) >= 24, f"1d/hour 必须返回至少 24 个按小时划分的桶，实为 {len(buckets)}")
                has_zero = any(b.get("messages") == 0 for b in buckets)
                expect(has_zero, "R4 零填充未实证：1d/hour buckets 必须对无消息时间档补 0 填充")
                for b in buckets:
                    expect("t" in b and "messages" in b, f"bucket 必须包含 t 和 messages：{b}")
            elif win == "7d" and gran == "hour":
                # B8 R-1（V-1-1 ③）：7d+hour 合法；闭区间零填充 = 169 桶。
                expect(len(buckets) == 169,
                       f"B8 7d+hour 必须对齐闭区间 169 桶（今天+168 小时），实为 {len(buckets)}")
            elif win == "7d" and gran == "day":
                expect(len(buckets) == 8, f"R4 7d 天粒度必须对齐闭区间 8 桶（今天+7天），实为 {len(buckets)}")
            elif win == "30d" and gran == "day":
                expect(len(buckets) == 31, f"R4 30d 天粒度必须对齐闭区间 31 桶（今天+30天），实为 {len(buckets)}")
        # 3. 显式失败断言 400（30d+hour 强制收敛拒绝，非法粒度/非法 window/超大窗口防 DoS）
        invalid_urls = [
            f"http://127.0.0.1:{port}/api/metrics?window=30d&granularity=hour",
            f"http://127.0.0.1:{port}/api/metrics?window=7d&granularity=week",
            f"http://127.0.0.1:{port}/api/metrics?window=1d&granularity=minute",
            f"http://127.0.0.1:{port}/api/metrics?window=7x&granularity=day",
            f"http://127.0.0.1:{port}/api/metrics?window=invalid",
            f"http://127.0.0.1:{port}/api/metrics?window=100000d",
        ]
        for url in invalid_urls:
            req = urllib.request.Request(url, headers=_auth_headers(port))   # A-6a：受保护端点
            try:
                with urllib.request.urlopen(req, timeout=3) as resp:
                    raise CaseError(f"端点 {url} 应返回 400，却返回 {resp.status}")
            except urllib.error.HTTPError as exc:
                expect(exc.code == 400, f"端点 {url} 必须返回 HTTP 400，实为 {exc.code}")
                err_body = exc.read().decode("utf-8")
                try:
                    err_json = json.loads(err_body)
                    expect("error" in err_json, f"HTTP 400 响应体必须包含 error 字段：{err_body}")
                except json.JSONDecodeError:
                    raise CaseError(f"HTTP 400 响应非 JSON：{err_body}")
            except Exception as exc:
                raise CaseError(f"端点 {url} 异常（工作线程崩溃）：{type(exc).__name__}: {exc}")
        req_health = urllib.request.Request(f"http://127.0.0.1:{port}/api/health")
        with urllib.request.urlopen(req_health, timeout=3) as resp:
            expect(resp.status == 200, "gateway 在参数矩阵测试后健康检查失败")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）
def case_b8_webui_defcatch_887(env: Env) -> None:
    """B8 R-7（V-7-1）：webui 防御 catch 覆盖腿（批12 M1b 重锚）。
    单池形态下 ensure_pool 只加载 public/webui-gateway：预置坏 toml ⇒
    `_ensure_identity` load_config 抛 ⇒ log+返回 None ⇒ pool 空、进程健康。
    断言：health 200、pool=[]、进程未退出、坏 toml 不删、日志含 load_config
    且无 Traceback、/api/namespaces 不 500。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    bad_path = env.home_root / "identities" / "public" / "webui-gateway.toml"
    bad_path.parent.mkdir(parents=True, exist_ok=True)
    bad_path.write_text("broken = [ not toml\n", encoding="utf-8")
    port = _free_port()
    p, port, data_dir = _acquire_webui(env, port=port, extra_args=["--rescan", "1"])
    try:
        tok = _a6a_token(data_dir)
        st, health_raw = _a6a_http(port, "/api/health", method="GET")
        expect(st == 200, f"B8 R-7 health 应 200，实得 {st}")
        try:
            health = json.loads(health_raw) if isinstance(health_raw, str) else health_raw
        except ValueError:
            health = None
        pool = health.get("pool") if isinstance(health, dict) else None
        expect(isinstance(pool, list),
               f"B8 R-7 health.pool 形状异常：{health_raw}")
        expect(pool == [],
               f"B8 R-7 坏 toml 下 pool 必须为空（catch 跳过建池）：{pool}")
        expect(p.poll() is None, "B8 R-7 webui 进程已退出（catch 未兜住）")
        st, data = _a6b_json(port, "/api/namespaces", tok)
        expect(st == 200, f"B8 R-7 /api/namespaces 应 200，实得 {st}: {data}")
        expect(bad_path.exists(), "B8 R-7 坏 toml 被删除（枚举容错不得清文件）")
        # 日志在 stdout 块缓冲里：先停进程再读，避免假红（批7 见证同坑）。
        p.terminate()
        try:
            p.wait(timeout=10)
        except Exception:
            pass
        log_path = env.tmp / f"webui-{port}.log"
        log_text = ""
        if log_path.exists():
            log_text = log_path.read_text(encoding="utf-8", errors="replace")
        expect("Traceback" not in log_text,
               f"B8 R-7 webui 日志出现 Traceback：{log_text[-400:]}")
        expect("load_config" in log_text,
               f"B8 R-7 未观察到 load_config 失败日志（catch 路径未被走到）："
               f"pool={pool} log={log_text[-300:]}")
    finally:
        p.terminate()
        try:
            bad_path.unlink(missing_ok=True)   # 防污染后续格的 public 池身份
        except OSError:
            pass
def case_webui_read_idempotent_readonly(env: Env) -> None:
    """R7 POST /read 幂等与席位库只列不修：两次调用第二次 marked=0、D5 边界不碰其他席位库、谓词口径严格。"""
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import urllib.request
    import urllib.error
    import sqlite3
    rc, _, _ = env.register("w-read-alice", ns="mqtt-agent")
    expect(rc == 0, "register w-read-alice 失败")
    rc, _, _ = env.register("w-read-bob", ns="mqtt-agent")
    expect(rc == 0, "register w-read-bob 失败")
    _seed_card(env, "mqtt-agent", "w-read-alice")
    _seed_card(env, "mqtt-agent", "w-read-bob")
    cfg_alice = _cfg_of(env, "w-read-alice", ns="mqtt-agent")
    cfg_bob = _cfg_of(env, "w-read-bob", ns="mqtt-agent")
    port = _free_port()          # B3-①：运行时取空闲端口（双席并发不互踩）
    p, port, data_dir = _acquire_webui(env, port=port)
    try:
        _wait_card_archived(port, "mqtt-agent", "w-read-alice")
        _wait_card_archived(port, "mqtt-agent", "w-read-bob")
        # 1. 产生池未读：alice 跨 ns 发给 public/webui-gateway
        from matrix.core import mqtt_send_message
        mqtt_send_message(env, cfg_alice, "webui-gateway",
                          "msg-to-gateway-for-read-test", to_ns="public")
        # 信件 2：alice 发给 bob 独立席位（裸 pull 不带 --deliver，入库 read=0）
        pull_out = env.tmp / "w-read-bob-rx.log"
        pull_p = spawn_receiver(env, cfg_bob, timeout="12", deliver=False,
                                out_path=pull_out)
        wait_online(env, cfg_bob, "w-read-bob")
        mqtt_send_message(env, cfg_alice, "w-read-bob", "msg-for-bob-seat")
        pull_p.wait(timeout=15)
        bob_inbox = env.data_root / "mqtt-agent" / "w-read-bob" / "inbox.db"
        expect(bob_inbox.exists(), f"bob inbox 不存在：{bob_inbox}")
        con_bob = sqlite3.connect(str(bob_inbox))
        bob_row_before = con_bob.execute(
            "SELECT id, read FROM messages WHERE body='msg-for-bob-seat'"
        ).fetchone()
        con_bob.close()
        expect(bob_row_before is not None, "bob inbox 未找到目标消息")
        bob_mid, bob_read_before = bob_row_before
        expect(bob_read_before == 0, f"bob 初始消息状态必须为未读（read=0），实为 {bob_read_before}")
        time.sleep(1.0)
        # 2. 鉴权先于 CSRF：无 token ⇒ 401（v0.4.0 A-6a：鉴权先于 CSRF，无 token ⇒ 401）
        #    ⚠️ 原断言为「无 X-WebUI 头必须 403」。A-6a 起 do_POST 先过 _require_auth
        #    （401）再判 _csrf_ok（403）⇒ 无 token 的请求根本走不到 CSRF 判定，
        #    期望值由 403 改为 401；「无 CSRF 头 ⇒ 403」的语义由第 3/4 步
        #    （带 Bearer 的合法请求）间接覆盖。
        read_url = f"http://127.0.0.1:{port}/api/ns/public/read"
        req_csrf = urllib.request.Request(read_url, data=b"{}", headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req_csrf, timeout=3) as resp:
                raise CaseError(f"POST /read 无 token 必须返回 401，实为 {resp.status}")
        except urllib.error.HTTPError as exc:
            expect(exc.code == 401,
                   f"v0.4.0 A-6a：鉴权先于 CSRF，无 token ⇒ 401（原期望 403），实为 {exc.code}")
        # 3. 第一次合法 POST /read：标读成功，marked >= 1
        req_read1 = urllib.request.Request(
            read_url,
            data=b"{}",
            headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"})
        )
        with urllib.request.urlopen(req_read1, timeout=3) as resp:
            expect(resp.status == 200, f"第一次 POST /read 失败：{resp.status}")
            data1 = json.loads(resp.read().decode("utf-8"))
        marked1 = data1.get("marked")
        expect(isinstance(marked1, int) and marked1 >= 1,
               f"R7 首次标读未实证：返回 marked 必须 >= 1，实为 {marked1}（{data1}）")
        # 4. 第二次合法 POST /read：幂等性断言，marked 必须严格为 0
        req_read2 = urllib.request.Request(
            read_url,
            data=b"{}",
            headers=_auth_headers(port, {"Content-Type": "application/json", "X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}"})
        )
        with urllib.request.urlopen(req_read2, timeout=3) as resp:
            expect(resp.status == 200, f"第二次 POST /read 失败：{resp.status}")
            data2 = json.loads(resp.read().decode("utf-8"))
        marked2 = data2.get("marked")
        expect(marked2 == 0,
               f"R7 幂等性断言未实证：第二次标读已无未读信，marked 必须严格为 0，实为 {marked2}")
        # 5. D5 席位库只列不修断言：bob 的 inbox.db 绝不被跨库篡改
        con_bob = sqlite3.connect(str(bob_inbox))
        bob_row_after = con_bob.execute(
            "SELECT id, read FROM messages WHERE body='msg-for-bob-seat'"
        ).fetchone()
        con_bob.close()
        expect(bob_row_after is not None, "bob inbox 消息丢失")
        expect(bob_row_after[1] == bob_read_before == 0,
               f"D5 边界破坏（严重事故）：POST /read 侵入了独立席位 bob 的 inbox.db！"
               f"read 由 {bob_read_before} 被篡改为 {bob_row_after[1]}")
    finally:
        pass  # 批18 T2 粘性池：p 归池不随格终止（worker 退出由 Env.cleanup 统一收割）
# ================================================================ v0.3.0 新增
def case_webui_overview_exclude_sample(env: Env) -> None:
    """R1 概览事件流排除 sample（spec §一接缝：recent_events(limit, exclude_kinds)）。
    可证伪锚（合并前红 ⇒ 合并后绿）：
      ① 服务端排除：/api/overview 的 events 里 sample 数 = 0，且含真实业务事件
         （旧实现 recent_events(10) 无 kind 过滤 ⇒ sample 占满 ⇒ 红）；
      ② 排除只作用于概览路径：/api/events（events_page，不动）仍可查到 sample
         ——「events_page 不动」是既定裁决，断言它没被顺手改掉；
      ③ 排除后真事件不再被挤出：写入 sample × N 后，最近的 receive 事件仍出现在
         overview.events 里（旧实现下会被 sample 挤出 ⇒ 红）。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import urllib.request
    import urllib.error
    import sqlite3
    # P2-2（task 互审 aa71b2b1）：用空闲端口而非固定端口——
    # 两席 scratch 矩阵并发时会互踩固定端口（task 已有两次撞 18830 事故在账）。
    port = _free_port()
    p, port, data_dir = _spawn_webui_port(env, port=port)
    try:
        arch_db = data_dir / "archive.db"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if arch_db.exists():
                break
            time.sleep(0.2)
        expect(arch_db.exists(), f"archive.db 未就绪：{arch_db}")
        # 1. 造事件：10 条 sample（比 limit=10 多一条，确保能挤掉真事件）+ 2 条业务事件
        now = time.time()
        con = sqlite3.connect(str(arch_db))
        try:
            rows = []
            for i in range(12):
                at = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                                   time.localtime(now - 60 * i))
                rows.append(("sample", "mqtt-agent",
                             '{"online_ai": 1, "total_ai": 2}', at))
            # 业务事件插在 sample 之后（id 更大 ⇒ 排序更靠前 ⇒ 必须出现在前 10）
            for i in range(2):
                at = time.strftime("%Y-%m-%dT%H:%M:%S+08:00",
                                   time.localtime(now + 60))
                rows.append(("receive", "mqtt-agent",
                             '{"from": "w-r1-a", "to": "human-user",'
                             f' "msg_id": "r1-biz-{i}"}}', at))
            for kind, ns, detail, at in rows:
                seed_event(con, kind, ns, detail, at=at)
        finally:
            con.close()
        # 2. /api/overview：events 中不得有 sample，且必须有真实业务事件
        url = f"http://127.0.0.1:{port}/api/overview"
        try:
            # A-6a：受保护端点 ⇒ Request + Bearer
            with urllib.request.urlopen(
                    urllib.request.Request(url, headers=_auth_headers(port)),
                    timeout=5) as resp:
                expect(resp.status == 200, f"/api/overview 预期 200，实为 {resp.status}")
                data = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            raise CaseError(f"/api/overview 请求异常：{type(exc).__name__}: {exc}")
        events = data.get("events")
        expect(isinstance(events, list),
               f"/api/overview 的 events 必须是数组：{type(events).__name__}")
        kinds = [str(e.get("kind")) for e in events]
        n_sample = kinds.count("sample")
        expect(n_sample == 0,
               f"R1 排除未生效：/api/overview 的 events 仍含 {n_sample} 条 sample"
               f"（kinds={kinds}）——概览取回后不得再出现 sample")
        expect("receive" in kinds,
               f"R1 排除生效后真事件仍被挤出：overview.events 的 kinds={kinds}，"
               f"应含 receive（造了 2 条业务事件，sample 12 条）")
        expect(len(events) <= 10,
               f"/api/overview 的 events 应受 limit=10 约束，实为 {len(events)} 条")
        # 3. events_page 不动：/api/events 不带 kind 参数时 sample 仍可能出现
        #    （「排除只作用于概览路径」是既定裁决；前端兜底不变量不得被破坏）
        url2 = f"http://127.0.0.1:{port}/api/events?limit=50"
        try:
            # A-6a：受保护端点 ⇒ Request + Bearer
            with urllib.request.urlopen(
                    urllib.request.Request(url2, headers=_auth_headers(port)),
                    timeout=5) as resp:
                expect(resp.status == 200, f"/api/events 预期 200，实为 {resp.status}")
                data2 = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            raise CaseError(f"/api/events 请求异常：{type(exc).__name__}: {exc}")
        ev2 = data2.get("events")
        expect(isinstance(ev2, list) and ev2,
               f"/api/events 应返回非空 events 数组：{ev2}")
        kinds2 = [str(e.get("kind")) for e in ev2]
        expect("sample" in kinds2,
               f"events_page 被误改：/api/events（无 kind 参数）应仍能查到 sample"
               f"（既定裁决=events_page 不动、排除只作用于概览路径），实得 kinds={kinds2}")
        # 4. 排除后 sample 仍可按 kind 直查（审计入口保留，spec §一裁决）
        url3 = f"http://127.0.0.1:{port}/api/events?kind=sample&limit=5"
        try:
            # A-6a：受保护端点 ⇒ Request + Bearer
            with urllib.request.urlopen(
                    urllib.request.Request(url3, headers=_auth_headers(port)),
                    timeout=5) as resp:
                expect(resp.status == 200,
                       f"/api/events?kind=sample 预期 200，实为 {resp.status}")
                data3 = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            raise CaseError(f"/api/events?kind=sample 请求异常：{type(exc).__name__}: {exc}")
        ev3 = data3.get("events")
        expect(isinstance(ev3, list) and ev3,
               f"/api/events?kind=sample 应可直查 sample 事件（审计入口保留）：{ev3}")
        expect(all(str(e.get("kind")) == "sample" for e in ev3),
               f"/api/events?kind=sample 返回了非 sample 事件："
               f"{[e.get('kind') for e in ev3]}")
    finally:
        p.terminate()
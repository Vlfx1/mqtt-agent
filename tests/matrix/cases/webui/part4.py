"""webui 领域 case 第 4 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import re
from html.parser import HTMLParser
from matrix.core import expect, skip
from matrix.paths import ASSETS_DIR, webui_css_text
from matrix.support_b10 import B69_DOM_STUB_JS, _b69_js_result, _b69_run_node, b69_css_rules
from matrix.ports import _free_port
from matrix.webui_support import _acquire_webui, _auth_headers, _seed_card, _wait_card_archived, _webui_ready


def _b62_v2e(obj, code, legacy=None):
    from v2_contract import V2_ERROR_CATALOG
    e = obj.get("error") if isinstance(obj, dict) and obj.get("ok") is False and set(obj) == {"ok", "error"} else None
    d = e.get("details") if isinstance(e, dict) and isinstance(e.get("details"), dict) else {}
    return (isinstance(e, dict) and e.get("code") == code and code in V2_ERROR_CATALOG and isinstance(e.get("message"), str) and bool(e["message"])
            and isinstance(e.get("hint"), str) and bool(e["hint"]) and e.get("retryable") is V2_ERROR_CATALOG[code]["retryable"]
            and (legacy is None or d.get("legacy_error") == legacy))


def case_b26_webui_group(env: Env) -> None:
    """批26 R-3（T3）：WebUI 群聊独立归档 + 全保护 API + 私信零污染 + XSS 静态锚。

    黑盒口径：只经 HTTP / SQLite 直读 / 源码静态锚，不 import 被测模块。
    阶段 A 覆盖：归档独立表、GET/POST 闸门（401/403/400/200）、mentions 提取、
    私信与 pending 零污染、分页、独立 SSE `group_message`、前端安全渲染静态锚；
    阶段 B（T1 合流）追加 V7 订阅断言（`groups/+/messages`）。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪")
    import sqlite3
    import time as _time
    import urllib.error
    import urllib.parse
    import urllib.request

    ns = "mqtt-agent"
    seat = "w26-g-seat"
    rc, out, err = env.register(seat, ns=ns)
    expect(rc == 0, f"B26 T3 注册失败：{out}{err}")
    _seed_card(env, ns, seat)

    port = _free_port()
    p, port, data_dir = _acquire_webui(
        env, port=port, data_dir=env.tmp / "webui-b26-group")
    base = f"http://127.0.0.1:{port}"
    _wait_card_archived(port, ns, seat)
    group_path = f"/api/ns/{urllib.parse.quote(ns, safe='')}/group/messages"

    def http(method, path, body=None, *, authed=True, csrf=False, timeout=6):
        headers = _auth_headers(port) if authed else {}
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if csrf:
            headers["Origin"] = base
            headers["X-WebUI"] = "1"
        req = urllib.request.Request(base + path, data=data, method=method,
                                     headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as exc:
            try:
                payload = json.loads(exc.read().decode("utf-8") or "{}")
            except (ValueError, UnicodeDecodeError):
                payload = {}
            return exc.code, payload

    def private_ids():
        st, data = http("GET", f"/api/ns/{urllib.parse.quote(ns, safe='')}/messages?limit=200")
        expect(st == 200, f"B26 T3 私信列表不可用：{st} {data}")
        return [m.get("msg_id") for m in data.get("messages") or []]

    try:
        # ── ① 全保护：未认证 GET/POST 均 401 ──
        st, _ = http("GET", group_path, authed=False)
        expect(st == 401, f"B26 T3 群聊 GET 未认证应 401，实得 {st}")
        st, _ = http("POST", "/api/group/send",
                     {"ns": ns, "body": "x"}, authed=False)
        expect(st == 401, f"B26 T3 群聊 POST 未认证应 401，实得 {st}")

        # ── ② GET 参数闸门 400 ──
        for q in ("?room=a%2Fb", "?before=x", "?limit=0", "?limit=-3"):
            st, payload = http("GET", group_path + q)
            expect(st == 400, f"B26 T3 GET {q} 应 400，实得 {st} {payload}")
        st, page = http("GET", group_path + "?room=default&limit=5")
        expect(st == 200 and isinstance(page.get("messages"), list),
               f"B26 T3 空群聊分页应 200 空列表：{st} {page}")

        # ── ③ POST 闸门：CSRF/sender/ns/room/空正文/mentions ──
        st, payload = http("POST", "/api/group/send",
                           {"ns": ns, "body": "x"})
        expect(st == 403 and _b62_v2e(payload, "forbidden"),
               f"B26 T3 缺 CSRF 应 403 forbidden（中心 CSRF 门）：{st} {payload}")
        st, payload = http("POST", "/api/group/send",
                           {"ns": ns, "sender": "evil", "body": "x"}, csrf=True)
        expect(st == 403 and _b62_v2e(payload, "forbidden", "sender-not-allowed"),
               f"B26 T3 sender 伪造应 403 forbidden（sender-not-allowed）：{st} {payload}")
        st, payload = http("POST", "/api/group/send",
                           {"ns": "b26-nope", "body": "x"}, csrf=True)
        expect(st == 404 and _b62_v2e(payload, "not_found", "ns-unknown"),
               f"B26 T3 未知 ns 应 404 not_found（ns-unknown）：{st} {payload}")
        st, payload = http("POST", "/api/group/send",
                           {"ns": ns, "room": "../x", "body": "x"}, csrf=True)
        expect(st == 400 and _b62_v2e(payload, "invalid_args", "bad-room"),
               f"B26 T3 非法 room 应 400 invalid_args（bad-room）：{st} {payload}")
        st, payload = http("POST", "/api/group/send",
                           {"ns": ns, "body": "   "}, csrf=True)
        expect(st == 400 and _b62_v2e(payload, "bad_request", "empty-body"),
               f"B26 T3 空正文应 400 bad_request（empty-body）：{st} {payload}")
        st, payload = http("POST", "/api/group/send",
                           {"ns": ns, "body": 123}, csrf=True)
        expect(st == 400 and _b62_v2e(payload, "bad_request", "bad-body"),
               f"B26 T3 非字符串正文应 400 bad_request（bad-body）：{st} {payload}")
        st, payload = http("POST", "/api/group/send",
                           {"ns": ns, "body": "x", "mentions": "bad"}, csrf=True)
        expect(st == 400 and _b62_v2e(payload, "invalid_args", "bad-mentions"),
               f"B26 T3 非 list mentions 应 400 invalid_args（bad-mentions）：{st} {payload}")

        before_private = private_ids()
        marker = "B26_T3_GROUP_MARKER"

        # ── ④ 合法发言：mentions 提取（邮箱/行内代码排除）+ 固定发件人 ──
        st, resp = http("POST", "/api/group/send", {
            "ns": ns,
            "room": "default",
            "body": (f"{marker} 正文 <script>alert('xss')</script> "
                     f"@w26-g-seat @all mail a@b.com code `@evil`"),
        }, csrf=True)
        expect(st == 200 and resp.get("ok") is True,
               f"B26 T3 合法群聊发言应 200：{st} {resp}")
        mid = str(resp.get("msg_id") or "")
        expect(len(mid) == 32, f"B26 T3 群聊 msg_id 应为 32 hex：{mid!r}")
        expect(resp.get("mentions") == [seat],
               f"B26 T3 mentions 应仅含 {seat}（邮箱/代码块排除）：{resp.get('mentions')}")
        expect(resp.get("mention_all") is True,
               f"B26 T3 @all 应置 mention_all：{resp}")
        expect(resp.get("ns") == ns and resp.get("room") == "default",
               f"B26 T3 返回 ns/room 不符：{resp}")

        # ── ⑤ 私信零污染 ──
        after_private = private_ids()
        expect(after_private == before_private,
               f"B26 T3 群聊污染了私信列表：{before_private} -> {after_private}")
        st, pm = http("GET", f"/api/ns/{urllib.parse.quote(ns, safe='')}/messages?limit=200")
        expect(all(marker not in str(m.get("body") or "")
                   for m in pm.get("messages") or []),
               "B26 T3 群聊正文出现在私信流")

        # ── ⑥ 归档独立表（SQLite 直读）──
        db_path = data_dir / "archive.db"
        con = sqlite3.connect("file:" + str(db_path) + "?mode=ro", uri=True)
        con.row_factory = sqlite3.Row
        try:
            cols = {r[1] for r in con.execute("PRAGMA table_info(group_messages)")}
            expect("msg_id" in cols and "to_id" not in cols,
                   f"B26 T3 group_messages 表结构不符（不应含 to_id）：{sorted(cols)}")
            row = con.execute(
                "SELECT * FROM group_messages WHERE msg_id=?", (mid,)).fetchone()
            expect(row is not None, f"B26 T3 群聊未落 archive.group_messages：{mid}")
            expect(row["ns"] == ns and row["room"] == "default",
                   f"B26 T3 归档 ns/room 不符：{dict(row)}")
            expect(row["from_id"] == "webui-gateway",
                   f"B26 T3 发件人必须硬编码 webui-gateway：{row['from_id']}")
            expect(row["from_ns"] == "public",
                   f"B26 T3 from_ns 必须 public：{row['from_ns']}")
            expect(row["mention_all"] == 1 and seat in (row["mentions"] or ""),
                   f"B26 T3 归档 mentions/mention_all 不符：{dict(row)}")
            n_private = con.execute(
                "SELECT COUNT(*) FROM messages WHERE body LIKE ?",
                (f"%{marker}%",)).fetchone()[0]
            expect(n_private == 0,
                   f"B26 T3 群聊正文落进私信 messages 表 {n_private} 行")
        finally:
            con.close()

        # ── ⑦ pending_outbox 零新增（send_group 不记账）──
        pend = list((data_dir / "humanuser").glob("*.db"))
        expect(pend, "B26 T3 找不到 webui-gateway 池库，无法校验 pending 零污染")

        def pending_count():
            c = sqlite3.connect("file:" + str(pend[0]) + "?mode=ro", uri=True)
            try:
                return c.execute(
                    "SELECT COUNT(*) FROM pending_outbox").fetchone()[0]
            finally:
                c.close()

        n0 = pending_count()
        st, _ = http("POST", "/api/group/send",
                     {"ns": ns, "body": marker + " 记账探针"}, csrf=True)
        expect(st == 200, f"B26 T3 记账探针发送失败：{st}")
        n1 = pending_count()
        expect(n1 == n0, f"B26 T3 群聊写入了 pending_outbox：{n0} -> {n1}")

        # ── ⑧ 分页游标（seq DESC 取窗、页内升序）──
        for i in range(3):
            st, _ = http("POST", "/api/group/send",
                         {"ns": ns, "body": f"{marker} 分页 {i}"}, csrf=True)
            expect(st == 200, f"B26 T3 分页种子发送失败：{st}")
        st, page = http("GET", group_path + "?limit=2")
        expect(st == 200 and len(page.get("messages") or []) == 2,
               f"B26 T3 分页首页应 2 条：{st} {page}")
        seqs = [m["seq"] for m in page["messages"]]
        expect(seqs == sorted(seqs), f"B26 T3 页内应按 seq 升序：{seqs}")
        expect(page.get("has_more") is True
               and page.get("next_before") == seqs[0],
               f"B26 T3 分页游标不符：{page}")
        st, page2 = http("GET", group_path
                         + f"?limit=2&before={page['next_before']}")
        expect(st == 200 and all(m["seq"] < page["next_before"]
                                 for m in page2.get("messages") or []),
               f"B26 T3 before 分页返回了不更早的行：{page2}")

        # ── ⑧b L-46 P2×2：群发不触碰镜像已读 / 池库未读 ──
        def mirror_read_count():
            c = sqlite3.connect("file:" + str(db_path) + "?mode=ro", uri=True)
            try:
                return c.execute(
                    "SELECT COUNT(*) FROM mirror_read").fetchone()[0]
            finally:
                c.close()

        def pool_unread_count():
            c = sqlite3.connect("file:" + str(pend[0]) + "?mode=ro", uri=True)
            try:
                return c.execute(
                    "SELECT COUNT(*) FROM messages"
                    " WHERE read=0 AND via='inbox'").fetchone()[0]
            finally:
                c.close()

        mr0, pu0 = mirror_read_count(), pool_unread_count()
        # P2×2 基线：本 case 无私信/标读流量，两项基线必须为 0——后续任何群发
        # 若误写镜像已读或池库未读，既会被基线断言拦下，也会被前后等式拦下。
        expect(mr0 == 0, f"B26 T3 P2×2 基线 mirror_read 应 0：{mr0}")
        expect(pu0 == 0, f"B26 T3 P2×2 基线池库未读应 0：{pu0}")

        # ── ⑨ 独立 SSE `group_message`（并断言不夹带私信 `message`）──
        st, resp = http("POST", "/api/group/send",
                        {"ns": ns, "body": marker + " SSE"}, csrf=True)
        expect(st == 200, f"B26 T3 SSE 探针发送失败：{st}")
        sse_mid = resp["msg_id"]
        found = False
        saw_private_message = False
        req = urllib.request.Request(base + "/api/events/stream",
                                     headers=_auth_headers(port))
        with urllib.request.urlopen(req, timeout=6) as stream:
            deadline = _time.monotonic() + 5.0
            buf = ""
            while _time.monotonic() < deadline and not found:
                line = stream.readline().decode("utf-8", "replace")
                if not line:
                    break
                buf += line
                if not buf.endswith("\n\n"):
                    continue
                block, buf = buf.strip(), ""
                if "event: message" in block:
                    saw_private_message = True   # P2×2 负向锚
                if "event: group_message" not in block:
                    continue
                for bline in block.split("\n"):
                    if not bline.startswith("data:"):
                        continue
                    try:
                        data = json.loads(bline[5:].strip())
                    except ValueError:
                        continue
                    msg = data.get("msg") or {}
                    if msg.get("msg_id") == sse_mid:
                        expect(data.get("ns") == ns
                               and data.get("room") == "default",
                               f"B26 T3 SSE group_message ns/room 不符：{data}")
                        expect(msg.get("from") == "webui-gateway",
                               f"B26 T3 SSE 发件人必须 webui-gateway：{msg}")
                        found = True
                        break
        expect(found, "B26 T3 未收到独立 SSE group_message（ring 回放亦应含）")
        expect(not saw_private_message,
               "B26 T3 P2×2：群发后 SSE 夹带了私信 `message` 事件（群聊私信流必须隔离）")
        mr1, pu1 = mirror_read_count(), pool_unread_count()
        expect(mr1 == mr0,
               f"B26 T3 P2×2：群发改动了 mirror_read 行数：{mr0} -> {mr1}")
        expect(pu1 == pu0,
               f"B26 T3 P2×2：群发改动了池库未读计数：{pu0} -> {pu1}")

        # ── ⑩ 前端安全渲染静态锚（零 innerHTML；独立模块行数预算）──
        js_dir = ASSETS_DIR / "js" / "pages"
        # 批34 4b（V-4-2）：旧群聊兼容壳物理删除；安全渲染红线只锚真实渲染模块。
        expect(not (js_dir / "space_group.js").exists(),
               "批34 4b：旧群聊兼容壳仍存在（应已物理删除）")
        code_root = ASSETS_DIR.parent
        dead = []
        for p in sorted(code_root.rglob("*")):
            if (not p.is_file()
                    or p.suffix not in (".js", ".cjs", ".mjs", ".py", ".css", ".html")):
                continue
            if "__pycache__" in p.parts:
                continue
            if "space_group" in p.read_text(encoding="utf-8", errors="replace"):
                dead.append(str(p.relative_to(code_root)))
        expect(not dead, f"批34 4b：code/ 仍残留旧群聊兼容壳死引用：{dead[:6]}")
        im_stream_js = (js_dir / "im_stream.js").read_text(encoding="utf-8")
        stream_js = (js_dir / "space_stream.js").read_text(encoding="utf-8")
        render_src = im_stream_js + stream_js
        expect("textContent" in render_src,
               "v1.0.1 安全渲染缺口：im_stream.js 与 space_stream.js 均无 textContent")
        expect("createTextNode" in render_src,
               "v1.0.1 安全渲染缺口：im_stream.js 与 space_stream.js 均无 createTextNode")
        expect(".innerHTML" not in render_src and "html:" not in render_src,
               "v1.0.1 XSS 红线：渲染模块出现 innerHTML / el(html:) 注入面")
        # XSS 红线适用于全部前端模块（含无 DOM 纯函数模块）；行预算唯一真源归 b27-line-budget。
        for new_mod in ("im_stream.js", "space_dm.js",
                        "space_stream.js", "space_composer.js"):
            p_new = js_dir / new_mod
            expect(p_new.is_file(), f"v1.0.1 缺前端模块：{new_mod}")
            src_new = p_new.read_text(encoding="utf-8")
            expect(".innerHTML" not in src_new,
                   f"v1.0.1 {new_mod} 出现 innerHTML（XSS 红线）")
            expect("html:" not in src_new,
                   f"v1.0.1 {new_mod} 使用了 el(html:) 注入面")
        # 「必须有安全 DOM 构造」只对**实际渲染**的模块成立（space_dm.js 已是纯函数）
        for render_mod in ("im_stream.js", "space_stream.js", "space_composer.js"):
            src_r = (js_dir / render_mod).read_text(encoding="utf-8")
            expect("textContent" in src_r or "createTextNode" in src_r,
                   f"v1.0.1 {render_mod} 缺安全 DOM 渲染（textContent/createTextNode）")
        # 批36 R-1：markdown.js 独立模块零注入（行预算归 b27 唯一守门）。
        md_js = ASSETS_DIR / "js" / "markdown.js"
        expect(md_js.is_file(), "批36 R-1 缺 markdown.js")
        md_src = md_js.read_text(encoding="utf-8")
        expect(".innerHTML" not in md_src and "html:" not in md_src
               and "document.write" not in md_src,
               "批36 R-1 markdown.js 出现注入面（innerHTML / el(html:) / document.write）")
        class _CssLinks(HTMLParser):
            def __init__(self):
                super().__init__()
                self.links = []

            def handle_starttag(self, tag, attrs):
                d = dict(attrs)
                if tag == "link" and d.get("rel") == "stylesheet" and d.get("href"):
                    self.links.append(d["href"])

        _p = _CssLinks()
        _p.feed((ASSETS_DIR / "index.html").read_text(encoding="utf-8"))
        links = _p.links
        expect("css/group.css" in links and "css/markdown.css" in links
               and links.index("css/markdown.css") > links.index("css/group.css"),
               f"批36 R-1 markdown.css 未排在 group.css 之后：{links}")
        # markdown XSS 真渲染 + v1.0.1 单流/composer/无胶囊墙 DOM 实挂载（Node + 薄 DOM stub）
        ui_header = (
            "import fs from 'node:fs';\n"
            "import path from 'node:path';\n"
            "import { pathToFileURL } from 'node:url';\n"
            f"const JS_DIR = {json.dumps(str(ASSETS_DIR / 'js'))};\n"
            "const PAGES = path.join(JS_DIR, 'pages');\n"
            + B69_DOM_STUB_JS + "\n"
        )
        pr = _b69_run_node(env, "part4-ui-xss", ui_header + r'''const md = await import(pathToFileURL(path.join(JS_DIR, 'markdown.js')).href);
const failures = [];
const payloads = [
  '<img src=x onerror="window.__pwn=1"><script>window.__pwn=2</script>',
  '<svg onload="window.__pwn=4"></svg>',
  '<iframe src="javascript:window.__pwn=5"></iframe>',
  '[x](javascript:window.__pwn=3) [ok](https://ok.example/a)',
  '# H\n\n**bold** `code` <script>window.__pwn=6</script>',
];
const badTags = new Set(['script', 'iframe', 'img', 'svg', 'object', 'embed']);
for (const payload of payloads) {
  const box = makeNode('div');
  md.renderMarkdown(box, payload, {});
  for (const n of walkAll(box)) {
    if (badTags.has(n._tag)) failures.push('XSS 载荷生成危险元素 ' + n._tag + ': ' + payload);
    if (n._innerHTMLUsed) failures.push('渲染触发 innerHTML 写入: ' + payload);
    for (const [k, v] of Object.entries(n.attrs || {})) {
      if (k.toLowerCase().startsWith('on')) failures.push('XSS 载荷落 on* 属性 ' + k);
      if (/javascript:|__pwn/i.test(String(v))) failures.push('危险属性值 ' + k + '=' + v);
      if (n._tag === 'a' && k === 'href' && !/^https?:\/\//i.test(String(v))) {
        failures.push('a href 非 http(s): ' + v);
      }
    }
  }
  const txt = textOf(box);
  if (payload.includes('<img src=x') && (!txt.includes('<img src=x onerror=') || !txt.includes('<script>'))) {
    failures.push('HTML 标签未按纯文本呈现: ' + JSON.stringify(txt));
  }
}
if (globalThis.__pwn !== undefined) failures.push('window.__pwn 被触发: ' + globalThis.__pwn);
const box2 = makeNode('div');
md.renderMarkdown(box2, '# 标题\n\n**粗** `代码` [链接](https://ok.example/a)', {});
const t2 = walkAll(box2).map((n) => n._tag);
if (!t2.includes('h1') || !t2.includes('strong') || !t2.includes('code') || !t2.includes('a')) {
  failures.push('markdown 基础渲染未产生预期结构: ' + t2.join(','));
}

function tokenize(src) {
  const toks = [];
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
      while (i < src.length) {
        if (src[i] === '\\') { i += 2; continue; }
        if (src[i] === q) { i += 1; break; }
        i += 1;
      }
      continue;
    }
    if (/[A-Za-z_$]/.test(ch)) {
      let j = i + 1;
      while (j < src.length && /[A-Za-z0-9_$]/.test(src[j])) j += 1;
      toks.push(src.slice(i, j));
      i = j;
      continue;
    }
    if (!/\s/.test(ch)) toks.push(ch);
    i += 1;
  }
  return toks;
}
for (const rel of ['space.js', 'space_dm.js']) {
  const toks = tokenize(fs.readFileSync(path.join(PAGES, rel), 'utf8'));
  if (toks.includes('mountDmSessions')) {
    failures.push(rel + ' 仍声明/引用 mountDmSessions（旧席位胶囊墙）');
  }
}
const spaceMod = await import(pathToFileURL(path.join(PAGES, 'space.js')).href);
const streamMod = await import(pathToFileURL(path.join(PAGES, 'space_stream.js')).href);
const composerMod = await import(pathToFileURL(path.join(PAGES, 'space_composer.js')).href);
if (typeof spaceMod.mount !== 'function') failures.push('space.js 缺 mount 导出');
if (typeof streamMod.mountStream !== 'function') failures.push('space_stream.js 缺 mountStream 导出');
if (typeof composerMod.createComposer !== 'function') failures.push('space_composer.js 缺 createComposer 导出');
const container = makeNode('div');
const ctx = {
  state: { localInstanceId: 'local', namespaces: [], route: {} },
  openCompose: () => {},
  markDataFresh: () => {},
  refreshNamespaces: async () => {},
};
const view = spaceMod.mount(container, ctx, 'ns1');
try {
  const tEnd = performance.now() + 3000;
  const ready = () => { const a = walkAll(container); return a.some((n) => n._classes.has('group-panel-host')) && a.some((n) => n._classes.has('group-composer')); };
  while (performance.now() < tEnd && !ready()) await new Promise((r) => setTimeout(r, 10));
  const all = walkAll(container);
  if (!all.some((n) => n._classes.has('group-panel-host'))) {
    failures.push('space.js 未挂载单流容器 .group-panel-host');
  }
  if (!all.some((n) => n._classes.has('group-panel'))) {
    failures.push('space.js 未挂载统一单流面板 .group-panel');
  }
  if (!all.some((n) => n._classes.has('group-composer'))) {
    failures.push('space.js 未挂载唯一发信栏 .group-composer');
  }
  if (all.some((n) => n._classes.has('dm-sessions') || n._classes.has('dm-composer'))) {
    failures.push('space.js 仍挂载旧胶囊墙/旧底栏节点');
  }
  if (textOf(container).includes('写邮件')) failures.push('space.js 仍渲染写邮件按钮');
  if (all.some((n) => n._classes.has('space-view-switch')
    || String(n.attrs.id || '') === 'space-view-switch'
    || String(n.attrs['data-action'] || '') === 'space-view-switch')) {
    failures.push('space.js 仍渲染旧视图切换 space-view-switch');
  }
} finally {
  view.destroy();
}
console.log('__B69_PART4_UI__=' + JSON.stringify({ ok: failures.length === 0, failures }));
process.exit(0);''')
        pres = _b69_js_result(pr.stdout, "__B69_PART4_UI__=")
        expect(pres.get("ok") is True,
               f"markdown XSS/单流/composer/无胶囊墙 DOM 行为断言失败：{pres.get('failures')}")
        css = webui_css_text()
        rules = b69_css_rules(css)
        def _sel_bodies(exact):
            return [body for sel, body in rules
                    if any(x.strip() == exact for x in sel.split(","))]
        expect(_sel_bodies(".group-panel") and _sel_bodies(".stream-filterbar"),
               "v1.0.1 group.css 缺单流面板/三态筛选规则块（花括号配对解析）")
        sels = " ".join(sel for sel, _body in rules)
        expect(not re.search(r"\.dm-sessions(?![\w-])", sels)
               and not re.search(r"\.dm-composer(?![\w-])", sels),
               "v1.0.1 边界违例：CSS 规则块含 .dm-sessions/.dm-composer（旧胶囊墙/旧底栏）")

        # ── ⑪ V7 群订阅断言（T1 已合流 ⇒ 必须成立）──
        st, health = http("GET", "/api/health")
        subs = health.get("subscriptions") or []
        expect(any(s.endswith(f"v2/local/{ns}/groups/+/messages") for s in subs),
               f"B26 T3 V7：health.subscriptions 缺群聊通配订阅：{subs}")

        # ══════════════════════════════════════════════════════════════
        # 批33 T2（spec §三 契约 5 / V-1-3 gateway 腿）：
        #   /api/send & /api/group/send 的 wake/track 校验、信封透传、
        #   群聊 reply_to 本地核销（绝不 publish 群 ack）。
        # ══════════════════════════════════════════════════════════════
        import uuid as _uuid
        from matrix.env import SeedMqtt
        from matrix.support_b10 import _b10_publish

        # ── ⑫ 非 bool wake/track ⇒ 400（bool 是 int 子类，0/1 不得放行）──
        for field in ("wake", "track"):
            for bad in (0, 1, "false", None, [], {}):
                st, payload = http("POST", "/api/group/send",
                                   {"ns": ns, "body": "x", field: bad},
                                   csrf=True)
                expect(st == 400 and _b62_v2e(payload, "invalid_args", f"bad-{field}"),
                       f"B33 T2 group/send {field}={bad!r} 应 400 invalid_args（bad-{field}）："
                       f"{st} {payload}")
                st, payload = http("POST", "/api/send",
                                   {"ns": ns, "to": seat, "body": "x",
                                    field: bad}, csrf=True)
                expect(st == 400 and _b62_v2e(payload, "invalid_args", f"bad-{field}"),
                       f"B33 T2 /api/send {field}={bad!r} 应 400 invalid_args（bad-{field}）："
                       f"{st} {payload}")

        # ── ⑬ 私聊信封透传：默认不落键；wake=false / track=false 才落 ──
        inbox_topic = f"v2/local/{ns}/tasks/{seat}/inbox"

        def capture_envelope(post_body: dict) -> dict:
            sub = SeedMqtt("127.0.0.1", env.port,
                           f"b33-t2-{_uuid.uuid4().hex[:8]}")
            try:
                sub.subscribe([inbox_topic])
                st, resp = http("POST", "/api/send", post_body, csrf=True)
                expect(st == 200 and resp.get("msg_id"),
                       f"B33 T2 /api/send 应 200：{st} {resp}")
                got = [json.loads(p.decode("utf-8"))
                       for t, p in sub.read_messages(timeout=4.0)
                       if t == inbox_topic]
                expect(got, f"B33 T2 未在 {inbox_topic} 收到信封")
                return got[-1]
            finally:
                sub.close()

        base_send = {"ns": ns, "to": seat, "body": "b33-env-probe"}
        env_default = capture_envelope(dict(base_send))
        expect("wake" not in env_default and "track" not in env_default,
               f"B33 T2 默认私聊信封不得落 wake/track：{sorted(env_default)}")
        env_silent = capture_envelope(
            {**base_send, "wake": False, "track": False})
        expect(env_silent.get("wake") is False,
               f"B33 T2 wake=false 未透传：{sorted(env_silent)}")
        expect(env_silent.get("track") is False,
               f"B33 T2 track=false 未透传：{sorted(env_silent)}")

        # ── ⑭ 群聊信封透传：wake=false 清空 @；track=true 落键 ──
        group_topic = f"v2/local/{ns}/groups/default/messages"

        def capture_group(post_body: dict) -> dict:
            sub = SeedMqtt("127.0.0.1", env.port,
                           f"b33-t2g-{_uuid.uuid4().hex[:8]}")
            try:
                sub.subscribe([group_topic])
                st, resp = http("POST", "/api/group/send", post_body, csrf=True)
                expect(st == 200 and resp.get("msg_id"),
                       f"B33 T2 group/send 应 200：{st} {resp}")
                got = [json.loads(p.decode("utf-8"))
                       for t, p in sub.read_messages(timeout=4.0)
                       if t == group_topic]
                expect(got, f"B33 T2 未在 {group_topic} 收到群信封")
                return got[-1]
            finally:
                sub.close()

        g_default = capture_group({"ns": ns, "body": "b33-group-default"})
        expect("wake" not in g_default and "track" not in g_default,
               f"B33 T2 默认群信封不得落 wake/track：{sorted(g_default)}")
        g_silent = capture_group({"ns": ns, "wake": False,
                                  "body": f"@all b33-silent-{marker}"})
        expect(g_silent.get("wake") is False,
               f"B33 T2 群 wake=false 未透传：{sorted(g_silent)}")
        expect(g_silent.get("mentions") == []
               and g_silent.get("mention_all") is False,
               f"B33 T2 群 wake=false 必须清空 mentions/mention_all："
               f"{g_silent.get('mentions')} / {g_silent.get('mention_all')}")
        g_track = capture_group({"ns": ns, "track": True,
                                 "body": "b33-group-track"})
        expect(g_track.get("track") is True,
               f"B33 T2 群 track=true 未透传：{sorted(g_track)}")

        # ── ⑮ 群聊 reply_to 本地核销（绝不 publish 群 ack）──
        def pending_row(mid: str):
            c = sqlite3.connect("file:" + str(pend[0]) + "?mode=ro", uri=True)
            try:
                return c.execute(
                    "SELECT recipient, replied_at, reply_msg_id"
                    " FROM pending_outbox WHERE msg_id=?", (mid,)).fetchone()
            finally:
                c.close()

        st, resp = http("POST", "/api/group/send",
                        {"ns": ns, "body": "b33-track-me", "track": True},
                        csrf=True)
        expect(st == 200, f"B33 T2 track 发送失败：{st} {resp}")
        track_mid = str(resp["msg_id"])
        row0 = pending_row(track_mid)
        expect(row0 is not None and row0[0] == "group:default",
               f"B33 T2 track 未按 group:<room> 记账：{row0}")
        expect(row0[1] is None, f"B33 T2 新账 replied_at 应 NULL：{row0}")

        # 观察窗：核销全程不得出现群 ack（订阅群 topic 收 PUBLISH）
        watcher = SeedMqtt("127.0.0.1", env.port,
                           f"b33-t2w-{_uuid.uuid4().hex[:8]}")
        try:
            watcher.subscribe([group_topic])
            reply_payload = {
                "id": _uuid.uuid4().hex, "ts": "2026-12-09T20:00:00+08:00",
                "from": seat, "from_ns": ns, "chat": "group",
                "room": "default", "body": "b33-track-reply",
                "reply_to": track_mid, "mentions": [], "mention_all": False,
            }
            _b10_publish(env, group_topic, reply_payload)

            # 等网关归档 + 核销（轮询池库，最多 8s）
            deadline = _time.monotonic() + 8.0
            row1 = None
            while _time.monotonic() < deadline:
                row1 = pending_row(track_mid)
                if row1 and row1[1]:
                    break
                _time.sleep(0.2)
            expect(row1 and row1[1],
                   f"B33 T2 群 reply_to 未核销 replied_at：{row1}")
            expect(row1[2] == reply_payload["id"],
                   f"B33 T2 reply_msg_id 应为首封回信 id：{row1}")

            # 绝不群发 ack：观察窗内不得出现 body 以 ack: 开头的群消息
            saw = [json.loads(p.decode("utf-8"))
                   for t, p in watcher.read_messages(timeout=2.0)
                   if t == group_topic]
            acks = [m for m in saw
                    if str(m.get("body") or "").startswith("ack:")]
            expect(not acks,
                   f"B33 T2 群 reply_to 核销不得 publish 群 ack：{acks[:2]}")
        finally:
            watcher.close()
    finally:
        pass  # 粘性池：实例归池，worker 退出由 Env.cleanup 统一收割

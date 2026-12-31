"""b10 批夹具：归档/待确认/App.js 探针 stub。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import re
import shutil
import subprocess
import time
import uuid
from matrix.core import CaseError, expect
from matrix.env import SeedMqtt
from matrix.paths import ASSETS_DIR, HERE
from matrix.webui_support import _a6a_http, _a6b_json



# ---------------------------------------------------------------- B10 批10（T6 矩阵新格）
# 六格全部真跑：真起 webui/MQTT/pull/CLI；不做 mock 断言（D-16 源码探针
# 是「现抠现执行」app.js 当前源码，非 mock 行为）。

def _b10_md5(path: Path) -> str:
    import hashlib
    return hashlib.md5(path.read_bytes()).hexdigest()




def _b10_poll(fn, timeout: float, desc: str, interval: float = 0.3):
    """轮询直到 fn() 真值；超时红（带最后一次观测值，避免黑盒假红）。"""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = fn()
        except Exception as exc:  # noqa: BLE001 — 轮询期异常保留到超时文案
            last = f"{type(exc).__name__}: {exc}"
        if last:
            return last
        time.sleep(interval)
    raise CaseError(f"{desc} 未在 {timeout:g}s 内成立（最后：{last!r}）")




def _b10_ns_stats(port: int, tok: str, ns: str) -> dict:
    st, data = _a6b_json(port, "/api/namespaces", tok)
    expect(st == 200, f"/api/namespaces 应 200，实得 {st}")
    for item in data.get("namespaces") or []:
        if item.get("ns") == ns:
            return item
    raise CaseError(f"/api/namespaces 未见 {ns!r}：{data}")




def _b10_seat_views(port: int, tok: str, ns: str) -> list[dict]:
    st, data = _a6b_json(port, f"/api/ns/{ns}/seats", tok)
    expect(st == 200, f"/api/ns/{ns}/seats 应 200，实得 {st}")
    return list(data.get("seats") or [])




def _b10_ai_counts(views: list[dict]) -> tuple[int, int]:
    """从原始 seats 视图独立算 AI 口径（排除 human-user/webui-gateway）。

    只计 **card 记录在库**的席位——与 ns_stats 的 `kind == "card"` 同源；
    仅 status 而无 card 的残留行不得混入（否则独立计数与产品口径假分歧）。
    """
    ai = [v for v in views
          if v.get("id") not in ("human-user", "webui-gateway")
          and v.get("card") is not None]
    on = sum(1 for v in ai if v.get("online") and not v.get("ghost"))
    return on, len(ai)




def _b10_archive_count(data_dir: Path, mid: str) -> int:
    """webui archive 里 msg_id 的行数（收信真落库判据）。"""
    import sqlite3
    db = data_dir / "archive.db"
    if not db.is_file():
        return 0
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            return con.execute(
                "SELECT COUNT(*) FROM messages WHERE msg_id=?",
                (mid,)).fetchone()[0]
        finally:
            con.close()
    except sqlite3.Error:
        return 0




def _b10_pending_confirmed(inbox_db: Path, mid: str) -> bool:
    """发件人 outbox 中 msg_id 的 pending 是否闭合（confirmed_at 非空）。"""
    import sqlite3
    if not inbox_db.is_file():
        return False
    try:
        con = sqlite3.connect(f"file:{inbox_db}?mode=ro", uri=True)
        try:
            row = con.execute(
                "SELECT confirmed_at FROM pending_outbox WHERE msg_id=?",
                (mid,)).fetchone()
            return bool(row and row[0])
        finally:
            con.close()
    except sqlite3.Error:
        return False




def _b10_msg(mid: str, frm: str, frm_ns: str, to: str, body: str,
             kind: str | None = None) -> dict:
    payload = {"id": mid,
               "ts": time.strftime("%Y-%m-%dT%H:%M:%S+08:00"),
               "from": frm, "from_ns": frm_ns, "to": to, "body": body}
    if kind is not None:
        payload["kind"] = kind
    return payload




def _b10_publish(env: Env, topic: str, payload: dict) -> None:
    m = SeedMqtt("127.0.0.1", env.port, f"b10-pub-{uuid.uuid4().hex[:6]}")
    try:
        m.publish(topic, json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    finally:
        m.close()




def _b10_ack_payloads(msgs: list[tuple[str, bytes]]) -> list[tuple[str, dict]]:
    out = []
    for topic, raw in msgs:
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            continue
        out.append((topic, payload))
    return out




# ── D-16 源码级探针：从**当前** webui/js/app.js 现抠 openCompose 真执行 ──
# 只抠两个函数声明（openCompose + senderIdentityLabel），其余依赖用最小 DOM
# stub 承接；核心断言走真实函数体（伪席位预填/候选不注入/confirm 卡 ns/
# selectSeat 清 reply_to/doSend wire 载荷），不是正则拼写检查。


# ── b69 R-8 B 类去耦：共享 Node DOM stub / CSS 规则块解析 / 探针运行器 ──
B69_DOM_STUB_JS = r'''// b69 shared minimal DOM stub (Node only, zero repo .mjs dependency)
class __Node {}
globalThis.Node = __Node;
function makeNode(tag, text = '') {
  const node = Object.create(__Node.prototype);
  node._tag = String(tag).toLowerCase();
  node.tagName = String(tag).toUpperCase();
  node.attrs = {};
  node.dataset = {};
  node.style = {};
  node._classes = new Set();
  node._text = String(text);
  node.children = [];
  node.parent = null;
  node.hidden = false;
  node.disabled = false;
  node.value = '';
  node.checked = false;
  node.scrollTop = 0;
  node.scrollHeight = 0;
  node.clientHeight = 0;
  node.selectionStart = 0;
  node.selectionEnd = 0;
  node._handlers = {};
  node._innerHTMLUsed = false;
  node.classList = {
    add: (...cs) => cs.filter(Boolean).forEach((c) => node._classes.add(String(c))),
    remove: (...cs) => cs.forEach((c) => node._classes.delete(c)),
    toggle: (c, on) => {
      const want = on === undefined ? !node._classes.has(c) : Boolean(on);
      if (want) node._classes.add(c); else node._classes.delete(c);
      return want;
    },
    contains: (c) => node._classes.has(c),
  };
  Object.defineProperty(node, 'className', {
    get: () => [...node._classes].join(' '),
    set: (v) => { node._classes = new Set(String(v).split(/\s+/).filter(Boolean)); },
  });
  Object.defineProperty(node, 'textContent', {
    get() {
      if (this._text) return this._text;
      return this.children.map((c) => c.textContent).join('');
    },
    set(v) { this._text = String(v); this.children = []; },
  });
  Object.defineProperty(node, 'innerHTML', {
    get() { return ''; },
    set(v) {
      this._innerHTMLUsed = true;
      this.children = [];
      this._text = String(v);
    },
  });
  Object.defineProperty(node, 'firstChild', { get: () => node.children[0] || null });
  Object.defineProperty(node, 'childNodes', { get: () => node.children });
  node.appendChild = (c) => {
    if (!c) return c;
    if (c.parent) c.parent.removeChild(c);
    c.parent = node;
    node.children.push(c);
    return c;
  };
  node.removeChild = (c) => {
    const i = node.children.indexOf(c);
    if (i >= 0) node.children.splice(i, 1);
    c.parent = null;
    return c;
  };
  node.replaceChildren = (...cs) => {
    node.children = [];
    node._text = '';
    cs.forEach((c) => node.appendChild(c));
  };
  node.remove = () => { if (node.parent) node.parent.removeChild(node); };
  node.insertBefore = (c, ref) => {
    const i = ref ? node.children.indexOf(ref) : -1;
    if (i < 0) node.children.push(c);
    else node.children.splice(i, 0, c);
    c.parent = node;
    return c;
  };
  node.setAttribute = (k, v) => { node.attrs[k] = String(v); };
  node.getAttribute = (k) => (k in node.attrs ? node.attrs[k] : null);
  node.removeAttribute = (k) => { delete node.attrs[k]; };
  node.hasAttribute = (k) => k in node.attrs;
  node.addEventListener = (ev, fn) => { (node._handlers[ev] ||= []).push(fn); };
  node.removeEventListener = (ev, fn) => {
    const a = node._handlers[ev] || [];
    const i = a.indexOf(fn);
    if (i >= 0) a.splice(i, 1);
  };
  node.contains = (other) => {
    let cur = other;
    while (cur) { if (cur === node) return true; cur = cur.parent; }
    return false;
  };
  node.closest = (sel) => {
    let cur = node;
    while (cur) { if (matchSel(cur, sel)) return cur; cur = cur.parent; }
    return null;
  };
  node.matches = (sel) => matchSel(node, sel);
  node.focus = () => {};
  node.blur = () => {};
  node.select = () => {};
  node.scrollIntoView = () => {};
  node.getBoundingClientRect = () => ({ top: 0, left: 0, width: 0, height: 0 });
  node.setSelectionRange = () => {};
  node.dispatch = (type, ev = {}) => {
    for (const fn of [...(node._handlers[type] || [])]) {
      fn({ type, target: node, preventDefault() {}, stopPropagation() {}, ...ev });
    }
  };
  node.click = () => node.dispatch('click');
  node.querySelectorAll = (sel) => queryAll(node, sel);
  node.querySelector = (sel) => queryAll(node, sel)[0] || null;
  return node;
}
function matchSimple(node, part) {
  if (!node || !node._classes) return false;
  let rest = part;
  if (rest.includes(':')) rest = rest.split(':')[0];
  if (rest.startsWith('#')) return node.attrs && node.attrs.id === rest.slice(1);
  if (rest.startsWith('.')) {
    return rest.split('.').filter(Boolean).every((c) => node._classes.has(c));
  }
  if (rest.startsWith('[')) return true;
  if (rest === '*') return true;
  return node._tag === rest.toLowerCase();
}
function matchSel(node, sel) {
  sel = String(sel).trim();
  if (!sel) return false;
  if (sel.includes(',')) return sel.split(',').some((s) => matchSel(node, s));
  const parts = sel.split(/\s+/);
  const last = parts[parts.length - 1];
  if (!matchSimple(node, last)) return false;
  if (parts.length === 1) return true;
  let cur = node.parent;
  let i = parts.length - 2;
  while (cur && i >= 0) {
    if (matchSimple(cur, parts[i])) i -= 1;
    cur = cur.parent;
  }
  return i < 0;
}
function queryAll(root, sel) {
  const out = [];
  const walk = (n) => {
    for (const c of n.children || []) {
      if (matchSel(c, sel)) out.push(c);
      walk(c);
    }
  };
  walk(root);
  return out;
}
function walkAll(root, out = []) {
  out.push(root);
  for (const c of root.children || []) walkAll(c, out);
  return out;
}
function textOf(node) {
  return node._text ? node._text : (node.children || []).map(textOf).join('');
}
const __byId = new Map();
for (const id of ['modal-root', 'toast-root', 'seat-count', 'page', 'page-title',
  'space-sub', 'stale-banner', 'conn-dot', 'conn-text', 'sidebar', 'sidebar-backdrop',
  'menu-btn', 'sidebar-nav', 'sidebar-search', 'instance-switcher']) {
  const n = makeNode('div');
  n.setAttribute('id', id);
  __byId.set(id, n);
}
globalThis.document = {
  createElement: (t) => makeNode(t),
  createTextNode: (t) => makeNode('#text', t),
  createDocumentFragment: () => makeNode('#fragment'),
  getElementById: (id) => __byId.get(id) || null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  removeEventListener: () => {},
  visibilityState: 'visible',
  activeElement: null,
  cookie: '',
  body: makeNode('body'),
  title: '',
};
globalThis.window = {
  location: { pathname: '/', hash: '', origin: 'http://127.0.0.1:8080' },
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (t) => clearTimeout(t),
  setInterval: (fn, ms) => setInterval(fn, ms),
  clearInterval: (t) => clearInterval(t),
  matchMedia: () => ({ matches: false, addEventListener() {}, removeEventListener() {} }),
  addEventListener: () => {},
  removeEventListener: () => {},
  dispatchEvent: () => true,
  getSelection: () => '',
  innerWidth: 1280,
  requestAnimationFrame: (fn) => setTimeout(fn, 0),
};
globalThis.document.defaultView = globalThis.window;
globalThis.document.documentElement = makeNode('html');
globalThis.window.devicePixelRatio = 1;
globalThis.CSS = { escape: (s) => String(s).replace(/[^a-zA-Z0-9_-]/g, '\\$&') };
globalThis.CustomEvent = class CustomEvent {
  constructor(type, opts = {}) { this.type = type; this.detail = opts.detail; }
};
globalThis.localStorage = {
  _m: {},
  getItem(k) { return this._m[k] ?? null; },
  setItem(k, v) { this._m[k] = String(v); },
  removeItem(k) { delete this._m[k]; },
};
globalThis.requestAnimationFrame = globalThis.window.requestAnimationFrame;
globalThis.getComputedStyle = () => ({ lineHeight: '20px', getPropertyValue: () => '' });
globalThis.fetch = async () => ({
  ok: true, status: 200, text: async () => '{}', headers: { get: () => null },
});'''


def _b69_strip_css_comments(css: str) -> str:
    return re.sub(r"/\*.*?\*/", "", css, flags=re.S)


def b69_css_rules(css: str) -> list[tuple[str, str]]:
    """去注释后按花括号配对解析 CSS 规则块，返回 (selector, body)（递归展开 @media）。"""
    text = _b69_strip_css_comments(css)
    out: list[tuple[str, str]] = []

    def _scan(s: str) -> None:
        i, n, start = 0, len(s), 0
        while i < n:
            ch = s[i]
            if ch == "{":
                sel = s[start:i].strip()
                depth, j = 1, i + 1
                while j < n and depth:
                    if s[j] == "{":
                        depth += 1
                    elif s[j] == "}":
                        depth -= 1
                    j += 1
                body = s[i + 1:j - 1]
                if "{" in body:
                    _scan(body)
                else:
                    out.append((sel, body))
                i, start = j, j
            elif ch in ";}":
                i += 1
                start = i
            else:
                i += 1

    _scan(text)
    return out


def b69_grid_track_count(value: str) -> int:
    """解析 grid-template-columns 的轨道数（支持 repeat(N, ...) 与顶层空白分列）。"""
    v = value.strip()
    m = re.fullmatch(r"repeat\(\s*(\d+)\s*,.*\)", v, flags=re.S)
    if m:
        return int(m.group(1))
    count, depth, cur = 0, 0, []
    for ch in v:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch.isspace() and depth == 0:
            if cur:
                count += 1
                cur = []
        else:
            cur.append(ch)
    if cur:
        count += 1
    return count


def _b69_run_node(env, name: str, probe_js: str, *, timeout: int = 120):
    node = shutil.which("node")
    expect(node, f"未找到 node：{name} 需 Node 动态 import 真实前端模块")
    p = env.tmp / f"b69-{name}.mjs"
    p.write_text(probe_js, encoding="utf-8")
    r = subprocess.run([node, str(p)], capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=timeout,
                       cwd=str(HERE), env=env.subenv)
    expect(r.returncode == 0,
           f"{name} Node 探针失败 rc={r.returncode}\n"
           f"out={(r.stdout or '')[-1200:]!r}\nerr={(r.stderr or '')[-1200:]!r}")
    return r


def _b69_js_result(stdout: str, marker: str) -> dict:
    for line in reversed((stdout or "").splitlines()):
        if line.startswith(marker):
            return json.loads(line[len(marker):])
    raise CaseError(f"Node 探针未输出 {marker}：{(stdout or '')[-500:]!r}")


def sh_func_block(src: str, name: str) -> str:
    """按函数名与花括号深度配对提取 shell 函数完整定义（兼容 `name () {` 任意空白与 `}` 缩进）。"""
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
        raise ValueError(f"非法 shell 函数名：{name!r}")
    m = re.search(rf"\b{re.escape(name)}\s*\(\s*\)\s*\{{", src)
    if not m:
        raise ValueError(f"未找到 shell 函数定义：{name}")
    depth = 1
    for pos in range(m.end(), len(src)):
        ch = src[pos]
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return src[m.start():pos + 1]
    raise ValueError(f"shell 函数 {name} 花括号未闭合")


_B10_APPJS_SCENARIOS = r'''let __sent = [];
let __localSeats = [];
globalThis.fetch = async (url, opts) => {
  const u = String(url || '');
  if (u.includes('api/send')) {
    let body = {};
    try { body = JSON.parse((opts && opts.body) || '{}'); } catch { /* ignore */ }
    __sent.push(body);
    return {
      ok: true, status: 200,
      text: async () => JSON.stringify({ msg_id: 'sent-' + __sent.length }),
      headers: { get: () => null },
    };
  }
  if (u.includes('/seats')) {
    return {
      ok: true, status: 200,
      text: async () => JSON.stringify({ seats: __localSeats }),
      headers: { get: () => null },
    };
  }
  return { ok: true, status: 200, text: async () => '{}', headers: { get: () => null } };
};
function deepText(node) {
  let s = node._text || '';
  for (const c of node.children) s += deepText(c);
  return s;
}
function findNode(root, pred) {
  if (pred(root)) return root;
  for (const c of root.children) {
    const hit = findNode(c, pred);
    if (hit) return hit;
  }
  return null;
}
async function fire(node, type, ev) {
  const hs = node._handlers[type] || [];
  let out;
  for (const h of hs) out = await h(ev || {});
  return out;
}
async function click(node) { return fire(node, 'click', {}); }
const failures = [];
function check(cond, msg) { if (!cond) failures.push(msg); }
function modalBody() {
  const r = document.getElementById('modal-root');
  return r.querySelector('.modal__body') || makeNode('div');
}
function modalFoot() {
  const r = document.getElementById('modal-root');
  return r.querySelector('.modal__foot') || makeNode('div');
}

async function scenarioCrossNs() {
  __sent = [];
  __localSeats = [{ id: 'b10-local', ns: 'view-ns', kind: 'ai', worktree: 'wt-local' }];
  const crossMsg = {
    from: 'b10-remote', from_ns: 'other-ns', msg_id: 'MSG-1',
    body: 'hello from remote\nsecond line',
  };
  await openCompose({
    ns: 'view-ns', to: 'b10-remote', replyTo: 'MSG-1',
    replyMessage: crossMsg, seats: __localSeats,
  });
  const body = modalBody();
  const foot = modalFoot();
  const input = findNode(body, (n) => n._tag === 'input' && n.attrs['aria-label'] === '收件人');
  check(input != null, 'crossns: 未找到收件人输入框');
  if (input) {
    check(input.value === 'b10-remote@other-ns',
      'crossns: 预填应为 "b10-remote@other-ns"，实得 ' + JSON.stringify(input.value));
    await fire(input, 'focus');
    const list = findNode(body, (n) => n.attrs && n.attrs.role === 'listbox');
    check(list != null, 'crossns: 未找到候选下拉');
    const items = list ? list.querySelectorAll('.combobox__item') : [];
    const itemTexts = items.map(deepText);
    check(itemTexts.length === 1, 'crossns: 候选应仅 1 条本 Space 席位，实得 ' + JSON.stringify(itemTexts));
    check(itemTexts.some((t) => t.includes('b10-local')), 'crossns: 候选缺本 Space 席位');
    check(!itemTexts.some((t) => t.includes('b10-remote')), 'crossns: 候选注入了跨 ns 伪席位');
  }
  const textarea = findNode(body, (n) => n._tag === 'textarea');
  check(textarea != null, 'crossns: 未找到正文框');
  if (textarea) { textarea.value = 'reply body'; await fire(textarea, 'input'); }
  const next = findNode(foot, (n) => n._tag === 'button' && n._text === '下一步');
  check(next != null, 'crossns: 未找到下一步按钮');
  if (next) await click(next);
  const confirmText = deepText(body);
  check(confirmText.includes('b10-remote@other-ns'),
    'crossns: confirm 卡应显示发件方 ns（b10-remote@other-ns），实得 ' + JSON.stringify(confirmText.slice(0, 300)));
  const send = findNode(foot, (n) => n._tag === 'button' && n._text === '确认发送');
  check(send != null, 'crossns: 未找到确认发送按钮');
  if (send) await click(send);
  check(__sent.length === 1, 'crossns: 应发出 1 条请求，实得 ' + __sent.length);
  if (__sent.length === 1) {
    const r = __sent[0];
    check(r.ns === 'view-ns', 'crossns: 请求 ns 应为 view-ns，实得 ' + JSON.stringify(r.ns));
    check(r.to === 'b10-remote', 'crossns: wire to 应为裸 from，实得 ' + JSON.stringify(r.to));
    check(!String(r.to).includes('/'), 'crossns: wire to 不得含斜杠');
    check(r.reply_to === 'MSG-1', 'crossns: wire reply_to 应为原 msg_id，实得 ' + JSON.stringify(r.reply_to));
  }
}

async function scenarioDetached() {
  __sent = [];
  __localSeats = [{ id: 'b10-local', ns: 'view-ns', kind: 'ai', worktree: 'wt-local' }];
  const crossMsg = {
    from: 'b10-remote', from_ns: 'other-ns', msg_id: 'MSG-2',
    body: 'another remote mail',
  };
  await openCompose({
    ns: 'view-ns', to: 'b10-remote', replyTo: 'MSG-2',
    replyMessage: crossMsg, seats: __localSeats,
  });
  const body = modalBody();
  const foot = modalFoot();
  const input = findNode(body, (n) => n._tag === 'input' && n.attrs['aria-label'] === '收件人');
  check(input != null, 'detached: 未找到收件人输入框');
  if (input) {
    check(input.value === 'b10-remote@other-ns', 'detached: 初始预填异常');
    input.value = 'b10-local';
    await fire(input, 'input');
    const list = findNode(body, (n) => n.attrs && n.attrs.role === 'listbox');
    const items = list ? list.querySelectorAll('.combobox__item') : [];
    const local = items.find((it) => deepText(it).includes('b10-local'));
    check(local != null, 'detached: 未找到本 Space 候选 b10-local');
    if (local) await click(local);
    check(input.value === 'b10-local', 'detached: 改选后输入框应为 b10-local，实得 ' + JSON.stringify(input.value));
    const hint = findNode(body, (n) => n.classList.contains('form-field__hint'));
    check(hint != null, 'detached: 未找到 hint');
    if (hint) {
      check(deepText(hint).includes('已改选本 Space 席位'),
        'detached: hint 应明示语义切换，实得 ' + JSON.stringify(deepText(hint)));
    }
    const edited = deepText(body);
    check(edited.includes('b10-local@view-ns'),
      'detached: 回复目标应显示 b10-local@view-ns，实得 ' + JSON.stringify(edited.slice(0, 300)));
  }
  const textarea = findNode(body, (n) => n._tag === 'textarea');
  if (textarea) { textarea.value = 'detached body'; await fire(textarea, 'input'); }
  const next = findNode(foot, (n) => n._tag === 'button' && n._text === '下一步');
  if (next) await click(next);
  const confirmText = deepText(body);
  check(confirmText.includes('b10-local') && !confirmText.includes('b10-local@view-ns'),
    'detached: confirm 卡收件人应为同 ns 裸 b10-local，实得 ' + JSON.stringify(confirmText.slice(0, 300)));
  check(!confirmText.includes('other-ns'),
    'detached: confirm 卡不应再引用原信 from_ns，实得 ' + JSON.stringify(confirmText.slice(0, 300)));
  const send = findNode(foot, (n) => n._tag === 'button' && n._text === '确认发送');
  if (send) await click(send);
  check(__sent.length === 1, 'detached: 应发出 1 条请求，实得 ' + __sent.length);
  if (__sent.length === 1) {
    const r = __sent[0];
    check(r.to === 'b10-local', 'detached: wire to 应为 b10-local，实得 ' + JSON.stringify(r.to));
    check(r.reply_to === undefined || r.reply_to === null || r.reply_to === '',
      'detached: reply_to 应已清空，实得 ' + JSON.stringify(r.reply_to));
  }
}

try { await scenarioCrossNs(); } catch (e) {
  failures.push('crossns scenario threw: ' + String(e && e.stack || e));
}
try { await scenarioDetached(); } catch (e) {
  failures.push('detached scenario threw: ' + String(e && e.stack || e));
}
console.log('__B10_D16_RESULT__=' + JSON.stringify({ ok: failures.length === 0, failures }));
process.exit(failures.length ? 1 : 0);'''


def _b10_extract_js_function(src: str, sig: str) -> str:
    """从 app.js 源码抽取一个函数声明（含函数体）。

    括号计数带字符串/模板/注释状态机 + 括号深度门：openCompose 的解构参数
    `{ ns, ... }` 在参数括号内，不能当函数体开括号（否则函数被截断）。
    """
    i = src.index(sig)
    depth = 0
    paren = 0
    k = i
    instr = None
    esc = False
    line = False
    block = False
    seen_body = False
    while k < len(src):
        ch = src[k]
        nxt = src[k + 1] if k + 1 < len(src) else ""
        if line:
            if ch == "\n":
                line = False
        elif block:
            if ch == "*" and nxt == "/":
                block = False
                k += 1
        elif instr:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == instr:
                instr = None
        else:
            if ch == "/" and nxt == "/":
                line = True
                k += 1
            elif ch == "/" and nxt == "*":
                block = True
                k += 1
            elif ch in "'\"`":
                instr = ch
            elif ch == "(":
                paren += 1
            elif ch == ")":
                paren -= 1
            elif ch == "{" and paren == 0:
                depth += 1
                seen_body = True
            elif ch == "}" and paren == 0:
                depth -= 1
                if seen_body and depth == 0:
                    return src[i:k + 1]
        k += 1
    raise CaseError(f"app.js 函数抽取失败（无闭合体）：{sig}")




def _b10_run_appjs_probe(env: Env) -> dict:
    """D-16 反例腿：复制真实前端模块到 env.tmp，Node 动态 import openCompose 实跑。"""
    node = shutil.which("node")
    expect(node, "未找到 node：D-16 探针需真执行 compose.js 当前源码")
    js_root = env.tmp / f"b10-appjs-js-{uuid.uuid4().hex[:6]}"
    shutil.copytree(ASSETS_DIR / "js", js_root)
    compose_copy = js_root / "compose.js"
    compose_copy.write_text(
        compose_copy.read_text(encoding="utf-8")
        + "\nexport { senderIdentityLabel };\n", encoding="utf-8")
    probe = env.tmp / f"b10-appjs-probe-{uuid.uuid4().hex[:6]}.mjs"
    header = (
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        "const JS_DIR = " + json.dumps(str(js_root)) + ";\n"
        + B69_DOM_STUB_JS + "\n"
        + "const composeMod = await import(pathToFileURL(path.join(JS_DIR, 'compose.js')).href);\n"
        + "const threadsMod = await import(pathToFileURL(path.join(JS_DIR, 'pages/space_threads.js')).href);\n"
        + "const { state } = await import(pathToFileURL(path.join(JS_DIR, 'runtime.js')).href);\n"
        + "const openCompose = composeMod.openCompose;\n"
        + "const senderIdentityLabel = composeMod.senderIdentityLabel;\n"
        + "const fromLabel = threadsMod.fromLabel;\n"
        + "if (typeof openCompose !== 'function' || typeof senderIdentityLabel !== 'function'\n"
        + "    || typeof fromLabel !== 'function') {\n"
        + "  console.log('__B10_D16_RESULT__=' + JSON.stringify({ ok: false,"
        + " failures: ['compose.js/space_threads.js 真实导出函数缺失'] }));\n"
        + "  process.exit(0);\n"
        + "}\n"
        + "state.health = { pool: [{ id: 'webui-gateway', ns: 'public' }] };\n"
    )
    probe.write_text(header + _B10_APPJS_SCENARIOS, encoding="utf-8")
    r = subprocess.run([node, str(probe)], capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=120,
                       cwd=str(HERE), env=env.subenv)
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B10_D16_RESULT__="):
            result = json.loads(line[len("__B10_D16_RESULT__="):])
            break
    expect(result is not None,
           f"app.js 探针未输出结果（exit={r.returncode}）；"
           f"stdout尾={(r.stdout or '')[-600:]!r} stderr尾={(r.stderr or '')[-600:]!r}")
    expect(r.returncode == 0 and result.get("ok") is True,
           f"app.js 探针断言失败（exit={r.returncode}）："
           f"{result.get('failures')}；stderr尾={(r.stderr or '')[-400:]!r}")
    return result



def _b10_health(port: int) -> tuple[int, dict]:
    st, text = _a6a_http(port, "/api/health")
    try:
        return st, json.loads(text) if text else {}
    except ValueError:
        return st, {}

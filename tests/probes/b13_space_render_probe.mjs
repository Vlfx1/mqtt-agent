// B13 R-7（T1a/V-7-1）运行探针：以 DOM 桩真实执行 space_render.createRenderers
// 席位栏渲染链（批35 D-3=B：旧邮件时间线死簇已物理删除），验证 0 ReferenceError；
// 变异模式验证「撤除注入/形参 ⇒ 必翻红」。
//
// 用法：
//   node b13_space_render_probe.mjs --module <space_render.js> --mode run
//   node b13_space_render_probe.mjs --module <mutated/space_render.js> \
//        --mode expect-reference-error
// 输出：单行 __B13_R7__=<json>（ok/steps/refFailures/openCalls）。
import { pathToFileURL } from 'node:url';

const args = process.argv.slice(2);
const getArg = (name) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : null;
};
const modulePath = getArg('--module');
const mode = getArg('--mode') || 'run';

// ---------- minimal DOM / browser stubs ----------
class NodeStub {}
globalThis.Node = NodeStub;

function makeNode(tag = 'div', text = '') {
  const node = Object.create(NodeStub.prototype);
  node.tagName = String(tag).toUpperCase();
  node._tag = tag;
  node.attrs = {};
  node.dataset = {};
  node.style = {};
  node._classes = new Set();
  node._text = String(text);
  node.children = [];
  node.parent = null;
  node.hidden = false;
  node.disabled = false;
  node._handlers = {};
  node.scrollTop = 0;
  node.scrollHeight = 0;
  node.classList = {
    add: (...cs) => cs.forEach((c) => node._classes.add(c)),
    remove: (...cs) => cs.forEach((c) => node._classes.delete(c)),
    toggle: (c, on) => {
      if (on === undefined) on = !node._classes.has(c);
      if (on) node._classes.add(c); else node._classes.delete(c);
      return on;
    },
    contains: (c) => node._classes.has(c),
  };
  Object.defineProperty(node, 'className', {
    get: () => [...node._classes].join(' '),
    set: (v) => { node._classes = new Set(String(v).split(/\s+/).filter(Boolean)); },
  });
  Object.defineProperty(node, 'textContent', {
    get: () => node._text,
    set: (v) => { node._text = String(v); node.children = []; },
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
    if (i >= 0) { node.children.splice(i, 1); c.parent = null; }
    return c;
  };
  node.remove = () => { if (node.parent) node.parent.removeChild(node); };
  node.setAttribute = (k, v) => { node.attrs[k] = String(v); };
  node.getAttribute = (k) => (k in node.attrs ? node.attrs[k] : null);
  node.removeAttribute = (k) => { delete node.attrs[k]; };
  node.addEventListener = (ev, fn) => { (node._handlers[ev] ||= []).push(fn); };
  node.removeEventListener = (ev, fn) => {
    const a = node._handlers[ev] || [];
    const i = a.indexOf(fn);
    if (i >= 0) a.splice(i, 1);
  };
  node.dispatch = (ev) => {
    for (const fn of [...(node._handlers[ev.type] || [])]) fn(ev);
  };
  node.click = () => node.dispatch({
    type: 'click', target: node, defaultPrevented: false,
    preventDefault() { this.defaultPrevented = true; }, stopPropagation() {},
  });
  node.focus = () => {};
  node.scrollIntoView = () => {};
  node.getBoundingClientRect = () => ({ top: 0, left: 0, width: 0, height: 0 });
  node.scrollTo = () => {};
  node.querySelector = () => null;
  node.querySelectorAll = () => [];
  return node;
}

const byId = new Map();
const doc = {
  createElement: (tag) => makeNode(tag),
  createTextNode: (t) => makeNode('#text', t),
  getElementById: (id) => byId.get(id) || null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: (ev, fn) => { (doc._handlers[ev] ||= []).push(fn); },
  removeEventListener: () => {},
  _handlers: {},
  visibilityState: 'visible',
  activeElement: null,
  body: makeNode('body'),
};
byId.set('modal-root', makeNode('div'));
byId.set('toast-root', makeNode('div'));
byId.set('seat-count', makeNode('span'));
byId.set('space-sub', makeNode('div'));

globalThis.document = doc;
let timerCalls = 0;
globalThis.window = {
  location: { pathname: '/' },
  setTimeout: (fn, ms) => { timerCalls += 1; return setTimeout(fn, ms); },
  clearTimeout: (t) => clearTimeout(t),
  matchMedia: () => ({ matches: false }),
  dispatchEvent: () => {},
  addEventListener: () => {},
  removeEventListener: () => {},
};
globalThis.CSS = { escape: (s) => String(s).replace(/[^a-zA-Z0-9_-]/g, '\\$&') };
globalThis.CustomEvent = class CustomEvent {
  constructor(type, opts = {}) { this.type = type; this.detail = opts.detail; }
};

// fetch stub: 覆盖 getSeats/getSeat/messages/deleteCard；失败开关供 catch 支路。
let failNextSeatDetail = false;
let failDelete = false;
const fetchCalls = [];
globalThis.fetch = async (url, opts = {}) => {
  fetchCalls.push({ url: String(url), method: opts.method || 'GET' });
  const u = String(url);
  const json = (obj, status = 200) => ({
    ok: status >= 200 && status < 300,
    status,
    async text() { return JSON.stringify(obj); },
  });
  if (u.includes('/seats/') && failNextSeatDetail) {
    failNextSeatDetail = false;
    return json({ error: 'probe-injected getSeat failure' }, 500);
  }
  if (opts.method === 'DELETE' && failDelete) {
    failDelete = false;
    return json({ error: 'probe-injected delete failure' }, 500);
  }
  if (opts.method === 'DELETE') return json({});
  if (u.includes('/seats/')) {
    return json({ card: { namespace: 'mqtt-agent', name: 's1' }, status: 'online', liveness: 'fresh' });
  }
  if (u.includes('/seats')) {
    return json({
      seats: [{ id: 's1', kind: 'ai', status: 'online', liveness: 'fresh',
        worktree: 'wt', machine: 'm', machine_local: null, heartbeat_age_s: 3,
        card: { namespace: 'mqtt-agent', name: 's1', space_attrs: {} } }],
      seats_online: 1, seats_total: 1, is_public: false,
    });
  }
  if (u.includes('/messages')) return json({ messages: [], has_more: false, next_before: null });
  return json({});
};

// ---------- S state（镜像 space.js 访问器形状） ----------
const st = {
  destroyed: false,
  messages: [
    { msg_id: 'm1', ns: 'mqtt-agent', from: 'zcode-main', from_ns: 'mqtt-agent',
      to: 'human-user', body: 'hello', received_at: '2026-11-21T10:00:00+08:00',
      direction: 'inbox', via: 'inbox' },
    { msg_id: 'm2', ns: 'mqtt-agent', from: 'human-user', from_ns: 'public',
      to: 'zcode-main', body: 'reply body', received_at: '2026-11-21T10:01:00+08:00',
      direction: 'inbox', via: 'inbox', reply_to: 'm1' },
  ],
  threads: { roots: [], children: new Map(), byId: new Map(), parentOf: new Map() },
  seats: [{ id: 's1', kind: 'ai', status: 'online', liveness: 'fresh',
    worktree: 'wt', machine: 'm', machine_local: null, heartbeat_age_s: 3,
    card: { namespace: 'mqtt-agent', name: 's1', space_attrs: {} } }],
  rawSeats: [],
  seatStats: null,
  pending: new Map(),
  expandedSeat: 's1',
  seatsOpen: false,
  lastSeatsSig: null,
  msgEls: new Map(),
  hasMore: true,
  loadingMore: false,
};
const S = {
  get messages() { return st.messages; }, set messages(v) { st.messages = v; },
  get threads() { return st.threads; }, set threads(v) { st.threads = v; },
  get seats() { return st.seats; }, set seats(v) { st.seats = v; },
  get rawSeats() { return st.rawSeats; }, set rawSeats(v) { st.rawSeats = v; },
  get seatStats() { return st.seatStats; }, set seatStats(v) { st.seatStats = v; },
  get pending() { return st.pending; }, set pending(v) { st.pending = v; },
  get expandedSeat() { return st.expandedSeat; }, set expandedSeat(v) { st.expandedSeat = v; },
  get seatsOpen() { return st.seatsOpen; }, set seatsOpen(v) { st.seatsOpen = v; },
  get lastSeatsSig() { return st.lastSeatsSig; }, set lastSeatsSig(v) { st.lastSeatsSig = v; },
  get msgEls() { return st.msgEls; }, set msgEls(v) { st.msgEls = v; },
  get destroyed() { return st.destroyed; },
  get hasMore() { return st.hasMore; }, set hasMore(v) { st.hasMore = v; },
  get loadingMore() { return st.loadingMore; }, set loadingMore(v) { st.loadingMore = v; },
};

// ---------- 运行 ----------
const failures = [];
const steps = [];
const openCalls = [];
const viewNs = 'mqtt-agent';

function findButton(root, text) {
  let hit = null;
  const walk = (n) => {
    if (!n || hit) return;
    if (n._tag === 'button' && n.textContent === text) { hit = n; return; }
    for (const c of n.children || []) walk(c);
  };
  walk(root);
  return hit;
}

async function step(name, fn) {
  try {
    await fn();
    steps.push({ name, ok: true });
  } catch (err) {
    const ref = err && err.name === 'ReferenceError';
    steps.push({ name, ok: false, error: String(err && err.message || err), reference: ref });
    if (mode === 'run') failures.push(`${name}: ${err && err.stack || err}`);
  }
}

const mod = await import(pathToFileURL(modulePath).href);
const { createRenderers } = mod;

const dom = {
  seatsList: makeNode('div'), seatsEl: makeNode('aside'), seatsToggle: makeNode('button'),
  seatsBackdrop: makeNode('div'),
};
const ctx = { openCompose: (arg) => openCalls.push(arg) };
const cb = { loadAll() {} };

let R = null;
await step('construct', () => { R = createRenderers(S, dom, ctx, cb, { ns: viewNs }); });
await step('renderSeats+detail', () => R.renderSeats(true));
await step('send-click', () => {
  const btn = findButton(dom.seatsList, '发信');
  if (!btn) throw new Error('missing 发信 button');
  btn.click();
});
await step('loadSeatDetail-ok', async () => { await R.loadSeatDetail('s1'); });
await step('loadSeatDetail-fail', async () => {
  failNextSeatDetail = true;
  await R.loadSeatDetail('s1');
});
await step('scheduleSeatsRefresh', async () => {
  R.scheduleSeatsRefresh();
  await new Promise((r) => setTimeout(r, 450));
});
await step('delete-card-fail', async () => {
  const delBtn = findButton(dom.seatsList, '删除');
  if (!delBtn) throw new Error('missing 删除 button');
  failDelete = true;
  delBtn.click();
  await new Promise((r) => setTimeout(r, 20));
  const modal = byId.get('modal-root');
  const confirm = findButton(modal, '确认删除');
  if (!confirm) throw new Error('missing confirm 确认删除 button');
  confirm.click();
  await new Promise((r) => setTimeout(r, 60));
});
await step('dispose', () => R.dispose());
await step('post-dispose-no-timer', async () => {
  // P2-1（exp 审查）：dispose 后再调 scheduleSeatsRefresh 不得新建定时器。
  const before = timerCalls;
  R.scheduleSeatsRefresh();
  await new Promise((r) => setTimeout(r, 400));
  if (timerCalls !== before) {
    throw new Error(`dispose 后仍新建定时器（${before}→${timerCalls}）`);
  }
});

const refFailures = steps.filter((s) => s.ok === false && s.reference);
const nonRefFailures = steps.filter((s) => s.ok === false && !s.reference);
const summary = {
  mode,
  module: modulePath,
  steps,
  failures,
  refFailures: refFailures.map((s) => `${s.name}: ${s.error}`),
  nonRefFailures: nonRefFailures.map((s) => `${s.name}: ${s.error}`),
  openCalls,
  fetchCalls: fetchCalls.length,
  timerCalls,
};

let ok;
if (mode === 'expect-reference-error') {
  ok = refFailures.length > 0;
} else {
  ok = failures.length === 0
    && openCalls.length === 1
    && openCalls.every((o) => o && o.ns === viewNs);
}
summary.ok = ok;
console.log('__B13_R7__=' + JSON.stringify(summary));
if (!ok) process.exitCode = 1;

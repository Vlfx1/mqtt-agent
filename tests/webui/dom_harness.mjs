// 批69 T2：WebUI Node 测试共享夹具（非 .test.mjs，不进入 node --test 用例集）。
// 提供：轻量假 DOM / 浏览器全局桩、单调 waitFor、单例 reset、withGlobals/withEnv 恢复。
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

export const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
export const WEBUI_DIR = path.join(REPO_ROOT, "code/webui");
export const JS_DIR = path.join(WEBUI_DIR, "js");
export const CSS_DIR = path.join(WEBUI_DIR, "css");
export const GROUP_CSS_SHA256 = "ee990a985dd5cd658a95636af5c4701bb25394de2cee97a7cdeb2d848a90c3bf";

export const readText = (p) => fs.readFileSync(p, "utf8").replace(/\r\n/g, "\n");
export const jsText = (rel) => readText(path.join(JS_DIR, rel));
export const cssText = (rel) => readText(path.join(CSS_DIR, rel));
export const webuiText = (rel) => readText(path.join(WEBUI_DIR, rel));
export const moduleUrl = (rel) => pathToFileURL(path.join(JS_DIR, rel)).href;

export function listJsFiles(dir = JS_DIR) {
  const out = [];
  for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, ent.name);
    if (ent.isDirectory()) out.push(...listJsFiles(p));
    else if (ent.name.endsWith(".js")) out.push(p);
  }
  return out;
}

export function stripJsComments(src) {
  let out = "";
  for (let i = 0; i < src.length; i += 1) {
    if (src[i] === "/" && src[i + 1] === "/") {
      while (i < src.length && src[i] !== "\n") i += 1;
      out += "\n";
    } else if (src[i] === "/" && src[i + 1] === "*") {
      i += 2;
      while (i < src.length && !(src[i] === "*" && src[i + 1] === "/")) i += 1;
      i += 1;
    } else out += src[i];
  }
  return out;
}

export const sleep = (ms = 0) => new Promise((r) => setTimeout(r, ms));
/** 排空 microtask/已排队回调（不用固定毫秒 sleep）。 */
export const flushAsync = () => new Promise((r) => setImmediate(r));

/** 单调时钟轮询等待（performance.now，禁用 Date.now）；超时输出 label 与耗时。 */
export async function waitFor(fn, label = "condition", timeout = 1500) {
  const start = performance.now();
  let lastError = null;
  for (;;) {
    try {
      if (await fn()) return true;
    } catch (err) {
      lastError = err;
    }
    const elapsed = performance.now() - start;
    if (elapsed >= timeout) {
      const tail = lastError ? ` (last error: ${lastError.message || lastError})` : "";
      throw new Error(`waitFor timeout after ${Math.round(elapsed)}ms: ${label}${tail}`);
    }
    await sleep(5);
  }
}

export function containsValueDeep(obj, wanted, seen = new Set()) {
  if (obj === wanted) return true;
  if (!obj || typeof obj !== "object" || seen.has(obj)) return false;
  seen.add(obj);
  return Object.values(obj).some((v) => containsValueDeep(v, wanted, seen));
}

// ---------------- 全局保存/恢复（含恢复“原本不存在”= delete） ----------------

const DOM_GLOBAL_KEYS = [
  "window", "document", "localStorage", "EventSource", "Node", "HTMLElement", "Element",
  "getComputedStyle", "requestAnimationFrame", "cancelAnimationFrame", "fetch", "CustomEvent",
  "navigator", "CSS",
];

function restoreKey(key, desc) {
  try {
    if (desc) Object.defineProperty(globalThis, key, desc);
    else delete globalThis[key];
  } catch { /* ignore non-configurable */ }
}

export function snapshotGlobals(keys = DOM_GLOBAL_KEYS) {
  const snap = keys.map((k) => [k, Object.getOwnPropertyDescriptor(globalThis, k)]);
  return () => { for (const [k, desc] of snap) restoreKey(k, desc); };
}

/** 临时覆盖 globalThis 键并保证恢复（值 undefined 表示删除该键）。 */
export async function withGlobals(overrides, fn) {
  const keys = Object.keys(overrides || {});
  const prev = keys.map((k) => [k, Object.getOwnPropertyDescriptor(globalThis, k)]);
  try {
    for (const k of keys) {
      const v = overrides[k];
      if (v === undefined) { try { delete globalThis[k]; } catch { /* ignore */ } }
      else {
        try { globalThis[k] = v; }
        catch { Object.defineProperty(globalThis, k, { value: v, configurable: true, writable: true }); }
      }
    }
    return await fn();
  } finally {
    for (const [k, desc] of prev) restoreKey(k, desc);
  }
}

/** 临时覆盖 process.env 并保证恢复（值 undefined/null 表示删除该变量）。 */
export async function withEnv(overrides, fn) {
  const keys = Object.keys(overrides || {});
  const prev = keys.map((k) => [k, Object.prototype.hasOwnProperty.call(process.env, k) ? process.env[k] : undefined]);
  try {
    for (const k of keys) {
      const v = overrides[k];
      if (v === undefined || v === null) delete process.env[k];
      else process.env[k] = String(v);
    }
    return await fn();
  } finally {
    for (const [k, v] of prev) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
}

// ---------------- 轻量 DOM / 浏览器全局桩 ----------------

export class FakeNode {
  constructor(tag) {
    this.tagName = String(tag || "").toUpperCase();
    this.nodeName = this.tagName;
    this.nodeType = 1;
    this._tag = String(tag || "").toLowerCase();
    this.childNodes = [];
    this.parentNode = null;
    this.attributes = {};
    this.attrs = this.attributes;
    this.dataset = {};
    this.style = {};
    this.listeners = new Map();
    this._classes = new Set();
    this._text = "";
    this._usedInnerHTML = false;
    this.hidden = false;
    this.disabled = false;
    this.checked = false;
    this.value = "";
    this.id = "";
    this.scrollTop = 0;
    this._scrollHeight = 0;
    this.clientHeight = 0;
  }
  get parent() { return this.parentNode; }
  set parent(v) { this.parentNode = v; }
  get className() { return [...this._classes].join(" "); }
  set className(v) { this._classes = new Set(String(v || "").split(/\s+/).filter(Boolean)); }
  get classList() {
    const s = this._classes;
    return {
      add: (...c) => c.forEach((x) => s.add(x)),
      remove: (...c) => c.forEach((x) => s.delete(x)),
      toggle: (c, force) => {
        const on = force === undefined ? !s.has(c) : Boolean(force);
        if (on) s.add(c); else s.delete(c);
        return on;
      },
      contains: (c) => s.has(c),
    };
  }
  get firstChild() { return this.childNodes[0] || null; }
  get children() { return this.childNodes.filter((n) => n.nodeType === 1); }
  get textContent() { return this.childNodes.map((c) => c.textContent).join(""); }
  set textContent(v) {
    this.childNodes = [];
    const t = String(v ?? "");
    if (t !== "") this.appendChild(new FakeText(t));
  }
  get innerHTML() { return ""; }
  set innerHTML(_v) { this._usedInnerHTML = true; this.childNodes = []; }
  get scrollHeight() { return this._scrollHeight; }
  set scrollHeight(v) { this._scrollHeight = Number(v) || 0; }
  appendChild(c) {
    if (!c) return c;
    if (c.nodeType === 11) {
      for (const ch of [...c.childNodes]) this.appendChild(ch);
      return c;
    }
    if (c.parentNode) c.parentNode.removeChild(c);
    c.parentNode = this;
    this.childNodes.push(c);
    return c;
  }
  removeChild(c) {
    const i = this.childNodes.indexOf(c);
    if (i >= 0) { this.childNodes.splice(i, 1); c.parentNode = null; }
    return c;
  }
  insertBefore(c, ref) {
    if (!ref) return this.appendChild(c);
    if (c.parentNode) c.parentNode.removeChild(c);
    const i = this.childNodes.indexOf(ref);
    c.parentNode = this;
    if (i < 0) this.childNodes.push(c); else this.childNodes.splice(i, 0, c);
    return c;
  }
  setAttribute(k, v) {
    this.attributes[k] = String(v);
    if (k === "id") this.id = String(v);
    if (k === "class") this.className = String(v);
    if (k === "hidden") this.hidden = true;
    if (k.startsWith("data-")) {
      const camel = k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
      this.dataset[camel] = String(v);
    }
  }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null; }
  hasAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attributes, k); }
  removeAttribute(k) { delete this.attributes[k]; if (k === "hidden") this.hidden = false; }
  addEventListener(type, fn) {
    if (!this.listeners.has(type)) this.listeners.set(type, []);
    this.listeners.get(type).push(fn);
  }
  removeEventListener(type, fn) {
    const a = this.listeners.get(type);
    if (!a) return;
    const i = a.indexOf(fn);
    if (i >= 0) a.splice(i, 1);
  }
  dispatchEvent(ev) {
    const event = ev || {};
    if (!event.target) event.target = this;
    let node = this;
    while (node) {
      event.currentTarget = node;
      const list = node.listeners && node.listeners.get(event.type);
      if (list) for (const fn of [...list]) fn(event);
      if (!event.bubbles) break;
      node = node.parentNode;
    }
    return true;
  }
  dispatch(ev) { return this.dispatchEvent(ev); }
  click() {
    return this.dispatchEvent({
      type: "click", bubbles: true, defaultPrevented: false,
      preventDefault() { this.defaultPrevented = true; },
      stopPropagation() {},
    });
  }
  querySelectorAll(sel) { return queryAll(this, sel); }
  querySelector(sel) { return queryAll(this, sel)[0] || null; }
  closest(sel) {
    let n = this;
    while (n && n.nodeType === 1) { if (matches(n, sel)) return n; n = n.parentNode; }
    return null;
  }
  contains(n) { for (let c = n; c; c = c.parentNode) if (c === this) return true; return false; }
  remove() { if (this.parentNode) this.parentNode.removeChild(this); }
  replaceChildren(...nodes) { this.childNodes = []; for (const n of nodes) this.appendChild(n); return this; }
  focus() {}
  select() {}
  blur() {}
  scrollIntoView() {}
  scrollTo() {}
  getBoundingClientRect() { return { top: 0, left: 0, width: 0, height: 0 }; }
}

export class FakeText extends FakeNode {
  constructor(text) {
    super("#text");
    this.nodeType = 3;
    this.nodeName = "#text";
    this._tag = "#text";
    this._text = String(text);
  }
  get textContent() { return this._text; }
  set textContent(v) { this._text = String(v); }
}

function attrVal(node, attr) {
  if (attr === "id") return node.id;
  if (attr === "class") return node.className;
  if (attr === "hidden") return node.hidden ? "" : undefined;
  if (attr.startsWith("data-")) {
    const camel = attr.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
    return Object.prototype.hasOwnProperty.call(node.dataset, camel) ? node.dataset[camel] : node.attributes[attr];
  }
  return Object.prototype.hasOwnProperty.call(node, attr) ? node[attr] : node.attributes[attr];
}

function matchCompound(node, sel) {
  if (!node || node.nodeType !== 1) return false;
  let rest = sel.trim();
  if (!rest) return false;
  const tag = rest.match(/^([a-zA-Z][\w-]*)/);
  if (tag) {
    if (node.tagName !== tag[1].toUpperCase()) return false;
    rest = rest.slice(tag[0].length);
  }
  const re = /\.([\w-]+)|\[([\w-]+)(?:=(?:"([^"]*)"|'([^']*)'|([^\]]*)))?\]|#([\w-]+)/g;
  let m;
  let consumed = 0;
  while ((m = re.exec(rest))) {
    if (m.index !== consumed) return false;
    consumed = re.lastIndex;
    if (m[1]) { if (!node._classes.has(m[1])) return false; }
    else if (m[2]) {
      const val = attrVal(node, m[2]);
      const want = m[3] ?? m[4] ?? m[5];
      if (want === undefined) { if (val === undefined || val === null) return false; }
      else if (String(val) !== want) return false;
    } else if (m[6]) { if (node.id !== m[6]) return false; }
  }
  return consumed === rest.length;
}

function matches(node, selector) {
  return String(selector || "").split(",").some((part) => {
    const tokens = part.trim().split(/\s+/).filter(Boolean);
    if (!tokens.length || !matchCompound(node, tokens[tokens.length - 1])) return false;
    let idx = tokens.length - 2;
    let anc = node.parentNode;
    while (idx >= 0 && anc) {
      if (anc.nodeType === 1 && matchCompound(anc, tokens[idx])) idx -= 1;
      anc = anc.parentNode;
    }
    return idx < 0;
  });
}

function queryAll(root, selector) {
  const out = [];
  const walk = (n) => {
    for (const c of n.childNodes) {
      if (c.nodeType === 1 && matches(c, selector)) out.push(c);
      walk(c);
    }
  };
  walk(root);
  return out;
}

export function okResponse(status, payload) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get() { return null; } },
    text: async () => JSON.stringify(payload ?? {}),
  };
}

export class FakeEventSource {
  constructor(url) {
    this.url = String(url);
    this.listeners = new Map();
    this.closed = false;
    FakeEventSource.instances.push(this);
  }
  addEventListener(type, fn) {
    if (!this.listeners.has(type)) this.listeners.set(type, []);
    this.listeners.get(type).push(fn);
  }
  close() { this.closed = true; }
}
FakeEventSource.instances = [];

export function createFakeDom({ autoActivate = true } = {}) {
  const createdTags = [];
  const fetchCalls = [];
  const allNodes = [];
  FakeEventSource.instances = [];
  let fetchHandler = null;

  const track = (node) => { allNodes.push(node); return node; };
  const byId = new Map();
  const docListeners = new Map();
  const winListeners = new Map();

  const document = {
    nodeType: 9, title: "", visibilityState: "visible", readyState: "complete", activeElement: null, cookie: "",
    createElement(tag) {
      createdTags.push(String(tag).toLowerCase());
      return track(new FakeNode(tag));
    },
    createTextNode(text) { return track(new FakeText(text)); },
    createDocumentFragment() {
      const f = new FakeNode("#fragment");
      f.nodeType = 11;
      f.nodeName = "#fragment";
      return track(f);
    },
    getElementById(id) {
      if (!byId.has(id)) {
        const n = track(new FakeNode("div"));
        n.id = String(id);
        byId.set(id, n);
        document.body.appendChild(n);
      }
      return byId.get(id);
    },
    querySelector(sel) { return queryAll(document.documentElement, sel)[0] || null; },
    querySelectorAll(sel) { return queryAll(document.documentElement, sel); },
    addEventListener(type, fn) {
      if (!docListeners.has(type)) docListeners.set(type, []);
      docListeners.get(type).push(fn);
    },
    removeEventListener(type, fn) {
      const a = docListeners.get(type);
      if (!a) return;
      const i = a.indexOf(fn);
      if (i >= 0) a.splice(i, 1);
    },
    dispatchEvent(ev) {
      const list = docListeners.get(ev && ev.type);
      if (list) for (const fn of [...list]) fn(ev);
      return true;
    },
    execCommand() { return true; },
  };
  document.documentElement = track(new FakeNode("html"));
  document.head = track(new FakeNode("head"));
  document.body = track(new FakeNode("body"));
  document.documentElement.appendChild(document.head);
  document.documentElement.appendChild(document.body);
  document.activeElement = document.body;

  const storage = new Map();
  const localStorage = {
    getItem: (k) => (storage.has(String(k)) ? storage.get(String(k)) : null),
    setItem: (k, v) => { storage.set(String(k), String(v)); },
    removeItem: (k) => { storage.delete(String(k)); },
    clear: () => storage.clear(),
  };

  const location = {
    pathname: "/", search: "", href: "http://localhost/", origin: "http://127.0.0.1:8080",
    _hash: "", _autoHash: false,
    get hash() { return this._hash; },
    set hash(v) {
      const next = String(v || "");
      if (this._hash === next) return;
      this._hash = next;
      if (this._autoHash) queueMicrotask(() => window.dispatchEvent({ type: "hashchange" }));
    },
  };

  const window = {
    document, location, localStorage, innerWidth: 1280,
    history: {
      replaceState(_s, _t, url) { if (typeof url === "string" && url.startsWith("#")) location.hash = url; },
      pushState(_s, _t, url) { if (typeof url === "string" && url.startsWith("#")) location.hash = url; },
    },
    matchMedia(q) { return { matches: false, media: String(q), addEventListener() {}, removeEventListener() {} }; },
    addEventListener(type, fn) {
      if (!winListeners.has(type)) winListeners.set(type, []);
      winListeners.get(type).push(fn);
    },
    removeEventListener(type, fn) {
      const a = winListeners.get(type);
      if (!a) return;
      const i = a.indexOf(fn);
      if (i >= 0) a.splice(i, 1);
    },
    dispatchEvent(ev) {
      const list = winListeners.get(ev && ev.type);
      if (list) for (const fn of [...list]) fn(ev);
      return true;
    },
    getSelection() { return ""; },
    isSecureContext: false,
    setTimeout(fn, ms) { const t = setTimeout(fn, Number(ms) || 0); if (t && t.unref) t.unref(); return t; },
    clearTimeout(t) { clearTimeout(t); },
    setInterval() { return 0; },
    clearInterval() {},
    reload() {},
  };
  window.location = location;

  const defaultHandler = (url) => {
    if (url.includes("api/v2/federation/status")) {
      return okResponse(200, { ok: true, local_instance_id: "inst-local", enabled: false, mode: "single", peers: [], bridge: null });
    }
    if (url.includes("api/overview")) {
      return okResponse(200, { ok: true, mqtt: "connected", seats: { online: 0, total: 0 }, namespaces: 0, pending: 0, messages_24h: 0, unread: 0, events: [] });
    }
    if (url.includes("api/namespaces")) return okResponse(200, { namespaces: [] });
    if (url.includes("api/health")) return okResponse(200, { ok: true, mqtt: "connected", auth: { enabled: true } });
    return okResponse(200, { ok: true });
  };
  fetchHandler = defaultHandler;
  const fetchFn = async (url, opts) => {
    fetchCalls.push({ url: String(url), opts });
    const res = await fetchHandler(String(url), opts);
    if (res && typeof res.text === "function") return res;
    return okResponse(res && res.status ? res.status : 200, res && res.body !== undefined ? res.body : res);
  };

  let initialRestore = null;
  const dom = {
    window, document, localStorage, location, fetchCalls, createdTags, allNodes,
    FakeNode, FakeText, FakeEventSource, okResponse, fetch: fetchFn,
    setFetchHandler(fn) { fetchHandler = fn || defaultHandler; },
    resetCreatedTags() { createdTags.length = 0; },
    makeNode(tag = "div", text = "") {
      if (String(tag).toLowerCase() === "#text") return track(new FakeText(text));
      const n = track(new FakeNode(tag));
      if (text !== "") n.textContent = String(text);
      return n;
    },
    activate() {
      const restore = snapshotGlobals(DOM_GLOBAL_KEYS);
      globalThis.window = window;
      globalThis.document = document;
      globalThis.localStorage = localStorage;
      globalThis.EventSource = FakeEventSource;
      globalThis.Node = FakeNode;
      globalThis.HTMLElement = FakeNode;
      globalThis.Element = FakeNode;
      globalThis.getComputedStyle = () => ({ lineHeight: "20px", getPropertyValue: () => "" });
      globalThis.requestAnimationFrame = (fn) => { fn(0); return 0; };
      globalThis.cancelAnimationFrame = () => {};
      globalThis.fetch = fetchFn;
      window.fetch = fetchFn;
      globalThis.CSS = { escape: (s) => String(s).replace(/[^a-zA-Z0-9_-]/g, "\\$&") };
      if (typeof globalThis.CustomEvent !== "function") {
        globalThis.CustomEvent = class CustomEvent {
          constructor(type, init = {}) { this.type = type; this.detail = init.detail; }
        };
      }
      try {
        Object.defineProperty(globalThis, "navigator", {
          value: { clipboard: { writeText: async () => {} } }, configurable: true,
        });
      } catch { /* ignore */ }
      if (!initialRestore) initialRestore = restore;
      return restore;
    },
    restore() {
      if (!initialRestore) return;
      const r = initialRestore;
      initialRestore = null;
      r();
    },
  };
  if (autoActivate) dom.activate();
  return dom;
}

// ---------------- 共享单例 reset（cache.js / runtime.js / prefetch.js） ----------------

let singletonMods = null;
async function loadSingletonMods() {
  if (!singletonMods) {
    const cacheMod = await import(moduleUrl("cache.js"));
    const runtimeMod = await import(moduleUrl("runtime.js"));
    let prefetchMod = null;
    try { prefetchMod = await import(moduleUrl("prefetch.js")); } catch { /* optional */ }
    singletonMods = { cacheMod, runtimeMod, prefetchMod };
  }
  return singletonMods;
}

/** 清空 swrCache / runtime state / ctx / prefetch 状态，避免用例间串味。 */
export async function resetSingletons() {
  const { cacheMod, runtimeMod, prefetchMod } = await loadSingletonMods();
  try { prefetchMod?.setAuthReady?.(false); prefetchMod?.cancelAll?.(); } catch { /* ignore */ }
  try {
    cacheMod.setCacheInstanceId?.("local");
    cacheMod.swrCache.clear();
  } catch { /* ignore */ }
  const st = runtimeMod.state;
  if (st) {
    Object.assign(st, {
      namespaces: [], overview: null, health: null,
      route: { page: "overview", ns: null, instance: null, room: null },
      federation: null, localInstanceId: "local",
      federationProbed: false, federationProbing: false, federationError: null,
      page: null, sse: null, connected: false, lastDataAt: null, lastError: null,
    });
  }
  const ctx = runtimeMod.ctx;
  if (ctx) {
    Object.assign(ctx, {
      api: null, navigate: null, refreshNamespaces: null, refreshHealth: null,
      openCompose: null, setTitle: null, toast: null,
      onComposeSent: null, onComposeSending: null, onComposeFailed: null,
      markDataFresh() {},
    });
  }
  return { cacheMod, runtimeMod, prefetchMod };
}

// ---------------- b68 卡片/改名测试共享状态工厂 ----------------

export function walk(root, out = []) {
  if (!root) return out;
  out.push(root);
  for (const c of (root.childNodes || root.children || [])) walk(c, out);
  return out;
}

export function textOf(n) {
  if (!n) return "";
  return String(n.textContent ?? "");
}

export function makeState(seats, extra = {}) {
  const st = {
    destroyed: false, messages: [], threads: { roots: [], children: new Map(), byId: new Map(), parentOf: new Map() },
    seats, rawSeats: seats, archived: [], archivedOpen: false, seatStats: null, pending: new Map(),
    expandedSeat: seats[0] ? seats[0].id : null, seatsOpen: false, lastSeatsSig: null,
    msgEls: new Map(), hasMore: false, loadingMore: false, ...extra,
  };
  return new Proxy(st, {
    get: (t, k) => (k === "destroyed" ? Boolean(t.destroyed) : t[k]),
    set: (t, k, v) => { t[k] = v; return true; },
  });
}

export function baseSeat(over = {}) {
  return {
    id: "ag_0123abcd", space_id: "sp_89abcdef", name: "展示席名Rev", kind: "ai",
    description: "原始说明", broadcast: true, online: true, liveness: "fresh",
    heartbeat_age_s: 7, machine: "m-x", instance_id: "inst-local-1", node_name: "node-local",
    connection_mode: "cloud-wake", worktree: "should-not-appear-wt",
    card: { name: "展示席名Rev", description: "原始说明", space_attrs: { broadcast: true } },
    ...over,
  };
}

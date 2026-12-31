// prefetch.js —— 批51 T1：WebUI 侧栏只读预取编排（纯内存；D-1=A）
// 仅已鉴权态（authReady）下对 6 页只读 GET 做预取；严禁 markRead/写接口/持久化。
import { api } from './api.js';
import { swrCache, CACHE_KEYS } from './cache.js';
import { state } from './runtime.js';

const HOVER_DEBOUNCE_MS = 100;
const COOLDOWN_MS = 2500;

let authReady = false;
let hoverTimer = null;
let hoverHash = null;
let activeTarget = null;
let activeToken = 0;
let activeController = null;
const lastAt = new Map();

function cleanHash(hash) {
  let h = String(hash || '').trim();
  if (!h) return '';
  if (!h.startsWith('#')) h = `#${h.startsWith('/') ? h : `/${h}`}`;
  return h;
}

function currentHash() {
  const raw = (typeof window !== 'undefined' && window.location && window.location.hash) || '';
  return cleanHash(raw || '#/overview');
}

function parseHashQuery(query) {
  const out = {};
  if (!query) return out;
  let params;
  try { params = new URLSearchParams(query); } catch { return null; }
  for (const key of new Set(params.keys())) {
    const vals = params.getAll(key);
    if (vals.length !== 1) return null;
    out[key] = vals[0];
  }
  return out;
}

function parseTarget(hash) {
  const raw = hash.replace(/^#\/?/, '');
  const qAt = raw.indexOf('?');
  const pathRaw = qAt >= 0 ? raw.slice(0, qAt) : raw;
  const queryRaw = qAt >= 0 ? raw.slice(qAt + 1) : '';
  const parts = pathRaw.split('/').filter(Boolean);
  const head = parts[0] || 'overview';
  const decodeNs = () => {
    if (!parts[1]) return null;
    try { return decodeURIComponent(parts.slice(1).join('/')); } catch { return null; }
  };
  if (head === 'i') {
    if (parts.length < 3) return null;
    const instance = parts[1];
    const page = parts[2];
    if (!/^[a-z0-9][a-z0-9-]{1,62}$/.test(instance)) return null;
    if (page !== 'space' && page !== 'group') return null;
    const params = parseHashQuery(queryRaw);
    if (!params || typeof params.ns !== 'string' || !params.ns) return null;
    const room = page === 'group' ? params.room : 'default';
    if (page === 'group' && (typeof room !== 'string' || !room)) return null;
    return { page: 'space', ns: resolveSpaceRef(params.ns), room: room || 'default', instance };
  }
  if (head === 'space') {
    const ns = decodeNs();
    return ns ? { page: 'space', ns: resolveSpaceRef(ns), room: 'default', instance: null } : null;
  }
  if (head === 'routes') {
    const ns = decodeNs();
    return ns ? { page: 'routes', ns: resolveSpaceRef(ns) } : { page: 'routes', ns: null };
  }
  if (head === 'logs') return { page: 'tasklog' };
  if (['overview', 'dashboard', 'manage'].includes(head)) return { page: head };
  return null; // update/settings/未知：跳过预取
}

function readPinned() {
  try {
    const raw = localStorage.getItem('webui.pins');
    const list = raw ? JSON.parse(raw) : [];
    return Array.isArray(list) ? list : [];
  } catch { return []; }
}

function normCi(value) {
  let s = String(value ?? '');
  try { s = s.normalize('NFC'); } catch { /* 旧环境无 normalize */ }
  return s.toLowerCase();
}

function spaceKeyOf(n) {
  return String((n && (n.space_id || n.ns)) || '');
}

function resolveSpaceRef(ref) {
  if (!ref) return ref;
  const list = Array.isArray(state.namespaces) ? state.namespaces : [];
  const want = String(ref);
  const exact = list.find((n) => spaceKeyOf(n) === want
    || String((n && n.ns) || '') === want || String((n && n.space_id) || '') === want);
  if (exact) return spaceKeyOf(exact) || ref;
  const ci = normCi(want);
  const byName = list.find((n) => {
    const nci = (n && typeof n.name_ci === 'string' && n.name_ci)
      ? normCi(n.name_ci) : normCi((n && (n.name || n.ns || n.space_id)) || '');
    return nci === ci;
  });
  return byName ? (spaceKeyOf(byName) || ref) : ref;
}

function resolveRoutesNs(explicit) {
  if (explicit) return resolveSpaceRef(explicit);
  const list = Array.isArray(state.namespaces) ? state.namespaces : [];
  const ids = list.map(spaceKeyOf).filter(Boolean);
  if (!ids.length) return null;
  for (const p of readPinned()) {
    const hit = list.find((n) => [spaceKeyOf(n), n && n.ns, n && n.name]
      .filter((v) => v !== undefined && v !== null && String(v) !== '')
      .some((v) => String(v) === String(p) || String(v).toLowerCase() === String(p).toLowerCase()));
    if (hit) return spaceKeyOf(hit);
  }
  return ids[0] || null;
}

function isVisibleEvent(ev) {
  return String(ev?.kind || '') !== 'sample';
}

function prefetchOverview(opts = {}) {
  return swrCache.runDedup(CACHE_KEYS.overview, async () => {
    const [overviewRes, nsRes] = await Promise.allSettled([
      api.getOverview(opts.signal),
      api.getNamespaces({ signal: opts.signal }),
    ]);
    if (overviewRes.status === 'rejected') throw overviewRes.reason;
    const overview = overviewRes.value;
    if (!overview) throw new Error('overview unavailable');
    const namespaces = nsRes.status === 'fulfilled' ? nsRes.value : null;
    const nextEvents = (Array.isArray(overview.events) ? overview.events : [])
      .filter((ev) => String(ev?.kind || '') !== 'sample');
    const nsList = namespaces && Array.isArray(namespaces.namespaces) ? namespaces.namespaces : null;
    return { overview, events: nextEvents, namespaces: nsList, fetchedAt: new Date().toISOString() };
  }, { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal });
}

function prefetchRoutes(explicitNs, opts = {}) {
  const ns = resolveRoutesNs(explicitNs);
  if (!ns) return Promise.resolve(null);
  const nsList = Array.isArray(state.namespaces) ? state.namespaces.slice() : [];
  return swrCache.runDedup(CACHE_KEYS.routes(ns), async () => {
    const data = await api.getSeats(ns, { signal: opts.signal });
    return { seats: data.seats || [], namespaces: nsList };
  }, { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal });
}

function prefetchDashboard(opts = {}) {
  return swrCache.runDedup(CACHE_KEYS.dashboard('1d', 'hour'), async () => {
    const [metricsRes, overviewRes] = await Promise.allSettled([
      api.getMetrics('1d', 'hour', opts.signal),
      api.getOverview(opts.signal),
    ]);
    if (metricsRes.status === 'rejected') throw metricsRes.reason;
    const metrics = metricsRes.value;
    if (!metrics) throw new Error('metrics unavailable');
    const overview = overviewRes.status === 'fulfilled' ? overviewRes.value : null;
    return { metrics, overview, updatedAt: new Date().toISOString() };
  }, { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal });
}

function prefetchTasklog(opts = {}) {
  return swrCache.runDedup(CACHE_KEYS.tasklog({ page: 1 }), async () => {
    const data = await api.getEvents({ offset: 0, limit: 20, exclude: 'sample', signal: opts.signal });
    if (data === null) throw new Error('events unavailable');
    const events = (Array.isArray(data.events) ? data.events : []).filter(isVisibleEvent);
    const anchorUsed = data.anchor_used !== undefined ? data.anchor_used : data.anchor;
    const anchor = anchorUsed !== undefined && anchorUsed !== null ? anchorUsed : null;
    let total;
    if (Number.isFinite(Number(data.total))) total = Number(data.total);
    else total = events.length + (data.has_more ? 1 : 0);
    return { events, total, anchor, fallbackMode: false };
  }, { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal });
}

function prefetchManage(opts = {}) {
  return Promise.allSettled([
    swrCache.runDedup(CACHE_KEYS.namespaces(true), async () => {
      const data = await api.getNamespaces({ includeHidden: true, signal: opts.signal });
      const namespaces = Array.isArray(data && data.namespaces) ? data.namespaces : [];
      const hidden = data && Array.isArray(data.hidden) ? data.hidden : [];
      return { namespaces, hidden };
    }, { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal }),
    swrCache.runDedup(CACHE_KEYS.manageHealth, async () => {
      const health = await api.getHealth(opts.signal);
      return { auth: (health && health.auth) || null };
    }, { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal }),
    swrCache.runDedup(CACHE_KEYS.manageMcp, async () => {
      const data = await api.getMcpOverview();
      if (!data) throw new Error('mcp unavailable');
      return { snap: data };
    }, { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal }),
  ]);
}

function prefetchSpace(ns, room = 'default', instance = null, opts = {}) {
  if (!ns) return Promise.resolve(null);
  const viewRoom = String(room || 'default');
  const viewInstance = String(instance || '@all');
  const seats = swrCache.runDedup(
    CACHE_KEYS.spaceSeats(ns, undefined, instance || undefined),
    () => api.getSeats(ns, { includeArchived: true, signal: opts.signal }),
    { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal });
  return Promise.allSettled([
    seats,
    swrCache.runDedup(CACHE_KEYS.spaceMessages(ns, viewRoom, viewInstance), async () => {
      const [groupRes, dmRes] = await Promise.allSettled([
        api.getGroupMessages(ns, {
          room: viewRoom, origin_instance: instance || undefined, limit: 50,
          signal: opts.signal,
        }),
        api.getMessages(ns, {
          origin_instance: instance || undefined, limit: 50, signal: opts.signal,
        }),
      ]);
      if (groupRes.status === 'rejected') throw groupRes.reason;
      if (dmRes.status === 'rejected') throw dmRes.reason;
      return { groupData: groupRes.value, dmData: dmRes.value };
    }, { prefetched: true, shouldCommit: opts.shouldCommit, signal: opts.signal }),
  ]);
}

function runTarget(hash, opts = {}) {
  const t = parseTarget(hash);
  if (!t) return Promise.resolve(null);
  if (t.page === 'overview') return prefetchOverview(opts);
  if (t.page === 'routes') return prefetchRoutes(t.ns, opts);
  if (t.page === 'dashboard') return prefetchDashboard(opts);
  if (t.page === 'tasklog') return prefetchTasklog(opts);
  if (t.page === 'manage') return prefetchManage(opts);
  if (t.page === 'space') return prefetchSpace(t.ns, t.room, t.instance || null, opts);
  return Promise.resolve(null);
}

export function setAuthReady(ready) {
  authReady = Boolean(ready);
  if (!authReady) cancelAll();
}

export function isAuthReady() {
  return authReady;
}

export function cancelHoverPrefetch() {
  if (hoverTimer) {
    clearTimeout(hoverTimer);
    hoverTimer = null;
  }
  hoverHash = null;
}

export function cancelAll() {
  cancelHoverPrefetch();
  activeToken += 1;
  if (activeController && swrCache.canAbortPrefetchSignal(activeController.signal)) {
    swrCache.dropPrefetchSignal(activeController.signal);
    try { activeController.abort(); } catch { /* ignore */ }
  }
  activeController = null;
  activeTarget = null;
  lastAt.clear();
}

/** pointerdown 立即预取（调用方保证 ev.button===0、无修饰键、非 pin）。 */
export function prefetchNow(hash) {
  cancelHoverPrefetch();
  if (!authReady) return false;
  const target = cleanHash(hash);
  if (!target || target === currentHash()) return false;
  if (activeTarget === target) return false;
  const now = Date.now();
  const prev = lastAt.get(target) || 0;
  if (now - prev < COOLDOWN_MS) return false;
  if (lastAt.size >= 64) lastAt.clear();
  lastAt.set(target, now);
  const token = ++activeToken;
  if (activeController && swrCache.canAbortPrefetchSignal(activeController.signal)) {
    swrCache.dropPrefetchSignal(activeController.signal);
    try { activeController.abort(); } catch { /* ignore */ }
  }
  const controller = typeof AbortController === 'function' ? new AbortController() : null;
  activeController = controller;
  activeTarget = target;
  const opts = {
    signal: controller ? controller.signal : undefined,
    shouldCommit: () => token === activeToken,
  };
  let pending;
  try {
    pending = Promise.resolve(runTarget(target, opts));
  } catch {
    pending = Promise.resolve(null);
  }
  pending.catch(() => {}).finally(() => {
    if (token === activeToken && activeTarget === target) {
      activeTarget = null;
      activeController = null;
    }
  });
  return true;
}

/** 桌面 mouse hover 100ms 防抖预取；离开/pointercancel/pointerdown/render 前取消。 */
export function scheduleHoverPrefetch(hash) {
  if (!authReady) return;
  const target = cleanHash(hash);
  if (!target || target === currentHash()) return;
  if (hoverTimer && hoverHash === target) return;
  cancelHoverPrefetch();
  hoverHash = target;
  hoverTimer = setTimeout(() => {
    hoverTimer = null;
    hoverHash = null;
    prefetchNow(target);
  }, HOVER_DEBOUNCE_MS);
}

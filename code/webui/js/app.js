// app.js —— 启动 / hash 路由 / SSE 分发（批28 T1：state→runtime.js、compose→compose.js）
// 页面模块接口：mount(container, ctx, ns) → { destroy?, refresh?, onSseMessage?, onSseSeat?, onSsePending?, onSseLog?, onSseRead?, onSseGroupMessage?, onSseStatus? }

import { api } from './api.js';
import { swrCache, setCacheInstanceId, CACHE_KEYS } from './cache.js';
import { SseClient } from './sse.js';
import { setAuthReady, cancelAll } from './prefetch.js';
import { Sidebar } from './sidebar.js';
import { el, clear, toast, fmtTime, openModal } from './ui.js';
import * as overviewPage from './pages/overview.js';
import * as routesPage from './pages/routes.js';
import * as dashboardPage from './pages/dashboard.js';
import * as tasklogPage from './pages/tasklog.js';
import * as spacePage from './pages/space.js';
import * as settingsPage from './pages/settings.js';
import * as managePage from './pages/manage.js';
import * as updatePage from './pages/update.js';
import { state, ctx } from './runtime.js';
import { openCompose } from './compose.js';

const els = {
  page: document.getElementById('page'),
  title: document.getElementById('page-title'),
  stale: document.getElementById('stale-banner'),
  connDot: document.getElementById('conn-dot'),
  connText: document.getElementById('conn-text'),
  sidebar: document.getElementById('sidebar'),
  backdrop: document.getElementById('sidebar-backdrop'),
  menuBtn: document.getElementById('menu-btn'),
  nav: document.getElementById('sidebar-nav'),
  search: document.getElementById('sidebar-search'),
  instanceSwitcher: document.getElementById('instance-switcher'),
};


const PAGE_TITLES = {
  overview: '概览',
  routes: '路由',
  dashboard: '数据看板',
  tasklog: '任务日志',
  settings: '设置',
  manage: '管理',
  update: '运维',
};


let sidebar = null;
let seatSidebarTimer = null;
let readSidebarTimer = null;


// ---------- 路由 ----------

const INSTANCE_ID_RE = /^[a-z0-9][a-z0-9-]{1,62}$/;
const NS_SEG_RE = /^[a-z0-9][a-z0-9._-]{0,62}$/;
const ROOM_RE = /^[a-z0-9][a-z0-9._-]{0,31}$/;

function validNs(ns) {
  if (typeof ns !== 'string' || !ns || ns.length > 128) return false;
  if (new TextEncoder().encode(ns).length > 128) return false;
  const segs = ns.split('/');
  if (segs.length > 8) return false;
  if (/^[0-9]+$/.test(segs[0])) return false;
  return segs.every((s) => s && s !== '.' && s !== '..' && NS_SEG_RE.test(s));
}

/** 1.x 旧路由兼容：允许大写/Unicode/首段数字，仅按 1.x `_validate_namespace` 拒非法形态。 */
function validLegacyNs(ns) {
  if (typeof ns !== 'string' || !ns) return false;
  if (/[+#\s\u0000-\u001f\u007f]/.test(ns)) return false;
  if (ns.startsWith('/') || ns.endsWith('/') || ns.includes('//')) return false;
  return !ns.split('/').some((s) => s === '.' || s === '..');
}

function parseDeepQuery(query) {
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

function legacyNs(parts) {
  if (!parts.length) return null;
  const raw = parts.join('/');
  try { return decodeURIComponent(raw); } catch { return null; }
}

// 批68：space_id 优先、name_ci 兜底的引用解析（含 NFC + 大小写不敏感）。
function normCi(value) {
  let s = String(value ?? '');
  try { s = s.normalize('NFC'); } catch { /* 旧环境无 normalize */ }
  return s.toLowerCase();
}

function namespaceIdOf(n) {
  return String((n && (n.space_id || n.ns)) || '');
}

function namespaceLabelOf(n) {
  return String((n && (n.name || n.ns || n.space_id)) || '');
}

function findSpaceByRef(ref) {
  const list = Array.isArray(state.namespaces) ? state.namespaces : [];
  if (!ref) return null;
  const want = String(ref);
  const exact = list.find((n) => {
    const id = namespaceIdOf(n);
    const legacy = String((n && n.ns) || '');
    return id === want || legacy === want || String((n && n.space_id) || '') === want;
  });
  if (exact) return exact;
  const wantCi = normCi(want);
  return list.find((n) => {
    const nci = (n && typeof n.name_ci === 'string' && n.name_ci)
      ? normCi(n.name_ci) : normCi(namespaceLabelOf(n));
    return nci === wantCi;
  }) || null;
}

function resolveSpaceId(ref) {
  if (!ref) return ref;
  const hit = findSpaceByRef(ref);
  return hit ? (namespaceIdOf(hit) || ref) : ref;
}

function isKnownSpaceRef(ref) {
  return Boolean(findSpaceByRef(ref));
}

function spaceLabelOf(ref) {
  const hit = findSpaceByRef(ref);
  return hit ? (namespaceLabelOf(hit) || String(ref)) : String(ref ?? '');
}

function applyRouteTitle(route) {
  if (route.page === 'space') {
    const label = spaceLabelOf(route.ns);
    setTitle(`Space · ${label}`, `${label} · mqtt-agent`);
  } else if (route.page === 'routes' && route.ns) {
    const label = spaceLabelOf(route.ns);
    setTitle(`路由 · ${label}`, `${label} · 路由 · mqtt-agent`);
  } else {
    setTitle(PAGE_TITLES[route.page] || '概览');
  }
}

function parseHash() {
  const raw = (window.location.hash || '').replace(/^#\/?/, '');
  const qAt = raw.indexOf('?');
  const pathRaw = qAt >= 0 ? raw.slice(0, qAt) : raw;
  const queryRaw = qAt >= 0 ? raw.slice(qAt + 1) : '';
  const parts = pathRaw.split('/').filter(Boolean);
  const base = { instance: null, room: null, query: null };
  if (!parts.length) return { ...base, page: 'overview', ns: null };
  const head = parts[0];
  if (head === 'i') {
    if (parts.length < 3) return { ...base, page: 'overview', ns: null, invalid: true };
    const instance = parts[1];
    const page = parts[2];
    if (!INSTANCE_ID_RE.test(instance)) {
      return { ...base, page: 'overview', ns: null, invalid: true };
    }
    const params = parseDeepQuery(queryRaw);
    if (!params) return { ...base, page: 'overview', ns: null, invalid: true };
    if (page !== 'space' && page !== 'group') {
      return { ...base, page: 'overview', ns: null, invalid: true };
    }
    const ns = params.ns;
    if (!validNs(ns) && !isKnownSpaceRef(ns)) {
      return { ...base, page: 'overview', ns: null, invalid: true };
    }
    let room = null;
    if (page === 'group') {
      room = params.room;
      if (typeof room !== 'string' || !ROOM_RE.test(room)) {
        return { ...base, page: 'overview', ns: null, invalid: true };
      }
    }
    return { page: 'space', ns, instance, room, query: params };
  }
  if (head === 'space') {
    const ns = legacyNs(parts.slice(1));
    if (ns && !validLegacyNs(ns)) return { ...base, page: 'overview', ns: null, invalid: true };
    return { ...base, page: 'space', ns };
  }
  if (head === 'routes') {
    const ns = legacyNs(parts.slice(1));
    if (ns && !validLegacyNs(ns)) return { ...base, page: 'overview', ns: null, invalid: true };
    return { ...base, page: 'routes', ns };
  }
  if (head === 'dashboard' || head === 'logs' || head === 'settings' || head === 'manage' || head === 'update' || head === 'overview') {
    return { ...base, page: head === 'logs' ? 'tasklog' : head, ns: null };
  }
  return { ...base, page: 'overview', ns: null };
}

function navigate(hash) {
  if (window.location.hash === hash) {
    renderRoute();
  } else {
    window.location.hash = hash;
  }
}

function setTitle(text, docTitle) {
  els.title.textContent = text;
  document.title = docTitle || (text ? `${text} · mqtt-agent` : 'mqtt-agent 面板');
}

function renderRoute() {
  const route = parseHash();
  if ((route.page === 'space' || route.page === 'routes') && route.ns) {
    route.ns = resolveSpaceId(route.ns);
  }
  state.route = route;
  setCacheInstanceId(route.instance || state.localInstanceId || 'local');
  maybeProbeFederation();

  if (route.page === 'space' && !route.ns) {
    navigate('#/overview');
    return;
  }

  sidebar.setActive(route);
  applyRouteTitle(route);

  if (state.page && typeof state.page.destroy === 'function') {
    try { state.page.destroy(); } catch (err) { console.error('[page] destroy error', err); }
  }
  state.page = null;
  clear(els.page);
  els.page.className = route.page === 'space' ? 'page page--space' : 'page';

  let mod;
  if (route.page === 'overview') mod = overviewPage;
  else if (route.page === 'routes') mod = routesPage;
  else if (route.page === 'dashboard') mod = dashboardPage;
  else if (route.page === 'tasklog') mod = tasklogPage;
  else if (route.page === 'settings') mod = settingsPage;
  else if (route.page === 'manage') mod = managePage;
  else if (route.page === 'update') mod = updatePage;
  else mod = spacePage;

  try {
    state.page = mod.mount(els.page, ctx, route.ns) || null;
  } catch (err) {
    console.error('[page] mount error', err);
    els.page.appendChild(el('div', { class: 'page-inner' },
      el('div', { class: 'form-error', text: `页面加载失败：${err.message || err}` }),
    ));
  }
  // 批51 T1：已连接态切入 Space（或任意带 onSseStatus 的页）立即回放当前 SSE 状态
  if (state.page && typeof state.page.onSseStatus === 'function' && state.sse) {
    try { state.page.onSseStatus(state.sse.state); } catch (err) { console.error('[page] onSseStatus error', err); }
  }

  closeMobileSidebar();
}

// ---------- 数据刷新 ----------

async function refreshNamespaces() {
  try {
    const data = await api.getNamespaces();
    const list = Array.isArray(data?.namespaces) ? data.namespaces : [];
    state.namespaces = list;
    state.lastDataAt = new Date();
    sidebar.setNamespaces(list);
    const route = state.route;
    if (route && (route.page === 'space' || route.page === 'routes') && route.ns) {
      const resolved = resolveSpaceId(route.ns);
      if (resolved && resolved !== route.ns) {
        route.ns = resolved;
        sidebar.setActive(route);
        renderRoute();
        return list;
      }
      applyRouteTitle(route);
    }
    return list;
  } catch (err) {
    state.lastError = err;
    if (err.status === 0) showStale();
    throw err;
  }
}

async function refreshHealth() {
  try {
    const health = await api.getHealth();
    state.health = health;
    state.lastDataAt = new Date();
    const mqttOk = health?.mqtt === 'connected' || health?.ok === true;
    if (mqttOk) {
      if (state.sse && state.sse.state === 'connected') hideStale();
      setConn('connected');
    } else {
      showStale();
      setConn('disconnected');
    }
    return health;
  } catch (err) {
    state.health = null;
    state.lastError = err;
    showStale();
    setConn('disconnected');
    return null;
  }
}

function showStale() {
  if (!els.stale) return;
  const last = state.lastDataAt ? fmtTime(state.lastDataAt) : '—';
  els.stale.textContent = `数据已过期（最后更新 ${last}）`;
  els.stale.hidden = false;
}

function hideStale() {
  if (!els.stale) return;
  els.stale.hidden = true;
}

function setConn(mode) {
  state.connected = mode === 'connected';
  if (els.connDot) els.connDot.dataset.state = mode;
  if (els.connText) {
    els.connText.textContent = mode === 'connected' ? '已连接' : mode === 'connecting' ? '连接中…' : '连接断开';
  }
}

// ---------- 移动端侧栏 ----------

function openMobileSidebar() {
  if (!window.matchMedia('(max-width: 768px)').matches) return;
  els.sidebar.classList.add('is-open');
  els.backdrop.hidden = false;
}

function closeMobileSidebar() {
  els.sidebar.classList.remove('is-open');
  els.backdrop.hidden = true;
}

// ---------- 联邦状态 / 实例切换器 ----------

function instanceOptions() {
  const fed = state.federation;
  if (!fed || !fed.enabled) return [];
  const local = String(fed.local_instance_id || state.localInstanceId || 'local');
  const ids = INSTANCE_ID_RE.test(local) ? [local] : [];
  for (const p of (Array.isArray(fed.peers) ? fed.peers : [])) {
    const id = String((p && p.instance_id) || '');
    if (INSTANCE_ID_RE.test(id) && !ids.includes(id)) ids.push(id);
  }
  return ids;
}

function navigateInstance(id) {
  const r = state.route || {};
  if (!r.ns) return;
  const ns = encodeURIComponent(r.ns);
  if (r.room) {
    navigate(`#/i/${encodeURIComponent(id)}/group?ns=${ns}&room=${encodeURIComponent(r.room)}`);
  } else {
    navigate(`#/i/${encodeURIComponent(id)}/space?ns=${ns}`);
  }
}

function renderInstanceSwitcher() {
  const box = els.instanceSwitcher;
  if (!box) return;
  clear(box);
  const ids = instanceOptions();
  if (ids.length <= 1) { box.hidden = true; return; }
  box.hidden = false;
  const current = String((state.route && state.route.instance) || state.localInstanceId || ids[0]);
  const select = el('select', {
    class: 'instance-switcher__select',
    attrs: { 'aria-label': '实例视图' },
  });
  for (const id of ids) {
    select.appendChild(el('option', {
      text: id,
      attrs: { value: id, ...(id === current ? { selected: '' } : {}) },
    }));
  }
  select.addEventListener('change', () => {
    const next = String(select.value || '');
    if (next) navigateInstance(next);
  });
  box.appendChild(select);
}

function applyFederationStatus(st) {
  const local = String((st && st.local_instance_id)
    || state.localInstanceId || 'local');
  state.localInstanceId = local;
  state.federation = (st && st.enabled)
    ? { ...st, local_instance_id: local }
    : { ...(st || {}), enabled: false, mode: 'single', local_instance_id: local, peers: [] };
  state.federationProbed = true;
  state.federationError = null;
  setCacheInstanceId((state.route && state.route.instance) || local);
  renderInstanceSwitcher();
  if (state.page && typeof state.page.onFederationStatus === 'function') {
    try { state.page.onFederationStatus(state.federation); } catch (err) { console.error('[page] onFederationStatus error', err); }
  }
}

async function refreshFederationStatus() {
  if (state.federationProbing) return;
  state.federationProbing = true;
  try {
    const st = await api.getFederationStatus();
    applyFederationStatus(st);
  } catch (err) {
    if (err && err.status === 401) return;   // 既有登录流程由 api.js 广播
    if (err && err.status === 404) {
      applyFederationStatus({ enabled: false, mode: 'single',
        local_instance_id: state.localInstanceId || 'local', peers: [] });
    } else {
      state.federationError = err;
      if (!state.federation) {
        state.federation = { enabled: false, mode: 'single',
          local_instance_id: state.localInstanceId || 'local', peers: [] };
      }
      renderInstanceSwitcher();
    }
  } finally {
    state.federationProbing = false;
  }
}

function maybeProbeFederation() {
  if (state.federationProbed || state.federationProbing) return;
  refreshFederationStatus();
}

// 批6 R-2：展开态下视口跨回桌面（>768px）自动清零 is-open+backdrop，
// 防遮罩残留盖住桌面布局；跨回移动端不自动开（openMobileSidebar 守卫已挡）。
const _sidebarMq = window.matchMedia('(max-width: 768px)');
_sidebarMq.addEventListener('change', () => {
  if (!_sidebarMq.matches) closeMobileSidebar();
});


// SSE message 归一：task 当前实现发的是 build_message 的 `id`，spec 形状是 `msg_id`
function normalizeSseMessage(data) {
  if (!data || !data.msg) return data;
  const msg = data.msg;
  const senderName = msg.sender_name ?? msg.from_name ?? msg.name ?? null;
  return {
    ...data,
    ns: data.ns || data.space_id,
    space_id: data.space_id || data.ns,
    instance_id: data.instance_id || null,
    origin_instance: data.origin_instance || msg.origin_instance || null,
    msg: {
      ...msg,
      msg_id: msg.msg_id || msg.id,
      ns: msg.ns || data.ns || data.space_id,
      from: msg.from ?? msg.from_id,
      to: msg.to ?? msg.to_id,
      sender_name: senderName,
      to_name: msg.to_name ?? msg.recipient_name ?? null,
      reply_to: msg.reply_to ?? null,
      received_at: msg.received_at || msg.ts || new Date().toISOString(),
      via: msg.via || msg.direction || 'inbox',
      direction: msg.direction || msg.via || 'inbox',
      origin_instance: msg.origin_instance || data.origin_instance || null,
    },
  };
}

// ---------- 批68：改名 SSE 本地收敛 ----------

function eventSpaceId(data) {
  return String((data && (data.space_id || data.ns)) || '');
}

function eventNewName(data) {
  const v = data && (data.space_name ?? data.new_name ?? data.name);
  return typeof v === 'string' ? v : '';
}

function patchNamespaceName(spaceId, newName) {
  if (!spaceId || !newName) return false;
  const list = Array.isArray(state.namespaces) ? state.namespaces : [];
  let changed = false;
  for (const n of list) {
    if (!n || typeof n !== 'object') continue;
    const id = String(n.space_id || n.ns || '');
    if (id === spaceId || String(n.ns || '') === spaceId) {
      n.name = newName;
      n.name_ci = normCi(newName);
      changed = true;
    }
  }
  if (changed) {
    state.namespaces = list;
    if (sidebar) sidebar.setNamespaces(list);
  }
  return changed;
}

function invalidateRenameCaches() {
  swrCache.invalidate(CACHE_KEYS.spaceSeatsPrefix);
  swrCache.invalidate(CACHE_KEYS.spaceMessagesPrefix);
  swrCache.invalidate(CACHE_KEYS.overview);
  swrCache.invalidate('namespaces');
  swrCache.invalidate('routes:');
  swrCache.invalidate('manage:');
  swrCache.invalidate('dashboard:');
  swrCache.invalidate('tasklog:');
}

// ---------- v0.4.0 A-6a：401 ⇒ 一次性 token 注入 ----------
// 人裁约束：浏览器首访 401 挑战后**一次注入**，HttpOnly cookie 承载，
// 不要求每次手填。注入成功后重载页面（之后所有请求含 SSE 自动带 cookie）。
let authPromptOpen = false;
let authDisabledNoticeAt = 0;

function promptAdminToken() {
  if (authPromptOpen) return;         // 防 401 风暴叠多个对话框
  // v0.5.0 S-C：未启用鉴权时无注入框可弹，明确提示需启用管理凭据（Admin Token）。
  if (state && state.health && state.health.auth && state.health.auth.enabled === false) {
    const now = Date.now();
    if (now - authDisabledNoticeAt > 3000) {
      authDisabledNoticeAt = now;
      toast('需启用管理凭据（Admin Token）方可改名（当前未启用面板鉴权，请在「管理 → 安全」开启并设置）',
        { kind: 'error' });
    }
    return;
  }
  authPromptOpen = true;
  const input = el('input', {
    class: 'confirm-box__value',
    type: 'password',
    placeholder: '输入管理密码 / admin token',
    style: 'width:100%',
  });
  const errBox = el('div', { class: 'form-error', style: 'display:none' });
  const body = el('div', { class: 'confirm-box' }, [
    el('div', { class: 'confirm-box__row' }, [
      el('div', { class: 'confirm-box__label', text: '管理凭据' }),
      el('div', { class: 'confirm-box__body',
                  text: '面板已启用鉴权。输入管理密码后浏览器记住 30 天。'
                        + ' 密码遗忘可在服务器用 --auth-mode on 重设；'
                        + ' 既有部署仍可使用 <data>/admin-token。' }),
    ]),
    input,
    errBox,
  ]);
  const m = openModal({
    title: '需要管理凭据',
    body,
    footer: [
      el('button', { class: 'btn btn--primary', text: '注入',
        onclick: async () => {
          const tok = String(input.value || '').trim();
          if (!tok) {
            errBox.textContent = '请输入管理密码 / admin token';
            errBox.style.display = '';
            return;
          }
          try {
            await api.adminLogin(tok);
            authPromptOpen = false;
            m.close();
            toast('凭据已注入，正在重载…');
            setTimeout(() => window.location.reload(), 400);
          } catch (err) {
            errBox.textContent = (err && err.status === 401)
              ? '密码/凭据不正确' : `注入失败：${(err && err.message) || err}`;
            errBox.style.display = '';
          }
        } }),
    ],
    onClose: () => { authPromptOpen = false; },
  });
  setTimeout(() => input.focus(), 30);
}

// ---------- 页面上下文 ----------

Object.assign(ctx, {
  api,
  cache: swrCache,
  state,
  navigate,
  refreshNamespaces,
  refreshHealth,
  openCompose,
  setTitle,
  toast,
  markDataFresh() {
    state.lastDataAt = new Date();
    hideStale();
  },
});


// ---------- 启动 ----------

async function boot() {
  state.federation = null;
  state.localInstanceId = 'local';
  state.federationProbed = false;
  state.federationProbing = false;
  state.federationError = null;
  setCacheInstanceId('local');
  sidebar = new Sidebar({
    nav: els.nav,
    search: els.search,
    onNavigate: (hash) => navigate(hash),
  });

  els.menuBtn.addEventListener('click', openMobileSidebar);
  els.backdrop.addEventListener('click', closeMobileSidebar);

  // v0.4.0 A-6a：api.js 在 401 时广播此事件 ⇒ 弹一次性注入框。
  window.addEventListener('mqtt-admin-unauthorized', () => {
    swrCache.clear();
    setAuthReady(false);
    cancelAll();
    promptAdminToken();
  });

  document.addEventListener('keydown', (ev) => {
    const tag = (ev.target && ev.target.tagName) || '';
    const typing = tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || (ev.target && ev.target.isContentEditable);
    if (ev.key === '/' && !typing) {
      ev.preventDefault();
      sidebar.focusSearch();
    } else if (ev.key === 'Escape') {
      closeMobileSidebar();
    }
  });

  window.addEventListener('hashchange', renderRoute);

  if (!window.location.hash) {
    window.history.replaceState(null, '', '#/overview');
  }

  setConn('connecting');
  // 批68：首屏先取 namespaces，使 #/space/<name> 能在挂载前解析为不可变 space_id。
  await refreshNamespaces().catch(() => {});
  renderRoute();
  maybeProbeFederation();

  // 首次健康态：失败也继续渲染（页面各自显示错误/空态）
  refreshHealth().catch(() => {});

  // 批39 V-2-3：全局 SSE 首次 connected 不刷页面（首屏由各页 mount 自带 load()；
  // space 由 space.js loadAll() 独拉）。仅真实断线后的重连触发补偿 refresh。
  let pageSseConnected = false;
  state.sse = new SseClient({
    message: (data) => {
      ctx.markDataFresh();
      if (state.page && typeof state.page.onSseMessage === 'function') {
        state.page.onSseMessage(normalizeSseMessage(data));
      }
    },
    // 批51 T1：群聊 SSE 独立分发——绝不走 normalizeSseMessage（保 room/不误标私信已读）
    group_message: (data) => {
      ctx.markDataFresh();
      if (state.page && typeof state.page.onSseGroupMessage === 'function') {
        state.page.onSseGroupMessage(data);
      }
    },
    // 批68：Space/Seat 改名即时刷新侧栏/标题/当前页并清缓存（内部键为不可变 space_id）
    space_rename: (data) => {
      ctx.markDataFresh();
      const sid = eventSpaceId(data);
      const newName = eventNewName(data);
      if (sid && newName) patchNamespaceName(sid, newName);
      invalidateRenameCaches();
      const route = state.route || {};
      if (route.page === 'space' && route.ns && (!sid || String(route.ns) === sid)) {
        applyRouteTitle(route);
        if (state.page && typeof state.page.onSseSpaceRename === 'function') {
          try { state.page.onSseSpaceRename(data); } catch (err) { console.error('[page] onSseSpaceRename error', err); }
        } else if (state.page && typeof state.page.refresh === 'function') {
          try { state.page.refresh(); } catch (err) { console.error('[page] refresh error', err); }
        }
      } else if (route.page !== 'space' && state.page && typeof state.page.refresh === 'function') {
        try { state.page.refresh(); } catch (err) { console.error('[page] refresh error', err); }
      }
      refreshNamespaces().catch(() => {});
    },
    seat_rename: (data) => {
      ctx.markDataFresh();
      const sid = eventSpaceId(data);
      invalidateRenameCaches();
      const route = state.route || {};
      if (route.page === 'space') {
        if (!sid || String(route.ns) === sid) {
          if (state.page && typeof state.page.onSseSeatRename === 'function') {
            try { state.page.onSseSeatRename(data); } catch (err) { console.error('[page] onSseSeatRename error', err); }
          } else if (state.page && typeof state.page.refresh === 'function') {
            try { state.page.refresh(); } catch (err) { console.error('[page] refresh error', err); }
          }
        }
      } else if (state.page && typeof state.page.refresh === 'function') {
        try { state.page.refresh(); } catch (err) { console.error('[page] refresh error', err); }
      }
      refreshNamespaces().catch(() => {});
    },
    seat: (data) => {
      ctx.markDataFresh();
      if (state.page && typeof state.page.onSseSeat === 'function') state.page.onSseSeat(data);
      // #9：席位事件也驱动侧栏在线数收敛（去抖 600ms，避免心跳抖动触发风暴）
      if (seatSidebarTimer) clearTimeout(seatSidebarTimer);
      seatSidebarTimer = window.setTimeout(() => {
        seatSidebarTimer = null;
        refreshNamespaces().catch(() => {});
      }, 600);
    },
    pending: (data) => {
      ctx.markDataFresh();
      if (state.page && typeof state.page.onSsePending === 'function') state.page.onSsePending(data);
    },
    log: (data) => {
      ctx.markDataFresh();
      if (state.page && typeof state.page.onSseLog === 'function') state.page.onSseLog(data);
    },
    // v0.2.1 R7：浏览即读后由 gateway 推 read；侧栏/概览的未读徽标随之收敛
    read: (data) => {
      ctx.markDataFresh();
      if (state.page && typeof state.page.onSseRead === 'function') state.page.onSseRead(data);
      if (readSidebarTimer) clearTimeout(readSidebarTimer);
      readSidebarTimer = window.setTimeout(() => {
        readSidebarTimer = null;
        refreshNamespaces().catch(() => {});
      }, 300);
    },
    status: (status) => {
      if (state.page && typeof state.page.onSseStatus === 'function') {
        try { state.page.onSseStatus(status); } catch (err) { console.error('[page] onSseStatus error', err); }
      }
      if (status === 'connected') {
        setConn('connected');
        hideStale();
        refreshNamespaces().catch(() => {});
        if (pageSseConnected) {
          if (state.page && typeof state.page.refresh === 'function') {
            try { state.page.refresh(); } catch (err) { console.error('[page] refresh error', err); }
          }
        } else {
          pageSseConnected = true;      // 首次连接：各页 mount 已自拉，跳过
        }
      } else if (status === 'disconnected') {
        setConn('disconnected');
        showStale();
      } else {
        setConn('connecting');
      }
    },
  });
  // v0.4.0 A-6a：SSE 建流前先探活——EventSource 拿不到 401 status，若无凭据
  // 直接建流会变成「反复重连失败」的静默态（用户看不到注入框）。故先打一次
  // 受保护的 GET /api/overview：401 ⇒ 弹注入框且不建流；成功才 start()。
  try {
    await api.getOverview();
    setAuthReady(true);
    state.sse.start();
  } catch (err) {
    setAuthReady(false);
    if (err && err.status === 401) {
      promptAdminToken();            // 注入成功后 reload，届时重新走本路径
    } else {
      state.sse.start();             // 其他错误（网络/500）不拦 SSE，按原逻辑走
    }
  }

  // 低频兜底刷新：SSE 正常时只刷侧栏/健康；页面内容由 SSE 驱动
  window.setInterval(() => { refreshNamespaces().catch(() => {}); }, 30000);
  window.setInterval(() => { refreshHealth().catch(() => {}); }, 15000);
}

boot();

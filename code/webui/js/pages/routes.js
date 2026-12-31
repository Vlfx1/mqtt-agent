// pages/routes.js —— 批53 T1：路由星图编排/兼容层（Canvas 引擎在 routes_canvas.js，抽屉在 routes_drawer.js）
// 硬兼容：routes:<ns> 仍严格存 seats-only；graph 独立 routes:graph:<ns>:<days>；保留 DOM 席位名册与「（历史）」字面量。
import { api } from '../api.js';
import { CACHE_KEYS, swrCache } from '../cache.js';
import { el, clear, errorMessage, emptyState } from '../ui.js';
import { createRoutesCanvas, computeCenterId } from './routes_canvas.js';
import { createRoutesDrawer } from './routes_drawer.js';
const EDGE_TTL_MS = 10000;
const SEEN_TTL_MS = 60000;
const MAX_ITEMS = 600;
const MAX_DOTS_PER_STAR = 120;
const routeGraphKey = (ns, days) => `routes:graph:${encodeURIComponent(String(ns ?? ''))}:${days === 7 ? 7 : 30}`;
function readPinned() {
  try {
    const raw = localStorage.getItem('webui.pins');
    const list = raw ? JSON.parse(raw) : [];
    return Array.isArray(list) ? list : [];
  } catch { return []; } }
function safePreview(text) {
  return String(text || '').replace(/[\r\n]+/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 80); }
function itemMs(item) {
  const t = Date.parse(item?.receivedAt || item?.received_at || item?.ts || '');
  return Number.isFinite(t) ? t : 0; }
function cmpId(a, b) { return a.id < b.id ? -1 : (a.id > b.id ? 1 : 0); }
function kindLabel(kind) { return kind === 'human' ? '人类' : kind === 'gateway' ? '系统' : kind === 'unknown' ? '未知席位' : 'AI'; }
function statusLabel(p) {
  if (p.online === true || p.status === 'online') return 'online';
  return p.liveness && p.liveness !== 'offline' ? p.liveness : 'offline'; }
function toNum(v) { const n = Number(v); return Number.isFinite(n) ? n : 0; }
function normalizeGraphItems(list) {
  const seen = new Set();
  const out = [];
  for (const raw of Array.isArray(list) ? list : []) {
    if (!raw || !raw.msg_id || !raw.from || !raw.to || raw.from === raw.to) continue;
    const via = raw.via || raw.direction || 'inbox';
    if (via !== 'send' && via !== 'inbox') continue;
    const id = String(raw.msg_id);
    if (seen.has(id)) continue;
    seen.add(id);
    out.push({ id, from: String(raw.from), to: String(raw.to), preview: safePreview(raw.preview),
      receivedAt: raw.received_at || raw.ts || '', ts: raw.ts || '', via, isLive: raw.isLive === true }); }
  out.sort((a, b) => (itemMs(b) - itemMs(a)) || (a.id < b.id ? 1 : a.id > b.id ? -1 : 0));
  return out; }
export function mount(container, ctx, nsArg) {
  let destroyed = false;
  let currentNs = nsArg || null;
  let namespaces = [];
  let seats = new Map();
  let graph = null;
  let graphError = false;
  let items = [];
  let seen = new Map();
  let windowDays = 30;
  let layout = 'gravity';
  let orbitEnabled = true;
  let selectedPlanetId = null;
  let focusDir = 'all';
  let loadSeq = 0;
  let graphSeq = 0; let graphRev = 0; let graphSource = '';
  let graphAbort = null;
  let reloadTimer = null;
  let drawer = null;
  const root = el('div', { class: 'page-inner route-page' });
  const headHint = el('span', { class: 'hint', text: '重心按当前时间窗总信件数自动定位；点击星球/光点查看详情。' });
  const statCenter = el('strong', { class: 'mono route-stat-value', text: '—' });
  const statSeats = el('strong', { class: 'mono route-stat-value', text: '0' });
  const statDots = el('strong', { class: 'mono route-stat-value', text: '0' });
  const statLive = el('strong', { class: 'mono route-stat-value', text: '0' });
  const statsBar = el('div', { class: 'route-stats' },
    el('span', {}, '重心 ', statCenter), el('span', {}, '席位 ', statSeats),
    el('span', {}, '光点 ', statDots), el('span', {}, '飞光 ', statLive));
  const nsSelect = el('select', { attrs: { 'aria-label': '选择 Space' } });
  const windowBtns = [7, 30].map((days) => {
    const btn = el('button', { class: `route-seg__btn${days === windowDays ? ' is-active' : ''}`,
      type: 'button', text: `${days}d`, dataset: { routeWindow: String(days) },
      attrs: { 'aria-pressed': String(days === windowDays) } });
    btn.addEventListener('click', () => setWindow(days));
    return btn; });
  const layoutBtns = [['gravity', '流量重心'], ['ring', '均衡环轨']].map(([key, label]) => {
    const btn = el('button', { class: `route-seg__btn${key === layout ? ' is-active' : ''}`,
      type: 'button', text: label, dataset: { routeLayout: key },
      attrs: { 'aria-pressed': String(key === layout) } });
    btn.addEventListener('click', () => setLayout(key));
    return btn; });
  const orbitBtn = el('button', { class: 'route-tool-btn', type: 'button', text: '⟳ 公转: 开', attrs: { 'aria-label': '切换星球公转' } });
  const resetBtn = el('button', { class: 'route-tool-btn', type: 'button', text: '⌖ 复位', attrs: { 'aria-label': '复位视角与抽屉' } });
  const pageHead = el('div', { class: 'page-head route-head' },
    el('div', { class: 'route-head__left' }, el('div', { class: 'route-head__title' }, el('span', { text: 'Space 星域 · ' }), el('span', { class: 'mono', text: '路由星图' })), headHint, statsBar),
    el('div', { class: 'route-head__right' },
      el('div', { class: 'route-seg', attrs: { role: 'group', 'aria-label': '时间窗' } }, windowBtns),
      el('div', { class: 'route-seg', attrs: { role: 'group', 'aria-label': '拓扑布局' } }, layoutBtns),
      orbitBtn, resetBtn, nsSelect));
  const notice = el('div', { class: 'route-notice', hidden: true });
  const canvas = el('canvas', { class: 'route-canvas', attrs: { role: 'img', 'aria-label': '路由星图' } });
  const hoverCard = el('div', { class: 'route-hover-card', hidden: true, attrs: { 'aria-hidden': 'true' } });
  const roster = el('div', { class: 'route-seat-roster sr-only', attrs: { 'aria-label': '席位名册' } });
  const legend = el('div', { class: 'route-legend route-legend--overlay', attrs: { 'aria-hidden': 'true' } },
    el('span', { class: 'route-legend__item' }, el('span', { class: 'route-legend__dot route-legend__dot--online' }), '在线席位'),
    el('span', { class: 'route-legend__item' }, el('span', { class: 'route-legend__dot route-legend__dot--offline' }), '离线/历史'),
    el('span', { class: 'route-legend__item' }, el('span', { class: 'route-legend__line' }), '实时飞光'),
    el('span', { class: 'route-legend__hint', text: '悬停减速 · 点击星球/光点 · 拖拽平移 · 滚轮缩放 · 双击复位' }));
  const card = el('div', { class: 'card route-card' }, canvas, hoverCard, legend, roster);
  const empty = el('div', { class: 'route-empty', hidden: true });
  const cardWrap = el('div', { class: 'route-card-wrap' }, card, empty);
  root.appendChild(pageHead);
  root.appendChild(notice);
  root.appendChild(cardWrap);
  container.appendChild(root);
  const view = createRoutesCanvas({
    canvas, hoverCard,
    onPlanetClick: (id) => focusPlanet(id, true),
    onDotClick: (dot) => openMessage(dot, null),
    onBlankClick: () => { selectedPlanetId = null; view.setSelectedMsg(null); view.clearFocus(); if (drawer) drawer.close(); },
    onLiveLanded: (msg) => { onLiveLanded(msg); }, });
  drawer = createRoutesDrawer({
    container: card, getNs: () => currentNs, colorFor: (id) => view.colorFor(id),
    getPlanetDetail: (id) => planetDetail(id),
    onFilter: (dir) => { focusDir = dir || 'all'; view.setFocusDir(focusDir); },
    onJump: (payload) => { const ns = payload?.ns || currentNs; if (ns && typeof ctx.navigate === 'function') ctx.navigate(`#/space/${encodeURIComponent(ns)}`); if (drawer) drawer.close(); },
    onClose: () => { view.setSelectedMsg(null); }, });
  function ensureStats(fromId, toId) {
    if (!graph) graph = { days: windowDays, seat_stats: {}, items: [] };
    if (!graph.seat_stats || typeof graph.seat_stats !== 'object') graph.seat_stats = {};
    for (const id of [fromId, toId]) if (id && !graph.seat_stats[id]) graph.seat_stats[id] = { sent: 0, received: 0, total: 0 }; }
  function bumpStatsIn(stats, fromId, toId) {
    for (const [id, key] of [[fromId, 'sent'], [toId, 'received']]) { if (!id) continue;
      const s = stats[id] || (stats[id] = { sent: 0, received: 0, total: 0 });
      s[key] = toNum(s[key]) + 1; s.total = toNum(s.sent) + toNum(s.received); } }
  function bumpStats(fromId, toId) { ensureStats(fromId, toId); bumpStatsIn(graph.seat_stats, fromId, toId); }
  function planetFromSeat(seat) {
    const online = seat.online === true || seat.status === 'online';
    return { id: String(seat.id || ''), name: String(seat.name || seat.card?.name || seat.id || ''),
      kind: seat.kind || 'ai', online, status: online ? 'online' : (seat.status || 'offline'),
      liveness: seat.liveness || (online ? 'fresh' : 'offline'), heartbeatAge: seat.heartbeat_age_s,
      worktree: seat.worktree || '', machine: seat.machine || '',
      instance_id: seat.instance_id || '', node_name: seat.node_name || '', connection_mode: seat.connection_mode || '',
      description: seat.description || seat.card?.description || '',
      card: seat.card || null, residual: seat.residual === true, sent: 0, received: 0, total: 0 }; }
  function buildPlanets() {
    const map = new Map();
    for (const [id, seat] of seats) map.set(id, planetFromSeat(seat));
    const stats = graph && graph.seat_stats && typeof graph.seat_stats === 'object' ? graph.seat_stats : {};
    for (const [id, p] of map) {
      const st = stats[id];
      if (!st) continue;
      p.sent = toNum(st.sent); p.received = toNum(st.received);
      p.total = Number.isFinite(Number(st.total)) ? Number(st.total) : p.sent + p.received; }
    for (const p of map.values()) {
      if (!Number.isFinite(Number(p.total))) p.total = toNum(p.sent) + toNum(p.received); }
    return Array.from(map.values()); }
  function buildDots(planets) {
    const ids = new Set(planets.map((p) => p.id));
    const perHost = new Map();
    const dots = [];
    for (const item of items) {
      if (!ids.has(item.to) || !ids.has(item.from)) continue;
      const n = perHost.get(item.to) || 0;
      if (n >= MAX_DOTS_PER_STAR) continue;
      perHost.set(item.to, n + 1);
      dots.push({ id: item.id, from: item.from, to: item.to, preview: item.preview,
        received_at: item.receivedAt, via: item.via, isLive: item.isLive }); }
    return dots; }
  function planetDetail(id) {
    const planets = buildPlanets();
    const planet = planets.find((p) => p.id === id);
    if (!planet) return null;
    const nameOf = (sid) => {
      const hit = planets.find((p) => p.id === String(sid));
      return (hit && hit.name) || String(sid);
    };
    const stats = { sent: planet.sent || 0, received: planet.received || 0, total: planet.total || 0,
      online: planet.online === true, liveness: planet.liveness || 'offline' };
    const related = items.filter((m) => m.from === id || m.to === id);
    const peerMap = new Map();
    for (const m of related) {
      const other = m.to === id ? m.from : m.to;
      peerMap.set(other, (peerMap.get(other) || 0) + 1); }
    const peers = Array.from(peerMap.entries()).map(([peerId, count]) => ({ id: peerId, name: nameOf(peerId), count }))
      .sort((a, b) => (b.count - a.count) || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)).slice(0, 4);
    const shown = Math.min(MAX_DOTS_PER_STAR, items.filter((m) => m.to === id).length);
    const real = stats.received;
    const centerId = computeCenterId(planets);
    return { planet, windowDays, centerId, isCenter: centerId === id, stats, shown, real,
      truncated: Boolean(graph && graph.truncated === true) || shown < real, peers,
      recent: related.slice(0, 8).map((m) => ({ ...m, from_name: nameOf(m.from), to_name: nameOf(m.to) })) }; }
  function renderRoster(planets) {
    clear(roster);
    for (const p of planets.slice().sort(cmpId)) {
      const shown = p.name || p.id;
      const label = p.residual ? `${shown}（历史）` : shown;
      const btn = el('button', { class: 'route-roster__item', type: 'button', dataset: { routeSeat: p.id },
        text: `${label} · ${kindLabel(p.kind)} · ${statusLabel(p)}` });
      btn.addEventListener('click', () => focusPlanet(p.id, true));
      roster.appendChild(btn); } }
  function updateStats(planets, centerId) {
    const dbg = view.getDebugState();
    statCenter.textContent = centerId || '—';
    statSeats.textContent = String(planets.length);
    statDots.textContent = String(dbg.dotCount);
    statLive.textContent = String(dbg.liveCount); card.dataset.routeGraphRev = String(graphRev); card.dataset.routeGraphSource = graphSource; }
  function updateNotice() {
    if (!currentNs) { notice.hidden = true; return; }
    if (graphError) {
      notice.hidden = false; notice.textContent = '历史星图暂不可用，已降级为席位视图（实时流量仍可用）。'; return; }
    if (graph && graph.truncated) {
      notice.hidden = false;
      notice.textContent = `当前时间窗共 ${graph.total_in_window ?? '—'} 封，仅展示最近 ${items.length} 封光点（单星最多 120 颗）。`;
      return; }
    notice.hidden = true; notice.textContent = ''; }
  function sync({ resetDots = false } = {}) {
    const planets = buildPlanets();
    const centerId = computeCenterId(planets);
    if (resetDots) view.setWorld({ planets, dots: buildDots(planets), centerId, windowDays, layout, orbitEnabled, focusDir, selectedMsgId: null });
    else view.setPlanets(planets, { windowDays, layout, orbitEnabled, focusDir });
    renderRoster(planets);
    updateStats(planets, centerId);
    updateNotice();
    if (drawer && drawer.isOpen() && drawer.getMode() === 'planet' && selectedPlanetId) drawer.refreshPlanet(); }
  function applySnapshot(snap) {
    if (!snap) return false;
    if (Array.isArray(snap.namespaces) && snap.namespaces.length) namespaces = snap.namespaces.slice();
    const prevKey = Array.from(seats.keys()).sort().join('\0');
    seats = new Map((Array.isArray(snap.seats) ? snap.seats : []).map((s) => [String(s.id), s]));
    const nextKey = Array.from(seats.keys()).sort().join('\0');
    fillNsSelect();
    sync({ resetDots: prevKey !== nextKey });
    return true; }
  function applyGraph(value, days, source = '') {
    graphError = !value;
    const base = normalizeGraphItems(value?.items || []);
    const baseIds = new Set(base.map((m) => m.id));
    const extra = items.filter((m) => m.isLive && !baseIds.has(m.id));
    const stats = {};
    for (const [id, st] of Object.entries((value?.seat_stats && typeof value.seat_stats === 'object') ? value.seat_stats : {})) stats[id] = { ...st };
    for (const m of extra) bumpStatsIn(stats, m.from, m.to);
    graph = value ? { ...value, seat_stats: stats, days } : null;
    base.push(...extra);
    base.sort((a, b) => (itemMs(b) - itemMs(a)) || (a.id < b.id ? 1 : a.id > b.id ? -1 : 0));
    items = base.slice(0, MAX_ITEMS + 100);
    graphRev += 1; graphSource = source;
    sync({ resetDots: true }); }
  async function fetchGraph(ns, days, { force = false } = {}) {
    const key = routeGraphKey(ns, days); let hadCache = false;
    if (!force) {
      const cached = swrCache.peek(key);
      if (cached) { hadCache = true; applyGraph(cached, days, 'cache'); } }
    if (graphAbort) { try { graphAbort.abort(); } catch { /* ignore */ } }
    const ac = new AbortController(); graphAbort = ac;
    const seq = ++graphSeq;
    try {
      const res = await swrCache.runDedup(key, () => api.getRouteGraph(ns, days, MAX_ITEMS, ac.signal), {
        shouldCommit: () => !destroyed && seq === graphSeq && ns === currentNs && days === windowDays, });
      if (destroyed || seq !== graphSeq || ns !== currentNs || days !== windowDays) return;
      if (!res.committed) return;
      if (res.value) applyGraph(res.value, days, 'fresh');
      else if (!hadCache) { graph = null; graphError = true; items = []; sync({ resetDots: true }); }
    } catch (err) {
      if (destroyed || seq !== graphSeq || ns !== currentNs || days !== windowDays || err?.name === 'AbortError') return;
      if (!hadCache) { graph = null; graphError = true; items = []; sync({ resetDots: true }); } } }
  function ensureNamespaces() {
    if (Array.isArray(ctx.state.namespaces) && ctx.state.namespaces.length) { namespaces = ctx.state.namespaces.slice(); return Promise.resolve(namespaces); }
    return Promise.resolve(ctx.refreshNamespaces()).then((list) => { namespaces = Array.isArray(list) ? list.slice() : []; return namespaces; })
      .catch(() => { namespaces = []; return namespaces; }); }
  function nsKeyOf(n) { return String((n && (n.space_id || n.ns)) || ''); }
  const eventMatchesNs = (data) => Boolean(data)
    && (data.ns === currentNs || data.space_id === currentNs);
  function nsLabelOf(n) { return String((n && (n.name || n.ns || n.space_id)) || ''); }
  function resolveNsRef(ref) {
    if (!ref) return ref;
    const want = String(ref);
    const exact = namespaces.find((n) => nsKeyOf(n) === want || String((n && n.ns) || '') === want);
    if (exact) return nsKeyOf(exact) || ref;
    const ci = want.toLowerCase();
    const byName = namespaces.find((n) => String((n && (n.name_ci || n.name || n.ns)) || '').toLowerCase() === ci);
    return byName ? (nsKeyOf(byName) || ref) : ref;
  }
  function nsLabelFor(ref) {
    const hit = namespaces.find((n) => nsKeyOf(n) === String(ref) || String((n && n.ns) || '') === String(ref));
    return hit ? (nsLabelOf(hit) || String(ref)) : String(ref || '');
  }
  function defaultNs() {
    const ids = namespaces.map(nsKeyOf).filter(Boolean);
    for (const p of readPinned()) {
      const hit = namespaces.find((n) => [nsKeyOf(n), n && n.ns, n && n.name]
        .filter(Boolean).some((v) => String(v) === String(p) || String(v).toLowerCase() === String(p).toLowerCase()));
      if (hit) return nsKeyOf(hit);
    }
    return ids[0] || null; }
  function fillNsSelect() {
    clear(nsSelect);
    if (!namespaces.length) { nsSelect.appendChild(el('option', { value: '', text: '（暂无 Space）' })); nsSelect.disabled = true; return; }
    nsSelect.disabled = false;
    for (const n of namespaces) {
      if (n && (n.space_id || n.ns)) {
        nsSelect.appendChild(el('option', { value: nsKeyOf(n), text: nsLabelOf(n) }));
      }
    }
    if (currentNs && !namespaces.some((n) => nsKeyOf(n) === currentNs)) {
      nsSelect.appendChild(el('option', { value: currentNs, text: currentNs }));
    }
    nsSelect.value = currentNs || ''; }
  function setEmpty(show, text) {
    empty.hidden = !show;
    if (show) { clear(empty); empty.appendChild(text || emptyState({ title: '暂无 Space', hint: '本机身份库与 retained card 都为空；注册一个身份后会出现在这里。' })); } }
  async function load() {
    if (destroyed) return;
    let cacheHit = false;
    if (currentNs) {
      const cached = swrCache.peek(CACHE_KEYS.routes(currentNs));
      if (cached) { applySnapshot(cached); cacheHit = true; } }
    await ensureNamespaces();
    if (destroyed) return;
    if (currentNs) currentNs = resolveNsRef(currentNs);
    if (!currentNs) currentNs = defaultNs();
    fillNsSelect();
    if (!currentNs) { seats = new Map(); graph = null; graphError = false; items = []; sync({ resetDots: true }); card.hidden = true; setEmpty(true); return; }
    card.hidden = false; setEmpty(false);
    const ns = currentNs;
    if (!cacheHit) {
      const cached = swrCache.peek(CACHE_KEYS.routes(ns));
      if (cached) { applySnapshot(cached); cacheHit = true; } }
    const seq = ++loadSeq;
    const skipSeats = cacheHit && swrCache.consumePrefetch(CACHE_KEYS.routes(ns));
    const graphPromise = fetchGraph(ns, windowDays);
    if (!skipSeats) {
      try {
        const res = await swrCache.runDedup(CACHE_KEYS.routes(ns), async () => {
          const data = await api.getSeats(ns);
          return { seats: data.seats || [], namespaces: namespaces.slice() };
        }, { shouldCommit: () => !destroyed && seq === loadSeq && ns === currentNs });
        if (!destroyed && seq === loadSeq && ns === currentNs && res.committed) {
          applySnapshot(res.value);
          if (typeof ctx.markDataFresh === 'function') ctx.markDataFresh(); }
      } catch (err) {
        if (!destroyed && seq === loadSeq && ns === currentNs && !cacheHit) {
          card.hidden = false;
          setEmpty(true, el('div', { class: 'form-error', text: `读取席位失败：${errorMessage(err)}` })); } } }
    await graphPromise; }
  function reloadSeatsSoon() {
    if (reloadTimer || destroyed) return;
    reloadTimer = window.setTimeout(async () => {
      reloadTimer = null;
      if (destroyed || !currentNs) return;
      const ns = currentNs;
      const token = swrCache.begin(CACHE_KEYS.routes(ns));
      try {
        const data = await api.getSeats(ns);
        if (destroyed || ns !== currentNs) return;
        const snap = { seats: data.seats || [], namespaces: namespaces.slice() };
        if (!swrCache.commit(token, snap)) return;
        seats = new Map(snap.seats.map((s) => [String(s.id), s]));
        sync({ resetDots: false });
      } catch { /* 保留旧视图，全局 stale banner 已提示 */ }
    }, 300); }
  function focusPlanet(id, openDrawer = true) {
    selectedPlanetId = id || null;
    view.focusPlanet(id);
    view.setSelectedMsg(null);
    if (openDrawer && id && drawer) drawer.openPlanet(id); }
  function openMessage(dot, returnPlanetId = null) {
    if (!dot || !dot.id) return;
    view.setSelectedMsg(dot.id);
    if (drawer) drawer.openMessage(dot, { returnPlanetId }); }
  function setWindow(days) {
    if (days !== 7 && days !== 30) return;
    if (days === windowDays) return;
    windowDays = days;
    for (const btn of windowBtns) {
      const on = Number(btn.dataset.routeWindow) === days;
      btn.classList.toggle('is-active', on); btn.setAttribute('aria-pressed', String(on)); }
    graph = null; graphError = false; items = []; sync({ resetDots: true });
    if (currentNs) fetchGraph(currentNs, windowDays); }
  function setLayout(key) {
    if (key !== 'gravity' && key !== 'ring') return;
    layout = key;
    for (const btn of layoutBtns) {
      const on = btn.dataset.routeLayout === key;
      btn.classList.toggle('is-active', on); btn.setAttribute('aria-pressed', String(on)); }
    sync({ resetDots: false }); }
  function setOrbit() {
    orbitEnabled = !orbitEnabled;
    orbitBtn.textContent = orbitEnabled ? '⟳ 公转: 开' : '⟳ 公转: 关';
    orbitBtn.classList.toggle('is-active', orbitEnabled);
    sync({ resetDots: false }); }
  function resetAll() {
    selectedPlanetId = null;
    view.resetView();
    if (drawer) drawer.close(); }
  function onLiveLanded(msg) {
    if (!msg) return;
    const id = String(msg.msg_id || msg.id || '');
    if (!id || items.some((m) => m.id === id)) return;
    const fromId = String(msg.from || ''); const toId = String(msg.to || '');
    if (!seats.has(fromId) || !seats.has(toId)) return;
    bumpStats(fromId, toId);
    items.unshift({ id, from: fromId, to: toId, preview: safePreview(msg.preview ?? msg.body ?? ''),
      receivedAt: msg.received_at || msg.ts || new Date().toISOString(), ts: msg.ts || '', via: msg.via || 'send', isLive: true });
    if (items.length > MAX_ITEMS + 100) items.length = MAX_ITEMS + 100;
    sync({ resetDots: false }); }
  function pruneSeen(now) { for (const [id, at] of seen) if (now - at > SEEN_TTL_MS) seen.delete(id); }
  nsSelect.addEventListener('change', () => {
    if (!nsSelect.value || nsSelect.value === currentNs) return;
    currentNs = nsSelect.value;
    try { window.history.replaceState(null, '', `#/routes/${encodeURIComponent(currentNs)}`); } catch { /* ignore */ }
    if (typeof ctx.setTitle === 'function') {
      const label = nsLabelFor(currentNs);
      ctx.setTitle(`路由 · ${label}`, `${label} · 路由 · mqtt-agent`);
    }
    loadSeq += 1; graphSeq += 1;
    if (graphAbort) { try { graphAbort.abort(); } catch { /* ignore */ } graphAbort = null; }
    seats = new Map(); graph = null; graphError = false; items = []; seen = new Map();
    selectedPlanetId = null; focusDir = 'all';
    view.clearFocus(); if (drawer) drawer.close();
    sync({ resetDots: true });
    load(); });
  orbitBtn.classList.add('is-active');
  orbitBtn.addEventListener('click', setOrbit);
  resetBtn.addEventListener('click', resetAll);
  const onKeydown = (ev) => {
    if (ev.key !== 'Escape') return;
    if (drawer && drawer.handleEscape()) return;
    if (view.hasFocus()) { selectedPlanetId = null; view.clearFocus(); } };
  window.addEventListener('keydown', onKeydown);
  load();
  return {
    destroy() {
      destroyed = true;
      if (graphAbort) { try { graphAbort.abort(); } catch { /* ignore */ } graphAbort = null; }
      if (reloadTimer) { clearTimeout(reloadTimer); reloadTimer = null; }
      window.removeEventListener('keydown', onKeydown);
      if (view) view.destroy();
      if (drawer) drawer.destroy();
    },
    refresh() { load(); },
    onSseMessage(data) {
      if (destroyed || !eventMatchesNs(data) || !data.msg) return;
      const msg = data.msg;
      if (!msg.msg_id || !msg.from || !msg.to || msg.from === msg.to) return;
      if (msg.via !== 'send' && msg.via !== 'inbox') return;
      const now = Date.now(); pruneSeen(now); const msgId = String(msg.msg_id);
      if (seen.has(msgId) || items.some((m) => m.id === msgId)) return; seen.set(msgId, now);
      const sourceAt = Date.parse(msg.received_at || msg.ts || '');
      if (Number.isFinite(sourceAt) && now - sourceAt > EDGE_TTL_MS) return;
      const fromId = String(msg.from); const toId = String(msg.to);
      if (!fromId || !toId || fromId === toId) return;
      if (!seats.has(fromId) || !seats.has(toId)) return;
      ensureStats(fromId, toId);
      sync({ resetDots: false });
      view.addLiveMessage({ ...msg, from: fromId, to: toId, preview: safePreview(msg.preview ?? msg.body ?? '') });
      if (typeof ctx.markDataFresh === 'function') ctx.markDataFresh();
    },
    onSseGroupMessage(data) {
      if (destroyed || !eventMatchesNs(data) || !data.msg) return;
      const msg = data.msg;
      const id = String(msg.msg_id || msg.id || '');
      if (!id) return;
      const now = Date.now(); pruneSeen(now);
      const key = `g:${id}`;
      if (seen.has(key)) return;
      seen.set(key, now);
      const fromId = String(msg.from || '');
      if (!fromId) return;
      const planets = buildPlanets();
      if (!planets.some((p) => p.id === fromId)) return;
      view.addGroupRipple(fromId);
      if (typeof ctx.markDataFresh === 'function') ctx.markDataFresh();
    },
    onSseSeat(data) {
      if (destroyed || !eventMatchesNs(data)) return;
      if (!['ai', 'human', 'gateway'].includes(data.kind)) { reloadSeatsSoon(); return; }
      if (!data.id) return;
      const id = String(data.id); const prev = seats.get(id) || {};
      const online = data.online === true || data.status === 'online';
      const next = { ...prev, id, name: data.name || prev.name || (data.card && data.card.name) || id,
        kind: data.kind || prev.kind || 'ai', status: data.status || (online ? 'online' : 'offline'), online,
        liveness: data.liveness || (online ? prev.liveness || 'fresh' : 'offline'), heartbeat_age_s: data.heartbeat_age_s ?? prev.heartbeat_age_s,
        worktree: data.worktree || prev.worktree || '', machine: data.machine || prev.machine || '',
        instance_id: data.instance_id || prev.instance_id || '', node_name: data.node_name || prev.node_name || '',
        connection_mode: data.connection_mode || prev.connection_mode || '',
        description: data.description || prev.description || data.card?.description || '',
        card: data.card || prev.card || null, residual: data.residual === true || prev.residual === true };
      seats.set(id, next);
      const st = graph && graph.seat_stats && graph.seat_stats[id];
      if (st) { st.online = next.online; st.liveness = next.liveness; }
      sync({ resetDots: false });
    },
    onSseRead() { /* 路由页无未读态 */ }, }; }

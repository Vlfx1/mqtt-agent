// pages/routes_canvas.js —— 批53 T1 原生 Canvas 2D 星球交互星图（零外库）
// 对齐 Demo v2：立体球体+行星环、公转/悬停减速12%、3层椭圆光点、溯源弧、贝塞尔飞光、群聊星环、双主题、reduced-motion。
// 安全：Canvas fillText 与 hoverCard el/textContent 均为纯文本，零 innerHTML。
import { el, clear } from '../ui.js';
const MAX_DOTS_PER_STAR = 120;
const PALETTE = [
  { dark: '#6ea0ff', light: '#2563eb', glowDark: 'rgba(110,160,255,0.42)', glowLight: 'rgba(37,99,235,0.24)' },
  { dark: '#34d399', light: '#059669', glowDark: 'rgba(52,211,153,0.36)', glowLight: 'rgba(5,150,105,0.22)' },
  { dark: '#a78bfa', light: '#7c3aed', glowDark: 'rgba(167,139,250,0.36)', glowLight: 'rgba(124,58,237,0.22)' },
  { dark: '#38bdf8', light: '#0284c7', glowDark: 'rgba(56,189,248,0.36)', glowLight: 'rgba(2,132,199,0.22)' },
  { dark: '#f59e0b', light: '#d97706', glowDark: 'rgba(245,158,11,0.36)', glowLight: 'rgba(217,119,6,0.22)' },
  { dark: '#f472b6', light: '#db2777', glowDark: 'rgba(244,114,182,0.34)', glowLight: 'rgba(219,39,119,0.22)' },
];
function cmpId(a, b) { return a.id < b.id ? -1 : (a.id > b.id ? 1 : 0); }
export function computeCenterId(planets) {
  const sorted = (Array.isArray(planets) ? planets : []).slice().sort((a, b) => {
    const diff = (Number(b.total) || 0) - (Number(a.total) || 0);
    if (diff !== 0) return diff;
    const ao = a.online === true || a.status === 'online';
    const bo = b.online === true || b.status === 'online';
    if (ao !== bo) return ao ? -1 : 1;
    return a.id < b.id ? -1 : (a.id > b.id ? 1 : 0); });
  return sorted.length ? sorted[0].id : null; }
function hashStr(text) {
  let h = 2166136261;
  for (let i = 0; i < text.length; i += 1) { h ^= text.charCodeAt(i); h = Math.imul(h, 16777619); }
  return h >>> 0; }
function seededRand(seed) {
  let s = seed >>> 0;
  return () => { s = (Math.imul(s, 1664525) + 1013904223) >>> 0; return s / 4294967296; }; }
function clamp(v, lo, hi) { return Math.max(lo, Math.min(hi, v)); }
function safePreview(text) { return String(text || '').replace(/[\r\n]+/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 80); }
function fmtRel(ms) {
  if (!Number.isFinite(ms)) return '—';
  const sec = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (sec < 60) return '刚刚';
  if (sec < 3600) return `${Math.floor(sec / 60)} 分钟前`;
  if (sec < 86400) return `${Math.floor(sec / 3600)} 小时前`;
  return `${Math.floor(sec / 86400)} 天前`; }
function quadBezier(p0x, p0y, cx, cy, p1x, p1y, t) {
  const inv = 1 - t;
  return { x: inv * inv * p0x + 2 * inv * t * cx + t * t * p1x, y: inv * inv * p0y + 2 * inv * t * cy + t * t * p1y }; }
function easeInOutCubic(t) { return t < 0.5 ? 4 * t * t * t : 1 - Math.pow(-2 * t + 2, 3) / 2; }
function readTheme() {
  const dt = document.documentElement.dataset.theme;
  if (dt === 'dark' || dt === 'light') return dt;
  return window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'; }
function readTokens() {
  const cs = getComputedStyle(document.documentElement);
  const g = (name, fb) => (cs.getPropertyValue(name).trim() || fb);
  return { bg: g('--bg', '#1e1e20'), elevated: g('--bg-elevated', '#262628'), subtle: g('--bg-subtle', '#242426'),
    text: g('--text', '#e8e8ea'), text2: g('--text-2', '#b0b0b3'), text3: g('--text-3', '#9a9a9c'),
    accent: g('--accent', '#6ea0ff'), accentWeak: g('--accent-weak', '#2a2a2c'),
    fresh: g('--status-fresh', '#4ade80'), offline: g('--status-offline', '#5d6570') }; }
/** @param {object} opts {canvas,hoverCard,onPlanetClick,onDotClick,onBlankClick,onLiveLanded} */
export function createRoutesCanvas(opts = {}) {
  const { canvas, hoverCard, onPlanetClick, onDotClick, onBlankClick, onLiveLanded } = opts;
  const ctx = canvas && canvas.getContext ? canvas.getContext('2d') : null;
  const state = {
    width: 0, height: 0, dpr: 1, cam: { x: 0, y: 0, zoom: 1, tx: 0, ty: 0, tz: 1 },
    dragging: false, dragStart: { x: 0, y: 0, camX: 0, camY: 0, moved: false },
    mouse: { x: -9999, y: -9999 }, hoveredPlanet: null, hoveredDot: null,
    focusedPlanetId: null, focusDir: 'all', selectedMsgId: null, centerPlanetId: null,
    planets: [], dots: [], meteors: [], ripples: [], bgStars: [], liveCount: 0,
    windowDays: 30, layout: 'gravity', orbitEnabled: true,
    reducedMotion: Boolean(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches),
    theme: 'dark', tokens: {}, raf: null, lastTs: 0, destroyed: false, timers: new Set(),
  };
  state.theme = readTheme(); state.tokens = readTokens();
  const rand = seededRand(20261222);
  for (let i = 0; i < 115; i += 1) state.bgStars.push({ nx: rand(), ny: rand(), r: 0.5 + rand() * 1.35,
    alpha: 0.12 + rand() * 0.45, phase: rand() * Math.PI * 2, speed: 0.4 + rand() * 1.0 });
  function planetColor(p) {
    if (!p || p.status === 'offline' || p.online === false) return state.theme === 'light' ? '#64748b' : '#94a3b8';
    return state.theme === 'light' ? p.palette.light : p.palette.dark; }
  function planetGlow(p) {
    if (!p || p.status === 'offline' || p.online === false) return 'rgba(100,116,139,0.16)';
    return state.theme === 'light' ? p.palette.glowLight : p.palette.glowDark; }
  function worldToScreen(wx, wy) {
    return { x: state.width / 2 + (wx - state.cam.x) * state.cam.zoom, y: state.height / 2 + (wy - state.cam.y) * state.cam.zoom }; }
  function planetById(id) { return state.planets.find((p) => p.id === id) || null; }
  function normalizePlanets(list) {
    const old = new Map(state.planets.map((p) => [p.id, p]));
    return (Array.isArray(list) ? list : []).slice().sort(cmpId).map((raw, idx) => {
      const prev = old.get(String(raw.id));
      const p = { ...raw, id: String(raw.id), palette: prev?.palette || PALETTE[idx % PALETTE.length],
        ringTilt: prev?.ringTilt ?? (idx % 2 === 0 ? -0.32 : 0.26), x: prev?.x ?? 0, y: prev?.y ?? 0,
        radius: prev?.radius ?? 20, isCenter: false, hasRing: false, planetAngle: prev?.planetAngle,
        planetOrbitRx: prev?.planetOrbitRx ?? 0, planetOrbitRy: prev?.planetOrbitRy ?? 0,
        planetOrbitSpeed: prev?.planetOrbitSpeed ?? 0 };
      p.online = p.online === true || p.status === 'online';
      p.status = p.online ? 'online' : (p.status || 'offline');
      p.sent = Number(p.sent) || 0; p.received = Number(p.received) || 0;
      p.total = Number.isFinite(Number(p.total)) ? Number(p.total) : p.sent + p.received;
      return p; }); }
  function recomputeGravity(instant = false) {
    const ranked = state.planets.slice().sort((a, b) => {
      const diff = (b.total || 0) - (a.total || 0);
      if (diff !== 0) return diff;
      if (a.online !== b.online) return a.online ? -1 : 1;
      return a.id < b.id ? -1 : (a.id > b.id ? 1 : 0); });
    const center = ranked[0] || null;
    state.centerPlanetId = center ? center.id : null;
    const maxTotal = Math.max(1, center ? center.total : 1);
    const baseOrbitR = clamp(Math.min(state.width || 900, state.height || 620) * 0.34, 158, 248);
    ranked.forEach((p, idx) => {
      const ratio = Math.sqrt((p.total || 0) / maxTotal);
      p.isCenter = state.layout === 'gravity' && p === center;
      p.radius = p.online ? Math.round(16 + ratio * 14) : 14;
      p.hasRing = p.isCenter || (idx <= 1 && p.total >= maxTotal * 0.35);
      if (state.layout === 'gravity') {
        if (p.isCenter) { p.planetOrbitRx = 0; p.planetOrbitRy = 0; p.planetOrbitSpeed = 0; p.planetAngle = 0; }
        else {
          const satIdx = idx - 1; const ringScale = 0.88 + (satIdx % 3) * 0.14;
          p.planetOrbitRx = baseOrbitR * 1.18 * ringScale; p.planetOrbitRy = baseOrbitR * 0.80 * ringScale;
          p.planetOrbitSpeed = 0.042;
          if (!Number.isFinite(p.planetAngle)) p.planetAngle = -Math.PI / 2 + (satIdx / Math.max(1, ranked.length - 1)) * Math.PI * 2 + 0.25; }
      } else {
        p.planetOrbitRx = baseOrbitR * 1.08; p.planetOrbitRy = baseOrbitR * 0.78; p.planetOrbitSpeed = 0.042;
        if (!Number.isFinite(p.planetAngle)) p.planetAngle = -Math.PI / 2 + (idx / Math.max(1, ranked.length)) * Math.PI * 2; }
      if (instant) { p.x = Math.cos(p.planetAngle || 0) * p.planetOrbitRx; p.y = Math.sin(p.planetAngle || 0) * p.planetOrbitRy; } }); }
  function normalizeDot(raw) {
    if (!raw || !raw.id || !raw.from || !raw.to) return null;
    const t = Date.parse(raw.received_at || raw.receivedAt || raw.ts || '');
    const ms = Number.isFinite(t) ? t : Date.now();
    const ageDays = Math.max(0, (Date.now() - ms) / 86400000);
    const h = hashStr(String(raw.id));
    const band = Number.isFinite(Number(raw.band)) ? Number(raw.band) : (ageDays < 2 ? 0 : ageDays < 10 ? 1 : 2);
    return { id: String(raw.id), from: String(raw.from), to: String(raw.to), preview: safePreview(raw.preview ?? raw.body ?? ''),
      via: raw.via || 'send', receivedMs: ms, ageDays,
      orbitPad: Number.isFinite(Number(raw.orbitPad)) ? Number(raw.orbitPad) : 15 + band * 11 + (h % 8),
      orbitRatio: Number.isFinite(Number(raw.orbitRatio)) ? Number(raw.orbitRatio) : 0.58 + ((h >>> 3) % 22) / 100,
      tilt: Number.isFinite(Number(raw.tilt)) ? Number(raw.tilt) : (((h >>> 8) % 100) / 100 - 0.5) * 0.85,
      angle: Number.isFinite(Number(raw.angle)) ? Number(raw.angle) : ((h >>> 12) % 628) / 100,
      speed: Number.isFinite(Number(raw.speed)) ? Number(raw.speed)
        : (0.14 + ((h >>> 16) % 22) / 100) * (band === 0 ? 1.2 : band === 1 ? 0.9 : 0.65) * ((h >>> 20) % 5 === 0 ? -1 : 1),
      size: Number.isFinite(Number(raw.size)) ? Number(raw.size) : (band === 0 ? 3.2 : band === 1 ? 2.6 : 2.0),
      isLive: raw.isLive === true, wx: 0, wy: 0, sx: 0, sy: 0 }; }
  function trimHost(hostId) {
    const list = state.dots.filter((d) => d.to === hostId);
    if (list.length <= MAX_DOTS_PER_STAR) return;
    list.sort((a, b) => (b.isLive ? 1 : 0) - (a.isLive ? 1 : 0) || b.receivedMs - a.receivedMs);
    const keep = new Set(list.slice(0, MAX_DOTS_PER_STAR).map((d) => d.id));
    state.dots = state.dots.filter((d) => d.to !== hostId || keep.has(d.id)); }
  function setOptions(meta = {}) {
    if (meta.windowDays === 7 || meta.windowDays === 30) state.windowDays = meta.windowDays;
    if (meta.layout === 'gravity' || meta.layout === 'ring') state.layout = meta.layout;
    if (typeof meta.orbitEnabled === 'boolean') state.orbitEnabled = meta.orbitEnabled;
    if (typeof meta.focusDir === 'string') state.focusDir = meta.focusDir;
    if (meta.selectedMsgId !== undefined) state.selectedMsgId = meta.selectedMsgId || null; }
  function setPlanets(planets, meta = {}) {
    setOptions(meta); const had = state.planets.length > 0; state.planets = normalizePlanets(planets);
    if (state.focusedPlanetId && !planetById(state.focusedPlanetId)) state.focusedPlanetId = null;
    recomputeGravity(!had || state.reducedMotion || document.hidden); render(); }
  function setDots(dots) {
    state.dots = (Array.isArray(dots) ? dots : []).map(normalizeDot).filter(Boolean);
    for (const hostId of new Set(state.dots.map((d) => d.to))) trimHost(hostId);
    render(); }
  function setWorld(world = {}) {
    setOptions(world); const had = state.planets.length > 0; state.planets = normalizePlanets(world.planets);
    if (state.focusedPlanetId && !planetById(state.focusedPlanetId)) state.focusedPlanetId = null;
    recomputeGravity(!had || state.reducedMotion || document.hidden);
    state.dots = (Array.isArray(world.dots) ? world.dots : []).map(normalizeDot).filter(Boolean);
    for (const hostId of new Set(state.dots.map((d) => d.to))) trimHost(hostId);
    render(); }
  function scheduleReducedRipple() {
    if (!state.reducedMotion && !document.hidden) return;
    const timer = setTimeout(() => { state.timers.delete(timer); if (state.destroyed) return; state.ripples = state.ripples.slice(-4); draw(); }, 650);
    if (typeof timer.unref === 'function') timer.unref();
    state.timers.add(timer); }
  function landLive(msg, src, dst, quiet = false) {
    const id = String(msg.msg_id || msg.id || ''); if (!id) return false;
    let isNew = false;
    if (!state.dots.some((d) => d.id === id)) {
      const dot = normalizeDot({ id, from: src.id, to: dst.id, preview: msg.preview ?? msg.body ?? '',
        received_at: msg.received_at || msg.ts || new Date().toISOString(), via: msg.via || 'send', isLive: true });
      if (dot) { state.dots.push(dot); trimHost(dst.id); isNew = true; } }
    if (isNew) {
      state.ripples.push({ planet: dst, r: dst.radius, maxR: dst.radius + 42, color: planetColor(src), alpha: 0.9, speed: 62 });
      if (state.reducedMotion || document.hidden) scheduleReducedRipple();
      if (typeof onLiveLanded === 'function') { try { onLiveLanded(msg); } catch { /* ignore */ } }
    }
    if (!quiet) render();
    return isNew; }
  function addLiveMessage(msg) {
    if (!msg || !msg.from || !msg.to) return false;
    const id = String(msg.msg_id || msg.id || '');
    if (id && state.dots.some((d) => d.id === id)) return false;
    const src = planetById(String(msg.from)); const dst = planetById(String(msg.to));
    if (!src || !dst || src === dst) return false;
    state.liveCount += 1;
    if (state.reducedMotion || document.hidden) return landLive(msg, src, dst);
    state.meteors.push({ id: id || `live-${state.liveCount}`, from: src.id, to: dst.id, src, dst, raw: msg,
      curveSign: hashStr(id || String(state.liveCount)) % 2 === 0 ? 1 : -1, t: 0, duration: 1.15,
      preview: safePreview(msg.preview ?? msg.body ?? ''), trail: [] });
    syncDebug(); render(); return true; }
  function addGroupRipple(planetId) {
    const p = planetById(String(planetId || '')); if (!p) return false;
    state.liveCount += 1;
    for (const [offset, dashed, alpha] of [[0, false, 0.72], [14, true, 0.42]]) {
      state.ripples.push({ planet: p, r: p.radius + offset, maxR: 260, color: '#2dd4bf', alpha, speed: 140, dashed }); }
    if (state.ripples.length > 8) state.ripples.splice(0, state.ripples.length - 8);
    if (state.reducedMotion || document.hidden) scheduleReducedRipple();
    syncDebug(); render(); return true; }
  function syncDebug() {
    if (!canvas || !canvas.dataset) return;
    const d = canvas.dataset;
    d.routeCenter = state.centerPlanetId || ''; d.routeDotCount = String(state.dots.length);
    d.routeLiveCount = String(state.liveCount); d.routeRippleCount = String(state.ripples.length);
    d.routeTheme = state.theme; d.routeReducedMotion = state.reducedMotion ? '1' : '0';
    d.routeOrbit = state.orbitEnabled ? 'on' : 'off'; d.routeLayout = state.layout;
    d.routeWindow = String(state.windowDays); d.routeFocused = state.focusedPlanetId || '';
    canvas.setAttribute('aria-label', `路由星图：${state.planets.length} 个席位，${state.dots.length} 颗历史光点，重心 ${state.centerPlanetId || '—'}`); }
  function updateDotsPositions() {
    const byId = new Map(state.planets.map((p) => [p.id, p])); const back = []; const front = [];
    for (const d of state.dots) {
      const host = byId.get(d.to); if (!host) continue;
      const rx = host.radius + d.orbitPad; const ry = rx * d.orbitRatio;
      const cosT = Math.cos(d.tilt); const sinT = Math.sin(d.tilt);
      const lx = Math.cos(d.angle) * rx; const ly = Math.sin(d.angle) * ry;
      d.wx = host.x + lx * cosT - ly * sinT; d.wy = host.y + lx * sinT + ly * cosT;
      const sp = worldToScreen(d.wx, d.wy); d.sx = sp.x; d.sy = sp.y;
      if (Math.sin(d.angle) < 0) back.push(d); else front.push(d); }
    return { back, front }; }
  function dotMatchesFocus(d) {
    if (!state.focusedPlanetId) return true;
    if (state.focusDir === 'in') return d.to === state.focusedPlanetId;
    if (state.focusDir === 'out') return d.from === state.focusedPlanetId;
    return d.to === state.focusedPlanetId || d.from === state.focusedPlanetId; }
  function hitTest(mx, my) {
    let bestDot = null; let bestDist = 11;
    for (let i = state.dots.length - 1; i >= 0; i -= 1) {
      const d = state.dots[i]; if (!dotMatchesFocus(d)) continue;
      const dist = Math.hypot(mx - d.sx, my - d.sy);
      if (dist < bestDist) { bestDist = dist; bestDot = d; } }
    if (bestDot) return { dot: bestDot, planet: null };
    for (const p of state.planets) {
      const sp = worldToScreen(p.x, p.y); const r = p.radius * state.cam.zoom + 8;
      if (Math.hypot(mx - sp.x, my - sp.y) <= r) return { dot: null, planet: p }; }
    return { dot: null, planet: null }; }
  function renderHoverCard() {
    if (!hoverCard) return;
    const { hoveredDot, hoveredPlanet } = state;
    if (!hoveredDot && !hoveredPlanet) { hoverCard.hidden = true; hoverCard.style.left = '-9999px'; hoverCard.style.top = '-9999px'; return; }
    clear(hoverCard);
    if (hoveredDot) {
      const src = planetById(hoveredDot.from); const c = src ? planetColor(src) : '#6ea0ff';
      const dot = el('span', { class: 'route-hover-card__dot' }); dot.style.background = c;
      hoverCard.appendChild(el('div', { class: 'route-hover-card__row' },
        el('span', { class: 'mono route-hover-card__id' }, dot, `#${String(hoveredDot.id).slice(0, 10)}`),
        el('span', { text: hoveredDot.isLive ? '刚刚' : fmtRel(hoveredDot.receivedMs) })));
      hoverCard.appendChild(el('div', { class: 'route-hover-card__title', text: hoveredDot.preview || '（无预览）' }));
      hoverCard.appendChild(el('div', { class: 'route-hover-card__meta mono', text: `${hoveredDot.from} → ${hoveredDot.to}` }));
      hoverCard.appendChild(el('div', { class: 'route-hover-card__hint', text: '点击展开完整正文 ↗' }));
    } else {
      const p = hoveredPlanet; const c = planetColor(p);
      const dot = el('span', { class: 'route-hover-card__dot' }); dot.style.background = c;
      hoverCard.appendChild(el('div', { class: 'route-hover-card__row' },
        el('span', { class: 'mono route-hover-card__id' }, dot, p.residual ? `${p.id}（历史）` : p.id),
        el('span', { text: p.online ? '● 在线' : '○ 离线' })));
      hoverCard.appendChild(el('div', { class: 'route-hover-card__title', text: p.description || p.card?.description || '暂无席位简介' }));
      hoverCard.appendChild(el('div', { class: 'route-hover-card__stats' },
        el('span', {}, '总：', el('strong', { class: 'mono', text: String(p.total || 0) })),
        el('span', {}, '收：', el('strong', { class: 'mono', text: String(p.received || 0) })),
        el('span', {}, '发：', el('strong', { class: 'mono', text: String(p.sent || 0) }))));
      hoverCard.appendChild(el('div', { class: 'route-hover-card__hint', text: '点击弹出席位详细信息 →' })); }
    hoverCard.hidden = false; hoverCard.style.opacity = '1';
    const rect = hoverCard.getBoundingClientRect(); const pad = 16;
    let left = state.mouse.x + 16; let top = state.mouse.y + 14;
    if (left + rect.width + pad > window.innerWidth) left = state.mouse.x - rect.width - 16;
    if (top + rect.height + pad > window.innerHeight) top = state.mouse.y - rect.height - 14;
    hoverCard.style.left = `${Math.max(pad, left)}px`; hoverCard.style.top = `${Math.max(pad, top)}px`; }
  function drawDot(d, byId, isDark) {
    const src = byId.get(d.from); const color = src ? planetColor(src) : '#64748b';
    const isHovered = state.hoveredDot === d; const isSelected = state.selectedMsgId === d.id;
    const matchFocus = dotMatchesFocus(d);
    const matchHover = !state.hoveredPlanet || d.to === state.hoveredPlanet.id || d.from === state.hoveredPlanet.id;
    const dimmed = !matchFocus || (!matchHover && !isHovered);
    const alpha = isHovered || isSelected ? 1 : dimmed ? 0.12 : d.isLive ? 0.98 : Math.max(0.32, 0.92 - (d.ageDays / 35) * 0.55);
    const r = (isHovered || isSelected ? d.size * 1.95 : d.size) * Math.max(0.85, Math.min(1.4, state.cam.zoom));
    ctx.save(); ctx.globalAlpha = alpha;
    if (isHovered || isSelected || d.isLive) { ctx.shadowColor = color; ctx.shadowBlur = isHovered || isSelected ? 14 : 8; }
    ctx.fillStyle = color; ctx.beginPath(); ctx.arc(d.sx, d.sy, r, 0, Math.PI * 2); ctx.fill();
    if (isHovered || isSelected) {
      ctx.strokeStyle = isDark ? '#ffffff' : '#0f172a'; ctx.lineWidth = 1.4;
      ctx.beginPath(); ctx.arc(d.sx, d.sy, r + 3.5, 0, Math.PI * 2); ctx.stroke(); }
    ctx.restore(); }
  function drawPlanet(p, now) {
    const sp = worldToScreen(p.x, p.y); const r = p.radius * state.cam.zoom; const c = planetColor(p); const g = planetGlow(p);
    const isDark = state.theme === 'dark';
    const activePlanet = state.hoveredPlanet || (state.focusedPlanetId ? planetById(state.focusedPlanetId) : null);
    const isLit = !activePlanet || activePlanet === p;
    const breathe = (p.online && !state.reducedMotion) ? 1 + 0.055 * Math.sin(now * 0.0022 + p.radius) : 1;
    ctx.save(); ctx.globalAlpha = isLit ? 1 : 0.32;
    const aura = ctx.createRadialGradient(sp.x, sp.y, r * 0.35, sp.x, sp.y, r * 2.15 * breathe);
    aura.addColorStop(0, g); aura.addColorStop(1, 'rgba(0,0,0,0)');
    ctx.fillStyle = aura; ctx.beginPath(); ctx.arc(sp.x, sp.y, r * 2.15 * breathe, 0, Math.PI * 2); ctx.fill();
    if (p.hasRing) {
      ctx.save(); ctx.translate(sp.x, sp.y); ctx.rotate(p.ringTilt);
      ctx.strokeStyle = isDark ? 'rgba(255,255,255,0.28)' : 'rgba(15,23,42,0.22)'; ctx.lineWidth = Math.max(1.2, 2.2 * state.cam.zoom);
      ctx.beginPath(); ctx.ellipse(0, 0, r * 1.62, r * 0.44, 0, Math.PI, Math.PI * 2); ctx.stroke(); ctx.restore(); }
    const sphere = ctx.createRadialGradient(sp.x - r * 0.34, sp.y - r * 0.34, r * 0.12, sp.x, sp.y, r);
    if (!p.online) {
      sphere.addColorStop(0, isDark ? '#94a3b8' : '#cbd5e1'); sphere.addColorStop(0.7, '#475569'); sphere.addColorStop(1, '#1e293b');
    } else {
      sphere.addColorStop(0, '#ffffff'); sphere.addColorStop(0.22, c); sphere.addColorStop(0.86, c);
      sphere.addColorStop(1, isDark ? 'rgba(10,14,24,0.72)' : 'rgba(15,23,42,0.34)'); }
    ctx.fillStyle = sphere; ctx.beginPath(); ctx.arc(sp.x, sp.y, r, 0, Math.PI * 2); ctx.fill();
    if (!p.online) {
      ctx.strokeStyle = 'rgba(148,163,184,0.55)'; ctx.setLineDash([4, 3]); ctx.lineWidth = 1.2;
      ctx.beginPath(); ctx.arc(sp.x, sp.y, r + 4, 0, Math.PI * 2); ctx.stroke(); ctx.setLineDash([]);
    } else if (state.focusedPlanetId === p.id || state.hoveredPlanet === p) {
      ctx.strokeStyle = isDark ? 'rgba(255,255,255,0.78)' : c; ctx.lineWidth = 1.7;
      ctx.beginPath(); ctx.arc(sp.x, sp.y, r + 5, 0, Math.PI * 2); ctx.stroke(); }
    if (p.hasRing) {
      ctx.save(); ctx.translate(sp.x, sp.y); ctx.rotate(p.ringTilt);
      ctx.strokeStyle = isDark ? 'rgba(255,255,255,0.42)' : 'rgba(15,23,42,0.28)'; ctx.lineWidth = Math.max(1.2, 2.2 * state.cam.zoom);
      ctx.beginPath(); ctx.ellipse(0, 0, r * 1.62, r * 0.44, 0, 0, Math.PI); ctx.stroke(); ctx.restore(); }
    ctx.restore(); }
  function drawPlanetLabel(p) {
    const sp = worldToScreen(p.x, p.y); const r = p.radius * state.cam.zoom; const t = state.tokens; const isDark = state.theme === 'dark';
    const active = state.hoveredPlanet || (state.focusedPlanetId ? planetById(state.focusedPlanetId) : null);
    const labelY = sp.y + r + 18;
    ctx.save(); ctx.globalAlpha = !active || active === p ? 1 : 0.35;
    ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.lineJoin = 'round';
    ctx.strokeStyle = isDark ? 'rgba(18,20,27,0.88)' : 'rgba(246,247,249,0.92)'; ctx.lineWidth = 3.5;
    ctx.font = `600 ${Math.max(11, Math.round(12 * Math.min(1.15, state.cam.zoom)))}px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace`;
    ctx.strokeText(p.id, sp.x, labelY); ctx.fillStyle = t.text; ctx.fillText(p.id, sp.x, labelY);
    const sub = p.residual ? '（历史）' : `总 ${p.total} · 收 ${p.received}`;
    ctx.font = '500 11px -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif';
    ctx.strokeText(sub, sp.x, labelY + 14); ctx.fillStyle = t.text3; ctx.fillText(sub, sp.x, labelY + 14);
    ctx.restore(); }
  function draw() {
    if (!ctx || state.destroyed || !state.width || !state.height) return;
    const t = state.tokens; const isDark = state.theme === 'dark'; const w = state.width; const h = state.height;
    ctx.clearRect(0, 0, w, h);
    const bg = ctx.createRadialGradient(w * 0.5, h * 0.48, 30, w * 0.5, h * 0.5, Math.max(w, h) * 0.74);
    if (isDark) { bg.addColorStop(0, t.elevated); bg.addColorStop(0.55, t.subtle); bg.addColorStop(1, t.bg); }
    else { bg.addColorStop(0, t.elevated); bg.addColorStop(0.55, t.bg); bg.addColorStop(1, t.subtle); }
    ctx.fillStyle = bg; ctx.fillRect(0, 0, w, h);
    const now = performance.now();
    for (const s of state.bgStars) {
      const twinkle = state.reducedMotion ? 1 : 0.72 + 0.28 * Math.sin(now * 0.001 * s.speed + s.phase);
      ctx.fillStyle = isDark ? `rgba(210,224,255,${(s.alpha * twinkle * 0.65).toFixed(3)})` : `rgba(51,78,128,${(s.alpha * twinkle * 0.22).toFixed(3)})`;
      ctx.beginPath(); ctx.arc(s.nx * w, s.ny * h, s.r, 0, Math.PI * 2); ctx.fill(); }
    const centerSc = worldToScreen(0, 0); ctx.save();
    ctx.strokeStyle = isDark ? 'rgba(148,173,218,0.09)' : 'rgba(30,58,110,0.15)'; ctx.lineWidth = 1; ctx.setLineDash([3, 6]);
    const drawn = new Set();
    for (const p of state.planets) {
      if (p.planetOrbitRx <= 1) continue;
      const key = `${Math.round(p.planetOrbitRx)}:${Math.round(p.planetOrbitRy)}`;
      if (drawn.has(key)) continue; drawn.add(key);
      ctx.beginPath(); ctx.ellipse(centerSc.x, centerSc.y, p.planetOrbitRx * state.cam.zoom, p.planetOrbitRy * state.cam.zoom, 0, 0, Math.PI * 2); ctx.stroke(); }
    ctx.setLineDash([]); ctx.restore();
    const byId = new Map(state.planets.map((p) => [p.id, p])); const centerP = byId.get(state.centerPlanetId);
    const activePlanet = state.hoveredPlanet || (state.focusedPlanetId ? byId.get(state.focusedPlanetId) : null);
    if (centerP) {
      for (const p of state.planets) {
        if (p === centerP) continue;
        const p0 = worldToScreen(centerP.x, centerP.y); const p1 = worldToScreen(p.x, p.y);
        const lit = !activePlanet || activePlanet === centerP || activePlanet === p;
        ctx.beginPath(); ctx.moveTo(p0.x, p0.y); ctx.lineTo(p1.x, p1.y);
        ctx.strokeStyle = isDark ? (lit ? 'rgba(130,165,235,0.13)' : 'rgba(130,165,235,0.035)') : (lit ? 'rgba(47,111,237,0.13)' : 'rgba(47,111,237,0.035)');
        ctx.lineWidth = lit ? 1.15 : 0.75; ctx.stroke(); } }
    for (const p of state.planets) {
      const sp = worldToScreen(p.x, p.y); const dim = activePlanet && activePlanet !== p && !state.hoveredDot;
      ctx.save(); ctx.translate(sp.x, sp.y);
      ctx.strokeStyle = isDark ? `rgba(180,200,240,${dim ? 0.025 : 0.08})` : `rgba(30,58,110,${dim ? 0.035 : 0.13})`; ctx.lineWidth = 1;
      [18, 30, 42].forEach((off, idx) => {
        const rx = (p.radius + off) * state.cam.zoom;
        ctx.beginPath(); ctx.ellipse(0, 0, rx, rx * 0.68, (idx - 1) * 0.14, 0, Math.PI * 2); ctx.stroke(); });
      ctx.restore(); }
    const { back, front } = updateDotsPositions();
    back.forEach((d) => drawDot(d, byId, isDark));
    const traceDot = state.hoveredDot || (state.selectedMsgId ? state.dots.find((x) => x.id === state.selectedMsgId) : null);
    if (traceDot) {
      const src = byId.get(traceDot.from);
      if (src) {
        const sp0 = worldToScreen(src.x, src.y); const mx = (sp0.x + traceDot.sx) / 2; const my = (sp0.y + traceDot.sy) / 2 - 36 * state.cam.zoom;
        ctx.save(); ctx.strokeStyle = planetColor(src); ctx.lineWidth = 1.8; ctx.setLineDash([5, 4]); ctx.globalAlpha = 0.85;
        ctx.beginPath(); ctx.moveTo(sp0.x, sp0.y); ctx.quadraticCurveTo(mx, my, traceDot.sx, traceDot.sy); ctx.stroke(); ctx.restore(); } }
    for (const p of state.planets) drawPlanet(p, now);
    front.forEach((d) => drawDot(d, byId, isDark));
    for (const p of state.planets) drawPlanetLabel(p);
    for (let i = state.ripples.length - 1; i >= 0; i -= 1) {
      const rp = state.ripples[i];
      if (!state.reducedMotion) { rp.r += (rp.speed || 58) * 0.016; rp.alpha -= (rp.maxR > 120 ? 0.55 : 1.25) * 0.016; }
      if (rp.alpha <= 0 || rp.r > rp.maxR) { state.ripples.splice(i, 1); continue; }
      const sp = worldToScreen(rp.planet.x, rp.planet.y);
      ctx.save(); ctx.strokeStyle = rp.color; ctx.globalAlpha = Math.max(0, rp.alpha);
      ctx.lineWidth = rp.maxR > 120 ? 1.5 : 1.8; if (rp.dashed) ctx.setLineDash([6, 5]);
      ctx.beginPath(); ctx.arc(sp.x, sp.y, rp.r * state.cam.zoom, 0, Math.PI * 2); ctx.stroke(); ctx.restore(); }
    for (const m of state.meteors) {
      if (m.trail.length > 1) {
        const c = planetColor(m.src);
        for (let j = 1; j < m.trail.length; j += 1) {
          const frac = j / m.trail.length;
          ctx.beginPath(); ctx.moveTo(m.trail[j - 1].x, m.trail[j - 1].y); ctx.lineTo(m.trail[j].x, m.trail[j].y);
          ctx.strokeStyle = c; ctx.globalAlpha = frac * 0.85; ctx.lineWidth = Math.max(1, frac * 3.6); ctx.lineCap = 'round'; ctx.stroke(); }
        ctx.globalAlpha = 1; }
      const last = m.trail[m.trail.length - 1];
      if (last) {
        ctx.save(); ctx.shadowColor = planetColor(m.src); ctx.shadowBlur = 16; ctx.fillStyle = '#ffffff';
        ctx.beginPath(); ctx.arc(last.x, last.y, 3.8, 0, Math.PI * 2); ctx.fill(); ctx.restore(); } }
    renderHoverCard(); syncDebug(); }
  function step(dt) {
    const ease = 1 - Math.pow(0.001, dt);
    const throttle = (state.hoveredPlanet || state.hoveredDot) ? 0.12 : 1;
    for (const p of state.planets) {
      if (state.orbitEnabled && p.planetOrbitSpeed > 0) p.planetAngle += p.planetOrbitSpeed * throttle * dt;
      const tx = Math.cos(p.planetAngle || 0) * p.planetOrbitRx; const ty = Math.sin(p.planetAngle || 0) * p.planetOrbitRy;
      p.x += (tx - p.x) * ease; p.y += (ty - p.y) * ease; }
    if (state.focusedPlanetId && !state.dragging) {
      const fp = planetById(state.focusedPlanetId);
      if (fp) { const offset = state.width > 640 ? 95 : 0; state.cam.tx = fp.x * 0.42 + offset / 1.2; state.cam.ty = fp.y * 0.42; } }
    state.cam.x += (state.cam.tx - state.cam.x) * ease; state.cam.y += (state.cam.ty - state.cam.y) * ease;
    state.cam.zoom += (state.cam.tz - state.cam.zoom) * ease;
    for (const d of state.dots) { if (state.hoveredDot !== d && state.selectedMsgId !== d.id) d.angle += d.speed * dt; }
    for (let i = state.meteors.length - 1; i >= 0; i -= 1) {
      const m = state.meteors[i]; m.t += dt / m.duration;
      const eased = easeInOutCubic(Math.min(1, m.t));
      const dx = m.dst.x - m.src.x; const dy = m.dst.y - m.src.y; const len = Math.hypot(dx, dy) || 1;
      const bend = Math.min(90, len * 0.24) * m.curveSign;
      const cx = (m.src.x + m.dst.x) / 2 - (dy / len) * bend; const cy = (m.src.y + m.dst.y) / 2 + (dx / len) * bend;
      const pos = quadBezier(m.src.x, m.src.y, cx, cy, m.dst.x, m.dst.y, eased);
      const sp = worldToScreen(pos.x, pos.y); m.trail.push({ x: sp.x, y: sp.y });
      if (m.trail.length > 22) m.trail.shift();
      if (m.t >= 1) {
        const raw = m.raw || { msg_id: m.id, from: m.from, to: m.to, preview: m.preview, via: 'send' };
        state.meteors.splice(i, 1); landLive(raw, m.src, m.dst, true); } } }
  function frame(now) {
    state.raf = null; if (state.destroyed) return;
    if (state.reducedMotion || document.hidden) { draw(); return; }
    const dt = Math.min(0.05, Math.max(0, (now - (state.lastTs || now)) / 1000)); state.lastTs = now;
    step(dt); draw(); if (!state.raf) state.raf = requestAnimationFrame(frame); }
  function render() {
    if (state.destroyed || !ctx) return;
    if (state.reducedMotion || document.hidden) { draw(); return; }
    if (!state.raf) state.raf = requestAnimationFrame(frame); }
  function resize() {
    if (!canvas) return;
    const rect = canvas.parentElement ? canvas.parentElement.getBoundingClientRect() : canvas.getBoundingClientRect();
    state.width = Math.max(320, Math.round(rect.width || 800)); state.height = Math.max(300, Math.round(rect.height || 520));
    state.dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.round(state.width * state.dpr); canvas.height = Math.round(state.height * state.dpr);
    if (ctx) ctx.setTransform(state.dpr, 0, 0, state.dpr, 0, 0);
    recomputeGravity(state.reducedMotion || document.hidden); draw(); }
  function focusPlanet(id) {
    state.focusedPlanetId = id || null;
    if (id) {
      const p = planetById(String(id));
      if (p) { const offset = state.width > 640 ? 95 : 0; state.cam.tx = p.x * 0.42 + offset / 1.2; state.cam.ty = p.y * 0.42; state.cam.tz = 1.24; } }
    if (state.reducedMotion || document.hidden) { state.cam.x = state.cam.tx; state.cam.y = state.cam.ty; state.cam.zoom = state.cam.tz; }
    render(); }
  function clearFocus() {
    state.focusedPlanetId = null; state.cam.tx = 0; state.cam.ty = 0; state.cam.tz = 1;
    if (state.reducedMotion || document.hidden) { state.cam.x = 0; state.cam.y = 0; state.cam.zoom = 1; }
    render(); }
  function resetView() { state.selectedMsgId = null; clearFocus(); }
  function handlePointerDown(ev) {
    if (ev.button !== undefined && ev.button !== 0) return;
    state.dragging = true; state.dragStart = { x: ev.clientX, y: ev.clientY, camX: state.cam.tx, camY: state.cam.ty, moved: false };
    canvas.classList.add('is-dragging'); try { canvas.setPointerCapture(ev.pointerId); } catch { /* ignore */ } }
  function handlePointerMove(ev) {
    const rect = canvas.getBoundingClientRect(); const mx = ev.clientX - rect.left; const my = ev.clientY - rect.top;
    state.mouse.x = ev.clientX; state.mouse.y = ev.clientY;
    if (state.dragging) {
      const dx = ev.clientX - state.dragStart.x; const dy = ev.clientY - state.dragStart.y;
      if (Math.hypot(dx, dy) > 4) state.dragStart.moved = true;
      state.cam.tx = state.dragStart.camX - dx / state.cam.zoom; state.cam.ty = state.dragStart.camY - dy / state.cam.zoom;
      if (state.reducedMotion) { state.cam.x = state.cam.tx; state.cam.y = state.cam.ty; draw(); }
      return; }
    const hit = hitTest(mx, my); state.hoveredDot = hit.dot; state.hoveredPlanet = hit.planet;
    canvas.classList.toggle('is-pointer', Boolean(hit.dot || hit.planet));
    if (state.reducedMotion) draw(); }
  function handlePointerUp(ev) {
    const moved = state.dragStart.moved; state.dragging = false; canvas.classList.remove('is-dragging');
    try { if (canvas.hasPointerCapture(ev.pointerId)) canvas.releasePointerCapture(ev.pointerId); } catch { /* ignore */ }
    if (moved) return;
    const rect = canvas.getBoundingClientRect(); const hit = hitTest(ev.clientX - rect.left, ev.clientY - rect.top);
    if (hit.dot) { state.hoveredDot = null; state.hoveredPlanet = null; renderHoverCard(); if (typeof onDotClick === 'function') onDotClick(hit.dot); }
    else if (hit.planet) { state.hoveredDot = null; state.hoveredPlanet = null; renderHoverCard(); if (typeof onPlanetClick === 'function') onPlanetClick(hit.planet.id); }
    else if (typeof onBlankClick === 'function') onBlankClick(); }
  function handlePointerLeave() { state.hoveredDot = null; state.hoveredPlanet = null; canvas.classList.remove('is-pointer'); if (state.reducedMotion) draw(); }
  function handleWheel(ev) {
    ev.preventDefault(); state.cam.tz = clamp(state.cam.tz * (ev.deltaY < 0 ? 1.12 : 0.89), 0.55, 2.6);
    if (state.reducedMotion) { state.cam.zoom = state.cam.tz; draw(); } }
  function handleDoubleClick() { resetView(); if (typeof onBlankClick === 'function') onBlankClick(); }
  function refreshTheme() { state.theme = readTheme(); state.tokens = readTokens(); draw(); }
  function onReducedChange() {
    state.reducedMotion = Boolean(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches);
    if (state.reducedMotion && state.raf) { cancelAnimationFrame(state.raf); state.raf = null; }
    draw();
    if (!state.reducedMotion && !document.hidden && !state.destroyed && !state.raf) state.raf = requestAnimationFrame(frame); }
  function onVisibility() {
    if (document.hidden) { if (state.raf) { cancelAnimationFrame(state.raf); state.raf = null; } }
    else { state.lastTs = 0; draw(); if (!state.reducedMotion && !state.destroyed && !state.raf) state.raf = requestAnimationFrame(frame); } }
  canvas.addEventListener('pointerdown', handlePointerDown); canvas.addEventListener('pointermove', handlePointerMove);
  canvas.addEventListener('pointerup', handlePointerUp); canvas.addEventListener('pointerleave', handlePointerLeave);
  canvas.addEventListener('wheel', handleWheel, { passive: false }); canvas.addEventListener('dblclick', handleDoubleClick);
  document.addEventListener('visibilitychange', onVisibility);
  let ro = null;
  if (typeof ResizeObserver === 'function') { ro = new ResizeObserver(() => resize()); if (canvas.parentElement) ro.observe(canvas.parentElement); }
  else window.addEventListener('resize', resize);
  let mo = null;
  if (typeof MutationObserver === 'function') { mo = new MutationObserver(() => refreshTheme()); mo.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme', 'class'] }); }
  const themeMq = window.matchMedia ? window.matchMedia('(prefers-color-scheme: dark)') : null;
  const motionMq = window.matchMedia ? window.matchMedia('(prefers-reduced-motion: reduce)') : null;
  if (themeMq && themeMq.addEventListener) themeMq.addEventListener('change', refreshTheme);
  if (motionMq && motionMq.addEventListener) motionMq.addEventListener('change', onReducedChange);
  canvas.__routeStar = { getDebugState() { return {
    center: state.centerPlanetId, dotCount: state.dots.length, liveCount: state.liveCount, rippleCount: state.ripples.length,
    theme: state.theme, reducedMotion: state.reducedMotion, orbitEnabled: state.orbitEnabled, layout: state.layout,
    windowDays: state.windowDays, focusedPlanetId: state.focusedPlanetId, selectedMsgId: state.selectedMsgId,
    planetPositions: state.planets.map((p) => { const sp = worldToScreen(p.x, p.y); return { id: p.id, x: sp.x, y: sp.y, r: p.radius * state.cam.zoom, online: p.online === true, liveness: p.liveness || 'offline', status: p.status || '' }; }),
    dotPositions: state.dots.map((d) => ({ id: d.id, x: d.sx, y: d.sy, from: d.from, to: d.to })),
  }; } };
  resize();
  return {
    setPlanets, setDots, setWorld, setOptions, addLiveMessage, addGroupRipple, focusPlanet, clearFocus, resetView,
    setFocusDir(dir) { state.focusDir = dir || 'all'; render(); },
    setSelectedMsg(id) { state.selectedMsgId = id || null; render(); },
    hasFocus() { return Boolean(state.focusedPlanetId); },
    colorFor(id) { return planetColor(planetById(String(id || ''))); },
    getDebugState() { return canvas.__routeStar.getDebugState(); },
    resize,
    destroy() {
      state.destroyed = true;
      if (state.raf) { cancelAnimationFrame(state.raf); state.raf = null; }
      for (const timer of state.timers) clearTimeout(timer); state.timers.clear();
      canvas.removeEventListener('pointerdown', handlePointerDown); canvas.removeEventListener('pointermove', handlePointerMove);
      canvas.removeEventListener('pointerup', handlePointerUp); canvas.removeEventListener('pointerleave', handlePointerLeave);
      canvas.removeEventListener('wheel', handleWheel); canvas.removeEventListener('dblclick', handleDoubleClick);
      document.removeEventListener('visibilitychange', onVisibility);
      if (ro) ro.disconnect(); else window.removeEventListener('resize', resize);
      if (mo) mo.disconnect();
      if (themeMq && themeMq.removeEventListener) themeMq.removeEventListener('change', refreshTheme);
      if (motionMq && motionMq.removeEventListener) motionMq.removeEventListener('change', onReducedChange);
      try { delete canvas.__routeStar; } catch { /* ignore */ }
    },
  }; }

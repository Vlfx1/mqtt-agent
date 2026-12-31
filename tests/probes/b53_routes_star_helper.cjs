// b53_routes_star_helper.cjs —— 批53 T1 路由星图 CDP 交互探针 helper
// 由 b43_webui_swr_probe.cjs 在既有 route 腿后调用，复用同一 Edge 浏览器池（零新冷启/零新 wrapper）。
'use strict';
const fs = require('node:fs');
const path = require('node:path');
const H = require('./b28_cdp_harness.cjs');

const MSG = {
  hot1: 'a'.repeat(32), cold1: 'b'.repeat(32), hot2: 'c'.repeat(32), hot3: 'd'.repeat(32),
  legacy: 'e'.repeat(32), cold2: 'f'.repeat(32), live: '1'.repeat(32), group: '2'.repeat(32),
};
const BODIES = {
  [MSG.hot1]: '<img src=x onerror="window.__xss=1"> XSS-CONTENT-1\n第二行正文',
  [MSG.cold1]: '正文内容 cold1',
  [MSG.hot2]: '正文内容 hot2',
  [MSG.hot3]: '正文内容 hot3',
  [MSG.legacy]: '正文内容 legacy',
  [MSG.cold2]: '正文内容 cold2',
};
const MUTATIONS = [
  { name: 'center', file: 'js/pages/routes_canvas.js', find: 'const diff = (b.total || 0) - (a.total || 0);',
    replace: 'const diff = 0;', red: 'B53-STAR-center' },
  { name: 'lazy', file: 'js/pages/routes_drawer.js', find: 'const msg = await api.getMessage(ns, dot.id, ac.signal);',
    replace: "const msg = { msg_id: dot.id, from: dot.from, to: dot.to, via: 'inbox', body: 'MUTATED-NO-FETCH', received_at: new Date().toISOString() };",
    red: 'B53-STAR-message-lazy' },
];
function truthVersion() {
  try {
    const m = fs.readFileSync(path.resolve(__dirname, '../../code/common_config.py'), 'utf8').match(/^[ \t]*MQTT_AGENT_VERSION[ \t]*=[ \t]*["']([^"']+)["']/m);
    if (m) return m[1];
  } catch {}
  console.error('[b53] warn: read common_config.py MQTT_AGENT_VERSION failed, fallback 0.0.0'); return '0.0.0';
}
const VER = truthVersion();
function sendJson(res, status, obj) {
  if (res.writableEnded) return;
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function makeFixture() {
  const now = Date.now();
  const iso = (msAgo) => new Date(now - msAgo).toISOString();
  const seats = [
    { id: 'seat-hot', ns: 'demo', kind: 'ai', worktree: 'wt-hot', machine: 'm1', online: true, liveness: 'fresh', heartbeat_age_s: 8,
      description: '热点席位 <img src=x onerror="window.__xss=1">' },
    { id: 'seat-mid', ns: 'demo', kind: 'ai', worktree: 'wt-mid', machine: 'm2', online: true, liveness: 'fresh', heartbeat_age_s: 12, description: '中位席位' },
    { id: 'seat-cold', ns: 'demo', kind: 'ai', worktree: 'wt-cold', machine: 'm3', online: true, liveness: 'fresh', heartbeat_age_s: 20, description: '冷门席位' },
    { id: 'legacy-worker', ns: 'demo', kind: 'ai', worktree: '—', machine: 'old', online: false, liveness: 'offline', heartbeat_age_s: 86400, residual: true, description: '历史残留席位' },
  ];
  const stats30 = {
    'seat-hot': { sent: 3, received: 6, total: 9, online: true, liveness: 'fresh' },
    'seat-mid': { sent: 2, received: 2, total: 4, online: true, liveness: 'fresh' },
    'seat-cold': { sent: 1, received: 1, total: 2, online: true, liveness: 'fresh' },
    'legacy-worker': { sent: 1, received: 1, total: 2, online: false, liveness: 'offline' },
    'zcode-exp,zcode-task': { sent: 2, received: 1, total: 3, online: true, liveness: 'fresh' },
    'foreign-seat': { sent: 1, received: 1, total: 2, online: true, liveness: 'fresh' },
  };
  const stats7 = {
    'seat-hot': { sent: 1, received: 1, total: 2, online: true, liveness: 'fresh' },
    'seat-mid': { sent: 2, received: 2, total: 4, online: true, liveness: 'fresh' },
    'seat-cold': { sent: 1, received: 0, total: 1, online: true, liveness: 'fresh' },
    'legacy-worker': { sent: 0, received: 0, total: 0, online: false, liveness: 'offline' },
  };
  const items = [
    { msg_id: MSG.hot1, from: 'seat-mid', to: 'seat-hot', ts: iso(3600000), received_at: iso(3600000), via: 'inbox', preview: 'preview-hot-1' },
    { msg_id: MSG.cold1, from: 'seat-hot', to: 'seat-cold', ts: iso(7200000), received_at: iso(7200000), via: 'send', preview: 'preview-cold-1' },
    { msg_id: MSG.hot2, from: 'seat-cold', to: 'seat-hot', ts: iso(10800000), received_at: iso(10800000), via: 'inbox', preview: 'preview-hot-2' },
    { msg_id: MSG.hot3, from: 'seat-mid', to: 'seat-hot', ts: iso(14400000), received_at: iso(14400000), via: 'inbox', preview: 'preview-hot-3' },
    { msg_id: MSG.legacy, from: 'legacy-worker', to: 'seat-hot', ts: iso(18000000), received_at: iso(18000000), via: 'inbox', preview: 'preview-legacy' },
    { msg_id: MSG.cold2, from: 'seat-mid', to: 'seat-cold', ts: iso(21600000), received_at: iso(21600000), via: 'inbox', preview: 'preview-cold-2' },
    { msg_id: '9'.repeat(32), from: 'foreign-seat', to: 'seat-hot', ts: iso(25200000), received_at: iso(25200000), via: 'inbox', preview: 'preview-foreign-dirty' },
  ];
  const byId = Object.fromEntries(items.map((m) => [m.msg_id, m]));
  const state = { graphCalls: [], msgHits: [] };
  const handle = (req, res, p, url) => {
    if (!p.startsWith('/api/')) return false;
    if (p === '/api/events/stream') return false;
    if (req.method !== 'GET') { sendJson(res, 404, { error: 'not-found' }); return true; }
    if (p === '/api/health') { sendJson(res, 200, { ok: true, mqtt: 'connected', auth: { enabled: false }, version: VER, last_update: iso(0) }); return true; }
    if (p === '/api/overview') { sendJson(res, 200, { ok: true, health: { mqtt: 'connected', last_update: iso(0) }, namespaces: 1, seats: { online: 3, total: 4 }, pending: 0, unread: 0, messages_24h: 6, events: [] }); return true; }
    if (p === '/api/namespaces') { sendJson(res, 200, { namespaces: [{ ns: 'demo', seats_online: 3, seats_total: 4, unread: 0, is_public: false }] }); return true; }
    if (p === '/api/ns/demo/seats') { sendJson(res, 200, { ns: 'demo', seats, seats_online: 3, seats_total: 4, is_public: false, archived: [] }); return true; }
    if (p === '/api/ns/demo/routes/graph') {
      const days = Number(url.searchParams.get('days') || 30) === 7 ? 7 : 30;
      state.graphCalls.push({ days, limit: url.searchParams.get('limit') });
      sendJson(res, 200, { ns: 'demo', days, window_start: iso(days * 86400000), limit: 600, total_in_window: 12, truncated: true,
        seat_stats: days === 7 ? stats7 : stats30, items });
      return true;
    }
    const mm = /^\/api\/ns\/demo\/messages\/([^/]+)$/.exec(p);
    if (mm) {
      const id = decodeURIComponent(mm[1]); state.msgHits.push(id);
      const row = byId[id];
      if (!row) { sendJson(res, 404, { error: 'message_not_found' }); return true; }
      sendJson(res, 200, { msg_id: row.msg_id, ns: 'demo', from: row.from, to: row.to, from_ns: 'demo', via: row.via,
        body: BODIES[id] || `正文 ${id}`, reply_to: null, ts: row.ts, received_at: row.received_at });
      return true;
    }
    sendJson(res, 404, { error: 'not-found' });
    return true;
  };
  return { handle, state };
}

const SIG_EXPR = `(() => { const c=document.querySelector('canvas.route-canvas'); if(!c) return 0; const x=c.getContext('2d'); const d=x.getImageData(0,0,Math.min(c.width,32),Math.min(c.height,32)).data; let s=0; for(let i=0;i<d.length;i+=4) s=(s+d[i]*3+d[i+1]*5+d[i+2]*7)>>>0; return s; })()`;

async function runLeg(pool, serveRoot) {
  const fx = makeFixture();
  const started = await H.startServer(serveRoot, { handle: fx.handle });
  const A = [];
  const add = (id, ok, detail) => A.push({ id, ok: Boolean(ok), detail: String(detail) });
  try {
    const base = `http://127.0.0.1:${started.port}/index.html#/routes/demo`;
    await pool.runLeg(base, { width: 1280, height: 900, mobile: false, media: [{ name: 'prefers-reduced-motion', value: 'reduce' }] }, async (cdp) => {
      const ctx = H.makeCtx(cdp); const ev = (expr) => ctx.evalJs(expr);
      await ev("document.documentElement.dataset.theme='dark'; true");
      await H.sleep(120);
      const poll = async (fn, ms) => { const end = Date.now() + ms; let last = null; while (Date.now() < end) { try { last = await fn(); if (last) return last; } catch { /* retry */ } await H.sleep(60); } return last; };
      const readCenter = () => ev("(() => { const c=document.querySelector('canvas.route-canvas'); const card=document.querySelector('.card.route-card'); return c ? { center:c.dataset.routeCenter||'', window:c.dataset.routeWindow||'', rev:Number(card?.dataset.routeGraphRev||0), source:card?.dataset.routeGraphSource||'' } : null; })()");
      const waitGraph = async (days, startRev) => {
        const end = Date.now() + 2500;
        while (Date.now() < end) {
          const s = await readCenter();
          if (s && s.rev > startRev && s.window === String(days) && s.source === 'fresh') return s;
          await H.sleep(30);
        }
        return readCenter();
      };
      const boot = await poll(async () => ev(`(() => { const c=document.querySelector('canvas.route-canvas'); const card=document.querySelector('.card.route-card');
        if(!c||!card||!c.dataset.routeCenter||Number(c.dataset.routeDotCount)<1) return null;
        return { center:c.dataset.routeCenter, dots:Number(c.dataset.routeDotCount), w:c.width, h:c.height, reduced:c.dataset.routeReducedMotion,
          theme:c.dataset.routeTheme, roster:document.querySelectorAll('.route-seat-roster [data-route-seat]').length, hasCtx:Boolean(c.getContext('2d')) }; })()`), 9000);
      if (!boot) { add('B53-STAR-boot', false, 'route page/canvas/graph 未就绪'); return; }
      add('B53-STAR-canvas', boot.w > 0 && boot.h > 0 && boot.hasCtx && boot.dots >= 5 && boot.reduced === '1' && boot.theme === 'dark',
        `canvas=${boot.w}x${boot.h} ctx=${boot.hasCtx} dots=${boot.dots} reduced=${boot.reduced} theme=${boot.theme}`);
      add('B53-STAR-dom-mirror', boot.roster >= 4 && (await ev("document.querySelector('.route-seat-roster')?.textContent || ''")).includes('seat-hot'),
        `roster=${boot.roster} card=${Boolean(await ev("document.querySelector('.card.route-card')"))}`);
      const ghost = await ev(`(() => { const c=document.querySelector('canvas.route-canvas');
        const roster=[...document.querySelectorAll('.route-seat-roster [data-route-seat]')].map((n)=>n.dataset.routeSeat);
        const planets=(c?.__routeStar?.getDebugState?.().planetPositions||[]).map((p)=>p.id);
        return { roster, planets, dots:Number(c?.dataset.routeDotCount||0) }; })()`);
      const badIds = ['zcode-exp,zcode-task', 'foreign-seat'];
      add('B53-STAR-no-ghost-planets', ghost.planets.length === 4 && ghost.dots === 6 && ghost.planets.includes('seat-hot')
        && !ghost.planets.some((id) => badIds.includes(id)) && !ghost.roster.some((id) => badIds.includes(id)),
        `planets=${JSON.stringify(ghost.planets)} dots=${ghost.dots} roster=${JSON.stringify(ghost.roster)}`);
      add('B53-STAR-center', boot.center === 'seat-hot', `center=${boot.center} (期望 seat-hot)`);
      const darkSig = await ev(SIG_EXPR);
      await ev("document.documentElement.dataset.theme='light'; true");
      await poll(async () => (await ev("document.querySelector('canvas.route-canvas')?.dataset.routeTheme")) === 'light', 2500);
      const lightSig = await ev(SIG_EXPR);
      await ev("document.documentElement.dataset.theme='dark'; true");
      await poll(async () => (await ev("document.querySelector('canvas.route-canvas')?.dataset.routeTheme")) === 'dark', 2500);
      add('B53-STAR-theme', darkSig > 0 && lightSig > 0 && darkSig !== lightSig, `dark=${darkSig} light=${lightSig}`);
      const g7start = Number((await readCenter())?.rev || 0);
      await ev("(() => { document.querySelector('[data-route-window=\"7\"]')?.click(); return true; })()");
      const s7 = await waitGraph(7, g7start); const c7 = s7 && s7.center;
      const g30start = Number(s7?.rev || g7start);
      await ev("(() => { document.querySelector('[data-route-window=\"30\"]')?.click(); return true; })()");
      const s30 = await waitGraph(30, g30start); const c30 = s30 && s30.center;
      add('B53-STAR-center-7d30d', c7 === 'seat-mid' && c30 === 'seat-hot', `7d=${c7} 30d=${c30} calls=${JSON.stringify(fx.state.graphCalls)}`);
      await ev("(() => { document.querySelector('.route-seat-roster [data-route-seat=\"seat-hot\"]')?.click(); return true; })()");
      const pd = await poll(async () => ev(`(() => { const d=document.querySelector('.route-drawer'); if(!d||d.classList.contains('is-closed')) return null;
        const q=(s)=>d.querySelector(s); return { open:true, title:q('.route-drawer__title')?.textContent||'', isCard:d.classList.contains('card')||Boolean(d.querySelector('.card')),
          total:q('[data-route-stat="total"] .route-stat__value')?.textContent||'', cap:q('.route-drawer__cap')?.textContent||'',
          desc:q('.route-drawer__desc')?.textContent||'', peers:d.querySelectorAll('.route-peer').length, rows:d.querySelectorAll('.route-msg-row').length,
          bad:d.querySelectorAll('img,script').length, xss:window.__xss||0 }; })()`), 3000);
      add('B53-STAR-planet-drawer', Boolean(pd) && pd.open && pd.title === 'seat-hot' && pd.total === '9' && pd.cap.includes('展示') && pd.cap.includes('真实')
        && !pd.isCard && pd.peers > 0 && pd.rows > 0 && pd.bad === 0 && pd.xss === 0 && pd.desc.includes('<img'),
        `drawer=${JSON.stringify(pd)}`);
      const dupRead = () => ev(`(() => { const d=document.querySelector('.route-drawer'); const c=document.querySelector('canvas.route-canvas');
        return { open:Boolean(d&&!d.classList.contains('is-closed')), total:d?.querySelector('[data-route-stat="total"] .route-stat__value')?.textContent||'',
          received:d?.querySelector('[data-route-stat="received"] .route-stat__value')?.textContent||'',
          live:Number(c?.dataset.routeLiveCount||0), dots:Number(c?.dataset.routeDotCount||0) }; })()`);
      const dupBefore = await dupRead();
      started.broadcast('message', { ns: 'demo', msg: { msg_id: MSG.hot1, from: 'seat-mid', to: 'seat-hot', via: 'send',
        received_at: new Date().toISOString(), ts: new Date().toISOString(), body: 'duplicate-should-ignore' } });
      await H.sleep(260);
      const dupAfter = await dupRead();
      add('B53-STAR-msg-idempotent', Boolean(dupBefore.open && dupAfter.open) && dupBefore.total === '9' && dupBefore.received === '6'
        && dupAfter.total === dupBefore.total && dupAfter.received === dupBefore.received && dupAfter.live === dupBefore.live && dupAfter.dots === dupBefore.dots,
        `before=${JSON.stringify(dupBefore)} after=${JSON.stringify(dupAfter)}`);
      await ev("(() => { document.querySelector('.route-drawer__close')?.click(); return true; })()");
      await poll(async () => ev("document.querySelector('.route-drawer')?.classList.contains('is-closed')"), 1500);
      started.broadcast('seat', { ns: 'demo', id: 'seat-mid', kind: 'ai', status: 'offline', online: false, liveness: 'offline', heartbeat_age_s: 90 });
      const seatSync = await poll(async () => ev(`(() => { const row=document.querySelector('.route-seat-roster [data-route-seat="seat-mid"]');
        const c=document.querySelector('canvas.route-canvas'); const p=(c?.__routeStar?.getDebugState?.().planetPositions||[]).find((x)=>x.id==='seat-mid');
        if (!row || !p) return null; const roster=row.textContent||''; if (!roster.includes('offline') || p.online !== false) return null;
        return { roster, online:p.online, liveness:p.liveness, status:p.status }; })()`), 2000);
      await ev("(() => { document.querySelector('.route-seat-roster [data-route-seat=\"seat-mid\"]')?.click(); return true; })()");
      const seatDrawer = await poll(async () => ev(`(() => { const d=document.querySelector('.route-drawer'); if(!d||d.classList.contains('is-closed')) return null;
        const title=d.querySelector('.route-drawer__title')?.textContent||''; if(title!=='seat-mid') return null;
        const pill=d.querySelector('.route-pill--offline'); return pill ? { title, pill:pill.textContent||'' } : null; })()`), 2000);
      add('B53-STAR-sse-seat-online', Boolean(seatSync) && seatSync.online === false && seatSync.liveness === 'offline' && seatSync.status === 'offline'
        && Boolean(seatDrawer) && seatDrawer.pill.includes('离线'),
        `sync=${JSON.stringify(seatSync)} drawer=${JSON.stringify(seatDrawer)}`);
      await ev("(() => { document.querySelector('.route-drawer__close')?.click(); return true; })()");
      await poll(async () => ev("document.querySelector('.route-drawer')?.classList.contains('is-closed')"), 1200);
      const dotInfo = await ev("(() => { const c=document.querySelector('canvas.route-canvas'); if(!c) return null; const r=c.getBoundingClientRect(); const st=c.__routeStar?.getDebugState?.(); return { left:r.left, top:r.top, dots:st?.dotPositions||[] }; })()");
      const dot = dotInfo && dotInfo.dots.find((d) => d.id === MSG.hot1);
      if (dot) {
        const x = dotInfo.left + dot.x; const y = dotInfo.top + dot.y;
        await cdp.send('Input.dispatchMouseEvent', { type: 'mouseMoved', x, y });
        await cdp.send('Input.dispatchMouseEvent', { type: 'mousePressed', x, y, button: 'left', clickCount: 1 });
        await cdp.send('Input.dispatchMouseEvent', { type: 'mouseReleased', x, y, button: 'left', clickCount: 1 });
      }
      await H.waitFor(() => fx.state.msgHits.includes(MSG.hot1), 2500).catch(() => null);
      await H.sleep(180);
      const md = await ev(`(() => { const d=document.querySelector('.route-drawer'); if(!d||d.classList.contains('is-closed')) return null;
        const b=d.querySelector('[data-route-message-body]'); return { title:d.querySelector('.route-drawer__title')?.textContent||'',
          body:b?.textContent||'', bad:d.querySelectorAll('img,script').length, xss:window.__xss||0 }; })()`);
      add('B53-STAR-message-lazy', Boolean(dot) && fx.state.msgHits.includes(MSG.hot1) && Boolean(md) && md.body.includes('XSS-CONTENT-1'),
        `dot=${Boolean(dot)} hits=${JSON.stringify(fx.state.msgHits)} body=${(md && md.body || '').slice(0, 80)}`);
      add('B53-STAR-xss', Boolean(md) && md.bad === 0 && md.xss === 0, `bad=${md && md.bad} xss=${md && md.xss}`);
      await ev("(() => { document.querySelector('.route-drawer__close')?.click(); return true; })()");
      await poll(async () => ev("document.querySelector('.route-drawer')?.classList.contains('is-closed')"), 1200);
      await ev("(() => { document.querySelector('.route-seat-roster [data-route-seat=\"seat-hot\"]')?.click(); return true; })()");
      const backOpen = await poll(async () => ev("(() => { const d=document.querySelector('.route-drawer'); return d && !d.classList.contains('is-closed') && d.querySelector('.route-msg-row') ? true : null; })()"), 2000);
      let backOk = false;
      if (backOpen) {
        await ev(`(() => { document.querySelector('.route-msg-row[data-route-msg-id="${MSG.hot1}"]')?.click(); return true; })()`);
        const msgBack = await poll(async () => ev("(() => { const d=document.querySelector('.route-drawer'); const b=d?.querySelector('.route-drawer__back'); return d && b && !b.hidden ? true : null; })()"), 2500);
        if (msgBack) {
          await ev("(() => { document.querySelector('.route-drawer__back')?.click(); return true; })()");
          backOk = Boolean(await poll(async () => ev("document.querySelector('.route-drawer__title')?.textContent === 'seat-hot' && document.querySelector('.route-drawer__back')?.hidden"), 2000));
        }
      }
      add('B53-STAR-drawer-back', backOk, `backOpen=${Boolean(backOpen)} backOk=${backOk}`);
      await ev("(() => { document.querySelector('.route-drawer__close')?.click(); return true; })()");
      await poll(async () => ev("document.querySelector('.route-drawer')?.classList.contains('is-closed')"), 1200);
      const connected = await poll(async () => ev("document.querySelector('#conn-text')?.textContent === '已连接'"), 4000);
      if (!connected) { await H.sleep(300); }
      const beforeLive = await ev("(() => { const c=document.querySelector('canvas.route-canvas'); return { live:Number(c.dataset.routeLiveCount), dots:Number(c.dataset.routeDotCount) }; })()");
      started.broadcast('message', { ns: 'demo', msg: { msg_id: MSG.live, from: 'seat-mid', to: 'seat-hot', via: 'send', received_at: new Date().toISOString(), ts: new Date().toISOString(), body: 'live-body' } });
      const liveAfter = await poll(async () => ev("(() => { const c=document.querySelector('canvas.route-canvas'); return Number(c.dataset.routeLiveCount) > " + beforeLive.live + " && Number(c.dataset.routeDotCount) > " + beforeLive.dots + " ? { live:Number(c.dataset.routeLiveCount), dots:Number(c.dataset.routeDotCount) } : null; })()"), 3000);
      add('B53-STAR-sse-live', Boolean(liveAfter), `before=${JSON.stringify(beforeLive)} after=${JSON.stringify(liveAfter)}`);
      const beforeGroup = await ev("(() => { const c=document.querySelector('canvas.route-canvas'); return { live:Number(c.dataset.routeLiveCount), ripples:Number(c.dataset.routeRippleCount) }; })()");
      started.broadcast('group_message', { ns: 'demo', room: 'default', msg: { msg_id: MSG.group, from: 'seat-hot', body: 'group-body', received_at: new Date().toISOString() } });
      const groupAfter = await poll(async () => ev("(() => { const c=document.querySelector('canvas.route-canvas'); return Number(c.dataset.routeRippleCount) > 0 && Number(c.dataset.routeLiveCount) > " + beforeGroup.live + " ? { live:Number(c.dataset.routeLiveCount), ripples:Number(c.dataset.routeRippleCount) } : null; })()"), 2500);
      add('B53-STAR-sse-group', Boolean(groupAfter), `before=${JSON.stringify(beforeGroup)} after=${JSON.stringify(groupAfter)}`);
    });
  } finally {
    try { started.close(); } catch { /* ignore */ }
  }
  return A;
}

function prepareMutation(serveRoot, mut) {
  let tempRoot = null;
  try {
    tempRoot = fs.mkdtempSync(path.join(H.edgeTempRoot(), 'b53-star-mut-'));
    const dst = path.join(tempRoot, 'webui');
    fs.cpSync(serveRoot, dst, { recursive: true });
    const file = path.join(dst, mut.file);
    const before = fs.readFileSync(file, 'utf8');
    if (!before.includes(mut.find)) throw new Error(`变异前置失败：${mut.file} 未找到锚点`);
    fs.writeFileSync(file, before.replace(mut.find, mut.replace), 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    if (tempRoot) { try { fs.rmSync(tempRoot, { recursive: true, force: true }); } catch { /* ignore */ } }
    return { ok: false, error: err.message || String(err) };
  }
}

async function run(pool, serveRoot, assertions, opts = {}) {
  const push = (list) => { for (const a of list) assertions.push(a); };
  try {
    push(await runLeg(pool, serveRoot));
    if (opts.mutations) {
      for (const mut of MUTATIONS) {
        const prep = prepareMutation(serveRoot, mut);
        if (!prep.ok) { assertions.push({ id: `B53-STAR-mutation-${mut.name}-red`, ok: false, detail: prep.error }); continue; }
        try {
          const ma = await runLeg(pool, prep.serveRoot);
          const redIds = ma.filter((a) => !a.ok).map((a) => a.id);
          assertions.push({ id: `B53-STAR-mutation-${mut.name}-red`, ok: redIds.includes(mut.red),
            detail: `expected=${mut.red} redIds=${redIds.join(',') || 'none'}` });
        } finally {
          try { fs.rmSync(prep.tempRoot, { recursive: true, force: true }); } catch { /* ignore */ }
        }
      }
    }
  } catch (err) {
    assertions.push({ id: 'B53-STAR-exception', ok: false, detail: String(err && err.message ? err.message : err) });
  }
}

module.exports = { run, MSG, makeFixture };

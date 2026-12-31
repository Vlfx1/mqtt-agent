#!/usr/bin/env node
/**
 * b51_webui_nav_speed_probe.cjs —— 批51 T1 WebUI 切页提速/全局 SSE 复用 CDP 探针。
 * 覆盖 V-1-1（真按/松预取、单轮 GET、hover 防抖/冷却、拖离取消）、V-1-2（三态底色、
 * 四主题、390 零溢出）、V-1-3（单 SSE 连接、group/message/pending/ack 过滤、状态同步）、
 * V-1-4（401 零预取）及 2 条真红变异（no-prefetch / no-group）。
 * 用法：node b51_webui_nav_speed_probe.cjs --post [tree] | --mutate no-prefetch|no-group [tree]
 * 末行：__B51_NAV_RESULT__={json}；exit 0=全绿 / 1=断言红或变异档 / 3=环境不可用。
 */
'use strict';
const fs = require('node:fs');
const path = require('node:path');
const H = require('./b28_cdp_harness.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');
const PROBE = 'b51_webui_nav_speed_probe';
const MUTATIONS = ['no-prefetch', 'no-group'];
const EXPECTED_RED = {
  'no-prefetch': 'B51-V1-1-pointerdown-prefetch',
  'no-group': 'B51-V1-3-group-message',
};
function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }
function add(list, id, ok, detail) {
  list.push({ id, ok: Boolean(ok), detail: String(detail) });
}
function sendJson(res, status, obj) {
  if (res.writableEnded) return;
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function readBody(req) {
  return new Promise((resolve) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => { try { resolve(raw ? JSON.parse(raw) : {}); } catch { resolve({}); } });
  });
}
function truthVersion() {
  try { const m = fs.readFileSync(path.resolve(__dirname, '../../code/common_config.py'), 'utf8').match(/^[ \t]*MQTT_AGENT_VERSION[ \t]*=[ \t]*["']([^"']+)["']/m); if (m) return m[1];
  } catch { /* fall through */ }
  console.error('[b51] warn: common_config MQTT_AGENT_VERSION read failed, fallback 0.0.0'); return '0.0.0';
}
const VER = truthVersion();
function makeFixture() {
  const st = {
    fail401: false, hits: [], sseClients: new Set(), maxActive: 0,
    slowNamespacesMs: 0, slowNamespacesDone: 0, failMcp: false,
    failOverview: false, slowOverviewMs: 0, slowOverviewDone: 0,
    holdOverview: false, overviewHeld: false, releaseOverview: null,
    failMetrics: false, failGroup: false, slowDmMs: 0, slowDmDone: 0,
  };
  const nsList = [
    { ns: 'demo', seats_online: 1, seats_total: 1, unread: 0, is_public: false },
    { ns: 'demo2', seats_online: 1, seats_total: 1, unread: 0, is_public: false },
  ];
  const now = () => new Date().toISOString();
  const dmId = (i) => 'd'.repeat(30) + String(i).padStart(2, '0');
  const grpId = (i) => 'g'.repeat(30) + String(i).padStart(2, '0');
  const seats = (ns) => ({
    ns, seats_online: 1, seats_total: 1, is_public: false, archived: [],
    seats: [{
      id: 'zcode-main', ns, kind: 'ai', status: 'online', liveness: 'fresh', online: true,
      worktree: 'wt-main', heartbeat_age_s: 5, card: { name: 'main', namespace: ns },
    }],
  });
  const messages = (ns) => ({
    messages: Array.from({ length: 30 }, (_, k) => {
      const i = k + 1;
      const ts = new Date(Date.now() - (40 - i) * 60000).toISOString();
      return {
        msg_id: dmId(i), ns, via: 'inbox', direction: 'inbox',
        from: 'zcode-main', to: 'human-user', body: `B51-DM-${i}`, ts, received_at: ts,
      };
    }),
    has_more: false, next_before: null,
  });
  const groupMessages = (ns) => ({
    messages: Array.from({ length: 30 }, (_, k) => {
      const i = k + 1;
      const ts = new Date(Date.now() - (40 - i) * 60000).toISOString();
      return {
        msg_id: grpId(i), seq: i, ns, room: 'default', from: i % 2 ? 'zcode-main' : 'zcode-task',
        from_ns: 'demo', body: `B51-GROUP-${i}`, ts, received_at: ts, mentions: [], mention_all: false,
      };
    }),
    has_more: false, next_before: null,
  });
  const handle = (req, res, p, url) => {
    if (!p.startsWith('/api/')) return false;
    st.hits.push({ method: req.method, path: p, query: url.search || '', at: Date.now() });
    if (st.fail401) { sendJson(res, 401, { error: 'unauthorized' }); return true; }
    const isGet = req.method === 'GET';
    if (p === '/api/events/stream') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-store', Connection: 'keep-alive',
      });
      res.write(': ready\n\n');
      st.sseClients.add(res);
      st.maxActive = Math.max(st.maxActive, st.sseClients.size);
      res.on('close', () => st.sseClients.delete(res));
      return true;
    }
    if (isGet && p === '/api/overview') {
      const reply = () => sendJson(res, 200, {
        ok: true, health: { mqtt: 'connected', last_update: now() }, namespaces: 2,
        seats: { online: 2, total: 2 }, pending: 0, unread: 0, messages_24h: 0,
        events: [{ id: 1, kind: 'reconcile', ns: 'demo', at: now(), detail: { summary: 'B51-OV' } }],
      });
      if (st.failOverview) { sendJson(res, 500, { error: 'mock-overview-fail' }); return true; }
      if (st.holdOverview) {
        st.overviewHeld = true;
        st.releaseOverview = () => {
          if (!st.releaseOverview) return;
          st.releaseOverview = null; st.holdOverview = false; st.overviewHeld = false; reply();
        };
        setTimeout(() => { if (st.releaseOverview) st.releaseOverview(); }, 3000);
        return true;
      }
      if (st.slowOverviewMs > 0) {
        const ms = st.slowOverviewMs; st.slowOverviewMs = 0;
        setTimeout(() => { st.slowOverviewDone += 1; reply(); }, ms);
        return true;
      }
      reply();
      return true;
    }
    if (isGet && p === '/api/namespaces') {
      const inc = (url.searchParams.get('include_hidden') || '').toLowerCase();
      const reply = () => sendJson(res, 200, {
        namespaces: nsList, ...((inc === '1' || inc === 'true') ? { hidden: [] } : {}),
      });
      if (st.slowNamespacesMs > 0) {
        const ms = st.slowNamespacesMs; st.slowNamespacesMs = 0;
        setTimeout(() => { st.slowNamespacesDone += 1; reply(); }, ms);
        return true;
      }
      reply();
      return true;
    }
    if (isGet && p === '/api/health') {
      sendJson(res, 200, { ok: true, mqtt: 'connected', broker: 'mock', last_update: now(),
        auth: { enabled: false, source: 'none' }, version: VER });
      return true;
    }
    if (isGet && /^\/api\/ns\/[^/]+\/seats$/.test(p)) {
      sendJson(res, 200, seats(decodeURIComponent(p.split('/')[3])));
      return true;
    }
    if (isGet && /^\/api\/ns\/[^/]+\/messages$/.test(p)) {
      const ns = decodeURIComponent(p.split('/')[3]);
      if (st.slowDmMs > 0) {
        const ms = st.slowDmMs; st.slowDmMs = 0;
        setTimeout(() => { st.slowDmDone += 1; sendJson(res, 200, messages(ns)); }, ms);
        return true;
      }
      sendJson(res, 200, messages(ns));
      return true;
    }
    if (isGet && /^\/api\/ns\/[^/]+\/group\/messages$/.test(p)) {
      const ns = decodeURIComponent(p.split('/')[3]);
      if (st.failGroup) { sendJson(res, 500, { error: 'mock-group-fail' }); return true; }
      sendJson(res, 200, groupMessages(ns));
      return true;
    }
    if (isGet && p === '/api/events') {
      sendJson(res, 200, {
        events: [{ id: 1001, at: now(), kind: 'reconcile', ns: 'demo', detail: { summary: 'B51-EV' } }],
        total: 1, has_more: false, anchor_used: 1001,
      });
      return true;
    }
    if (isGet && p === '/api/metrics') {
      if (st.failMetrics) { sendJson(res, 500, { error: 'mock-metrics-fail' }); return true; }
      sendJson(res, 200, {
        window: '1d', window_echo: '1d', granularity: 'hour',
        buckets: [{ t: '2026-12-20T00:00:00Z', messages: 1 }],
        buckets_by_ns: [{ t: '2026-12-20T00:00:00Z', ns: 'demo', messages: 1 }],
        by_ns: { demo: 1 }, by_seat: { 'demo/zcode-main': 1 }, online_rate: { demo: 1 },
      });
      return true;
    }
    if (isGet && p === '/api/admin/mcp/overview') {
      if (st.failMcp) { sendJson(res, 500, { error: 'mock-mcp-fail' }); return true; }
      sendJson(res, 200, { ok: true, auth: { enabled: false, source: 'none' }, tokens_corrupt: false,
        pending: { cap: 16, ttl_s: 900, items: [] }, tokens: [] });
      return true;
    }
    if (req.method === 'POST' && /^\/api\/ns\/[^/]+\/read$/.test(p)) {
      readBody(req).then(() => sendJson(res, 200, { marked: 1 }));
      return true;
    }
    sendJson(res, 404, { error: 'not-found' });
    return true;
  };
  st.broadcast = (event, data) => {
    const frame = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const c of st.sseClients) { try { c.write(frame); } catch { /* ignore */ } }
  };
  return { st, handle, dmId, grpId };
}
function parseArgs(argv) {
  const out = { mode: 'post', mutate: null, dir: null, error: null, help: false };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--help' || a === '-h') { out.help = true; continue; }
    if (a === '--post') { out.mode = 'post'; continue; }
    if (a === '--batch') { out.mode = 'batch'; continue; }
    if (a === '--mutate') {
      out.mode = 'mutate';
      out.mutate = argv[i + 1] || null;
      i += 1;
      if (!MUTATIONS.includes(out.mutate)) out.error = `--mutate 只支持 ${MUTATIONS.join('|')}（收到 ${out.mutate}）`;
      continue;
    }
    if (a.startsWith('-')) { out.error = `未知参数：${a}`; continue; }
    if (out.dir) { out.error = `多余参数：${a}`; continue; }
    out.dir = a;
  }
  return out;
}
function prepareMutation(tree, variant) {
  const src = H.layoutOf(tree).webui;
  const tempRoot = fs.mkdtempSync(path.join(H.edgeTempRoot(), `b51-nav-mut-${variant}-`));
  const dst = path.join(tempRoot, 'webui');
  const fail = (msg) => {
    try { fs.rmSync(tempRoot, { recursive: true, force: true }); } catch { /* ignore */ }
    return { ok: false, error: msg };
  };
  try {
    fs.cpSync(src, dst, { recursive: true });
    if (variant === 'no-prefetch') {
      const p = path.join(dst, 'js', 'prefetch.js');
      const before = fs.readFileSync(p, 'utf8');
      const anchor = 'export function prefetchNow(hash) {';
      if (!before.includes(anchor)) return fail('no-prefetch 变异前置失败：未找到 prefetchNow');
      fs.writeFileSync(p, before.replace(anchor, `${anchor}\n  return false;`), 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    const p = path.join(dst, 'js', 'pages', 'space_stream.js');
    const before = fs.readFileSync(p, 'utf8');
    const anchor = '  function onSseGroupMessage(data) {';
    if (!before.includes(anchor)) return fail('no-group 变异前置失败：未找到 onSseGroupMessage');
    fs.writeFileSync(p, before.replace(anchor, `${anchor}\n    return;`), 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    return fail(`变异副本准备失败：${err.message || err}`);
  }
}
async function runScenario(cdp, base, fx, st, A, serveRoot, opts = {}) {
  try {
    const ev = async (expression) => {
      const r = await cdp.send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
      if (r.exceptionDetails) {
        const d = r.exceptionDetails.exception && r.exceptionDetails.exception.description;
        throw new Error(`页面 JS 异常：${d || r.exceptionDetails.text || ''}`);
      }
      return r.result ? r.result.value : undefined;
    };
    const poll = async (fn, timeout = 3000, interval = 70) => {
      const end = Date.now() + timeout;
      while (Date.now() < end) {
        try {
          const v = await fn();
          if (v) return v;
        } catch { /* keep polling */ }
        await sleep(interval);
      }
      return null;
    };
    const waitEval = (expr, timeout = 5000) => poll(() => ev(expr), timeout);
    const hitsOf = (pathname, queryPart = '') => st.hits.filter((h) => h.method === 'GET'
      && h.path === pathname && (!queryPart || h.query.includes(queryPart))).length;
    const reads = () => st.hits.filter((h) => h.method === 'POST' && /\/api\/ns\/[^/]+\/read$/.test(h.path)).length;
    const mouse = async (type, x, y, extra = {}) => {
      await cdp.send('Input.dispatchMouseEvent', {
        type, x, y, button: type === 'mouseMoved' ? 'none' : 'left',
        buttons: type === 'mousePressed' ? 1 : 0, clickCount: type === 'mouseMoved' ? 0 : 1, ...extra,
      });
    };
    const moveTo = async (pt) => { await mouse('mouseMoved', pt.x, pt.y); };
    const downAt = async (pt) => { await mouse('mousePressed', pt.x, pt.y); };
    const upAt = async (pt) => { await mouse('mouseReleased', pt.x, pt.y); };
    const navCenter = async (label) => ev(`(() => {
      const it=[...document.querySelectorAll('.nav-item')].find((b)=>((b.querySelector('.nav-item__label')||{}).textContent||'')===${JSON.stringify(label)});
      if(!it) return null; const r=it.getBoundingClientRect();
      return { x: Math.round(r.left + r.width/2), y: Math.round(r.top + r.height/2), w: r.width, h: r.height };
    })()`);
    const hashNow = () => ev('location.hash || ""');
    const setHash = async (hash) => {
      await ev(`(() => { location.hash = ${JSON.stringify(hash)}; return true; })()`);
      await sleep(180);
    };
    const waitSseConnected = () => waitEval("document.querySelector('#conn-text')?.textContent === '已连接'", 8000);
    const resetPrefetch = () => ev("import('/js/prefetch.js').then((m) => { m.cancelAll(); return true; })");
    const cachePeek = (key) => ev(`import('/js/cache.js').then((m) => m.swrCache.peek(${JSON.stringify(key)}))`);
    const cacheInvalidate = (key) => ev(`import('/js/cache.js').then((m) => m.swrCache.invalidate(${JSON.stringify(key)}))`);
    // 预置页面与侧栏（选 #/settings 避免首屏消费任何待测缓存）
    const ready = await waitEval("document.querySelectorAll('.nav-item').length >= 5", 8000);
    const sseReady = await waitSseConnected();
    if (!ready || !sseReady) {
      add(A, 'B51-V1-1-boot', false, `boot ready=${Boolean(ready)} sse=${Boolean(sseReady)}`);
    }
    // ══════════ V-1-1：hover 防抖/冷却/取消 + 触摸不触发 ══════════
    const dash = await navCenter('数据看板');
    const mBase = hitsOf('/api/metrics');
    await mouse('mouseMoved', 1, 1);
    await moveTo(dash);
    await sleep(40);
    const m40 = hitsOf('/api/metrics');
    await sleep(180);
    const mAfter = hitsOf('/api/metrics');
add(A, 'B51-V1-1-hover-debounce', m40 === mBase && mAfter > mBase, `metrics hits base=${mBase} @40ms=${m40} @220ms=${mAfter}（100ms 前不得发，超窗必须发）`);
    await moveTo({ x: 1, y: 1 });
    await sleep(40);
    await moveTo(dash);
    await sleep(220);
add(A, 'B51-V1-1-hover-cooldown', hitsOf('/api/metrics') === mAfter, `2.5s 冷却内复悬停 hits=${hitsOf('/api/metrics')}（应仍 ${mAfter}）`);
    await moveTo({ x: 1, y: 1 });
    const routePt = await navCenter('路由');
    const rBase = hitsOf('/api/ns/demo/seats');
    await moveTo(routePt);
    await sleep(15);
    await moveTo({ x: 1, y: 1 });
    await sleep(170);
add(A, 'B51-V1-1-hover-cancel', hitsOf('/api/ns/demo/seats') === rBase, `离开后 pending hover 必须取消：${rBase}->${hitsOf('/api/ns/demo/seats')}`);
    const mgrPt = await navCenter('管理');
    const mgrBase = hitsOf('/api/admin/mcp/overview');
    await ev(`(() => {
      const b=[...document.querySelectorAll('.nav-item')].find((x)=>((x.querySelector('.nav-item__label')||{}).textContent||'')==='管理');
      if (b) b.dispatchEvent(new PointerEvent('pointerenter', { pointerType: 'touch', bubbles: false }));
      return true;
    })()`);
    await sleep(200);
add(A, 'B51-V1-1-touch-no-hover', hitsOf('/api/admin/mcp/overview') === mgrBase, `touch pointerenter 不得触发 hover 预取：${mgrBase}->${hitsOf('/api/admin/mcp/overview')}`);
    // hover 计时器取消链：window blur / pointerup / pointercancel 后等待 >120ms 不得再发 GET
    await moveTo({ x: 1, y: 1 });
    const cancelMgrBase = hitsOf('/api/admin/mcp/overview');
    await moveTo(mgrPt);
    await ev("window.dispatchEvent(new Event('blur')); true");
    await sleep(180);
    const blurHits = hitsOf('/api/admin/mcp/overview');
add(A, 'B51-V1-1-hover-blur-cancel', blurHits === cancelMgrBase, `window blur 后 pending hover 取消：${cancelMgrBase}->${blurHits}`);
    await moveTo({ x: 1, y: 1 });
    const cancelOvBase = hitsOf('/api/overview');
    const ovHoverPt = await navCenter('概览');
    await moveTo(ovHoverPt);
    await ev("window.dispatchEvent(new PointerEvent('pointerup', { bubbles: true, pointerType: 'mouse' })); true");
    await sleep(180);
    const upHits = hitsOf('/api/overview');
add(A, 'B51-V1-1-hover-pointerup-cancel', upHits === cancelOvBase, `window pointerup 后 pending hover 取消：${cancelOvBase}->${upHits}`);
    await moveTo({ x: 1, y: 1 });
    const cancelSeatBase = hitsOf('/api/ns/demo/seats');
    const routeHoverPt = await navCenter('路由');
    await moveTo(routeHoverPt);
    await ev("window.dispatchEvent(new PointerEvent('pointercancel', { bubbles: true, pointerType: 'mouse' })); true");
    await sleep(180);
    const pcHits = hitsOf('/api/ns/demo/seats');
add(A, 'B51-V1-1-hover-pointercancel-cancel', pcHits === cancelSeatBase, `window pointercancel 后 pending hover 取消：${cancelSeatBase}->${pcHits}`);
    // 冷却中 pointerdown 取消 pending hover，等待 >120ms 无新 GET
    await moveTo({ x: 1, y: 1 });
    const coolMetBase = hitsOf('/api/metrics');
    await moveTo(dash); await downAt(dash);
    await sleep(160);
    const coolMetAfter = hitsOf('/api/metrics');
    await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 }); await sleep(100);
add(A, 'B51-V1-1-hover-pointerdown-cooldown', coolMetAfter === coolMetBase, `冷却窗内 pointerdown 取消 hover：metrics ${coolMetBase}->${coolMetAfter}`);
    if (!opts.skipR3) {
    const hoverCancelCase = async (label, pathName, init, id) => {
      await moveTo({ x: 1, y: 1 });
      await resetPrefetch();
      const baseHits = hitsOf(pathName);
      const pt = await navCenter(label);
      await moveTo(pt);
      await ev(`(() => { const it=[...document.querySelectorAll('.nav-item')].find((b)=>((b.querySelector('.nav-item__label')||{}).textContent||'')===${JSON.stringify(label)}); it.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, pointerType: 'mouse', ...${JSON.stringify(init)} })); return true; })()`);
      await sleep(160);
      const afterHits = hitsOf(pathName);
      await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 });
add(A, id, afterHits === baseHits, `pointerdown ${JSON.stringify(init)} 取消 pending hover：${pathName} ${baseHits}->${afterHits}`);
    };
    await hoverCancelCase('任务日志', '/api/events', { button: 2 }, 'B51-R3-hover-nonprimary-pointerdown-cancel');
    await hoverCancelCase('概览', '/api/overview', { button: 0, ctrlKey: true }, 'B51-R3-hover-modifier-pointerdown-cancel');
    }
    // ══════════ V-1-1：pointerdown 预取 / 松开切页单轮 GET / 拖离取消 ══════════
    const spacePt = await navCenter('demo');
    const bSeat = hitsOf('/api/ns/demo/seats', 'include_archived=1');
    const bGrp = hitsOf('/api/ns/demo/group/messages');
    const bDm = hitsOf('/api/ns/demo/messages');
    const bRead = reads();
    await moveTo(spacePt);
    await downAt(spacePt);
    const startedPress = await poll(() => (hitsOf('/api/ns/demo/seats', 'include_archived=1') > bSeat
      && hitsOf('/api/ns/demo/group/messages') > bGrp
      && hitsOf('/api/ns/demo/messages') > bDm), 1200);
    await sleep(260);
add(A, 'B51-V1-1-pointerdown-prefetch', Boolean(startedPress) && (await hashNow()) !== '#/space/demo', `press 即发 seats/group/dm 预取=${Boolean(startedPress)} hash=${await hashNow()}`);
add(A, 'B51-V1-1-no-markread-on-press', reads() === bRead && !(await ev( "Boolean(document.querySelector('#toast-root')?.textContent?.trim())")), `按下态 markRead 增量=${reads() - bRead}（须 0）`);
    await upAt(spacePt);
    const spaceLoaded = await waitEval(
      "location.hash === '#/space/demo' && document.querySelectorAll('.group-msg').length >= 20", 8000);
    const stateConnected = await waitEval(
      "document.querySelector('.group-panel')?.dataset?.sseState === 'connected'", 5000);
    await sleep(320);
add(A, 'B51-V1-1-single-round-space', Boolean(spaceLoaded) && hitsOf('/api/ns/demo/seats', 'include_archived=1') === bSeat + 1 && hitsOf('/api/ns/demo/group/messages') === bGrp + 1 && hitsOf('/api/ns/demo/messages') === bDm + 1, `loaded=${Boolean(spaceLoaded)} seats=${hitsOf('/api/ns/demo/seats', 'include_archived=1') - bSeat}` + ` group=${hitsOf('/api/ns/demo/group/messages') - bGrp} dm=${hitsOf('/api/ns/demo/messages') - bDm}`);
    const logPt = await navCenter('任务日志');
    const evBase = hitsOf('/api/events');
    await moveTo(logPt);
    await downAt(logPt);
    const evStart = await poll(() => hitsOf('/api/events') > evBase, 1200);
    await upAt(logPt);
    const logLoaded = await waitEval(
      "location.hash === '#/logs' && Boolean(document.querySelector('.filters'))", 6000);
    await sleep(260);
add(A, 'B51-V1-1-single-round-tasklog', Boolean(evStart) && Boolean(logLoaded) && hitsOf('/api/events') === evBase + 1, `press=${Boolean(evStart)} loaded=${Boolean(logLoaded)} events delta=${hitsOf('/api/events') - evBase}`);
    // 拖离取消：按后移出再松，不切页、不发 markRead、不弹 toast、不留按压
    const dragPt = await navCenter('数据看板');
    const readBeforeDrag = reads();
    await moveTo(dragPt);
    await downAt(dragPt);
    await sleep(140);
    await mouse('mouseMoved', 1, 1);
    await upAt({ x: 1, y: 1 });
    await sleep(240);
    const dragState = await ev(`(() => ({
      hash: location.hash,
      toast: (document.querySelector('#toast-root')?.textContent || '').trim(),
      pressing: document.querySelectorAll('.nav-item.is-pressing').length,
    }))()`);
add(A, 'B51-V1-1-drag-cancel', dragState.hash === '#/logs' && !dragState.toast && dragState.pressing === 0 && reads() === readBeforeDrag, `drag=${JSON.stringify(dragState)} markReadΔ=${reads() - readBeforeDrag}`);
    // pointercancel / window pointerup 兜底清 .is-pressing（当前页项按下，避免切页）
    const logNavPt = await navCenter('任务日志');
    await moveTo(logNavPt); await downAt(logNavPt);
    const pressWinUp0 = await ev("document.querySelectorAll('.nav-item.is-pressing').length");
    await ev("window.dispatchEvent(new PointerEvent('pointerup', { bubbles: true, pointerType: 'mouse' })); true");
    await sleep(30);
    const pressWinUp1 = await ev("document.querySelectorAll('.nav-item.is-pressing').length");
    await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 }); await sleep(80);
    await moveTo(logNavPt); await downAt(logNavPt);
    const pressCancel0 = await ev("document.querySelectorAll('.nav-item.is-pressing').length");
    await ev("(() => { const n=document.querySelector('.nav-item.is-active')||document.querySelector('.nav-item'); n.dispatchEvent(new PointerEvent('pointercancel', { bubbles: true, pointerType: 'mouse' })); return true; })()");
    await sleep(30);
    const pressCancel1 = await ev("document.querySelectorAll('.nav-item.is-pressing').length");
    await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 }); await sleep(80);
add(A, 'B51-V1-1-pressing-windowup-pointercancel', pressWinUp0 === 1 && pressWinUp1 === 0 && pressCancel0 === 1 && pressCancel1 === 0 && (await hashNow()) === '#/logs', `winUp=${pressWinUp0}->${pressWinUp1} cancel=${pressCancel0}->${pressCancel1} hash=${await hashNow()}`);
    // ══════════ V-1-2：四主题 常态≠按压态≠选中态 + 松开/拖离清零 + 390 零溢出 ══════════
    await setHash('#/overview');
    await waitEval("document.querySelector('.nav-item.is-active')?.textContent.includes('概览')", 5000);
    await ev("(() => { document.documentElement.removeAttribute('data-theme'); return true; })()");
    const themes = [
      { id: 'media-light', media: 'light', attr: null },
      { id: 'media-dark', media: 'dark', attr: null },
      { id: 'attr-dark', media: 'light', attr: 'dark' },
      { id: 'attr-light', media: 'dark', attr: 'light' },
    ];
    const normalPt = await navCenter('任务日志');
    const activePt = await navCenter('概览');
    const styleProbe = async () => {
      await moveTo({ x: 1, y: 1 });
      const normal = await ev("getComputedStyle([...document.querySelectorAll('.nav-item')].find(b=>!b.classList.contains('is-active'))).backgroundColor");
      const active = await ev("getComputedStyle(document.querySelector('.nav-item.is-active')).backgroundColor");
      await moveTo(normalPt);
      await downAt(normalPt);
      await sleep(35);
      const pressed = await ev("getComputedStyle([...document.querySelectorAll('.nav-item')].find(b=>b.classList.contains('is-pressing'))).backgroundColor");
      await mouse('mouseMoved', 1, 1);
      await upAt({ x: 1, y: 1 });
      await sleep(80);
      const cleared = await ev(`(() => {
        const n=[...document.querySelectorAll('.nav-item')].find(b=>((b.querySelector('.nav-item__label')||{}).textContent||'')==='任务日志');
        return { pressing: Boolean(n && n.classList.contains('is-pressing')),
          bg: n ? getComputedStyle(n).backgroundColor : null };
      })()`);
      await moveTo(activePt);
      await downAt(activePt);
      await sleep(35);
      const activePressed = await ev("document.querySelector('.nav-item.is-active') ? getComputedStyle(document.querySelector('.nav-item.is-active')).backgroundColor : null");
      await mouse('mouseMoved', 1, 1);
      await upAt({ x: 1, y: 1 });
      await sleep(80);
      return { normal, active, pressed, cleared, activePressed };
    };
    const themeColors = {};
    for (const t of themes) {
      await cdp.send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-color-scheme', value: t.media }] });
      if (t.attr) await ev(`(() => { document.documentElement.dataset.theme = ${JSON.stringify(t.attr)}; return true; })()`);
      else await ev("(() => { document.documentElement.removeAttribute('data-theme'); return true; })()");
      await sleep(100);
      const c = await styleProbe();
      themeColors[t.id] = c;
add(A, `B51-V1-2-${t.id}`, Boolean(c.normal && c.pressed && c.active) && c.normal !== c.pressed && c.pressed !== c.active && c.normal !== c.active && c.activePressed && c.activePressed !== c.active && !c.cleared.pressing && c.cleared.bg === c.normal, `${t.id}: normal=${c.normal} pressed=${c.pressed} active=${c.active} activePressed=${c.activePressed} cleared=${JSON.stringify(c.cleared)}`);
    }
    await cdp.send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-color-scheme', value: 'light' }] });
    await ev("(() => { document.documentElement.removeAttribute('data-theme'); return true; })()");
    // 390 移动端零溢出（含展开侧栏）
    await cdp.send('Emulation.setDeviceMetricsOverride', { width: 390, height: 844, deviceScaleFactor: 1, mobile: true });
    await cdp.send('Emulation.setTouchEmulationEnabled', { enabled: true, maxTouchPoints: 5 });
    await sleep(260);
    const ov1 = await ev('document.documentElement.scrollWidth - window.innerWidth');
    const menuPt = await ev(`(() => { const r=document.querySelector('#menu-btn').getBoundingClientRect();
      return { x: Math.round(r.left+r.width/2), y: Math.round(r.top+r.height/2) }; })()`);
    await moveTo(menuPt);
    await downAt(menuPt);
    await upAt(menuPt);
    await sleep(220);
    const ov2 = await ev('document.documentElement.scrollWidth - window.innerWidth');
add(A, 'B51-V1-2-mobile-no-overflow', ov1 <= 1 && ov2 <= 1 && await ev( "document.querySelector('#sidebar')?.classList.contains('is-open')"), `overflow closed=${ov1} open=${ov2}`);
    await cdp.send('Emulation.setTouchEmulationEnabled', { enabled: false });
    await cdp.send('Emulation.setDeviceMetricsOverride', { width: 1280, height: 800, deviceScaleFactor: 1, mobile: false });
    await sleep(260);
    await ev("(() => { document.querySelector('#sidebar')?.classList.remove('is-open'); const b=document.querySelector('#sidebar-backdrop'); if (b) b.hidden=true; return true; })()");
    // ══════════ V-1-3：单 SSE 连接 / 3 类事件 / ack 过滤 / 状态同步 ══════════
    const streamSrc = fs.readFileSync(path.join(serveRoot, 'js', 'pages', 'space_stream.js'), 'utf8');
    const appSrc = fs.readFileSync(path.join(serveRoot, 'js', 'app.js'), 'utf8');
    const gmBlock = (appSrc.match(/group_message:\s*\(data\)\s*=>\s*\{([\s\S]*?)\n\s*\},/) || [,''])[1];
    const rawGroupDispatch = gmBlock.includes('onSseGroupMessage(data)') && !gmBlock.includes('normalizeSseMessage');
    const counts = (ns) => ({
      seats: hitsOf(`/api/ns/${ns}/seats`, 'include_archived=1'),
      group: hitsOf(`/api/ns/${ns}/group/messages`),
      dm: hitsOf(`/api/ns/${ns}/messages`),
    });
    const delta = (a, b) => ({ seats: a.seats - b.seats, group: a.group - b.group, dm: a.dm - b.dm });
    st.maxActive = st.sseClients.size;
    const b1 = counts('demo');
    await setHash('#/space/demo');
    const sp1 = await waitEval("location.hash === '#/space/demo' && document.querySelectorAll('.group-msg').length >= 20", 8000);
    const sse1 = await waitEval("document.querySelector('.group-panel')?.dataset?.sseState === 'connected'", 5000);
    await sleep(320); const d1 = delta(counts('demo'), b1);
    const b2 = counts('demo2');
    await setHash('#/space/demo2');
    const sp2 = await waitEval("location.hash === '#/space/demo2' && document.querySelectorAll('.group-msg').length >= 20", 8000);
    const sse2 = await waitEval("document.querySelector('.group-panel')?.dataset?.sseState === 'connected'", 5000);
    await sleep(320); const d2 = delta(counts('demo2'), b2);
    const b3 = counts('demo');
    await setHash('#/space/demo');
    const sp3 = await waitEval("location.hash === '#/space/demo' && document.querySelectorAll('.group-msg').length >= 20", 8000);
    const sse3 = await waitEval("document.querySelector('.group-panel')?.dataset?.sseState === 'connected'", 5000);
    await sleep(320); const d3 = delta(counts('demo'), b3);
add(A, 'B51-V1-3-single-stream', Boolean(sp1 && sp2 && sp3 && sse1 && sse2 && sse3) && st.sseClients.size === 1 && st.maxActive === 1 && !/\bnew\s+EventSource\b/.test(streamSrc), `pages=${[sp1,sp2,sp3].map(Boolean)} sse=${[sse1,sse2,sse3].map(Boolean)}` + ` active=${st.sseClients.size} max=${st.maxActive} staticOwnES=${/\bnew\s+EventSource\b/.test(streamSrc)}`);
    const oneRound = (x) => x.seats === 1 && x.group === 1 && x.dm === 1;
add(A, 'B51-V1-3-status-no-dual-get', oneRound(d1) && oneRound(d2) && oneRound(d3), `demo=${JSON.stringify(d1)} demo2=${JSON.stringify(d2)} demoReturn=${JSON.stringify(d3)}`);
    const readBase = reads();
    const gid = 'f'.repeat(30) + '99';
    const nowIso = new Date().toISOString();
    st.broadcast('group_message', { ns: 'demo', room: 'ops-room', msg: {
      msg_id: gid, seq: 999, ns: 'demo', room: 'ops-room', from: 'zcode-main', from_ns: 'demo',
      body: 'B51-GROUP-LIVE', mentions: [], mention_all: false, ts: nowIso, received_at: nowIso,
    } });
    const grpSeen = await waitEval(`(() => {
      const r=document.querySelector('.group-msg[data-msg-id="${gid}"]');
      return Boolean(r && r.dataset.channel === 'group' && r.textContent.includes('B51-GROUP-LIVE'));
    })()`, 4000);
    await sleep(360);
add(A, 'B51-V1-3-group-message', Boolean(grpSeen) && reads() === readBase, `groupSeen=${Boolean(grpSeen)} readDelta=${reads() - readBase}`);
add(A, 'B51-V1-3-group-raw-room', Boolean(grpSeen) && rawGroupDispatch, `room=ops-room rawDispatch=${rawGroupDispatch}`);
    const mid = 'e'.repeat(30) + '99';
    st.broadcast('message', { ns: 'demo', msg: {
      msg_id: mid, ns: 'demo', via: 'inbox', direction: 'inbox', from: 'zcode-main',
      to: 'human-user', body: 'B51-DM-LIVE', ts: nowIso, received_at: nowIso,
    } });
    const dmSeen = await waitEval(`(() => {
      const r=document.querySelector('.group-msg[data-msg-id="${mid}"]');
      return Boolean(r && r.dataset.channel === 'dm' && r.textContent.includes('B51-DM-LIVE'));
    })()`, 4000);
    add(A, 'B51-V1-3-dm-message', Boolean(dmSeen), `dmSeen=${Boolean(dmSeen)}`);
    const rid = 'a'.repeat(30) + '99';
    st.broadcast('message', { ns: 'demo', msg: {
      msg_id: rid, ns: 'demo', via: 'inbox', direction: 'inbox', from: 'zcode-main',
      to: 'human-user', body: 'ack:' + 'b'.repeat(32), ts: nowIso, received_at: nowIso,
    } });
    await sleep(360);
add(A, 'B51-V1-3-ack-filtered', !(await ev(`Boolean(document.querySelector('.group-msg[data-msg-id="${rid}"]'))`)), 'ack:<hex> 回执不得混入正文流');
    const pendId = fx.dmId(30);
    const hasRow = await ev(`Boolean(document.querySelector('.group-msg[data-msg-id="${pendId}"]'))`);
    st.broadcast('pending', { ns: 'demo', msg_id: pendId, state: 'delivered' });
    const pendSeen = await waitEval(`(() => {
      const r=document.querySelector('.group-msg[data-msg-id="${pendId}"]');
      return Boolean(r && r.textContent.includes('已送达'));
    })()`, 4000);
add(A, 'B51-V1-3-pending', Boolean(hasRow) && Boolean(pendSeen), `row=${Boolean(hasRow)} badge=${Boolean(pendSeen)}`);
    // ══════════ P2-2：批66 R-1A 抢占式预取（旧目标慢/单路失败不阻塞新目标立即预取） ══════════
    const adminPt = await navCenter('管理');
    const dashPt = await navCenter('数据看板');
    const mcpBase = hitsOf('/api/admin/mcp/overview');
    const nsHiddenBase = hitsOf('/api/namespaces', 'include_hidden=1');
    const metBase = hitsOf('/api/metrics');
    await moveTo({ x: 1, y: 1 });
    st.failMcp = true; st.slowNamespacesMs = 900; st.slowNamespacesDone = 0;
    await moveTo(adminPt); await downAt(adminPt);
    const adminStarted = await poll(() => hitsOf('/api/admin/mcp/overview') > mcpBase
      && hitsOf('/api/namespaces', 'include_hidden=1') > nsHiddenBase, 1200);
    await sleep(90);
    await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 });
    await moveTo(dashPt); await downAt(dashPt);
    await sleep(180);
    const metDuring = hitsOf('/api/metrics');
    await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 });
const dashCache = await cachePeek('dashboard:1d:hour');
add(A, 'B51-V1-1-prefetch-single-inflight-on-reject', Boolean(adminStarted) && metDuring > metBase && dashCache !== null, `批66抢占预取：旧目标慢/reject 不阻塞新目标即发 metrics ${metBase}->${metDuring} dashCache=${dashCache !== null}`);
    if (adminStarted) await H.waitFor(async () => st.slowNamespacesDone === 1, 3000, 'slow namespaces done');
    else { st.slowNamespacesMs = 0; await sleep(120); }
    await sleep(120);
    st.failMcp = false;
    if (!opts.skipR3) {
    const innerCase = async (cfg) => {
      await moveTo({ x: 1, y: 1 });
      await resetPrefetch();
      await cacheInvalidate(cfg.cacheKey);
      const basePress = hitsOf(cfg.pressPath);
      const baseBlock = hitsOf(cfg.blockPath);
      cfg.setup();
      const pt = await navCenter(cfg.pressLabel);
      await moveTo({ x: 1, y: 1 }); await downAt(pt);
      const started = await poll(() => hitsOf(cfg.pressPath) > basePress, 1500);
      if (!started) { await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 }); cfg.cleanup(); await resetPrefetch(); add(A, cfg.id, false, `${cfg.id}: started=false（早退）`); return; }
      await sleep(90);
      const blockPt = await navCenter(cfg.blockLabel);
      await moveTo(blockPt); await downAt(blockPt);
      await sleep(90);
      const blockedHits = hitsOf(cfg.blockPath);
      await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 });
      const siblingDone = await poll(() => cfg.done(), 3000);
      await sleep(140);
      cfg.cleanup();
      const cacheAfter = await cachePeek(cfg.cacheKey);
      await resetPrefetch();
      const relPt = await navCenter(cfg.blockLabel);
      await downAt(relPt);
      const released = await poll(() => hitsOf(cfg.blockPath) > blockedHits, 1500);
      await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 });
add(A, cfg.id, Boolean(started) && Boolean(siblingDone) && blockedHits > baseBlock && Boolean(released) && cacheAfter === null, `${cfg.id}（批66抢占式）: started=${Boolean(started)} siblingDone=${Boolean(siblingDone)} 新目标预取即发 blockHits ${baseBlock}->${blockedHits} released=${Boolean(released)} 旧失败缓存未污染=${cacheAfter === null}`);
    };
    await innerCase({
      id: 'B51-R3-overview-inner-allSettled',
      pressLabel: '概览', pressPath: '/api/overview',
      blockLabel: '路由', blockPath: '/api/ns/demo/seats',
      cacheKey: 'overview',
      setup: () => { st.failOverview = true; st.slowNamespacesMs = 900; st.slowNamespacesDone = 0; },
      done: () => st.slowNamespacesDone === 1,
      cleanup: () => { st.failOverview = false; st.slowNamespacesMs = 0; },
    });
    await innerCase({
      id: 'B51-R3-dashboard-inner-allSettled',
      pressLabel: '数据看板', pressPath: '/api/metrics',
      blockLabel: '任务日志', blockPath: '/api/events',
      cacheKey: 'dashboard:1d:hour',
      setup: () => { st.failMetrics = true; st.slowOverviewMs = 900; st.slowOverviewDone = 0; },
      done: () => st.slowOverviewDone === 1,
      cleanup: () => { st.failMetrics = false; st.slowOverviewMs = 0; },
    });
    await innerCase({
      id: 'B51-R3-space-inner-allSettled',
      pressLabel: 'demo2', pressPath: '/api/ns/demo2/group/messages',
      blockLabel: '任务日志', blockPath: '/api/events',
      cacheKey: 'space:messages:demo2',
      setup: () => { st.failGroup = true; st.slowDmMs = 900; st.slowDmDone = 0; },
      done: () => st.slowDmDone === 1,
      cleanup: () => { st.failGroup = false; st.slowDmMs = 0; },
    });
    await moveTo({ x: 1, y: 1 });
    await resetPrefetch();
    st.holdOverview = true; st.overviewHeld = false; st.releaseOverview = null;
    const ovHoldBase = hitsOf('/api/overview');
    const ovHoldPt = await navCenter('概览');
    await downAt(ovHoldPt);
    const holdStarted = await poll(() => st.overviewHeld && hitsOf('/api/overview') > ovHoldBase, 1500);
    await mouse('mouseMoved', 1, 1); await upAt({ x: 1, y: 1 });
    const holdDashPt = await navCenter('数据看板');
    const metHoldBase = hitsOf('/api/metrics');
    await moveTo({ x: 1, y: 1 }); await moveTo(holdDashPt);
    await sleep(30);
    await ev(`(() => { const it=[...document.querySelectorAll('.nav-item')].find((b)=>((b.querySelector('.nav-item__label')||{}).textContent||'')==='数据看板'); it.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, button: 0, ctrlKey: true, pointerType: 'mouse' })); return true; })()`);
    const released = Boolean(st.releaseOverview);
    if (st.releaseOverview) st.releaseOverview();
    await sleep(240);
    await moveTo({ x: 1, y: 1 }); await upAt({ x: 1, y: 1 });
    const metHoldAfter = hitsOf('/api/metrics');
add(A, 'B51-R3-hold-release-hover-pointerdown-cancel', Boolean(holdStarted) && released && metHoldAfter === metHoldBase, `hold=${Boolean(holdStarted)} released=${released} metrics ${metHoldBase}->${metHoldAfter}`);
    st.holdOverview = false; st.releaseOverview = null; st.overviewHeld = false; st.slowOverviewMs = 0;
    }
    // ══════════ V-1-4：401 未鉴权态 hover/pointerdown 零预取 ══════════
    st.fail401 = true;
    await cdp.send('Page.navigate', { url: 'about:blank' });
    await sleep(140);
    await cdp.send('Page.navigate', { url: `${base}#/overview` });
    const modalSeen = await waitEval("Boolean(document.querySelector('#modal-root .modal__close'))", 8000);
    await sleep(450);
    await ev("(() => { const b=document.querySelector('#modal-root .modal__close'); if (b) b.click(); return true; })()");
    await sleep(220);
    const hits401 = st.hits.length;
    const p401 = await navCenter('数据看板');
    await mouse('mouseMoved', 1, 1);
    if (p401) {
      await moveTo(p401);
      await sleep(260);
      await downAt(p401);
      await sleep(180);
      await mouse('mouseMoved', 1, 1);
      await upAt({ x: 1, y: 1 });
      await sleep(220);
    }
    const after401 = st.hits.length;
add(A, 'B51-V1-4-no-prefetch-401', Boolean(modalSeen) && Boolean(p401) && after401 === hits401 && !(await ev("Boolean(document.querySelector('#modal-root .modal'))")), `modal=${Boolean(modalSeen)} pt=${Boolean(p401)} apiHits ${hits401}->${after401}`);
    st.fail401 = false;
  } catch (err) {
    add(A, 'B51-ENV', false, `探针异常：${err && err.message ? err.message : err}`);
  }
}
async function runOnce(pool, serveRoot, A, opts = {}) {
  const fx = makeFixture(); const st = fx.st; let started = null;
  try {
    started = await H.startServer(serveRoot, { handle: fx.handle });
    const base = `http://127.0.0.1:${started.port}/index.html`;
    await pool.runLeg(`${base}#/settings`, { width: 1280, height: 800, mobile: false }, async (cdp) => {
      await runScenario(cdp, base, fx, st, A, serveRoot, opts);
    });
  } finally { if (started) { try { started.close(); } catch { /* ignore */ } } }
}
function dropPrep(prep) {
  if (!prep || !prep.tempRoot) return;
  try { fs.rmSync(prep.tempRoot, { recursive: true, force: true }); } catch { /* ignore */ }
  prep.tempRoot = null;
}
async function main() {
  const args = parseArgs(process.argv.slice(2));
  const result = { probe: PROBE, mode: args.mode, mutation: args.mutate, ok: false, exit: 1,
    tree: null, assertions: [], mutationRed: false, redIds: [], expectedRed: null };
  const preps = [];
  const finish = (code, error) => {
    result.exit = code; result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (args.error) result.error = args.error;
    for (const prep of preps) dropPrep(prep);
    process.stdout.write(`__B51_NAV_RESULT__=${JSON.stringify(result)}
`); process.exit(code);
  };
  if (args.help) { process.stdout.write(`用法: node b51_webui_nav_speed_probe.cjs --post [tree] | --batch [tree] | --mutate ${MUTATIONS.join('|')} [tree]
`); process.exit(0); }
  if (args.error) return finish(3, args.error);
  const tree = H.resolveTree(args.dir || undefined); if (!tree) return finish(3, `被测树无效：${args.dir || ''}`); result.tree = tree;
  const browser = H.findBrowser(); if (!browser) return finish(3, '浏览器不可用：未找到 Edge/Chrome');
  if (typeof WebSocket !== 'function') return finish(3, `Node ${process.version} 无全局 WebSocket`);
  const A = result.assertions;
  const variants = args.mode === 'mutate' ? [args.mutate] : (args.mode === 'batch' ? MUTATIONS : []);
  for (const variant of variants) {
    const prep = prepareMutation(tree, variant); if (!prep.ok) return finish(1, prep.error);
    prep.variant = variant; preps.push(prep);
  }
  let pool = null, code = 0, error = null;
  try {
    pool = await openBrowserPool(browser);
    if (args.mode === 'batch') {
      const legs = {}, postA = [];
      await runOnce(pool, H.layoutOf(tree).webui, postA);
      const failed = postA.filter((a) => !a.ok);
      legs.post = { assertions: postA, ok: failed.length === 0, exit: failed.length ? 1 : 0 };
      result.assertions = postA;
      for (const prep of preps) {
        const ma = [];
        try { await runOnce(pool, prep.serveRoot, ma, { skipR3: true }); } finally { dropPrep(prep); }
        const redIds = ma.filter((a) => !a.ok).map((a) => a.id), expected = EXPECTED_RED[prep.variant];
        const mutationRed = redIds.includes(expected);
        legs[prep.variant] = { mutation: prep.variant, assertions: ma, expectedRed: expected, redIds, mutationRed, ok: mutationRed, exit: 1 };
      }
      result.legs = legs;
      result.ok = legs.post.ok && MUTATIONS.every((v) => legs[v].mutationRed);
      code = result.ok ? 0 : 1;
      process.stderr.write(`[b51-nav] batch post=${postA.length} mutations=${MUTATIONS.map((v) => `${v}:${legs[v].mutationRed}`).join(',')}
`);
    } else {
      const serveRoot = args.mode === 'mutate' ? preps[0].serveRoot : H.layoutOf(tree).webui;
      try { await runOnce(pool, serveRoot, A, { skipR3: args.mode === 'mutate' }); } finally { if (preps[0]) dropPrep(preps[0]); }
      if (args.mode === 'mutate') {
        result.expectedRed = EXPECTED_RED[args.mutate];
        result.redIds = A.filter((a) => !a.ok).map((a) => a.id);
        result.mutationRed = result.redIds.includes(result.expectedRed);
        process.stderr.write(`[b51-nav] mutate=${args.mutate} assertions=${A.length} red=${result.mutationRed} redIds=${result.redIds.join(',') || 'none'}
`);
        code = 1;
      } else {
        const failed = A.filter((a) => !a.ok);
        process.stderr.write(`[b51-nav] post assertions=${A.length} failed=${failed.map((a) => a.id).join(',') || 'none'}
`);
        code = failed.length ? 1 : 0;
      }
    }
  } catch (err) { code = err && err.env ? 3 : 1; error = `${err && err.env ? '环境不可用' : '探针执行错误'}：${err && err.message ? err.message : err}`; }
  finally { if (pool) await pool.close(); }
  finish(code, error);
}
main().catch((err) => {
  process.stdout.write(`__B51_NAV_RESULT__=${JSON.stringify({ probe: PROBE, ok: false, exit: 1, assertions: [], error: String(err && err.stack ? err.stack : err) })}
`);
  process.exit(1);
});

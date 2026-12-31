#!/usr/bin/env node
/**
 * b43 T2：WebUI 全站纯内存 SWR 秒切缓存 CDP 探针（V-2-1..V-2-3）。
 *
 * 覆盖：5 页（概览/路由/任务日志/数据看板/管理含 MCP 卡）800ms 延迟桩下切回
 * ≤150ms 秒绘且不闪「加载中…」+ 后台静默更新上屏；Space 可选腿（自动探测
 * space.js/space_stream.js 已接 swrCache 时并入，或 --with-space 强制）；
 * Web Storage 零业务键；精准失效（markRead 不清 space:messages、send/MCP/
 * 空间增删/删卡/auth/401/adminLogout）；generation 丢弃慢回包；快照拷贝隔离；
 * SSE 不污染缓存；LRU 上限。
 *
 * 变异：--mutate no-cache（peek 恒 null ⇒ 秒切必红）；
 *       --mutate stale-writeback（绕过 generation 守卫 ⇒ 旧包回写必红）。
 * 用法：node b43_webui_swr_probe.cjs --post [--with-space] [--out dir] [tree]
 *       node b43_webui_swr_probe.cjs --mutate no-cache|stale-writeback [tree]
 * 末行：__B43_SWR_RESULT__={json}；exit 0=全绿 / 1=断言红或变异档 / 3=环境不可用。
 */
'use strict';
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const H = require('./b28_cdp_harness.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');
const b53Star = require('./b53_routes_star_helper.cjs');
const PROBE = 'b43_webui_swr_probe';
const MUTATIONS = ['no-cache', 'stale-writeback'];
const EXPECTED_RED = {
  'no-cache': 'B43-SWR-instant-overview',
  'stale-writeback': 'B43-SWR-generation-discard',
};
const ALLOWED_STORAGE = new Set([
  'webui.theme', 'webui.seats.open', 'webui.pins',
  'webui.space.collapsed', 'webui.space.expanded',
]);
const MARKERS = [
  'OV-OLD', 'OV-NEW', 'swr-seat-old', 'swr-seat-new', 'SWR-TL-OLD', 'SWR-TL-NEW',
  'swr-dash-old', 'swr-dash-new', 'swr-dash-v3', 'swr-space-old', 'swr-space-new',
  'mcp-old', 'mcp-new', 'SP-OLD', 'SP-NEW', 'SSE-LIVE-MARK',
];
function sleep(ms) { return H.sleep(ms); }
function add(list, id, ok, detail) {
  list.push({ id, ok: Boolean(ok), detail: String(detail) });
}
function parseArgs(argv) {
  const out = { mode: 'post', mutate: null, dir: null, withSpace: false, help: false, error: null };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--help' || a === '-h') { out.help = true; continue; }
    if (a === '--post') { out.mode = 'post'; continue; }
    if (a === '--batch') { out.mode = 'batch'; continue; }
    if (a === '--with-space') { out.withSpace = true; continue; }
    if (a === '--mutate') {
      out.mode = 'mutate'; out.mutate = argv[i + 1] || null; i += 1;
      if (!MUTATIONS.includes(out.mutate)) {
        out.error = `--mutate 只支持 ${MUTATIONS.join('|')}（收到 ${out.mutate}）`;
      }
      continue;
    }
    if (a.startsWith('-')) { out.error = `未知参数：${a}`; continue; }
    if (out.dir) { out.error = `多余参数：${a}`; continue; }
    out.dir = a;
  }
  return out;
}
function sendJson(res, status, obj) {
  if (res.writableEnded) return;
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(obj));
}
function readBody(req) {
  return new Promise((resolve) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      try { resolve(raw ? JSON.parse(raw) : {}); } catch { resolve({}); }
    });
  });
}
function makeFixture() {
  const st = {
    version: 1, delayMs: 0, fail401: false, readMarked: 1, calls: [],
    metricsGetDone: 0, mcpGetDone: 0, mcpOverride: null,
  };
  const v = () => (st.version === 1 ? 'old' : (st.version === 2 ? 'new' : 'v3'));
  const isV2 = () => st.version >= 2;
  const reply = (res, status, obj, useDelay) => {
    if (useDelay && st.delayMs > 0) setTimeout(() => sendJson(res, status, obj), st.delayMs);
    else sendJson(res, status, obj);
  };
  const overview = () => ({
    ok: true,
    health: { mqtt: 'connected', last_update: new Date().toISOString() },
    namespaces: 1,
    seats: { online: 1, total: 1 },
    pending: 41,
    unread: 0,
    messages_24h: 0,
    events: [{
      id: 1, kind: 'reconcile', ns: 'demo', at: new Date().toISOString(),
      detail: { summary: isV2() ? 'OV-NEW' : 'OV-OLD' },
    }],
  });
  const namespaces = (includeHidden) => ({
    namespaces: [
      { ns: `swr-space-${v()}`, seats_online: 1, seats_total: 1, unread: 0, is_public: false },
      { ns: 'demo', seats_online: 1, seats_total: 1, unread: 0, is_public: false },
    ],
    ...(includeHidden ? { hidden: ['hidden-demo'] } : {}),
  });
  const seats = (ns) => ({
    seats: [
      { id: `swr-seat-${v()}`, ns, kind: 'ai', worktree: 'wt', online: true,
        liveness: 'fresh', heartbeat_age_s: 5 },
      { id: 'zcode-main', ns, kind: 'ai', worktree: 'wt-main', online: true,
        liveness: 'fresh', heartbeat_age_s: 5 },
    ],
    archived: [],
  });
  const events = () => ({
    events: [
      { id: 1001, at: new Date().toISOString(), kind: 'reconcile', ns: 'demo',
        detail: { summary: isV2() ? 'SWR-TL-NEW' : 'SWR-TL-OLD' } },
      { id: 1000, at: new Date().toISOString(), kind: 'admin', ns: 'demo',
        detail: { action: 'login', remote: 'mock', result: 'ok' } },
    ],
    total: 2, has_more: false, anchor_used: 1001,
  });
  const metrics = (url) => {
    const win = url.searchParams.get('window') || '1d';
    const gran = url.searchParams.get('granularity') || 'hour';
    const ns = `swr-dash-${v()}`;
    const n = st.version === 1 ? 4 : 8;
    return {
      window: win, window_echo: win, granularity: gran,
      buckets: [{ t: '2026-12-16T00:00:00Z', messages: n }],
      buckets_by_ns: [{ t: '2026-12-16T00:00:00Z', ns, messages: n }],
      by_ns: { [ns]: n }, by_seat: { [`${ns}/zcode-main`]: n }, online_rate: { [ns]: 1 },
    };
  };
  const mcp = () => ({
    ok: true, auth: { enabled: false, source: 'none' }, tokens_corrupt: false,
    pending: { cap: 16, ttl_s: 900, items: [] },
    tokens: [{ machine: st.mcpOverride || `mcp-${v()}`, token_id: 'aaaaaaaa', created_at: '2026-12-16T00:00:00Z' }],
  });
  const groupMessages = () => {
    const list = [];
    const marker = isV2() ? 'SP-NEW' : 'SP-OLD';
    for (let i = 1; i <= 50; i += 1) {
      const ts = new Date(Date.now() - (60 - i) * 1000).toISOString();
      list.push({
        msg_id: String(i).padStart(32, '0'), seq: i, ns: 'demo', room: 'default',
        from: i % 2 ? 'zcode-main' : 'zcode-task', from_ns: 'demo',
        body: i === 50 ? `marker ${marker}` : `msg ${i}`, ts, received_at: ts,
      });
    }
    return { messages: list, has_more: false, next_before: null };
  };
  const handle = (req, res, p, url) => {
    if (!p.startsWith('/api/')) return false;
    if (p === '/api/events/stream') return false; // 交给 harness 内置 SSE
    st.calls.push({ method: req.method, path: p, at: Date.now() });
    if (st.fail401 && p === '/api/health') {
      sendJson(res, 401, { error: 'unauthorized' });
      return true;
    }
    const isGet = req.method === 'GET';
    if (isGet && p === '/api/overview') { reply(res, 200, overview(), true); return true; }
    if (isGet && p === '/api/namespaces') {
      const inc = (url.searchParams.get('include_hidden') || '0').toLowerCase();
      reply(res, 200, namespaces(inc === '1' || inc === 'true'), true);
      return true;
    }
    if (isGet && p === '/api/health') {
      reply(res, 200, { ok: true, mqtt: 'connected', broker: 'mock', last_update: new Date().toISOString(),
        auth: { enabled: false, source: 'none' } }, true);
      return true;
    }
    if (isGet && /^\/api\/ns\/[^/]+\/seats$/.test(p)) {
      reply(res, 200, seats(decodeURIComponent(p.split('/')[3])), true);
      return true;
    }
    if (isGet && /^\/api\/ns\/[^/]+\/messages$/.test(p)) {
      reply(res, 200, { messages: [], has_more: false, next_before: null }, true);
      return true;
    }
    if (isGet && /^\/api\/ns\/[^/]+\/group\/messages$/.test(p)) {
      reply(res, 200, groupMessages(), true);
      return true;
    }
    if (isGet && p === '/api/events') { reply(res, 200, events(), true); return true; }
    if (isGet && p === '/api/metrics') {
      const body = metrics(url);
      const done = () => { st.metricsGetDone += 1; sendJson(res, 200, body); };
      if (st.delayMs > 0) setTimeout(done, st.delayMs); else done();
      return true;
    }
    if (isGet && p === '/api/admin/mcp/overview') {
      const body = mcp();
      const done = () => { st.mcpGetDone += 1; sendJson(res, 200, body); };
      if (st.delayMs > 0) setTimeout(done, st.delayMs); else done();
      return true;
    }
    if (req.method === 'POST' && p === '/api/ns/demo/read') {
      readBody(req).then(() => sendJson(res, 200, { marked: st.readMarked }));
      return true;
    }
    if (req.method === 'POST' && p === '/api/send') {
      readBody(req).then(() => sendJson(res, 200, { ok: true, msg_id: '0'.repeat(32) }));
      return true;
    }
    if (req.method === 'POST' && p === '/api/group/send') {
      readBody(req).then(() => sendJson(res, 200, { ok: true, msg_id: '0'.repeat(32) }));
      return true;
    }
    if (req.method === 'POST' && p === '/api/spaces') {
      readBody(req).then((b) => sendJson(res, 201, { ok: true, name: b.name || 'demo2' }));
      return true;
    }
    if (req.method === 'DELETE' && p.startsWith('/api/spaces/')) {
      readBody(req).then(() => sendJson(res, 200, { ok: true }));
      return true;
    }
    if (req.method === 'DELETE' && p.startsWith('/api/cards/')) {
      readBody(req).then(() => sendJson(res, 200, { ok: true }));
      return true;
    }
    if (req.method === 'POST' && p === '/api/admin/logout') {
      readBody(req).then(() => sendJson(res, 200, { ok: true }));
      return true;
    }
    if (req.method === 'POST' && p === '/api/admin/login') {
      readBody(req).then(() => sendJson(res, 200, { ok: true }));
      return true;
    }
    if (req.method === 'POST' && p === '/api/admin/rotate') {
      readBody(req).then(() => sendJson(res, 200, { ok: true }));
      return true;
    }
    if (req.method === 'POST' && p === '/api/admin/auth-mode') {
      readBody(req).then(() => sendJson(res, 200, { ok: true }));
      return true;
    }
    if (req.method === 'POST' && p.startsWith('/api/admin/mcp/')) {
      readBody(req).then(() => {
        st.mcpOverride = 'mcp-write';
        sendJson(res, 200, { ok: true, ...mcp() });
      });
      return true;
    }
    if (req.method === 'DELETE' && p.startsWith('/api/admin/mcp/')) {
      readBody(req).then(() => {
        st.mcpOverride = 'mcp-write';
        sendJson(res, 200, { ok: true, ...mcp() });
      });
      return true;
    }
    sendJson(res, 404, { error: 'not-found' });
    return true;
  };
  return { st, handle };
}
function hasSpaceSwr(serveRoot) {
  try {
    for (const f of ['space.js', 'space_stream.js']) {
      const text = fs.readFileSync(path.join(serveRoot, 'js', 'pages', f), 'utf8');
      if (/swrCache|CACHE_KEYS|spaceMessages|spaceSeats/.test(text)) return true;
    }
  } catch { /* ignore */ }
  return false;
}
function prepareMutation(tree, variant) {
  const src = H.layoutOf(tree).webui;
  const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), `b43-swr-mut-${variant}-`));
  const dst = path.join(tempRoot, 'webui');
  const fail = (msg) => {
    try { fs.rmSync(tempRoot, { recursive: true, force: true }); } catch { /* ignore */ }
    return { ok: false, error: msg };
  };
  try {
    fs.cpSync(src, dst, { recursive: true });
    const p = path.join(dst, 'js', 'cache.js');
    const before = fs.readFileSync(p, 'utf8');
    if (variant === 'no-cache') {
      const anchor = 'function peek(key) {';
      if (!before.includes(anchor)) return fail('no-cache 变异前置失败：未找到 peek');
      fs.writeFileSync(p, before.replace(anchor, `${anchor}\n    return null;`), 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    const anchor = 'if (!token || token.epoch !== globalEpoch) return false;\n'
      + '    const k = String(token.key);\n'
      + '    if (gens.get(k) !== token.gen) return false;';
    if (!before.includes(anchor)) {
      return fail('stale-writeback 变异前置失败：未找到 generation 守卫');
    }
    fs.writeFileSync(p, before.replace(anchor, 'const k = String(token.key);'), 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    return fail(`变异副本准备失败：${err.message || err}`);
  }
}
const SWR_PRELUDE = `
  const { swrCache, CACHE_KEYS, createSwrCache } = await import('./js/cache.js');
  const { api } = await import('./js/api.js');`;
async function runPost(pool, serveRoot, withSpace, assertions, opts = {}) {
  const fx = makeFixture();
  const started = await H.startServer(serveRoot, { handle: fx.handle });
  const st = fx.st;
  try {
    const base = `http://127.0.0.1:${started.port}/index.html`;
    await pool.runLeg(`${base}#/overview`, { width: 1280, height: 800, mobile: false }, async (cdp) => {
    const ctx = H.makeCtx(cdp);
    const ev = ctx.evalJs;
    const evalAsync = (body) => ev(`(async () => {${SWR_PRELUDE}\n${body}\n})()`);
    const hashText = () => ev("document.querySelector('#page')?.textContent || ''");
    const setHash = async (hash) => {
      await ev(`(() => { location.hash = ${JSON.stringify(hash)}; return true; })()`);
      await sleep(120);
    };
    const waitText = async (needles, timeout, label) => H.waitFor(async () => {
      const t = await hashText();
      return needles.every((m) => t.includes(m)) ? t : null;
    }, timeout, label);
    const measureSwitch = (hash, needles) => ev(`(async () => {
      const needles = ${JSON.stringify(needles)};
      const t0 = performance.now();
      let loadingSeen = false;
      const loadingVisible = () => {
        for (const n of document.querySelectorAll('#page *')) {
          if (n.children.length === 0 && (n.textContent || '').trim() === '加载中…') {
            const cs = getComputedStyle(n);
            if (!n.hidden && cs.display !== 'none' && cs.visibility !== 'hidden') return true;
          }
        }
        return false;
      };
      const hasAll = () => {
        const t = document.querySelector('#page')?.textContent || '';
        return needles.every((m) => t.includes(m));
      };
      location.hash = ${JSON.stringify(hash)};
      const deadline = t0 + 1500;
      await new Promise((resolve) => {
        const tick = () => {
          if (loadingVisible()) loadingSeen = true;
          if (hasAll() || performance.now() > deadline) { resolve(); return; }
          requestAnimationFrame(tick);
        };
        tick();
      });
      return {
        ms: Math.round((performance.now() - t0) * 100) / 100,
        found: hasAll(), loadingSeen,
      };
    })()`);
    const pages = [
      { name: 'overview', hash: '#/overview', old: ['OV-OLD'], neu: ['OV-NEW'] },
      { name: 'routes', hash: '#/routes/demo', old: ['swr-seat-old'], neu: ['swr-seat-new'] },
      { name: 'tasklog', hash: '#/logs', old: ['SWR-TL-OLD'], neu: ['SWR-TL-NEW'] },
      { name: 'dashboard', hash: '#/dashboard', old: ['swr-dash-old'], neu: ['swr-dash-new'] },
      { name: 'manage', hash: '#/manage', old: ['swr-space-old', 'mcp-old'], neu: ['swr-space-new', 'mcp-new'] },
    ];
    if (withSpace) {
      pages.push({ name: 'space', hash: '#/space/demo', old: ['SP-OLD'], neu: ['SP-NEW'] });
    }
    for (const pg of pages) {
      st.version = 1;
      st.delayMs = 0;
      if (pg.name === 'overview') {
        await waitText(pg.old, 8000, `${pg.name} 首访`);
      } else {
        await setHash(pg.hash);
        await waitText(pg.old, 8000, `${pg.name} 首访`);
      }
      st.version = 2;
      st.delayMs = 800;
      await setHash('#/settings');
      const m = await measureSwitch(pg.hash, pg.old);
      add(assertions, `B43-SWR-instant-${pg.name}`,
        m.found && m.ms <= 150 && !m.loadingSeen,
        `切回 ${pg.name}：ms=${m.ms} found=${m.found} loadingSeen=${m.loadingSeen}（≤150ms 且无加载闪屏）`);
      let revalOk = true;
      try {
        await waitText(pg.neu, 4000, `${pg.name} 后台补齐`);
      } catch { revalOk = false; }
      add(assertions, `B43-SWR-revalidate-${pg.name}`, revalOk,
        `后台静默补齐上屏 ${pg.neu.join('+')}：${revalOk}`);
    }
    st.delayMs = 0;
    // ── Web Storage 零业务键（白名单 UI 偏好键） ──
    const storage = await ev(`(() => {
      const keys = [...Object.keys(localStorage), ...Object.keys(sessionStorage)];
      const values = [...Object.values(localStorage), ...Object.values(sessionStorage)].join('\\n');
      return { keys, values };
    })()`);
    const allowedPrefix = 'webui.space.';
    const badKeys = storage.keys.filter((k) => !ALLOWED_STORAGE.has(k) && !k.startsWith(allowedPrefix));
    const leaked = MARKERS.filter((m) => storage.values.includes(m));
    add(assertions, 'B43-SWR-storage-clean', badKeys.length === 0 && leaked.length === 0,
      `keys=${JSON.stringify(storage.keys)} bad=${JSON.stringify(badKeys)} leaked=${JSON.stringify(leaked)}`);
    // ── 精准失效表 ──
    const seed = (entries) => evalAsync(`
      swrCache.clear();
      for (const [k, v] of ${JSON.stringify(entries)}) swrCache.commit(swrCache.begin(k), v);
      return swrCache.stats();`);
    const peekKeys = (keys) => evalAsync(`
      return Object.fromEntries(${JSON.stringify(keys)}.map((k) => [k, swrCache.peek(k)]));`);
    const keysSet = [
      'overview', 'namespaces', 'namespaces:hidden', 'space:messages:demo',
      'space:seats:demo', 'routes:demo', 'dashboard:1d:hour', 'tasklog:page=1',
      'manage:health', 'manage:mcp',
    ];
    st.readMarked = 1;
    await seed([['overview', { m: 1 }], ['namespaces', { m: 1 }], ['space:messages:demo', { m: 1 }]]);
    await evalAsync("return await api.markRead('demo');");
    let p = await peekKeys(['overview', 'namespaces', 'space:messages:demo']);
    add(assertions, 'B43-SWR-markread-keep-space',
      p.overview === null && p.namespaces === null && p['space:messages:demo']?.m === 1,
      `overview=${p.overview} namespaces=${p.namespaces} space=${JSON.stringify(p['space:messages:demo'])}`);
    st.readMarked = 0;
    await seed([['overview', { m: 1 }], ['namespaces', { m: 1 }], ['space:messages:demo', { m: 1 }]]);
    await evalAsync("return await api.markRead('demo');");
    p = await peekKeys(['overview', 'namespaces', 'space:messages:demo']);
    add(assertions, 'B43-SWR-markread-zero-noop',
      p.overview?.m === 1 && p.namespaces?.m === 1 && p['space:messages:demo']?.m === 1,
      `marked=0 不清缓存：${JSON.stringify(p)}`);
    await seed(keysSet.map((k) => [k, { m: k }]));
    await evalAsync("return await api.sendMessage({ ns: 'demo', to: 'x', body: 'hi' });");
    p = await peekKeys(['space:messages:demo', 'overview', 'dashboard:1d:hour', 'tasklog:page=1', 'manage:mcp']);
    add(assertions, 'B43-SWR-send-invalidate',
      p['space:messages:demo'] === null && p.overview === null
      && p['dashboard:1d:hour'] === null && p['tasklog:page=1'] === null && p['manage:mcp'] !== null,
      `sendMessage 后：${JSON.stringify(Object.keys(p).map((k) => [k, p[k] === null]))}`);
    await seed(keysSet.map((k) => [k, { m: k }]));
    await evalAsync("return await api.sendGroupMessage({ ns: 'demo', body: 'hi' });");
    p = await peekKeys(['space:messages:demo', 'overview', 'dashboard:1d:hour', 'tasklog:page=1', 'manage:mcp']);
    add(assertions, 'B43-SWR-group-send-invalidate',
      p['space:messages:demo'] === null && p.overview === null
      && p['dashboard:1d:hour'] === null && p['tasklog:page=1'] === null && p['manage:mcp'] !== null,
      `sendGroupMessage 后：${JSON.stringify(Object.keys(p).map((k) => [k, p[k] === null]))}`);
    const keysSpace2 = [...keysSet, 'space:messages:demo2', 'space:seats:demo2'];
    await seed(keysSpace2.map((k) => [k, { m: k }]));
    await evalAsync("return await api.createSpace('demo2');");
    p = await peekKeys(keysSpace2);
    add(assertions, 'B43-SWR-space-create-invalidate',
      p.namespaces === null && p['namespaces:hidden'] === null && p.overview === null
      && p['manage:health'] === null && p['manage:mcp'] === null && p['routes:demo'] === null
      && p['space:messages:demo2'] === null && p['space:seats:demo2'] === null
      && p['space:messages:demo'] !== null && p['space:seats:demo'] !== null,
      `createSpace 后：${JSON.stringify(Object.keys(p).map((k) => [k, p[k] === null]))}`);
    await seed(keysSet.map((k) => [k, { m: k }]));
    await evalAsync("return await api.deleteSpace('demo');");
    p = await peekKeys(keysSet);
    add(assertions, 'B43-SWR-space-delete-invalidate',
      p.namespaces === null && p['namespaces:hidden'] === null && p.overview === null
      && p['manage:health'] === null && p['manage:mcp'] === null && p['routes:demo'] === null
      && p['space:messages:demo'] === null && p['space:seats:demo'] === null,
      `deleteSpace 后：${JSON.stringify(Object.keys(p).map((k) => [k, p[k] === null]))}`);
    await seed(keysSet.map((k) => [k, { m: k }]));
    await evalAsync("return await api.deleteCard('demo', 'seat1');");
    p = await peekKeys(['space:seats:demo', 'routes:demo', 'overview', 'manage:mcp']);
    add(assertions, 'B43-SWR-card-invalidate',
      p['space:seats:demo'] === null && p['routes:demo'] === null && p.overview === null
      && p['manage:mcp'] !== null,
      `deleteCard 后：${JSON.stringify(Object.keys(p).map((k) => [k, p[k] === null]))}`);
    const mcpRes = await evalAsync(`
      const calls = [
        ['approve', () => api.approveMcpPending('p1')],
        ['reject', () => api.rejectMcpPending('p1')],
        ['issue', () => api.issueMcpToken('m1')],
        ['rotate', () => api.rotateMcpToken('m1')],
        ['rename', () => api.renameMcpMachine('m1', 'm2')],
        ['revoke', () => api.revokeMcpToken('m1')],
      ];
      const out = [];
      for (const [name, fn] of calls) {
        swrCache.clear();
        swrCache.commit(swrCache.begin('manage:mcp'), { m: 1 });
        swrCache.commit(swrCache.begin('overview'), { m: 1 });
        await fn();
        out.push({ name, mcp: swrCache.peek('manage:mcp'), ov: swrCache.peek('overview') });
      }
      return out;`);
    add(assertions, 'B43-SWR-mcp-invalidate',
      mcpRes.every((r) => r.mcp === null && r.ov !== null),
      `6 写方法：${JSON.stringify(mcpRes.map((r) => [r.name, r.mcp === null, r.ov !== null]))}`);
    const authRes = await evalAsync(`
      const calls = [
        ['login', () => api.adminLogin('tok')],
        ['logout', () => api.adminLogout()],
        ['rotate', () => api.adminRotate()],
        ['enableAuth', () => api.enableAuth('password-123456')],
        ['disableAuth', () => api.disableAuth()],
        ['resetAuthMode', () => api.resetAuthMode()],
      ];
      const out = [];
      for (const [name, fn] of calls) {
        swrCache.clear();
        swrCache.commit(swrCache.begin('manage:mcp'), { m: 1 });
        swrCache.commit(swrCache.begin('space:messages:demo'), { m: 1 });
        await fn();
        out.push({ name, size: swrCache.stats().size });
      }
      return out;`);
    add(assertions, 'B43-SWR-auth-clear',
      authRes.every((r) => r.size === 0),
      `6 auth 方法全清：${JSON.stringify(authRes.map((r) => [r.name, r.size]))}`);
    const logoutSize = await evalAsync(`
      swrCache.clear();
      swrCache.commit(swrCache.begin('overview'), { m: 1 });
      swrCache.commit(swrCache.begin('manage:mcp'), { m: 1 });
      await api.adminLogout();
      return swrCache.stats().size;`);
    add(assertions, 'B43-SWR-admin-logout-clear', logoutSize === 0, `adminLogout 后 size=${logoutSize}`);
    // ── 401：广播前全量 clear ──
    await evalAsync(`
      window.__unauthSize = -1;
      window.addEventListener('mqtt-admin-unauthorized', () => {
        window.__unauthSize = swrCache.stats().size;
      }, { once: true });
      swrCache.clear();
      swrCache.commit(swrCache.begin('overview'), { m: 1 });
      swrCache.commit(swrCache.begin('manage:mcp'), { m: 1 });
      return true;`);
    st.fail401 = true;
    const unauth = await evalAsync(`
      let status = 0;
      try { await api.getHealth(); } catch (e) { status = e.status; }
      return { status, size: swrCache.stats().size, eventSize: window.__unauthSize };`);
    st.fail401 = false;
    add(assertions, 'B43-SWR-401-clear',
      unauth.status === 401 && unauth.size === 0 && unauth.eventSize === 0,
      `401 后 ${JSON.stringify(unauth)}（size=0 且广播时已清）`);
    if (await ev("Boolean(document.querySelector('#modal-root .modal__close'))")) {
      await ev("(() => { const b = document.querySelector('#modal-root .modal__close'); if (b) b.click(); return true; })()");
      await sleep(150);
    }
    // ── generation：直接 + 页面级慢回包防回写 ──
    const gen = await evalAsync(`
      swrCache.clear();
      const t1 = swrCache.begin('probe:gen');
      swrCache.invalidate('probe:gen');
      const ok1 = swrCache.commit(t1, { marker: 'stale' });
      const peek1 = swrCache.peek('probe:gen');
      const t2 = swrCache.begin('probe:gen2');
      swrCache.clear();
      const ok2 = swrCache.commit(t2, { marker: 'stale2' });
      const peek2 = swrCache.peek('probe:gen2');
      return { ok1, peek1, ok2, peek2 };`);
    add(assertions, 'B43-SWR-generation-discard',
      gen.ok1 === false && gen.peek1 === null && gen.ok2 === false && gen.peek2 === null,
      `direct=${JSON.stringify(gen)}`);
    st.version = 2;
    st.delayMs = 0;
    await setHash('#/dashboard');
    await waitText(['swr-dash-new'], 6000, 'stale-writeback 预备 dashboard');
    await sleep(150);
    st.version = 3;
    st.delayMs = 800;
    const metricsDone0 = st.metricsGetDone;
    await setHash('#/settings');
    await measureSwitch('#/dashboard', ['swr-dash-new']);
    await sleep(100);
    await evalAsync("return await api.sendMessage({ ns: 'demo', to: 'x', body: 'invalidate-dashboard' });");
    let slowReturned = true;
    try {
      await H.waitFor(() => st.metricsGetDone > metricsDone0, 4000, '慢 metrics 回包');
    } catch { slowReturned = false; }
    await sleep(250);
    const afterSlowText = await hashText();
    const stalePeek = await evalAsync("return swrCache.peek('dashboard:1d:hour');");
    add(assertions, 'B43-SWR-stale-writeback',
      slowReturned && !afterSlowText.includes('swr-dash-v3') && stalePeek === null,
      `慢回包${slowReturned ? '已' : '未'}返回：DOM含旧包=${afterSlowText.includes('swr-dash-v3')} peek=${JSON.stringify(stalePeek)}`);
    st.delayMs = 0;
    await setHash('#/settings');
    await setHash('#/dashboard');
    let freshSeen = true;
    try { await waitText(['swr-dash-v3'], 6000, 'fresh load v3'); } catch { freshSeen = false; }
    await sleep(100);
    const freshPeek = await evalAsync("return swrCache.peek('dashboard:1d:hour');");
    add(assertions, 'B43-SWR-stale-fresh-load',
      freshSeen && Boolean(freshPeek) && JSON.stringify(freshPeek).includes('swr-dash-v3'),
      `freshSeen=${freshSeen} peek=${JSON.stringify(freshPeek)}`);
    // ── P2-1：MCP 写操作期间在途慢 GET 不覆盖写后新 snapshot ──
    st.mcpOverride = null;
    st.version = 2;
    st.delayMs = 0;
    await setHash('#/manage');
    await waitText(['mcp-new'], 6000, 'MCP 预备 manage');
    await sleep(150);
    st.version = 3;
    st.delayMs = 800;
    const mcpDone0 = st.mcpGetDone;
    await setHash('#/settings');
    await measureSwitch('#/manage', ['mcp-new']);
    await sleep(100);
    await ev("(() => { const b = document.querySelector('#mcp-enroll .manage-mcp__row[data-machine] [data-action=\"mcp-revoke\"]'); if (!b) throw new Error('missing mcp-revoke'); b.click(); return true; })()");
    await sleep(150);
    await ev("(() => { const b = document.querySelector('#modal-root .modal__foot .btn--primary'); if (!b) throw new Error('missing confirm'); b.click(); return true; })()");
    let mcpWriteSeen = true;
    try { await waitText(['mcp-write'], 4000, 'MCP 写后 snapshot'); } catch { mcpWriteSeen = false; }
    let mcpSlowReturned = true;
    try {
      await H.waitFor(() => st.mcpGetDone > mcpDone0, 4000, 'MCP 慢 GET 回包');
    } catch { mcpSlowReturned = false; }
    await sleep(250);
    const mcpAfterText = await hashText();
    const mcpPeek = await evalAsync("return swrCache.peek('manage:mcp');");
    add(assertions, 'B43-SWR-mcp-inflight-write',
      mcpWriteSeen && mcpSlowReturned && mcpAfterText.includes('mcp-write')
      && !mcpAfterText.includes('mcp-v3') && mcpPeek === null,
      `write=${mcpWriteSeen} slow=${mcpSlowReturned} keepWrite=${mcpAfterText.includes('mcp-write')}`
      + ` staleDom=${mcpAfterText.includes('mcp-v3')} peek=${JSON.stringify(mcpPeek)}`);
    st.delayMs = 0;
    // ── 快照拷贝隔离 + SSE 不污染 ──
    const clone = await evalAsync(`
      swrCache.clear();
      const key = CACHE_KEYS.tasklog({ page: 1 });
      swrCache.commit(swrCache.begin(key), { events: [{ id: 1, marker: 'ORIG' }], total: 1, anchor: 1 });
      const copy = swrCache.peek(key);
      if (!copy) return { len: 0, marker: 'NULL' };
      copy.events.unshift({ id: 2, marker: 'MUT' });
      copy.events[1].marker = 'CHANGED';
      const again = swrCache.peek(key);
      return { len: again.events.length, marker: again.events[0].marker };`);
    add(assertions, 'B43-SWR-clone-isolation',
      clone.len === 1 && clone.marker === 'ORIG', `peek 深拷贝：${JSON.stringify(clone)}`);
    st.version = 1;
    st.delayMs = 0;
    await setHash('#/logs');
    await waitText(['SWR-TL-OLD'], 6000, 'SSE 预备 tasklog');
    try {
      await H.waitFor(async () => ev("document.querySelector('#conn-text')?.textContent === '已连接'"),
        6000, 'SSE 连接');
    } catch { /* 下面广播仍按实际状态断言 */ }
    await sleep(200);
    const beforeSse = await evalAsync("return swrCache.peek(CACHE_KEYS.tasklog({ page: 1 }));");
    started.broadcast('log', {
      id: 9999, kind: 'reconcile', ns: 'demo', at: new Date().toISOString(),
      detail: { summary: 'SSE-LIVE-MARK' },
    });
    let sseSeen = true;
    try { await waitText(['SSE-LIVE-MARK'], 4000, 'SSE 实时上屏'); } catch { sseSeen = false; }
    const afterSse = await evalAsync("return swrCache.peek(CACHE_KEYS.tasklog({ page: 1 }));");
    const ssePicked = JSON.stringify(afterSse || {}).includes('SSE-LIVE-MARK');
    add(assertions, 'B43-SWR-sse-no-pollute',
      sseSeen && Boolean(beforeSse) && !ssePicked,
      `SSE 上屏=${sseSeen} 缓存未污染=${!ssePicked}`);
    // ── LRU 上限 ──
    const lru = await evalAsync(`
      const c = createSwrCache({ maxEntries: 2 });
      c.commit(c.begin('a'), { v: 'a' });
      c.commit(c.begin('b'), { v: 'b' });
      c.peek('a');
      c.commit(c.begin('c'), { v: 'c' });
      const st = c.stats();
      return {
        size: st.size, max: st.maxEntries, a: c.peek('a'), b: c.peek('b'), cc: c.peek('c'),
        globalMax: swrCache.stats().maxEntries,
      };`);
    add(assertions, 'B43-SWR-lru',
      lru.size === 2 && lru.max === 2 && lru.a?.v === 'a' && lru.b === null
      && lru.cc?.v === 'c' && lru.globalMax === 64,
      `LRU：${JSON.stringify(lru)}`);
    });
  } finally {
    try { started.close(); } catch { /* ignore */ }
  }
  if (opts.star) await b53Star.run(pool, serveRoot, assertions, { mutations: Boolean(opts.starMutations) });
}
async function main() {
  const args = parseArgs(process.argv.slice(2));
  const result = {
    probe: PROBE, mode: args.mode, mutation: args.mutate, ok: false, exit: 1,
    tree: null, browser: null, assertions: [], screenshots: [],
    mutationRed: false, redIds: [], expectedRed: null, withSpace: false,
  };
  let prep = null;
  const finish = (code, error) => {
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (args.error) result.error = args.error;
    process.stdout.write(`__B43_SWR_RESULT__=${JSON.stringify(result)}\n`);
    if (prep && prep.tempRoot) {
      try { fs.rmSync(prep.tempRoot, { recursive: true, force: true }); } catch { /* ignore */ }
    }
    process.exit(code);
  };
  if (args.help) {
    process.stdout.write('用法: node b43_webui_swr_probe.cjs --post [--with-space] [tree] | '
      + `--batch [tree] | --mutate ${MUTATIONS.join('|')} [tree]\n`);
    process.exit(0);
  }
  if (args.error) return finish(3, args.error);
  const tree = H.resolveTree(args.dir || undefined);
  if (!tree) return finish(3, `被测树无效：${args.dir || '（未找到 code/webui/index.html）'}`);
  result.tree = tree;
  const browser = H.findBrowser();
  if (!browser) return finish(3, '浏览器不可用：未找到 Edge/Chrome（可用 WEBUI_BROWSER 覆盖）');
  result.browser = browser;
  if (typeof WebSocket !== 'function') return finish(3, `Node ${process.version} 无全局 WebSocket（需 Node >= 22）`);
  let serveRoot = H.layoutOf(tree).webui;
  if (args.mode === 'mutate') {
    prep = prepareMutation(tree, args.mutate);
    if (!prep.ok) return finish(1, prep.error);
    serveRoot = prep.serveRoot;
  }
  let pool = null;
  let fatal = null;
  try {
    pool = await openBrowserPool(browser);
    if (args.mode === 'batch') {
      const legs = {};
      const withSpace = args.withSpace || hasSpaceSwr(serveRoot);
      result.withSpace = withSpace;
      const postA = [];
      await runPost(pool, serveRoot, withSpace, postA, { star: true, starMutations: true });
      const postOk = postA.every((a) => a.ok);
      legs.post = { assertions: postA, ok: postOk, exit: postOk ? 0 : 1 };
      for (const variant of MUTATIONS) {
        const mp = prepareMutation(tree, variant);
        if (!mp.ok) {
          legs[variant] = { error: mp.error, assertions: [], mutationRed: false, redIds: [], expectedRed: EXPECTED_RED[variant], ok: false, exit: 1 };
          continue;
        }
        try {
          const ma = [];
          await runPost(pool, mp.serveRoot, args.withSpace || hasSpaceSwr(mp.serveRoot), ma);
          const expected = EXPECTED_RED[variant];
          const redIds = ma.filter((a) => !a.ok).map((a) => a.id);
          const mutationRed = redIds.includes(expected);
          legs[variant] = { mutation: variant, assertions: ma, expectedRed: expected,
            redIds, mutationRed, ok: mutationRed, exit: 1 };
        } finally {
          if (mp.tempRoot) fs.rmSync(mp.tempRoot, { recursive: true, force: true });
        }
      }
      result.legs = legs;
      result.assertions = legs.post.assertions;
      result.ok = postOk && MUTATIONS.every((v) => legs[v].mutationRed);
      result.exit = result.ok ? 0 : 1;
    } else {
      const withSpace = args.withSpace || hasSpaceSwr(serveRoot);
      result.withSpace = withSpace;
      await runPost(pool, serveRoot, withSpace, result.assertions, { star: args.mode !== 'mutate' });
      if (args.mode === 'mutate') {
        result.expectedRed = EXPECTED_RED[args.mutate];
        result.redIds = result.assertions.filter((a) => !a.ok).map((a) => a.id);
        result.mutationRed = result.redIds.includes(result.expectedRed);
      }
    }
  } catch (err) {
    const env = err && err.env;
    fatal = { code: env ? 3 : 1,
      msg: `${env ? '环境不可用' : '探针执行错误'}：${err && err.message ? err.message : err}` };
    if (args.mode !== 'batch') add(result.assertions, 'B43-SWR-probe-exception', false, String(err && err.message || err));
  } finally {
    if (pool) await pool.close();
  }
  if (fatal) return finish(fatal.code, fatal.msg);
  if (args.mode === 'batch') {
    process.stderr.write(`[b43-swr] batch post=${result.legs.post.assertions.length} `
      + `mutations=${MUTATIONS.map((v) => `${v}:${result.legs[v].mutationRed}`).join(',')}\n`);
    return finish(result.ok ? 0 : 1);
  }
  if (args.mode === 'mutate') {
    process.stderr.write(`[b43-swr] mutate=${args.mutate} assertions=${result.assertions.length}`
      + ` red=${result.mutationRed} redIds=${result.redIds.join(',') || 'none'}\n`);
    return finish(1);
  }
  const failed = result.assertions.filter((a) => !a.ok);
  process.stderr.write(`[b43-swr] post assertions=${result.assertions.length}`
    + ` failed=${failed.map((a) => a.id).join(',') || 'none'}\n`);
  return finish(failed.length ? 1 : 0);
}
main().catch((err) => {
  process.stdout.write(`__B43_SWR_RESULT__=${JSON.stringify({
    probe: PROBE, ok: false, exit: 1, error: String(err && err.message ? err.message : err),
  })}\n`);
  process.exit(1);
});

#!/usr/bin/env node
/**
 * 批39 T3：WebUI Remote MCP 机器准入卡（#/manage）双端 CDP 探针。
 *
 * 覆盖 V-1-4：卡片/队列/已准入/批准/拒绝/轮换/吊销/签发一次性明文、
 * 401/403 分离、auth=off、tokens_corrupt 禁写、XSS、390 无溢出、关窗零明文。
 * 变异：--mutate xss|stale（必红），退出码 1 即证红。
 * 末行：__B39_RESULT__={json}
 */
'use strict';

const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const crypto = require('node:crypto');
const H = require('./b28_cdp_harness.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');

const PROBE = 'b39_mcp_enroll_ui_probe';
const MACHINE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const VIEWPORTS = [
  { tag: 'desktop', width: 1280, height: 800, mobile: false },
  { tag: 'mobile', width: 390, height: 844, mobile: true },
];
const XSS = '<img src=x onerror="window.__xss=1">';
const LONG = 'm'.repeat(64);

function sleep(ms) { return H.sleep(ms); }

function add(list, id, ok, detail) {
  list.push({ id, ok: Boolean(ok), detail: String(detail) });
}

function sendJson(res, status, obj, extra = {}) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    ...extra,
  });
  res.end(body);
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

function token() { return crypto.randomBytes(32).toString('hex'); }

function makeFixture(over = {}) {
  const st = {
    authEnabled: true,
    tokensCorrupt: false,
    status: { mutate: 0 },
    calls: [],
    pending: [
      {
        pending_id: '1111222233334444', machine: 'win-new', token_id: '0a1b2c3d', remote: '1.2.3.4',
        first_seen_at: '2026-12-13T13:10:00+08:00', last_seen_at: '2026-12-13T13:11:00+08:00',
        expires_at: '2026-12-13T13:25:00+08:00', attempts: 2, recently_revoked: false,
      },
      {
        pending_id: 'aaaabbbbccccdddd', machine: XSS, token_id: 'deadbeef', remote: '5.6.7.8',
        first_seen_at: '2026-12-13T13:12:00+08:00', last_seen_at: '2026-12-13T13:12:30+08:00',
        expires_at: '2026-12-13T13:27:00+08:00', attempts: 1, recently_revoked: true,
      },
      {
        pending_id: '9999888877776666', machine: LONG, token_id: 'cafebabe', remote: '2001:db8::1',
        first_seen_at: '2026-12-13T13:13:00+08:00', last_seen_at: '2026-12-13T13:13:05+08:00',
        expires_at: '2026-12-13T13:28:00+08:00', attempts: 3, recently_revoked: false,
      },
    ],
    tokens: [
      { machine: 'win-dev', token_id: 'bebc326c', created_at: '2026-12-12T18:40:00+08:00' },
      { machine: 'cloud-node-2', token_id: '12ab34cd', created_at: '2026-12-12T19:00:00+08:00' },
    ],
    ...over,
  };
  const snapshot = () => ({
    ok: true,
    auth: { enabled: st.authEnabled, source: 'panel' },
    tokens_corrupt: st.tokensCorrupt,
    pending: { cap: 16, ttl_s: 900, items: st.pending },
    tokens: st.tokens,
  });
  const removePending = (machine) => {
    st.pending = st.pending.filter((x) => x.machine.toLowerCase() !== machine.toLowerCase());
  };
  const handle = (req, res, p) => {
    if (p === '/api/health' && req.method === 'GET') {
      sendJson(res, 200, {
        ok: true, mqtt: 'connected', broker: 'mock:1883', last_update: new Date().toISOString(),
        auth: { enabled: st.authEnabled, source: 'panel', has_token: true },
      });
      return true;
    }
    if (!p.startsWith('/api/admin/mcp')) return false;
    st.calls.push({ method: req.method, path: p, headers: req.headers, at: Date.now() });
    if (req.method === 'GET' && p === '/api/admin/mcp/overview') {
      sendJson(res, 200, snapshot());
      return true;
    }
    (async () => {
      const body = await readBody(req);
      if (st.status.mutate) {
        sendJson(res, st.status.mutate, {
          error: st.status.mutate === 401 ? 'unauthorized' : 'csrf',
        });
        return;
      }
      if (st.tokensCorrupt) { sendJson(res, 409, { error: 'tokens-corrupt' }); return; }
      const seg = p.split('/').filter(Boolean);
      if (req.method === 'POST' && seg[3] === 'pending' && seg[5] === 'approve') {
        const id = seg[4];
        const item = st.pending.find((x) => x.pending_id === id);
        if (!item) { sendJson(res, 404, { error: 'pending-gone' }); return; }
        if (st.tokens.some((t) => t.machine.toLowerCase() === item.machine.toLowerCase())) {
          sendJson(res, 409, { error: 'machine-exists' }); return;
        }
        st.pending = st.pending.filter((x) => x.pending_id !== id);
        const rec = { machine: item.machine, token_id: item.token_id, created_at: new Date().toISOString() };
        st.tokens.push(rec);
        sendJson(res, 200, { ok: true, approved: { machine: rec.machine, token_id: rec.token_id }, ...snapshot() });
        return;
      }
      if (req.method === 'POST' && seg[3] === 'pending' && seg[5] === 'reject') {
        const id = seg[4];
        const item = st.pending.find((x) => x.pending_id === id);
        if (!item) { sendJson(res, 404, { error: 'pending-gone' }); return; }
        st.pending = st.pending.filter((x) => x.pending_id !== id);
        sendJson(res, 200, { ok: true, rejected: { machine: item.machine, token_id: item.token_id }, ...snapshot() });
        return;
      }
      if (req.method === 'POST' && p === '/api/admin/mcp/tokens') {
        const machine = String(body.machine || '');
        if (!MACHINE_RE.test(machine)) { sendJson(res, 422, { error: 'bad-machine' }); return; }
        if (st.tokens.some((t) => t.machine.toLowerCase() === machine.toLowerCase())) {
          sendJson(res, 409, { error: 'machine-exists' }); return;
        }
        const tok = token();
        const rec = { machine, token_id: tok.slice(0, 8), created_at: new Date().toISOString() };
        st.tokens.push(rec); removePending(machine);
        sendJson(res, 201, { ok: true, machine, token_id: rec.token_id, token: tok, ...snapshot() },
          { Pragma: 'no-cache', 'X-Content-Type-Options': 'nosniff' });
        return;
      }
      if (req.method === 'POST' && seg[3] === 'tokens' && seg[5] === 'rotate') {
        const machine = decodeURIComponent(seg[4] || '');
        const idx = st.tokens.findIndex((t) => t.machine.toLowerCase() === machine.toLowerCase());
        if (idx < 0) { sendJson(res, 404, { error: 'machine-unknown' }); return; }
        const tok = token();
        st.tokens[idx] = { machine: st.tokens[idx].machine, token_id: tok.slice(0, 8), created_at: new Date().toISOString() };
        removePending(machine);
        sendJson(res, 200, { ok: true, machine, token_id: st.tokens[idx].token_id, token: tok, ...snapshot() },
          { Pragma: 'no-cache', 'X-Content-Type-Options': 'nosniff' });
        return;
      }
      if (req.method === 'DELETE' && seg[3] === 'tokens' && seg.length === 5) {
        const machine = decodeURIComponent(seg[4] || '');
        const idx = st.tokens.findIndex((t) => t.machine.toLowerCase() === machine.toLowerCase());
        if (idx < 0) { sendJson(res, 404, { error: 'machine-unknown' }); return; }
        const rec = st.tokens.splice(idx, 1)[0];
        st.pending.forEach((x) => { if (x.machine.toLowerCase() === machine.toLowerCase()) x.recently_revoked = true; });
        sendJson(res, 200, { ok: true, revoked: { machine: rec.machine, token_id: rec.token_id }, ...snapshot() });
        return;
      }
      sendJson(res, 404, { error: 'not-found' });
    })();
    return true;
  };
  return { st, snapshot, handle };
}

function parseArgs(argv) {
  const out = { mode: 'post', mutate: null, dir: null, outDir: null, help: false, error: null };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--help' || a === '-h') { out.help = true; continue; }
    if (a === '--post') { out.mode = 'post'; continue; }
    if (a === '--batch') { out.mode = 'batch'; continue; }
    if (a === '--mutate') {
      out.mode = 'mutate'; out.mutate = argv[i + 1] || null; i += 1;
      if (!['xss', 'stale'].includes(out.mutate)) out.error = `--mutate 只支持 xss|stale（收到 ${out.mutate}）`;
      continue;
    }
    if (a === '--out') { out.outDir = argv[i + 1] || null; i += 1; continue; }
    if (a.startsWith('-')) { out.error = `未知参数：${a}`; continue; }
    if (out.dir) { out.error = `多余参数：${a}`; continue; }
    out.dir = a;
  }
  return out;
}

function evalJs(cdp, expression) {
  return cdp.send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
    .then((r) => {
      if (r.exceptionDetails) {
        const d = r.exceptionDetails.exception && r.exceptionDetails.exception.description;
        throw new Error(`页面 JS 异常：${d || r.exceptionDetails.text || ''}`);
      }
      return r.result ? r.result.value : undefined;
    });
}

async function click(cdp, selector) {
  await evalJs(cdp, `(() => { const e = document.querySelector(${JSON.stringify(selector)}); if (!e) throw new Error('missing ${selector}'); e.click(); return true; })()`);
  await sleep(220);
}

async function clickInRow(cdp, rowSel, action) {
  await click(cdp, `${rowSel} [data-action="${action}"]`);
}

function textOf(cdp, selector) {
  return evalJs(cdp, `(() => { const e = document.querySelector(${JSON.stringify(selector)}); return e ? e.textContent : ''; })()`);
}

async function waitFor(cdp, expression, label, timeout = 8000) {
  return H.waitFor(() => evalJs(cdp, expression), timeout, label);
}

function prepareMutation(tree, variant) {
  const src = H.layoutOf(tree).webui;
  const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), `b39-mut-${variant}-`));
  const dst = path.join(tempRoot, 'webui');
  try {
    fs.cpSync(src, dst, { recursive: true });
    const p = path.join(dst, 'js', 'pages', 'manage_mcp.js');
    const before = fs.readFileSync(p, 'utf8');
    if (variant === 'xss') {
      const safe = "el('span', { class: 'manage-mcp__name mono', attrs: { title: machine }, text: machine })";
      if (!before.includes(safe)) {
        H.removeDir(tempRoot);
        return { ok: false, error: 'xss 变异前置失败：未找到机器名安全渲染' };
      }
      const unsafe = "(() => { const n = el('span', { class: 'manage-mcp__name mono', attrs: { title: machine } }); n.innerHTML = machine; return n; })()";
      fs.writeFileSync(p, before.split(safe).join(unsafe), 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    const call = "if (data && typeof data === 'object') {";
    if (!before.includes(call)) {
      H.removeDir(tempRoot);
      return { ok: false, error: 'stale 变异前置失败：未找到 snapshot 消费点' };
    }
    fs.writeFileSync(p, before.replace(call, "if (false && data && typeof data === 'object') {"), 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    H.removeDir(tempRoot);
    return { ok: false, error: `变异副本准备失败：${err.message || err}` };
  }
}

async function capture(cdp, file) {
  const r = await cdp.send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false });
  fs.writeFileSync(file, Buffer.from(r.data, 'base64'));
}

async function closeModal(cdp) {
  const has = await evalJs(cdp, "Boolean(document.querySelector('#modal-root .modal__close'))");
  if (has) await click(cdp, '#modal-root .modal__close');
  await sleep(120);
}

/** 批40 R-3 S3：真实键盘 ESC（openModal 的 document keydown capture 关窗）。 */
async function pressEscape(cdp) {
  for (const type of ['keyDown', 'keyUp']) {
    await cdp.send('Input.dispatchKeyEvent', {
      type, key: 'Escape', code: 'Escape',
      windowsVirtualKeyCode: 27, nativeVirtualKeyCode: 27,
    });
  }
  await sleep(160);
}

/** 批40 R-3 S3：点遮罩（#modal-root 左上角，target===root ⇒ close）。 */
async function clickBackdrop(cdp) {
  for (const type of ['mousePressed', 'mouseReleased']) {
    await cdp.send('Input.dispatchMouseEvent', {
      type, x: 4, y: 4, button: 'left', clickCount: 1,
    });
  }
  await sleep(200);
}

/** 一次性明文弹窗关闭后的零明文取证（body/storage/节点）。 */
function secretLeftExpr(token) {
  return `(() => ({
    body: document.body.textContent.includes(${JSON.stringify(token)}),
    ls: JSON.stringify(localStorage),
    ss: JSON.stringify(sessionStorage),
    box: Boolean(document.querySelector('[data-mcp-secret]')),
  }))()`;
}

async function runViewport(pool, serveRoot, vp, outDir, opts = {}) {
  const { full = true, approveOnly = false, mutate = null } = opts;
  const fx = makeFixture();
  const started = await H.startServer(serveRoot, { handle: fx.handle });
  const assertions = [];
  const screenshots = [];
  try {
    const url = `http://127.0.0.1:${started.port}/index.html#/manage`;
    await pool.runLeg(url, { width: vp.width, height: vp.height, mobile: vp.mobile }, async (cdp) => {
    await waitFor(cdp, "Boolean(document.querySelector('#mcp-enroll'))", `${vp.tag} MCP 卡片`);
    await waitFor(cdp, "document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-pending-id]').length === 3", `${vp.tag} pending 3`);

    const initial = await evalJs(cdp, `(() => {
      const card = document.querySelector('#mcp-enroll');
      const cards = [...document.querySelectorAll('.page-inner > .card')];
      const idx = cards.indexOf(card);
      return {
        title: (card.querySelector('.section__title') || {}).textContent || '',
        count: (card.querySelector('[data-mcp-pending-count]') || {}).textContent || '',
        pending: card.querySelectorAll('.manage-mcp__row[data-pending-id]').length,
        tokens: card.querySelectorAll('.manage-mcp__row[data-machine]').length,
        text: card.textContent || '',
        imgs: card.querySelectorAll('img').length,
        xss: Boolean(window.__xss),
        prevText: idx > 0 ? (cards[idx - 1].textContent || '') : '',
        prev2Text: idx > 1 ? (cards[idx - 2].textContent || '') : '',
        nextText: idx >= 0 && idx + 1 < cards.length ? (cards[idx + 1].textContent || '') : '',
        authOff: Boolean(card.querySelector('[data-mcp-auth-off]')),
        docOverflow: document.documentElement.scrollWidth - document.documentElement.clientWidth,
        cardOverflow: card.scrollWidth - card.clientWidth,
        writes: [...card.querySelectorAll('button[disabled]')].length,
      };
    })()`);

    add(assertions, `B39-UI-${vp.tag}-card`,
      initial.title.includes('Remote MCP') && initial.count.includes('待准入 3'),
      `title=${initial.title} count=${initial.count}`);
    add(assertions, `B39-UI-${vp.tag}-order`,
      initial.prevText.includes('空间列表') && !initial.prevText.includes('席位管理')
        && initial.nextText.includes('安全'),
      `prev=${initial.prevText.slice(0, 24)} next=${initial.nextText.slice(0, 24)}`);
    add(assertions, `B39-UI-${vp.tag}-rows`,
      initial.pending === 3 && initial.tokens === 2,
      `pending=${initial.pending} tokens=${initial.tokens}`);
    add(assertions, `B39-UI-${vp.tag}-literal`,
      initial.text.includes(XSS) && initial.text.includes(LONG),
      `恶意/长机器名以字面量出现=${initial.text.includes(XSS) && initial.text.includes(LONG)}`);
    add(assertions, `B39-UI-${vp.tag}-xss`,
      !initial.xss && initial.imgs === 0,
      `__xss=${initial.xss} img=${initial.imgs}（必须 false/0）`);
    add(assertions, `B39-UI-${vp.tag}-overflow`,
      initial.docOverflow <= 1 && initial.cardOverflow <= 1,
      `docOverflow=${initial.docOverflow} cardOverflow=${initial.cardOverflow}`);
    add(assertions, `B39-UI-${vp.tag}-auth-on`, !initial.authOff, `auth=on 时无 off 徽标`);

    const shot = path.join(outDir, `b39-mcp-${vp.tag}-${vp.width}x${vp.height}.png`);
    await capture(cdp, shot);
    screenshots.push(shot);

    if (!full && !approveOnly) return { assertions, screenshots };

    // ── 批准（响应 snapshot 直更，无二次 GET）──
    const beforeCalls = fx.st.calls.length;
    const firstId = await evalJs(cdp, "document.querySelector('#mcp-enroll .manage-mcp__row[data-pending-id]').dataset.pendingId");
    await clickInRow(cdp, `#mcp-enroll [data-pending-id="${firstId}"]`, 'mcp-approve');
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    try {
      await waitFor(cdp, "document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-pending-id]').length === 2", `${vp.tag} approve count`);
    } catch { /* 变异档允许不更新，由断言证红 */ }
    const afterApprove = await evalJs(cdp, `(() => {
      const c = document.querySelector('#mcp-enroll');
      return { pending: c.querySelectorAll('.manage-mcp__row[data-pending-id]').length,
               tokens: c.querySelectorAll('.manage-mcp__row[data-machine]').length,
               text: c.textContent || '' };
    })()`);
    const approveCall = fx.st.calls[beforeCalls] || {};
    add(assertions, `B39-UI-${vp.tag}-approve`,
      afterApprove.pending === 2 && afterApprove.tokens === 3
        && approveCall.path.endsWith(`/pending/${firstId}/approve`)
        && approveCall.headers['x-webui'] === '1',
      `pending=${afterApprove.pending} tokens=${afterApprove.tokens} path=${approveCall.path} x-webui=${approveCall.headers && approveCall.headers['x-webui']}`);
    const originOk = approveCall.headers && approveCall.headers.origin
      && approveCall.headers.host && approveCall.headers.origin.endsWith(approveCall.headers.host);
    add(assertions, `B39-UI-${vp.tag}-csrf-headers`, Boolean(originOk),
      `origin=${approveCall.headers && approveCall.headers.origin} host=${approveCall.headers && approveCall.headers.host}`);

    if (approveOnly) return { assertions, screenshots };

    // ── 拒绝 ──
    const secondId = await evalJs(cdp, "document.querySelector('#mcp-enroll .manage-mcp__row[data-pending-id]').dataset.pendingId");
    await clickInRow(cdp, `#mcp-enroll [data-pending-id="${secondId}"]`, 'mcp-reject');
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    await waitFor(cdp, "document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-pending-id]').length === 1", `${vp.tag} reject count`);
    add(assertions, `B39-UI-${vp.tag}-reject`,
      (await evalJs(cdp, "document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-pending-id]').length")) === 1,
      '拒绝后待准入数量 -1');

    // ── 轮换：一次性明文 + 三段 JSON + 关窗清零 ──
    await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-machine]', 'mcp-rotate');
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    await waitFor(cdp, "Boolean(document.querySelector('[data-mcp-secret]'))", `${vp.tag} rotate secret`);
    const secret = await evalJs(cdp, `(() => {
      const box = document.querySelector('[data-mcp-secret]');
      const input = box && box.parentElement.querySelector('input');
      const modalBody = document.querySelector('#modal-root .modal__body');
      return {
        token: input ? input.value : '',
        snippets: box ? box.querySelectorAll('pre').length : 0,
        clients: box ? [...box.querySelectorAll('[data-action="mcp-copy-snippet"]')].map((b) => b.dataset.client) : [],
        snippetTexts: box ? [...box.querySelectorAll('pre')].map((p) => p.textContent) : [],
        text: modalBody ? modalBody.textContent : '',
      };
    })()`);
    const st = secret.snippetTexts || [];
    const snippetOk = st.length === 3
      && st[0].includes('"mcpServers"') && st[0].includes('"bus"')
      && st[0].includes('"url"') && !st[0].includes('serverUrl')
      && st[1].includes('"mcp"') && st[1].includes('"servers"')
      && st[1].includes('"type": "http"')
      && st[2].includes('"mcpServers"') && st[2].includes('"active": true')
      && st[2].includes('"transport": "streamable_http"');
    add(assertions, `B39-UI-${vp.tag}-secret`,
      /^[0-9a-f]{64}$/.test(secret.token) && secret.snippets === 3
        && JSON.stringify(secret.clients) === JSON.stringify(['AGY', 'ZCode', 'AstrBot'])
        && secret.text.includes('只显示这一次') && snippetOk,
      `tokenLen=${secret.token.length} snippets=${secret.snippets} clients=${secret.clients} snippetOk=${snippetOk}`);
    await closeModal(cdp);
    const left = await evalJs(cdp, `(() => ({
      body: document.body.textContent.includes(${JSON.stringify(secret.token)}),
      ls: JSON.stringify(localStorage),
      ss: JSON.stringify(sessionStorage),
    }))()`);
    add(assertions, `B39-UI-${vp.tag}-secret-cleared`,
      !left.body && !left.ls.includes(secret.token) && !left.ss.includes(secret.token),
      `body=${left.body} storageHit=${left.ls.includes(secret.token) || left.ss.includes(secret.token)}`);

    // ── 批40 R-3 S3：ESC 关闭一次性弹窗 ⇒ 闭包/DOM 明文清零 ──
    await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-machine]', 'mcp-rotate');
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    await waitFor(cdp, "Boolean(document.querySelector('[data-mcp-secret]'))", `${vp.tag} esc secret`);
    const escToken = await evalJs(cdp, "(() => { const b = document.querySelector('[data-mcp-secret]'); const i = b && b.parentElement.querySelector('input'); return i ? i.value : ''; })()");
    await pressEscape(cdp);
    const escLeft = await evalJs(cdp, secretLeftExpr(escToken));
    add(assertions, `B39-UI-${vp.tag}-secret-esc-cleared`,
      /^[0-9a-f]{64}$/.test(escToken) && !escLeft.body && !escLeft.box
        && !escLeft.ls.includes(escToken) && !escLeft.ss.includes(escToken),
      `tokenLen=${escToken.length} body=${escLeft.body} box=${escLeft.box} storageHit=${escLeft.ls.includes(escToken) || escLeft.ss.includes(escToken)}`);

    // ── 批40 R-3 S3：遮罩点击关闭一次性弹窗 ⇒ 闭包/DOM 明文清零 ──
    await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-machine]', 'mcp-rotate');
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    await waitFor(cdp, "Boolean(document.querySelector('[data-mcp-secret]'))", `${vp.tag} backdrop secret`);
    const bdToken = await evalJs(cdp, "(() => { const b = document.querySelector('[data-mcp-secret]'); const i = b && b.parentElement.querySelector('input'); return i ? i.value : ''; })()");
    await clickBackdrop(cdp);
    const bdLeft = await evalJs(cdp, secretLeftExpr(bdToken));
    add(assertions, `B39-UI-${vp.tag}-secret-backdrop-cleared`,
      /^[0-9a-f]{64}$/.test(bdToken) && !bdLeft.body && !bdLeft.box
        && !bdLeft.ls.includes(bdToken) && !bdLeft.ss.includes(bdToken),
      `tokenLen=${bdToken.length} body=${bdLeft.body} box=${bdLeft.box} storageHit=${bdLeft.ls.includes(bdToken) || bdLeft.ss.includes(bdToken)}`);

    // ── 吊销 ──
    const tokensBefore = await evalJs(cdp, "document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-machine]').length");
    await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-machine]', 'mcp-revoke');
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    await H.waitFor(async () => (await evalJs(cdp, "document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-machine]').length")) === tokensBefore - 1,
      8000, `${vp.tag} revoke count`);
    add(assertions, `B39-UI-${vp.tag}-revoke`, true, `吊销后 tokens ${tokensBefore} -> ${tokensBefore - 1}`);

    // ── 签发：输入 machine → 一次性明文 ──
    await click(cdp, '#mcp-enroll [data-action="mcp-issue"]');
    await waitFor(cdp, "Boolean(document.querySelector('#modal-root input'))", `${vp.tag} issue modal`);
    await evalJs(cdp, "(() => { const i = document.querySelector('#modal-root input'); i.value = 'win-test'; return i.value; })()");
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    await waitFor(cdp, "Boolean(document.querySelector('[data-mcp-secret]'))", `${vp.tag} issue secret`);
    const issued = await evalJs(cdp, "(() => { const b = document.querySelector('[data-mcp-secret]'); const i = b && b.parentElement.querySelector('input'); return i ? i.value : ''; })()");
    add(assertions, `B39-UI-${vp.tag}-issue`, /^[0-9a-f]{64}$/.test(issued), `签发 tokenLen=${issued.length}`);
    if (vp.tag === 'desktop') {
      const modalShot = path.join(outDir, 'b39-mcp-issue-1280x800.png');
      await capture(cdp, modalShot);
      screenshots.push(modalShot);
    }
    await closeModal(cdp);
    add(assertions, `B39-UI-${vp.tag}-issue-cleared`,
      !(await evalJs(cdp, `document.body.textContent.includes(${JSON.stringify(issued)})`)), '关窗后正文无明文');

    // ── 401 / 403 文案分离 ──
    fx.st.status.mutate = 401;
    await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-pending-id]', 'mcp-approve');
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    await waitFor(cdp, "Boolean(document.querySelector('[data-error-kind=\"401\"]'))", `${vp.tag} 401 error`);
    const e401 = await evalJs(cdp, `(() => {
      const n = document.querySelector('[data-error-kind="401"]');
      return { text: n ? n.textContent : '', modal: (document.querySelector('#modal-root .modal__title') || {}).textContent || '' };
    })()`);
    add(assertions, `B39-UI-${vp.tag}-err-401`,
      e401.text.includes('需要登录') && !e401.text.includes('CSRF') && e401.modal.includes('需要管理凭据'),
      `text=${e401.text.slice(0, 30)} modal=${e401.modal}`);
    await closeModal(cdp);
    fx.st.status.mutate = 403;
    await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-pending-id]', 'mcp-approve');
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    await waitFor(cdp, "Boolean(document.querySelector('[data-error-kind=\"403\"]'))", `${vp.tag} 403 error`);
    const e403 = await evalJs(cdp, `(() => {
      const n = document.querySelector('[data-error-kind="403"]');
      return { text: n ? n.textContent : '', modal: (document.querySelector('#modal-root .modal__title') || {}).textContent || '' };
    })()`);
    add(assertions, `B39-UI-${vp.tag}-err-403`,
      e403.text.includes('CSRF') && !e403.modal.includes('需要管理凭据'),
      `text=${e403.text.slice(0, 30)} modal=${e403.modal}`);
    fx.st.status.mutate = 0;

    // ── auth=off 徽标 + 确认弹窗提示 ──
    fx.st.authEnabled = false;
    await click(cdp, '#mcp-enroll [data-action="mcp-refresh"]');
    await waitFor(cdp, "Boolean(document.querySelector('[data-mcp-auth-off]'))", `${vp.tag} auth off`);
    await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-pending-id]', 'mcp-approve');
    const offText = await textOf(cdp, '#modal-root .modal');
    add(assertions, `B39-UI-${vp.tag}-auth-off`,
      offText.includes('鉴权为 off') && offText.includes('mTLS'), `confirm=${offText.slice(0, 40)}`);
    await closeModal(cdp);
    fx.st.authEnabled = true;

    // ── tokens_corrupt：报红 + 写按钮禁用 ──
    fx.st.tokensCorrupt = true;
    await click(cdp, '#mcp-enroll [data-action="mcp-refresh"]');
    await waitFor(cdp, "Boolean(document.querySelector('[data-mcp-corrupt]'))", `${vp.tag} corrupt banner`);
    const corrupt = await evalJs(cdp, `(() => {
      const sel = '#mcp-enroll [data-action="mcp-issue"], #mcp-enroll [data-action="mcp-approve"],'
        + ' #mcp-enroll [data-action="mcp-reject"], #mcp-enroll [data-action="mcp-rotate"],'
        + ' #mcp-enroll [data-action="mcp-revoke"]';
      const btns = [...document.querySelectorAll(sel)];
      return { n: btns.length, allDisabled: btns.length > 0 && btns.every((b) => b.disabled) };
    })()`);
    add(assertions, `B39-UI-${vp.tag}-corrupt`, corrupt.allDisabled, JSON.stringify(corrupt));
    });
  } finally {
    try { started.close(); } catch { /* ignore */ }
  }
  return { assertions, screenshots };
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const result = {
    probe: PROBE, mode: args.mode, mutation: args.mutate, ok: false, exit: 1,
    tree: null, browser: null, assertions: [], screenshots: [],
  };
  let autoOutDir = null;
  const finish = (code, error) => {
    if (autoOutDir) { H.removeDir(autoOutDir); autoOutDir = null; }
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (args.error) result.error = args.error;
    process.stdout.write(`__B39_RESULT__=${JSON.stringify(result)}\n`);
    process.exit(code);
  };
  if (args.help) {
    process.stdout.write('用法: b39_mcp_enroll_ui_probe.cjs --post [dir] [--out dir] | --batch [dir] [--out dir] | --mutate xss|stale [dir]\n');
    process.exit(0);
  }
  if (args.error) return finish(3, args.error);
  const tree = H.resolveTree(args.dir);
  if (!tree) return finish(3, `被测树无效：${args.dir || '（未找到 code/webui/index.html）'}`);
  result.tree = tree;
  const browser = H.findBrowser();
  if (!browser) return finish(3, '浏览器不可用：未找到 Edge/Chrome（可用 WEBUI_BROWSER 覆盖）');
  result.browser = browser;
  if (typeof WebSocket !== 'function') return finish(3, `Node ${process.version} 无全局 WebSocket（需 Node >= 22）`);

  let outDir = args.outDir;
  if (!outDir) {
    outDir = fs.mkdtempSync(path.join(os.tmpdir(), 'b39-shots-'));
    autoOutDir = outDir;
  }
  fs.mkdirSync(outDir, { recursive: true });
  let prep = null;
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
      const postA = [];
      const postS = [];
      const mutOut = path.join(outDir, 'mut'); fs.mkdirSync(mutOut, { recursive: true });
      for (const vp of VIEWPORTS) {
        const run = await runViewport(pool, serveRoot, vp, outDir, { full: true });
        postA.push(...run.assertions);
        postS.push(...run.screenshots);
      }
      const postOk = postA.every((a) => a.ok);
      legs.post = { assertions: postA, screenshots: postS, ok: postOk, exit: postOk ? 0 : 1 };
      for (const variant of ['xss', 'stale']) {
        const mp = prepareMutation(tree, variant);
        if (!mp.ok) {
          legs[variant] = { error: mp.error, assertions: [], mutationRed: false, redIds: [], ok: false, exit: 1 };
          continue;
        }
        try {
          const run = await runViewport(pool, mp.serveRoot, VIEWPORTS[0], mutOut, {
            full: false, approveOnly: variant === 'stale',
          });
          const watched = run.assertions.filter((a) => a.id.startsWith('B39-UI-'));
          const redIds = watched.filter((a) => !a.ok).map((a) => a.id);
          legs[variant] = { mutation: variant, assertions: run.assertions,
            mutationRed: watched.length > 0 && redIds.length > 0, redIds,
            ok: watched.length > 0 && redIds.length > 0, exit: 1 };
        } finally {
          if (mp.tempRoot) H.removeDir(mp.tempRoot);
        }
      }
      result.legs = legs;
      result.assertions = legs.post.assertions;
      result.screenshots = legs.post.screenshots;
      result.ok = postOk && legs.xss.mutationRed && legs.stale.mutationRed;
      result.exit = result.ok ? 0 : 1;
    } else if (args.mode === 'mutate') {
      const run = await runViewport(pool, serveRoot, VIEWPORTS[0], outDir, {
        full: false, approveOnly: args.mutate === 'stale',
      });
      result.assertions.push(...run.assertions);
    } else {
      for (const vp of VIEWPORTS) {
        const run = await runViewport(pool, serveRoot, vp, outDir, { full: true });
        result.assertions.push(...run.assertions);
        result.screenshots.push(...run.screenshots);
      }
    }
  } catch (err) {
    const env = err && err.env;
    fatal = { code: env ? 3 : 1,
      msg: `${env ? '环境不可用' : '探针执行错误'}：${err && err.message ? err.message : err}` };
  } finally {
    if (pool) await pool.close();
    if (prep && prep.tempRoot) { H.removeDir(prep.tempRoot); prep.tempRoot = null; }
  }
  if (fatal) return finish(fatal.code, fatal.msg);

  if (args.mode === 'batch') {
    process.stderr.write(`[b39-ui] batch post=${result.legs.post.assertions.length} `
      + `mutations=xss:${result.legs.xss.mutationRed},stale:${result.legs.stale.mutationRed}\n`);
    return finish(result.ok ? 0 : 1);
  }

  if (args.mode === 'mutate') {
    const watched = result.assertions.filter((a) => a.id.startsWith('B39-UI-'));
    result.mutationRed = watched.length > 0 && watched.some((a) => !a.ok);
    result.redIds = watched.filter((a) => !a.ok).map((a) => a.id);
    const failed = result.assertions.filter((a) => !a.ok).map((a) => a.id);
    process.stderr.write(`[b39-ui] mutate=${args.mutate} assertions=${result.assertions.length} `
      + `failed=${failed.join(',') || 'none'} mutationRed=${result.mutationRed}\n`);
    return finish(1);
  }

  const failed = result.assertions.filter((a) => !a.ok);
  process.stderr.write(`[b39-ui] post assertions=${result.assertions.length} `
    + `failed=${failed.map((a) => a.id).join(',') || 'none'}\n`);
  return finish(failed.length ? 1 : 0);
}

main().catch((err) => {
  process.stdout.write(`__B39_RESULT__=${JSON.stringify({ probe: PROBE, ok: false, exit: 1,
    error: String(err && err.message ? err.message : err) })}\n`);
  process.exit(1);
});

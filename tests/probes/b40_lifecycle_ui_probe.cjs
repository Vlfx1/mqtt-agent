#!/usr/bin/env node
/**
 * 批40 T3：WebUI 生命周期管理双端 CDP 探针（#/manage 隐藏空间折叠 + 机器重命名；
 * #/space 已归档席位折叠）。自包含 mock，不动 b28_mock_server.cjs。
 *
 * 覆盖：rename 单 POST 零二次 GET / 409·422·404·503 内联映射 / 零明文；
 * hidden 折叠（默认请求无 include_hidden、管理页传参、恢复、逐字确认彻底删除、
 * 侧栏零泄漏）；archived 折叠（include_archived、离线归档/复位/删除归档二次确认、
 * 桌面/移动零横向溢出）。4 张 IHDR PNG + 4 组 B40-UI- 变异红锚。
 * 末行：__B40_RESULT__={json}
 */
'use strict';
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const H = require('./b28_cdp_harness.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');
const PROBE = 'b40_lifecycle_ui_probe';
const VIEWPORTS = [
  { tag: 'desktop', width: 1280, height: 800, mobile: false },
  { tag: 'mobile', width: 390, height: 844, mobile: true },
];
const HIDDEN = ['Ghost', 'OralExam'];
const LONG_ARCHIVE_ID = 'gemini-web-cloud-archive-seat-with-a-very-long-name';
const TOKEN64_RE = /\b[0-9a-f]{64}\b/i;
function sleep(ms) { return H.sleep(ms); }
function add(list, id, ok, detail) {
  list.push({ id, ok: Boolean(ok), detail: String(detail) });
}
function sendJson(res, status, obj, extra = {}) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    ...extra,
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
function queryOf(req) {
  try { return new URL(req.url, 'http://127.0.0.1').searchParams; } catch { return new URLSearchParams(); }
}
function makeFixture() {
  const seatView = (over = {}) => ({
    id: 'seat', kind: 'ai', name: 'seat', worktree: 'wt-1', capabilities: [],
    machine: 'local', machine_local: null, online: true, ghost: false,
    liveness: 'fresh', liveness_detail: 'fresh', status: 'online',
    heartbeat_age_s: 5, holder: '111-abc', residual: false,
    card: { name: 'seat', worktree: 'wt-1', machine: 'local', capabilities: [] },
    ...over,
  });
  const archivedView = (id, at) => seatView({
    id, name: id, machine: 'cloud-node-1', machine_local: null, online: false,
    liveness: 'offline', liveness_detail: 'offline', status: null,
    heartbeat_age_s: 500000, holder: '', archived_at: at,
    card: { name: id, worktree: 'cloud-1', machine: 'cloud-node-1', description: '失联超 7d 自动软归档' },
  });
  const st = {
    authEnabled: true,
    namespaces: [
      { ns: 'demo', seats_online: 2, seats_total: 3, unread: 0, is_public: false },
      { ns: 'public', seats_online: 1, seats_total: 1, unread: 0, is_public: true },
    ],
    hidden: HIDDEN.slice(),
    seats: [
      seatView({ id: 'zcode-main' }),
      seatView({ id: 'zcode-exp', worktree: 'wt-2' }),
      seatView({
        id: 'offline-seat', worktree: 'wt-3', online: false, liveness: 'offline',
        liveness_detail: 'offline', status: 'offline', heartbeat_age_s: 900, holder: '',
        card: { name: 'offline-seat', worktree: 'wt-3', machine: 'local', capabilities: [] },
      }),
    ],
    archived: [
      archivedView(LONG_ARCHIVE_ID, '2026-12-06T10:00:00+08:00'),
      archivedView('old-seat', '2026-12-05T09:00:00+08:00'),
    ],
    tokens: [
      { machine: 'win-dev', token_id: 'bebc326c', created_at: '2026-12-12T18:40:00+08:00' },
      { machine: 'cloud-node-2', token_id: '12ab34cd', created_at: '2026-12-12T19:00:00+08:00' },
    ],
    renameError: 0,
    // 批42 T2（V-2-3）：rename 响应体留档——断言「响应本身不得含 64-hex 明文」。
    renameResponses: [],
    calls: [],
  };
  const snapshot = () => ({
    ok: true,
    auth: { enabled: st.authEnabled, source: 'panel' },
    tokens_corrupt: false,
    pending: { cap: 16, ttl_s: 900, items: [] },
    tokens: st.tokens,
  });
  const record = (req, p, q) => {
    st.calls.push({
      method: req.method, path: p, query: q.toString(), headers: req.headers,
    });
  };
  const handle = (req, res, p) => {
    const q = queryOf(req);
    if (p === '/api/health' && req.method === 'GET') {
      sendJson(res, 200, {
        ok: true, mqtt: 'connected', broker: 'mock:1883',
        last_update: new Date().toISOString(),
        auth: { enabled: st.authEnabled, source: 'panel', has_token: true },
      });
      return true;
    }
    if (p === '/api/namespaces' && req.method === 'GET') {
      record(req, p, q);
      const out = { namespaces: st.namespaces.slice() };
      const inc = (q.get('include_hidden') || '0').toLowerCase();
      if (inc === '1' || inc === 'true') out.hidden = st.hidden.slice().sort();
      sendJson(res, 200, out);
      return true;
    }
    if (p === '/api/ns/demo/seats' && req.method === 'GET') {
      record(req, p, q);
      const inc = (q.get('include_archived') || '0').toLowerCase();
      const online = st.seats.filter((s) => s.online && !s.ghost && s.liveness === 'fresh').length;
      const body = {
        ns: 'demo', seats: st.seats.slice(),
        seats_online: online, seats_total: st.seats.length, is_public: false,
      };
      if (inc === '1' || inc === 'true') {
        body.archived = st.archived.slice();
        body.archived_total = st.archived.length;
      }
      sendJson(res, 200, body);
      return true;
    }
    if (p.startsWith('/api/seats/') && (req.method === 'POST' || req.method === 'DELETE')) {
      const parts = p.split('/'); const id = decodeURIComponent(parts[3] || ''); const act = parts[4] || '';
      st.calls.push({ method: req.method, path: p, query: q.toString(), headers: req.headers });
      if (req.method === 'POST' && act === 'archive') {
        const i = st.seats.findIndex((s) => s.id === id);
        if (i < 0) return sendJson(res, 404, { error: 'seat_not_found' });
        const s = st.seats[i];
        if (s.online && !s.ghost && s.liveness === 'fresh') {
          return sendJson(res, 409, { error: 'seat_online' });
        }
        const at = new Date().toISOString();
        st.seats.splice(i, 1);
        st.archived.push({ ...s, online: false, liveness: 'offline', status: 'offline', archived_at: at });
        sendJson(res, 200, { ok: true, archived: true, archived_at: at });
        return true;
      }
      if (req.method === 'POST' && act === 'restore') {
        const i = st.archived.findIndex((s) => s.id === id);
        if (i < 0) return sendJson(res, 404, { error: 'seat_not_found' });
        const s = st.archived[i];
        st.archived.splice(i, 1);
        st.seats.push({ ...s, archived_at: undefined, online: false, liveness: 'offline', status: 'offline' });
        sendJson(res, 200, { ok: true, restored: true });
        return true;
      }
      if (req.method === 'DELETE' && act === 'archive') {
        const i = st.archived.findIndex((s) => s.id === id);
        if (i < 0) return sendJson(res, 409, { error: 'seat_not_archived' });
        st.archived.splice(i, 1);
        sendJson(res, 200, { ok: true, deleted: true, seats_removed: 2 });
        return true;
      }
      return false;
    }
    if ((p === '/api/ns/demo/messages' || p === '/api/ns/demo/group/messages')
        && req.method === 'GET') {
      record(req, p, q);
      sendJson(res, 200, { messages: [], next_before: null, has_more: false });
      return true;
    }
    if (p === '/api/events/stream') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-store',
        Connection: 'keep-alive',
      });
      res.write(':ok\n\n');
      return true;
    }
    if (p === '/api/admin/mcp/overview' && req.method === 'GET') {
      record(req, p, q);
      sendJson(res, 200, snapshot());
      return true;
    }
    if (p === '/api/admin/mcp/rename' && req.method === 'POST') {
      (async () => {
        const body = await readBody(req);
        st.calls.push({
          method: req.method, path: p, query: q.toString(), headers: req.headers, body,
        });
        if (st.renameError) {
          const code = {
            404: 'not-found', 409: 'machine-exists', 422: 'bad-machine', 503: 'tokens-locked',
          }[st.renameError] || 'write-failed';
          sendJson(res, st.renameError, { error: code });
          return;
        }
        const oldName = String(body.machine || '').trim();
        const newName = String(body.new_machine || '').trim();
        if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(newName)) {
          sendJson(res, 422, { error: 'bad-machine' });
          return;
        }
        const idx = st.tokens.findIndex((t) => t.machine.toLowerCase() === oldName.toLowerCase());
        if (idx < 0) {
          sendJson(res, 404, { error: 'not-found' });
          return;
        }
        const dup = st.tokens.findIndex((t, i) => i !== idx
          && t.machine.toLowerCase() === newName.toLowerCase());
        if (dup >= 0) {
          sendJson(res, 409, { error: 'machine-exists' });
          return;
        }
        const prev = st.tokens[idx].machine;
        st.tokens[idx] = { ...st.tokens[idx], machine: newName };
        const payload = {
          ok: true,
          renamed: {
            old_machine: prev, machine: newName,
            token_id: st.tokens[idx].token_id, changed: prev !== newName,
          },
          ...snapshot(),
        };
        // 批42 T2（V-2-3）：响应体留档（断言「响应本身不得含 64-hex 明文」）。
        // 变异档由 prepareMutation 在**前端**注入泄漏点（见 `rename-leak`），
        // mock 侧不设开关 ⇒ 正常档与批40 的响应逐字节相同。
        st.renameResponses.push(payload);
        sendJson(res, 200, payload);
      })();
      return true;
    }
    if (p === '/api/spaces' && req.method === 'POST') {
      (async () => {
        const body = await readBody(req);
        st.calls.push({
          method: req.method, path: p, query: q.toString(), headers: req.headers, body,
        });
        const name = String(body.name || '');
        st.hidden = st.hidden.filter((x) => x !== name);
        if (!st.namespaces.some((n) => n.ns === name)) {
          st.namespaces.push({ ns: name, seats_online: 0, seats_total: 0, unread: 0, is_public: false });
        }
        sendJson(res, 200, { ok: true, ns: name, seats: [], revived: true });
      })();
      return true;
    }
    if (p.startsWith('/api/spaces/') && p.endsWith('/purge-preview') && req.method === 'GET') {
      record(req, p, q);
      const name = decodeURIComponent(p.split('/')[3] || '');
      sendJson(res, 200, {
        ok: true,
        counts: { messages: 2, events: 1, seats: 0, pool_db_rows: 0, pool_db_exists: false },
        hidden: st.hidden.includes(name),
      });
      return true;
    }
    if (p.startsWith('/api/spaces/') && req.method === 'DELETE') {
      (async () => {
        const body = await readBody(req);
        st.calls.push({
          method: req.method, path: p, query: q.toString(), headers: req.headers, body,
        });
        const name = decodeURIComponent(p.split('/')[3] || '');
        const mode = (q.get('mode') || '').toLowerCase();
        if (mode !== 'purge') return sendJson(res, 422, { error: 'bad-mode' });
        if (String(body.confirm || '') !== name) {
          return sendJson(res, 422, { error: 'confirm-mismatch' });
        }
        st.hidden = st.hidden.filter((x) => x !== name);
        return sendJson(res, 200, {
          ok: true, deleted: { messages: 2, events: 1, seats: 0 },
        });
      })();
      return true;
    }
    return false;
  };
  return { st, handle, snapshot };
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
async function waitFor(cdp, expression, label, timeout = 8000) {
  return H.waitFor(() => evalJs(cdp, expression), timeout, label);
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
function setInputExpr(value) {
  return `(() => { const i = document.querySelector('#modal-root input'); if (!i) throw new Error('missing modal input'); i.value = ${JSON.stringify(value)}; i.dispatchEvent(new Event('input', { bubbles: true })); return i.value; })()`;
}
function prepareMutation(tree, variant) {
  const src = H.layoutOf(tree).webui;
  const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), `b40-mut-${variant}-`));
  const dst = path.join(tempRoot, 'webui');
  const targets = {
    'rename-stale': [
      'js/pages/manage_mcp.js',
      '      if (data && typeof data === \'object\') {',
      '      if (false && data && typeof data === \'object\') {',
    ],
    'hidden-leak': [
      'js/pages/manage.js',
      '      spaces = snap.namespaces;',
      '      spaces = snap.namespaces.concat(Array.isArray(snap.hidden) ? snap.hidden : []);',
    ],
    'archived-miscount': [
      'js/pages/space.js',
      '      archived = (Array.isArray(seatData?.archived) ? seatData.archived : []).map(normalizeSeat);',
      '      archived = [];\n      seats = seats.concat((Array.isArray(seatData?.archived) ? seatData.archived : []).map(normalizeSeat));',
    ],
    // 批42 T2（V-2-3）：rename 成功路径把 64-hex 明文令牌渲染进 `#mcp-enroll`
    // ——模拟「rename 泄漏一次性凭据」这个真实缺陷形态。旧断言（`'有一次明文'`
    // 恒真）对它**不红**；新断言（子树 64-hex 扫描）必须红。
    'rename-leak': [
      'js/pages/manage_mcp.js',
      '            if (data) modal.close();',
      `            if (data) { const leak = document.createElement('span');
              leak.textContent = '${'e'.repeat(64)}';
              const host = document.querySelector('#mcp-enroll');
              if (host) host.appendChild(leak); }
            if (data) modal.close();`,
    ],
  };
  try {
    fs.cpSync(src, dst, { recursive: true });
    const t = targets[variant];
    if (!t) { H.removeDir(tempRoot); return { ok: false, error: `未知变异：${variant}` }; }
    const p = path.join(dst, ...t[0].split('/'));
    const before = fs.readFileSync(p, 'utf8');
    if (!before.includes(t[1])) {
      H.removeDir(tempRoot);
      return { ok: false, error: `${variant} 变异前置失败：未找到锚点` };
    }
    fs.writeFileSync(p, before.split(t[1]).join(t[2]), 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    H.removeDir(tempRoot);
    return { ok: false, error: `变异副本准备失败：${err.message || err}` };
  }
}
async function runManage(pool, serveRoot, vp, outDir, opts = {}) {
  const { only = null } = opts;
  const fx = makeFixture();
  const started = await H.startServer(serveRoot, { handle: fx.handle });
  const assertions = [];
  const screenshots = [];
  try {
    const url = `http://127.0.0.1:${started.port}/index.html#/manage`;
    await pool.runLeg(url, { width: vp.width, height: vp.height, mobile: vp.mobile }, async (cdp) => {
    await waitFor(cdp, "Boolean(document.querySelector('#mcp-enroll'))", `${vp.tag} manage 页`);
    await waitFor(cdp, "Boolean(document.querySelector('.manage-hidden__toggle'))", `${vp.tag} 隐藏折叠区`);
    const initial = await evalJs(cdp, `(() => {
      const toggle = document.querySelector('.manage-hidden__toggle');
      const nav = document.querySelector('#sidebar-nav');
      const active = document.querySelector('.manage-list');
      return {
        toggle: toggle ? toggle.textContent : '',
        expanded: toggle ? toggle.getAttribute('aria-expanded') : '',
        list: Boolean(document.querySelector('.manage-hidden__list')),
        nav: nav ? nav.textContent : '',
        active: active ? active.textContent : '',
      };
    })()`);
    add(assertions, `B40-UI-${vp.tag}-hidden-count`,
      initial.toggle.trim() === '已隐藏空间 (2)' && initial.expanded === 'false' && !initial.list,
      `toggle=${initial.toggle} expanded=${initial.expanded} list=${initial.list}`);
    add(assertions, `B40-UI-${vp.tag}-hidden-sidebar-clean`,
      !initial.nav.includes('Ghost') && !initial.nav.includes('OralExam'),
      `nav=${initial.nav.slice(0, 60)}`);
    add(assertions, `B40-UI-${vp.tag}-hidden-active-clean`,
      !initial.active.includes('Ghost') && !initial.active.includes('OralExam')
        && (await evalJs(cdp, "document.querySelectorAll('.manage-list .manage-row').length")) === 2,
      `rows=${await evalJs(cdp, "document.querySelectorAll('.manage-list .manage-row').length")} active=${initial.active.slice(0, 60)}`);
    const nsCalls = fx.st.calls.filter((c) => c.path === '/api/namespaces');
    add(assertions, `B40-UI-${vp.tag}-hidden-params`,
      nsCalls.some((c) => c.query.includes('include_hidden=1'))
        && nsCalls.some((c) => !c.query.includes('include_hidden')),
      `calls=${nsCalls.map((c) => c.query || '-')}`);
    if (only === 'hidden') return { assertions, screenshots };
    // ── R-2a 重命名：单 POST、内嵌 snapshot 即时重绘 ──
    await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-machine="win-dev"]', 'rename');
    await waitFor(cdp, "Boolean(document.querySelector('#modal-root input'))", `${vp.tag} rename 弹窗`);
    const prefill = await evalJs(cdp, "document.querySelector('#modal-root input').value");
    add(assertions, `B40-UI-${vp.tag}-rename-prefill`, prefill === 'win-dev', `prefill=${prefill}`);
    const getsBefore = fx.st.calls.filter((c) => c.method === 'GET' && c.path === '/api/admin/mcp/overview').length;
    await evalJs(cdp, setInputExpr('win-dev-2'));
    await click(cdp, '#modal-root .modal__foot .btn--primary');
    try {
      await waitFor(cdp,
        "[...document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-machine]')].some((r) => r.dataset.machine === 'win-dev-2')",
        `${vp.tag} rename 行刷新`);
    } catch { /* 变异档允许不刷新，由 rename-refresh 断言证红 */ }
    const renameCalls = fx.st.calls.filter((c) => c.method === 'POST' && c.path === '/api/admin/mcp/rename');
    const getsAfter = fx.st.calls.filter((c) => c.method === 'GET' && c.path === '/api/admin/mcp/overview').length;
    const hasNewRow = await evalJs(cdp,
      "[...document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-machine]')].some((r) => r.dataset.machine === 'win-dev-2')");
    const hasOldRow = await evalJs(cdp,
      "[...document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-machine]')].some((r) => r.dataset.machine === 'win-dev')");
    add(assertions, `B40-UI-${vp.tag}-rename-refresh`,
      renameCalls.length === 1 && getsAfter === getsBefore && hasNewRow && !hasOldRow
        && (await evalJs(cdp, "document.querySelectorAll('#mcp-enroll .manage-mcp__row[data-machine]').length")) === 2,
      `posts=${renameCalls.length} getsBefore=${getsBefore} getsAfter=${getsAfter} hasNew=${hasNewRow} hasOld=${hasOldRow}`);
    add(assertions, `B40-UI-${vp.tag}-rename-headers`,
      Boolean(renameCalls[0] && renameCalls[0].headers && renameCalls[0].headers['x-webui'] === '1'),
      `x-webui=${renameCalls[0] && renameCalls[0].headers && renameCalls[0].headers['x-webui']}`);
    add(assertions, `B40-UI-${vp.tag}-rename-body`,
      Boolean(renameCalls[0] && renameCalls[0].body
        && renameCalls[0].body.machine === 'win-dev'
        && renameCalls[0].body.new_machine === 'win-dev-2'),
      `body=${JSON.stringify(renameCalls[0] && renameCalls[0].body)}`);
    const leakState = await evalJs(cdp, `(() => {
      const enroll = document.querySelector('#mcp-enroll');
      return {
        secretBox: Boolean(document.querySelector('[data-mcp-secret]')),
        enrollHas64: /\\b[0-9a-f]{64}\\b/i.test((enroll && enroll.textContent) || ''),
        bodyHas64: /\\b[0-9a-f]{64}\\b/i.test(document.body.textContent || ''),
      };
    })()`);
    const respHas64 = (fx.st.renameResponses || []).some(
      (r) => TOKEN64_RE.test(JSON.stringify(r)));
    add(assertions, `B40-UI-${vp.tag}-rename-no-plaintext`,
      leakState.secretBox === false
        && leakState.enrollHas64 === false
        && respHas64 === false,
      `secretBox=${leakState.secretBox} enroll64=${leakState.enrollHas64} `
      + `resp64=${respHas64}（body64=${leakState.bodyHas64} 仅诊断）`
      + `（rename 不得泄漏 64-hex 明文令牌）`);
    // ── 错误映射：409 / 422 / 404 / 503 内联 ──
    const errCases = [
      [409, '同名机器已存在'],
      [422, '机器名不合法'],
      [404, '机器不存在'],
      [503, '凭据表被占用'],
    ];
    for (const [status, needle] of errCases) {
      fx.st.renameError = status;
      await clickInRow(cdp, '#mcp-enroll .manage-mcp__row[data-machine]', 'rename');
      await waitFor(cdp, "Boolean(document.querySelector('#modal-root input'))", `${vp.tag} err${status} 弹窗`);
      await evalJs(cdp, setInputExpr(`err-${status}`));
      await click(cdp, '#modal-root .modal__foot .btn--primary');
      await waitFor(cdp,
        `Boolean(document.querySelector('#modal-root .form-error[data-error-kind="${status}"]'))`,
        `${vp.tag} err${status} 内联`);
      const txt = await evalJs(cdp, "document.querySelector('#modal-root .form-error').textContent");
      add(assertions, `B40-UI-${vp.tag}-rename-err-${status}`,
        txt.includes(needle), `text=${txt.slice(0, 40)}`);
      await closeModal(cdp);
      fx.st.renameError = 0;
    }
    if (only === 'rename') return { assertions, screenshots };
    // 清掉错误注入遗留的卡片红条，保证隐藏折叠区截图是干净默认态。
    await click(cdp, '#mcp-enroll [data-action="mcp-refresh"]');
    await waitFor(cdp, "Boolean(document.querySelector('#mcp-enroll [data-error-kind]')) === false", `${vp.tag} 清错误`);
    // ── R-2c 隐藏空间折叠区：展开 / 恢复 / 逐字确认彻底删除 ──
    await click(cdp, '.manage-hidden__toggle');
    await waitFor(cdp, "document.querySelectorAll('.manage-hidden [data-hidden-ns]').length === 2", `${vp.tag} 隐藏行`);
    const names = await evalJs(cdp, "[...document.querySelectorAll('.manage-hidden [data-hidden-ns]')].map((n) => n.dataset.hiddenNs)");
    add(assertions, `B40-UI-${vp.tag}-hidden-list`,
      names.join(',') === 'Ghost,OralExam', `names=${names.join(',')}`);
    const shot = path.join(outDir, `b40-hidden-${vp.width}x${vp.height}.png`);
    await capture(cdp, shot);
    screenshots.push(shot);
    await click(cdp, '.manage-hidden [data-hidden-ns="Ghost"] [data-action="restore-hidden"]');
    await waitFor(cdp, "document.querySelector('#sidebar-nav').textContent.includes('Ghost')", `${vp.tag} 恢复 Ghost`);
    const spacePosts = fx.st.calls.filter((c) => c.method === 'POST' && c.path === '/api/spaces');
    add(assertions, `B40-UI-${vp.tag}-hidden-restore`,
      spacePosts.some((c) => c.body && c.body.name === 'Ghost'),
      `posts=${spacePosts.map((c) => c.body && c.body.name)}`);
    await click(cdp, '.manage-hidden__toggle');
    await waitFor(cdp, "document.querySelectorAll('.manage-hidden [data-hidden-ns]').length === 1", `${vp.tag} 折叠重开`);
    await click(cdp, '.manage-hidden [data-hidden-ns="OralExam"] [data-action="purge-hidden"]');
    await waitFor(cdp, "Boolean(document.querySelector('#modal-root .manage-preview .kv'))", `${vp.tag} purge 预检`);
    const preview = await evalJs(cdp, "document.querySelector('#modal-root .modal').textContent");
    add(assertions, `B40-UI-${vp.tag}-hidden-purge-preview`,
      preview.includes('消息') && preview.includes('事件'), `preview=${preview.slice(0, 60)}`);
    const gated = await evalJs(cdp, "document.querySelector('#modal-root .modal__foot .btn--danger').disabled");
    add(assertions, `B40-UI-${vp.tag}-hidden-purge-gate`, gated === true, `disabled=${gated}`);
    await evalJs(cdp, setInputExpr('OralExam'));
    await waitFor(cdp, "document.querySelector('#modal-root .modal__foot .btn--danger').disabled === false", `${vp.tag} purge 解锁`);
    await click(cdp, '#modal-root .modal__foot .btn--danger');
    await waitFor(cdp, "Boolean(document.querySelector('.manage-hidden__toggle')) === false", `${vp.tag} 隐藏折叠区消失`);
    const delCalls = fx.st.calls.filter((c) => c.method === 'DELETE' && c.path.includes('/api/spaces/'));
    add(assertions, `B40-UI-${vp.tag}-hidden-purge`,
      delCalls.some((c) => c.query.includes('mode=purge') && c.body && c.body.confirm === 'OralExam'),
      `deletes=${delCalls.map((c) => c.query)}`);
    });
  } finally {
    try { started.close(); } catch { /* ignore */ }
  }
  return { assertions, screenshots };
}
async function runSpace(pool, serveRoot, vp, outDir) {
  const fx = makeFixture();
  const started = await H.startServer(serveRoot, { handle: fx.handle });
  const assertions = [];
  const screenshots = [];
  try {
    const url = `http://127.0.0.1:${started.port}/index.html#/space/demo`;
    await pool.runLeg(url, { width: vp.width, height: vp.height, mobile: vp.mobile }, async (cdp) => {
    await waitFor(cdp, "Boolean(document.querySelector('#seats-list'))", `${vp.tag} 席位栏`);
    let hasToggle = true;
    try {
      await waitFor(cdp, "Boolean(document.querySelector('.seats__archived-toggle'))", `${vp.tag} 归档折叠区`);
    } catch { hasToggle = false; /* 变异档折叠区缺失，由 archived-* 断言证红 */ }
    if (vp.mobile) {
      await click(cdp, '.seats-toggle');
      await waitFor(cdp, "document.querySelector('.seats').classList.contains('is-open')", `${vp.tag} 抽屉展开`);
    }
    const initial = await evalJs(cdp, `(() => {
      const active = [...document.querySelectorAll('#seats-list .seat:not(.seat--archived)')];
      const toggle = document.querySelector('.seats__archived-toggle');
      const list = document.querySelector('.seats__list');
      return {
        active: active.length,
        count: (document.querySelector('#seat-count') || {}).textContent || '',
        toggle: toggle ? toggle.textContent : '',
        expanded: toggle ? toggle.getAttribute('aria-expanded') : '',
        list: Boolean(document.querySelector('.seats__archived-list')),
        docOverflow: document.documentElement.scrollWidth - document.documentElement.clientWidth,
        seatsOverflow: list ? list.scrollWidth - list.clientWidth : 0,
      };
    })()`);
    add(assertions, `B40-UI-${vp.tag}-archived-active`,
      initial.active === 3 && initial.count.includes('2/3'),
      `active=${initial.active} count=${initial.count}`);
    add(assertions, `B40-UI-${vp.tag}-archived-collapsed`,
      initial.toggle.trim() === '已归档席位 (2)' && initial.expanded === 'false' && !initial.list,
      `toggle=${initial.toggle} expanded=${initial.expanded} list=${initial.list}`);
    add(assertions, `B40-UI-${vp.tag}-archived-param`,
      fx.st.calls.some((c) => c.path === '/api/ns/demo/seats' && c.query.includes('include_archived=1')),
      `seatCalls=${fx.st.calls.filter((c) => c.path === '/api/ns/demo/seats').map((c) => c.query || '-')}`);
    add(assertions, `B40-UI-${vp.tag}-archived-overflow`,
      initial.docOverflow <= 1 && initial.seatsOverflow <= 1,
      `docOverflow=${initial.docOverflow} seatsOverflow=${initial.seatsOverflow}`);
    if (hasToggle) {
      await click(cdp, '.seats__archived-toggle');
      await waitFor(cdp, "document.querySelectorAll('.seat--archived').length === 2", `${vp.tag} 归档行`);
      const rows = await evalJs(cdp, `[...document.querySelectorAll('.seat--archived')].map((n) => ({
        id: n.dataset.seatId,
        send: Boolean(n.querySelector('.seat__send')),
        badge: [...n.querySelectorAll('.badge')].some((b) => b.textContent === '已归档'),
      }))`);
      add(assertions, `B40-UI-${vp.tag}-archived-rows`,
        rows.length === 2 && rows.every((r) => r.id && !r.send && r.badge),
        `rows=${JSON.stringify(rows)}`);
      await click(cdp, '.seat--archived .seat__row');
      await waitFor(cdp, "Boolean(document.querySelector('.seat--archived .seat__detail'))", `${vp.tag} 归档详情`);
      const detail = await evalJs(cdp, `(() => {
        const d = document.querySelector('.seat--archived .seat__detail');
        return {
          text: d ? d.textContent : '',
          del: Boolean(d && d.querySelector('[data-action="delete-card"]')),
          send: Boolean(d && d.querySelector('.seat__send')),
          restore: Boolean(d && d.querySelector('[data-action="restore-seat"]')),
          delArch: Boolean(d && d.querySelector('[data-action="delete-archived-seat"]')),
        };
      })()`);
      add(assertions, `B40-UI-${vp.tag}-archived-actions`,
        !detail.del && !detail.send && detail.restore && detail.delArch
        && detail.text.includes('历史消息'),
        `del=${detail.del} send=${detail.send} restore=${detail.restore} delArch=${detail.delArch}`);
      const firstArchived = await evalJs(cdp, "document.querySelector('.seat--archived').dataset.seatId || ''");
      const shot = path.join(outDir, `b40-archived-${vp.width}x${vp.height}.png`);
      await capture(cdp, shot);
      screenshots.push(shot);
      // 删除归档：必须先弹二次确认（未确认不得发 DELETE）
      await click(cdp, '.seat--archived .seat__detail [data-action="delete-archived-seat"]');
      await waitFor(cdp, "Boolean(document.querySelector('#modal-root .modal'))", `${vp.tag} 删除归档确认框`);
      const modalTxt = await evalJs(cdp, "document.querySelector('#modal-root .modal').textContent || ''");
      const delBefore = fx.st.calls.filter((c) => c.method === 'DELETE' && c.path.startsWith('/api/seats/')).length;
      add(assertions, `B40-UI-${vp.tag}-archived-delete-confirm`,
        modalTxt.includes('历史消息') && modalTxt.includes('保留') && delBefore === 0,
        `modal=${modalTxt.slice(0, 80)} deleteBefore=${delBefore}`);
      await click(cdp, '#modal-root [data-action="confirm-delete-archived-seat"]');
      await waitFor(cdp, "document.querySelectorAll('.seat--archived').length === 1", `${vp.tag} 删除归档后刷新`);
      const delCall = fx.st.calls.find((c) => c.method === 'DELETE'
        && c.path === `/api/seats/${firstArchived}/archive` && c.query.includes('ns=demo'));
      add(assertions, `B40-UI-${vp.tag}-archived-delete`,
        Boolean(delCall), `first=${firstArchived} calls=${JSON.stringify(fx.st.calls.slice(-4))}`);
      // 复位：剩余归档席复位后回到活跃列表
      await click(cdp, '.seat--archived .seat__row');
      await waitFor(cdp, "Boolean(document.querySelector('.seat--archived .seat__detail [data-action=\"restore-seat\"]'))", `${vp.tag} 复位按钮`);
      await click(cdp, '.seat--archived .seat__detail [data-action="restore-seat"]');
      await waitFor(cdp, "document.querySelectorAll('.seat--archived').length === 0", `${vp.tag} 复位后归档清空`);
      const restCall = fx.st.calls.find((c) => c.method === 'POST'
        && c.path === '/api/seats/old-seat/restore' && c.query.includes('ns=demo'));
      add(assertions, `B40-UI-${vp.tag}-archived-restore`,
        Boolean(restCall) && await evalJs(cdp, "document.querySelectorAll('#seats-list .seat:not(.seat--archived)').length === 4"),
        `rest=${JSON.stringify(restCall)} active=${await evalJs(cdp, "document.querySelectorAll('#seats-list .seat:not(.seat--archived)').length")}`);
      // 活跃在线席不展示归档；活跃离线席展示并可归档
      await click(cdp, '.seat[data-seat-id="zcode-main"] .seat__row');
      await waitFor(cdp, "Boolean(document.querySelector('.seat[data-seat-id=\"zcode-main\"] .seat__detail'))", `${vp.tag} 在线详情`);
      const onlineArch = await evalJs(cdp, "(() => { const d=document.querySelector('.seat[data-seat-id=\"zcode-main\"] .seat__detail'); const a=d&&d.querySelector('[data-action=\"archive-seat\"]'); const x=d&&d.querySelector('[data-action=\"delete-card\"]'); return {arch:Boolean(a),archOff:Boolean(a&&a.disabled),del:Boolean(x),delOff:Boolean(x&&x.disabled)}; })()");
      add(assertions, `B40-UI-${vp.tag}-archived-online-no-button`, onlineArch.arch && onlineArch.archOff && onlineArch.del && onlineArch.delOff, `onlineBtns=${JSON.stringify(onlineArch)}`);
      await click(cdp, '.seat[data-seat-id="offline-seat"] .seat__row');
      await waitFor(cdp, "Boolean(document.querySelector('.seat[data-seat-id=\"offline-seat\"] .seat__detail [data-action=\"archive-seat\"]'))", `${vp.tag} 离线归档按钮`);
      await click(cdp, '.seat[data-seat-id="offline-seat"] .seat__detail [data-action="archive-seat"]');
      await waitFor(cdp, "document.querySelectorAll('.seat--archived').length === 1", `${vp.tag} 离线归档后归档区`);
      const archCall = fx.st.calls.find((c) => c.method === 'POST'
        && c.path === '/api/seats/offline-seat/archive' && c.query.includes('ns=demo'));
      add(assertions, `B40-UI-${vp.tag}-archived-offline-archive`,
        Boolean(archCall), `call=${JSON.stringify(archCall)}`);
    }
    });
  } finally {
    try { started.close(); } catch { /* ignore */ }
  }
  return { assertions, screenshots };
}
function parseArgs(argv) {
  const out = { mode: 'post', mutate: null, outDir: null, dir: null, help: false, error: null };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--post') { out.mode = 'post'; continue; }
    if (a === '--batch') { out.mode = 'batch'; continue; }
    if (a === '--mutate') {
      out.mode = 'mutate'; out.mutate = argv[i + 1] || null; i += 1;
      if (!['rename-stale', 'hidden-leak', 'archived-miscount', 'rename-leak']
        .includes(out.mutate)) {
        out.error = '--mutate 只支持 rename-stale|hidden-leak|archived-miscount|rename-leak'
          + `（收到 ${out.mutate}）`;
      }
      continue;
    }
    if (a === '--out') { out.outDir = argv[i + 1] || null; i += 1; continue; }
    if (a === '--help' || a === '-h') { out.help = true; continue; }
    if (a.startsWith('-')) { out.error = `未知参数：${a}`; continue; }
    if (out.dir) { out.error = `多余参数：${a}`; continue; }
    out.dir = a;
  }
  return out;
}
async function main() {
  const args = parseArgs(process.argv.slice(2));
  const result = {
    probe: PROBE, mode: args.mode, mutation: args.mutate, ok: false, exit: 1,
    tree: null, browser: null, assertions: [], screenshots: [],
  };
  const finish = (code, error) => {
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (args.error) result.error = args.error;
    process.stdout.write(`__B40_RESULT__=${JSON.stringify(result)}\n`);
    process.exit(code);
  };
  if (args.help) {
    process.stdout.write('用法: b40_lifecycle_ui_probe.cjs --post [dir] [--out dir] | '
      + '--batch [dir] [--out dir] | --mutate rename-stale|hidden-leak|archived-miscount|rename-leak [dir]\n');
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
  // post 才需要截图落盘；mutation 不产截图，避免在 %TEMP% 留空目录。
  let outDir = args.outDir;
  if ((args.mode === 'post' || args.mode === 'batch') && !outDir) {
    outDir = fs.mkdtempSync(path.join(os.tmpdir(), 'b40-shots-'));
  }
  if (outDir) fs.mkdirSync(outDir, { recursive: true });
  let prep = null;
  let serveRoot = H.layoutOf(tree).webui;
  if (args.mode === 'mutate') {
    prep = prepareMutation(tree, args.mutate);
    if (!prep.ok) return finish(1, prep.error);
    serveRoot = prep.serveRoot;
  }
  const MUTS = ['rename-stale', 'hidden-leak', 'archived-miscount', 'rename-leak'];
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
        const manage = await runManage(pool, serveRoot, vp, outDir);
        const space = await runSpace(pool, serveRoot, vp, outDir);
        postA.push(...manage.assertions, ...space.assertions);
        postS.push(...manage.screenshots, ...space.screenshots);
      }
      const postOk = postA.every((a) => a.ok);
      legs.post = { assertions: postA, screenshots: postS, ok: postOk, exit: postOk ? 0 : 1 };
      for (const variant of MUTS) {
        const mp = prepareMutation(tree, variant);
        if (!mp.ok) {
          legs[variant] = { error: mp.error, assertions: [], mutationRed: false, redIds: [], ok: false, exit: 1 };
          continue;
        }
        try {
          const run = variant === 'archived-miscount'
            ? await runSpace(pool, mp.serveRoot, VIEWPORTS[0], mutOut)
            : await runManage(pool, mp.serveRoot, VIEWPORTS[0], mutOut,
              { only: ['rename-stale', 'rename-leak'].includes(variant) ? 'rename' : 'hidden' });
          const watched = run.assertions.filter((a) => a.id.startsWith('B40-UI-'));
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
      result.ok = postOk && MUTS.every((v) => legs[v].mutationRed);
      result.exit = result.ok ? 0 : 1;
    } else if (args.mode === 'mutate') {
      const run = args.mutate === 'archived-miscount'
        ? await runSpace(pool, serveRoot, VIEWPORTS[0], outDir)
        : await runManage(pool, serveRoot, VIEWPORTS[0], outDir,
          // 批42 T2：rename-leak 也走 rename 腿（否则只跑 hidden，断言全绿=假绿）
          { only: ['rename-stale', 'rename-leak'].includes(args.mutate) ? 'rename' : 'hidden' });
      result.assertions.push(...run.assertions);
    } else {
      for (const vp of VIEWPORTS) {
        const manage = await runManage(pool, serveRoot, vp, outDir);
        const space = await runSpace(pool, serveRoot, vp, outDir);
        result.assertions.push(...manage.assertions, ...space.assertions);
        result.screenshots.push(...manage.screenshots, ...space.screenshots);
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
    process.stderr.write(`[b40-ui] batch post=${result.legs.post.assertions.length} `
      + `mutations=${MUTS.map((v) => `${v}:${result.legs[v].mutationRed}`).join(',')}\n`);
    return finish(result.ok ? 0 : 1);
  }
  if (args.mode === 'mutate') {
    const watched = result.assertions.filter((a) => a.id.startsWith('B40-UI-'));
    result.mutationRed = watched.length > 0 && watched.some((a) => !a.ok);
    result.redIds = watched.filter((a) => !a.ok).map((a) => a.id);
    const failed = result.assertions.filter((a) => !a.ok).map((a) => a.id);
    process.stderr.write(`[b40-ui] mutate=${args.mutate} assertions=${result.assertions.length} `
      + `failed=${failed.join(',') || 'none'} mutationRed=${result.mutationRed}\n`);
    return finish(1);
  }
  const failed = result.assertions.filter((a) => !a.ok);
  process.stderr.write(`[b40-ui] post assertions=${result.assertions.length} `
    + `failed=${failed.map((a) => a.id).join(',') || 'none'}\n`);
  return finish(failed.length ? 1 : 0);
}
main().catch((err) => {
  process.stdout.write(`__B40_RESULT__=${JSON.stringify({ probe: PROBE, ok: false, exit: 1,
    error: String(err && err.message ? err.message : err) })}\n`);
  process.exit(1);
});

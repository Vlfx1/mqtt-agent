#!/usr/bin/env node
/**
 * b43_redesign_helpers.cjs —— 批60 T2 自 b43_webui_redesign_probe.cjs 拆出的纯 helper
 * （颜色/对比度/CSS 变量解析/变异副本/主题快照/夹具；入口与 CLI 契约留在主探针）。
 */
'use strict';
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const H = require('./b28_cdp_harness.cjs');

const SCREENSHOT_NAMES = [
  'b43-desktop-light.png', 'b43-desktop-dark.png',
  'b43-mobile-light.png', 'b43-mobile-dark.png',
];
const SHELL_LIGHT = {
  '--shell-sidebar': '#eeeef0', '--shell-stream': '#fafafa', '--shell-seats': '#f3f3f5',
  '--shell-divider': '#e1e1e5', '--shell-head': '#fafafa', '--shell-input': '#ffffff',
  '--scrollbar-thumb': '#c8cad0',
};
const SHELL_DARK = {
  '--shell-sidebar': '#2c2c2e', '--shell-stream': '#1e1e20', '--shell-seats': '#262628',
  '--shell-divider': '#2f2f32', '--shell-head': '#1e1e20', '--shell-input': '#252527',
  '--scrollbar-thumb': '#454548',
};
const TOKEN_NAMES = Object.keys(SHELL_LIGHT);

function add(list, id, ok, detail) {
  list.push({ id, ok: Boolean(ok), detail: String(detail) });
}
function hexToRgb(hex) {
  const h = String(hex || '').trim().replace(/^#/, '');
  if (!/^[0-9a-fA-F]{6}$/.test(h)) return null;
  return [0, 2, 4].map((i) => parseInt(h.slice(i, i + 2), 16));
}
function rgbStr(hex) {
  const rgb = hexToRgb(hex);
  return rgb ? `rgb(${rgb[0]}, ${rgb[1]}, ${rgb[2]})` : '';
}
function luminance(hex) {
  const rgb = hexToRgb(hex);
  if (!rgb) return NaN;
  const lin = rgb.map((c) => {
    const s = c / 255;
    return s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * lin[0] + 0.7152 * lin[1] + 0.0722 * lin[2];
}
function contrast(a, b) {
  const la = luminance(a);
  const lb = luminance(b);
  if (!Number.isFinite(la) || !Number.isFinite(lb)) return 0;
  return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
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
async function capture(cdp, file) {
  const r = await cdp.send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false });
  fs.writeFileSync(file, Buffer.from(r.data, 'base64'));
}
function cssBlock(text, re) {
  const m = re.exec(text);
  if (!m) return '';
  const i = text.indexOf('{', m.index);
  let depth = 0;
  for (let k = i; k < text.length; k += 1) {
    if (text[k] === '{') depth += 1;
    else if (text[k] === '}' && --depth === 0) return text.slice(i + 1, k);
  }
  return '';
}
function cssVars(block) {
  const out = {};
  const re = /(--[a-z0-9-]+)\s*:\s*([^;]+);/gi;
  let m;
  while ((m = re.exec(block))) out[m[1]] = m[2].trim().toLowerCase();
  return out;
}
function readTokens(serveRoot) {
  const text = fs.readFileSync(path.join(serveRoot, 'css', 'tokens.css'), 'utf8');
  const light = cssVars(cssBlock(text, /^:root\s*\{/m));
  const media = cssBlock(text, /@media\s*\(\s*prefers-color-scheme:\s*dark\s*\)\s*\{/);
  return {
    light,
    mediaDark: cssVars(cssBlock(media, /:root\s*\{/)),
    themeDark: cssVars(cssBlock(text, /:root\[data-theme="dark"\]\s*\{/)),
    themeLight: cssVars(cssBlock(text, /:root\[data-theme="light"\]\s*\{/)),
  };
}
function normColor(s) { return String(s || '').toLowerCase().replace(/\s+/g, ''); }
function prepareMutation(tree, variant) {
  const src = H.layoutOf(tree).webui;
  const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), `b43-redesign-mut-${variant}-`));
  const dst = path.join(tempRoot, 'webui');
  const fail = (msg) => {
    try { fs.rmSync(tempRoot, { recursive: true, force: true }); } catch { /* ignore */ }
    return { ok: false, error: msg };
  };
  try {
    fs.cpSync(src, dst, { recursive: true });
    if (variant === 'no-collapse') {
      const p = path.join(dst, 'js', 'pages', 'space_render.js');
      const before = fs.readFileSync(p, 'utf8');
      const anchor = 'applyDesktopSeats(readSeatsPref());';
      if (!before.includes(anchor)) return fail('no-collapse 变异前置失败：未找到桌面默认态读取锚点');
      fs.writeFileSync(p, before.replace(anchor, 'applyDesktopSeats(true);'), 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    const p = path.join(dst, 'css', 'layout.css');
    const before = fs.readFileSync(p, 'utf8');
    if (!before.includes('.seats__head {')) return fail('head-misalign 变异前置失败：layout.css 未找到 .seats__head');
    fs.writeFileSync(p, `${before}\n.seats__head { height: 52px !important;`
      + ' min-height: 52px !important; max-height: 52px !important; }\n', 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    return fail(`变异副本准备失败：${err.message || err}`);
  }
}
function makeFixture() {
  const state = { holdSse: false, failSse: false, held: [] };
  const json = (res, obj) => {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(obj));
  };
  const handle = (req, res, p) => {
    if (p === '/api/events/stream') {
      if (state.failSse) {
        res.writeHead(503, { 'Content-Type': 'text/plain', Connection: 'close' });
        res.end('sse-off');
        return true;
      }
      if (state.holdSse) { state.held.push(res); return true; }
      return false;
    }
    if (p === '/api/health') {
      json(res, { ok: true, mqtt: 'connected', auth: { enabled: false }, version: '1.6.2', last_update: new Date().toISOString() });
      return true;
    }
    if (p === '/api/admin/update/status') {
      json(res, { state: 'idle', busy: false, versions: { current: '1.6.2', latest: '1.6.2', up_to_date: true }, rollback_candidates: [] });
      return true;
    }
    if (p === '/api/admin/update/retention') { json(res, { keep_n: 3 }); return true; }
    if (p === '/api/admin/mcp/overview') {
      json(res, { ok: true, auth: { enabled: false }, tokens_corrupt: false, pending: { cap: 5, ttl_s: 300, items: [] }, tokens: [] });
      return true;
    }
    if (p === '/api/metrics') {
      json(res, { buckets: [], buckets_by_ns: [], by_ns: {}, by_seat: {}, online_rate: {} });
      return true;
    }
    if (p === '/api/events') { json(res, { events: [], total: 0, anchor_used: null, has_more: false }); return true; }
    return false;
  };
  return { handle, state };
}
async function setViewport(cdp, width, height, mobile, dsf = 1) {
  await cdp.send('Emulation.setDeviceMetricsOverride', {
    width, height, deviceScaleFactor: dsf, mobile,
  });
  await H.sleep(260);
}
async function setTheme(cdp, scheme, manual) {
  await cdp.send('Emulation.setEmulatedMedia', {
    features: [{ name: 'prefers-color-scheme', value: scheme }],
  });
  if (manual === 'dark' || manual === 'light') {
    await evalJs(cdp, `document.documentElement.dataset.theme = '${manual}'`);
  } else {
    await evalJs(cdp, "document.documentElement.removeAttribute('data-theme')");
  }
  await H.sleep(120);
}
async function waitSpace(cdp, label, { waitSse = true } = {}) {
  await H.waitFor(async () => evalJs(cdp,
    "Boolean(document.querySelector('.group-panel')) && document.querySelectorAll('.group-msg').length >= 40"),
  15000, `${label} Space 首屏`);
  if (waitSse) {
    try {
      await H.waitFor(async () => evalJs(cdp,
        "Boolean(document.querySelector('.group-panel[data-sse-state=\"connected\"]'))"),
      8000, `${label} SSE connected`);
    } catch { /* 由 V-1-1 SSE 断言证红 */ }
  }
  await H.sleep(250);
}
async function freshPage(cdp, url) {
  await cdp.send('Page.navigate', { url: 'about:blank' });
  await H.sleep(80);
  await cdp.send('Page.navigate', { url });
}
async function readThemeSnapshot(cdp) {
  return evalJs(cdp, `(() => {
    const de = document.documentElement;
    const cs = getComputedStyle(de);
    const v = (n) => cs.getPropertyValue(n).trim().toLowerCase();
    const bg = (sel) => {
      const el = document.querySelector(sel);
      return el ? getComputedStyle(el).backgroundColor : null;
    };
    const vars = {};
    ${JSON.stringify(TOKEN_NAMES)}.forEach((n) => { vars[n] = v(n); });
    return {
      vars,
      bgSoft: v('--bg-soft'),
      text: v('--text'),
      text2: v('--text-2'),
      text3: v('--text-3'),
      accent: v('--accent-text'),
      fresh: v('--status-fresh'),
      stale: v('--status-stale'),
      bgs: {
        sidebar: bg('.sidebar'), topbar: bg('.topbar'), page: bg('.page--space'),
        panel: bg('.group-panel'), head: bg('.group-panel__head'),
        seats: bg('.seats'), seatsHead: bg('.seats__head'),
      },
    };
  })()`);
}
function checkThemeSnapshot(snap, expected, light, tk) {
  const bad = [];
  for (const n of TOKEN_NAMES) {
    if (String(snap.vars[n] || '') !== expected[n]) bad.push(`${n}=${snap.vars[n]}≠${expected[n]}`);
  }
  for (const [field, token] of [
    ['bgSoft', '--bg-soft'], ['text', '--text'], ['text2', '--text-2'],
    ['text3', '--text-3'], ['accent', '--accent-text'], ['fresh', '--status-fresh'],
    ['stale', '--status-stale'],
  ]) {
    if (snap[field] !== tk[token]) bad.push(`${token}=${snap[field]}≠${tk[token]}`);
  }
  const wantBgs = {
    sidebar: expected['--shell-sidebar'], topbar: expected['--shell-stream'],
    page: expected['--shell-stream'], panel: expected['--shell-stream'],
    head: expected['--shell-head'], seats: expected['--shell-seats'],
    seatsHead: expected['--shell-seats'],
  };
  for (const [k, hex] of Object.entries(wantBgs)) {
    if (snap.bgs[k] !== rgbStr(hex)) bad.push(`bg.${k}=${snap.bgs[k]}≠${rgbStr(hex)}`);
  }
  return bad;
}
function contrastSummary(snap) {
  const fgs = {
    text: snap.text, 'text-2': snap.text2, 'text-3': snap.text3,
    'accent-text': snap.accent, fresh: snap.fresh, stale: snap.stale,
  };
  const bgs = {
    sidebar: snap.vars['--shell-sidebar'], stream: snap.vars['--shell-stream'],
    seats: snap.vars['--shell-seats'],
  };
  let min = Infinity;
  let worst = '';
  const fails = [];
  for (const [fn, fv] of Object.entries(fgs)) {
    for (const [bn, bv] of Object.entries(bgs)) {
      const ratio = contrast(fv, bv);
      if (ratio < min) { min = ratio; worst = `${fn} on ${bn}=${ratio.toFixed(2)}`; }
      if (ratio < 4.5) fails.push(`${fn} on ${bn}=${ratio.toFixed(2)}`);
    }
  }
  return { min, worst, fails };
}


module.exports = {
  SCREENSHOT_NAMES, SHELL_LIGHT, SHELL_DARK, TOKEN_NAMES,
  add, hexToRgb, rgbStr, luminance, contrast, evalJs, capture,
  cssBlock, cssVars, readTokens, normColor, prepareMutation, makeFixture,
  setViewport, setTheme, waitSpace, freshPage, readThemeSnapshot,
  checkThemeSnapshot, contrastSummary,
};

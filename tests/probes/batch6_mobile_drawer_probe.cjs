#!/usr/bin/env node
/**
 * 批6 W1 移动端抽屉探针（zcode-exp 夹具/复验席）。
 *
 * 真实浏览器 CDP 三态探针：本机 Edge/Chrome headless + Node 内置 WebSocket。
 * 零 npm 依赖，只 require node: 内置模块。
 *
 * 用法：
 *   node batch6_mobile_drawer_probe.cjs --pre [dir]
 *   node batch6_mobile_drawer_probe.cjs --post [dir]
 *   node batch6_mobile_drawer_probe.cjs --mutation [dir]
 *   node batch6_mobile_drawer_probe.cjs --help
 *
 * dir 缺省 = 脚本所在目录（向上最多找 3 层，需含 code/webui/index.html 与 code/common_config.py）。
 * 退出码：0=全绿；1=有断言红（--pre/--mutation 的预期红也走 1）；3=环境不可用。
 * stdout 最后一行固定为 __B6_RESULT__={单行 JSON}。
 */
'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const crypto = require('node:crypto');
const { spawn, execFileSync } = require('node:child_process');

const PROBE = 'batch6_mobile_drawer_probe';
const LEGACY_PRE_VERSION = '1.4.0';   // 批60 T2：post/mutation 改为动态读树内 MQTT_AGENT_VERSION（退锚）
const DEFAULT_BROWSER = 'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe';
const ALT_BROWSERS = [
  'C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe',
  'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',
];
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const EDGE_FLAGS = [
  '--disable-component-update',
  '--disable-background-networking',
  '--disk-cache-size=1',
  '--disable-crash-reporter',
  '--no-crash-upload',
];

function edgeTempRoot() {
  return process.env.MQTT_MATRIX_TMP || process.env.TEMP || os.tmpdir();
}

function removeDir(dir) {
  if (!dir) return;
  try {
    fs.rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 250 });
  } catch { /* ignore */ }
}

function killProfileBrowser(userDir) {
  if (!userDir || process.platform !== 'win32') return;
  try {
    execFileSync('powershell', ['-NoProfile', '-Command',
      'Get-CimInstance Win32_Process | Where-Object { '
      + "($_.Name -eq 'msedge.exe' -or $_.Name -eq 'chrome.exe') -and "
      + "$_.CommandLine -like ('*' + $env:PROBE_USERDIR + '*') } | "
      + 'ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }'],
    { stdio: 'ignore', timeout: 6000, env: { ...process.env, PROBE_USERDIR: userDir } });
  } catch { /* ignore */ }
}

async function cleanupProfileDir(dir) {
  if (!dir) return true;
  for (let i = 0; i < 3; i += 1) {
    if (!fs.existsSync(dir)) return true;
    killProfileBrowser(dir);
    await sleep(i === 0 ? 150 : 300);
    removeDir(dir);
    if (!fs.existsSync(dir)) return true;
    await sleep(300);
  }
  return !fs.existsSync(dir);
}

class EnvError extends Error {
  constructor(message) {
    super(message);
    this.name = 'EnvError';
    this.env = true;
  }
}

function printHelp() {
  process.stdout.write([
    '批6 W1 移动端抽屉探针（真实浏览器 CDP）',
    '',
    '用法:',
    '  node batch6_mobile_drawer_probe.cjs --pre [dir]',
    '  node batch6_mobile_drawer_probe.cjs --post [dir]',
    '  node batch6_mobile_drawer_probe.cjs --mutation [dir]',
    '  node batch6_mobile_drawer_probe.cjs --help',
    '',
    '  dir  被测树根（含 webui/index.html 与 common_config.py）；缺省=脚本所在目录',
    '        （若其中无 webui/，向上一级找，最多 3 层）。',
    '  三档互斥；缺省=--post。',
    '',
    '退出码: 0=全绿；1=有断言红（--pre/--mutation 预期红）；3=环境不可用。',
    '末行输出: __B6_RESULT__={json}',
    '',
  ].join('\n'));
}

function parseArgs(argv) {
  const out = { mode: 'post', dir: null, help: false, error: null };
  let modeFlag = null;
  for (const arg of argv) {
    if (arg === '--help' || arg === '-h') {
      out.help = true;
      continue;
    }
    if (arg === '--pre' || arg === '--post' || arg === '--mutation') {
      if (modeFlag) {
        out.error = `模式互斥：${modeFlag} 与 ${arg}`;
        return out;
      }
      modeFlag = arg;
      out.mode = arg.slice(2);
      continue;
    }
    if (arg.startsWith('-')) {
      out.error = `未知参数：${arg}`;
      return out;
    }
    if (out.dir) {
      out.error = `多余参数：${arg}`;
      return out;
    }
    out.dir = arg;
  }
  return out;
}

function layoutOf(tree) {
  // 批12 M2-B：源码布局 code/{*.py,webui/}；旧 flat 树仍兼容（pre 档对照用）。
  if (fs.existsSync(path.join(tree, 'code', 'common_config.py')) ||
      fs.existsSync(path.join(tree, 'code', 'common.py'))) {
    return { code: path.join(tree, 'code'), webui: path.join(tree, 'code', 'webui') };
  }
  return { code: tree, webui: path.join(tree, 'webui') };
}

function isTreeRoot(dir) {
  try {
    const lay = layoutOf(dir);
    return fs.existsSync(path.join(lay.webui, 'index.html'))
      && (fs.existsSync(path.join(lay.code, 'common_config.py'))
          || fs.existsSync(path.join(lay.code, 'common.py')));
  } catch {
    return false;
  }
}

function resolveTree(dirArg) {
  if (dirArg) {
    const d = path.resolve(dirArg);
    return isTreeRoot(d) ? d : null;
  }
  let cur = __dirname;
  for (let i = 0; i <= 3; i += 1) {
    if (isTreeRoot(cur)) return cur;
    const parent = path.dirname(cur);
    if (parent === cur) break;
    cur = parent;
  }
  return null;
}

function readVersion(tree) {
  try {
    const codeDir = layoutOf(tree).code;
  const verFile = fs.existsSync(path.join(codeDir, 'common_config.py'))
    ? path.join(codeDir, 'common_config.py') : path.join(codeDir, 'common.py');
  const text = fs.readFileSync(verFile, 'utf8');
    const m = text.match(/^MQTT_AGENT_VERSION\s*=\s*["']([^"']+)["']/m);
    return m ? m[1] : null;
  } catch {
    return null;
  }
}

function findBrowser() {
  if (process.env.WEBUI_BROWSER) {
    return fs.existsSync(process.env.WEBUI_BROWSER) ? process.env.WEBUI_BROWSER : null;
  }
  for (const p of [DEFAULT_BROWSER, ...ALT_BROWSERS]) {
    if (fs.existsSync(p)) return p;
  }
  return null;
}

function md5File(file) {
  try {
    return crypto.createHash('md5').update(fs.readFileSync(file)).digest('hex');
  } catch {
    return null;
  }
}

function braceRange(text, openIdx) {
  if (text[openIdx] !== '{') return null;
  let depth = 0;
  for (let i = openIdx; i < text.length; i += 1) {
    if (text[i] === '{') depth += 1;
    else if (text[i] === '}') {
      depth -= 1;
      if (depth === 0) return { start: openIdx + 1, end: i };
    }
  }
  return null;
}

/** 在 ≤768px 媒体块里的 .sidebar 规则中找 z-index: 40; 返回原文中的绝对命中。 */
function findSidebarZ40(css) {
  const hits = [];
  const mediaRe = /@media\s*\(\s*max-width\s*:\s*768px\s*\)\s*\{/g;
  let mediaMatch;
  while ((mediaMatch = mediaRe.exec(css))) {
    const outerOpen = mediaMatch.index + mediaMatch[0].length - 1;
    const outer = braceRange(css, outerOpen);
    if (!outer) continue;
    const blockText = css.slice(outer.start, outer.end);
    const ruleRe = /(?:^|[\r\n])[ \t]*\.sidebar[ \t]*\{/g;
    let ruleMatch;
    while ((ruleMatch = ruleRe.exec(blockText))) {
      const localOpen = ruleMatch.index + ruleMatch[0].length - 1;
      const body = braceRange(blockText, localOpen);
      if (!body) continue;
      const bodyText = blockText.slice(body.start, body.end);
      const zm = /z-index\s*:\s*40\s*;/.exec(bodyText);
      if (zm) {
        hits.push({
          start: outer.start + body.start + zm.index,
          length: zm[0].length,
          text: zm[0],
        });
      }
    }
  }
  return hits;
}

function startServer(root) {
  const rootResolved = path.resolve(root);
  const srv = http.createServer((req, res) => {
    let urlPath;
    try {
      urlPath = decodeURIComponent((req.url || '/').split('?')[0]);
    } catch {
      res.writeHead(400);
      res.end('bad url');
      return;
    }
    if (urlPath === '/') urlPath = '/index.html';
    const fp = path.resolve(path.join(rootResolved, urlPath));
    const lowerRoot = rootResolved.toLowerCase();
    const lowerFp = fp.toLowerCase();
    if (lowerFp !== lowerRoot && !lowerFp.startsWith(lowerRoot + path.sep.toLowerCase())) {
      res.writeHead(403);
      res.end('forbidden');
      return;
    }
    fs.readFile(fp, (err, buf) => {
      if (err) {
        res.writeHead(404);
        res.end('404');
        return;
      }
      res.writeHead(200, {
        'Content-Type': MIME[path.extname(fp).toLowerCase()] || 'application/octet-stream',
        'Cache-Control': 'no-store',
      });
      res.end(buf);
    });
  });
  return new Promise((resolve, reject) => {
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => resolve({ srv, port: srv.address().port }));
  });
}

function httpJson(url) {
  return new Promise((resolve, reject) => {
    const req = http.get(url, (res) => {
      let data = '';
      res.on('data', (chunk) => { data += chunk; });
      res.on('end', () => {
        try {
          resolve(JSON.parse(data));
        } catch (err) {
          reject(err);
        }
      });
    });
    req.on('error', reject);
    req.setTimeout(2000, () => req.destroy(new Error('http timeout')));
  });
}

async function waitFor(fn, timeoutMs, label) {
  const started = Date.now();
  let last = null;
  while (Date.now() - started < timeoutMs) {
    try {
      const value = await fn();
      if (value) return value;
    } catch (err) {
      if (err && err.env) throw err;
      last = err;
    }
    await sleep(120);
  }
  throw new Error(`waitFor 超时: ${label}${last ? ` (${last.message || last})` : ''}`);
}

function cdpClient(wsUrl) {
  let ws;
  try {
    ws = new WebSocket(wsUrl);
  } catch (err) {
    const e = new EnvError(`CDP WebSocket 创建失败: ${err.message || err}`);
    throw e;
  }
  let id = 0;
  const pending = new Map();
  const ready = new Promise((resolve, reject) => {
    ws.addEventListener('open', () => resolve());
    ws.addEventListener('error', () => reject(new EnvError('CDP WebSocket 连接失败')));
    ws.addEventListener('close', () => {
      for (const { reject: rej } of pending.values()) rej(new Error('CDP WebSocket 已关闭'));
      pending.clear();
    });
  });
  ws.addEventListener('message', (ev) => {
    let msg;
    try {
      msg = JSON.parse(ev.data);
    } catch {
      return;
    }
    if (!msg.id || !pending.has(msg.id)) return;
    const { resolve, reject, timer } = pending.get(msg.id);
    pending.delete(msg.id);
    clearTimeout(timer);
    if (msg.error) reject(new Error(JSON.stringify(msg.error)));
    else resolve(msg.result);
  });
  return {
    ready,
    send(method, params = {}) {
      return new Promise((resolve, reject) => {
        const mid = id + 1;
        id = mid;
        const timer = setTimeout(() => {
          pending.delete(mid);
          reject(new Error(`CDP 超时: ${method}`));
        }, 15000);
        pending.set(mid, { resolve, reject, timer });
        try {
          ws.send(JSON.stringify({ id: mid, method, params }));
        } catch (err) {
          clearTimeout(timer);
          pending.delete(mid);
          reject(err);
        }
      });
    },
    close() {
      try { ws.close(); } catch { /* ignore */ }
    },
  };
}

function addAssertion(assertions, id, ok, detail) {
  assertions.push({ id, ok: Boolean(ok), detail: String(detail) });
}

function formatState(s) {
  if (!s) return 'null';
  return `isOpen=${s.isOpen} backdropHidden=${s.backdropHidden} sidebarZ=${s.sidebarZ} backdropZ=${s.backdropZ} pos=${s.sidebarPosition} transform=${s.sidebarTransform} menuDisplay=${s.menuDisplay} hash=${s.hash}`;
}

function formatHit(h) {
  if (!h) return 'null';
  return `hit=${h.tag || '?'}#${h.id || ''}.${h.cls || ''} inSidebar=${h.inSidebar} inBackdrop=${h.inBackdrop}`;
}

async function waitForPageReady(evalJs) {
  await sleep(600);
  await waitFor(async () => {
    const ready = await evalJs(`(() => {
      const menu = document.querySelector('#menu-btn');
      const nav = document.querySelectorAll('.sidebar .nav-item');
      return document.readyState === 'complete' && !!menu && nav.length >= 3;
    })()`);
    return ready;
  }, 15000, 'app boot (#menu-btn / .sidebar .nav-item)');
  await sleep(300);
}

async function runBrowserAssertions({ cdp, assertions, browserPath }) {
  const evalJs = async (expression) => {
    const r = await cdp.send('Runtime.evaluate', {
      expression,
      returnByValue: true,
      awaitPromise: true,
    });
    if (r.exceptionDetails) {
      const desc = r.exceptionDetails.exception && r.exceptionDetails.exception.description;
      throw new Error(`页面 JS 异常: ${desc || r.exceptionDetails.text || JSON.stringify(r.exceptionDetails)}`);
    }
    return r.result ? r.result.value : undefined;
  };

  const clickAt = async (x, y) => {
    await cdp.send('Input.dispatchMouseEvent', { type: 'mouseMoved', x, y });
    await cdp.send('Input.dispatchMouseEvent', {
      type: 'mousePressed', x, y, button: 'left', clickCount: 1,
    });
    await cdp.send('Input.dispatchMouseEvent', {
      type: 'mouseReleased', x, y, button: 'left', clickCount: 1,
    });
    await sleep(420);
  };

  const pressEscape = async () => {
    await cdp.send('Input.dispatchKeyEvent', {
      type: 'keyDown', key: 'Escape', code: 'Escape',
      windowsVirtualKeyCode: 27, nativeVirtualKeyCode: 27,
    });
    await cdp.send('Input.dispatchKeyEvent', {
      type: 'keyUp', key: 'Escape', code: 'Escape',
      windowsVirtualKeyCode: 27, nativeVirtualKeyCode: 27,
    });
    await sleep(420);
  };

  const setViewport = async (width, height) => {
    await cdp.send('Emulation.setDeviceMetricsOverride', {
      width, height, deviceScaleFactor: 1, mobile: true,
    });
    await sleep(520);
  };

  const readState = () => evalJs(`(() => {
    const s = document.querySelector('#sidebar');
    const bd = document.querySelector('#sidebar-backdrop');
    const mb = document.querySelector('#menu-btn');
    if (!s || !bd) return null;
    const cs = getComputedStyle(s);
    return {
      isOpen: s.classList.contains('is-open'),
      backdropHidden: bd.hidden,
      sidebarZ: cs.zIndex,
      sidebarPosition: cs.position,
      sidebarTransform: cs.transform,
      backdropZ: getComputedStyle(bd).zIndex,
      menuDisplay: mb ? getComputedStyle(mb).display : null,
      hash: location.hash,
    };
  })()`);

  const menuRect = () => evalJs(`(() => {
    const b = document.querySelector('#menu-btn');
    if (!b) return null;
    const r = b.getBoundingClientRect();
    return { x: r.left + r.width / 2, y: r.top + r.height / 2, w: r.width, h: r.height, display: getComputedStyle(b).display };
  })()`);

  const navRect = () => evalJs(`(() => {
    const items = Array.from(document.querySelectorAll('.sidebar .nav-item'));
    const it = items.find((e) => e.textContent.trim() === '路由');
    if (!it) return null;
    const r = it.getBoundingClientRect();
    return { label: it.textContent.trim(), x: r.left + r.width / 2, y: r.top + r.height / 2, w: r.width, h: r.height };
  })()`);

  const hitAt = (x, y) => evalJs(`(() => {
    const e = document.elementFromPoint(${Number(x)}, ${Number(y)});
    const s = document.querySelector('#sidebar');
    if (!e) return { found: false, inSidebar: false, inBackdrop: false };
    return {
      found: true,
      tag: e.tagName,
      id: e.id || null,
      cls: String(e.className || ''),
      inSidebar: Boolean(s && s.contains(e)),
      inBackdrop: e.id === 'sidebar-backdrop',
    };
  })()`);

  const clickMaybe = async (rect) => {
    if (!rect || !(rect.w > 0) || !(rect.h > 0)) {
      throw new Error('目标元素不可点击（宽高为 0）');
    }
    await clickAt(rect.x, rect.y);
  };

  const ensureMenuClick = async () => {
    const r = await menuRect();
    await clickMaybe(r);
    return r;
  };

  // 初始 390x844
  await setViewport(390, 844);
  await waitForPageReady(evalJs);

  // ---------- V-1-1a ----------
  {
    let menu = await menuRect();
    if (!menu || menu.display === 'none') {
      addAssertion(assertions, 'V-1-1a', false, `#menu-btn 不可见: ${JSON.stringify(menu)}`);
    } else {
      await clickMaybe(menu);
      const opened = await readState();
      const nav = await navRect();
      if (!nav) throw new Error('侧栏无「路由」nav-item');
      const hitNav = await hitAt(nav.x, nav.y);
      const hitMenu = await hitAt(menu.x, menu.y);
      await clickMaybe(nav);
      const afterNav = await readState();
      const ok = Boolean(
        opened
        && opened.isOpen === true
        && opened.backdropHidden === false
        && hitNav && hitNav.inSidebar && !hitNav.inBackdrop
        && hitMenu && hitMenu.inSidebar && !hitMenu.inBackdrop
        && afterNav
        && afterNav.hash === '#/routes'
        && afterNav.isOpen === false
        && afterNav.backdropHidden === true,
      );
      addAssertion(assertions, 'V-1-1a', ok,
        `open: ${formatState(opened)} | navHit: ${formatHit(hitNav)} | menuHit: ${formatHit(hitMenu)} | afterNav: ${formatState(afterNav)}`);
    }
  }

  // ---------- V-1-1b ----------
  {
    let st = await readState();
    if (!st || !st.isOpen) {
      await ensureMenuClick();
      st = await readState();
    }
    const sidebarZ = st ? Number.parseInt(st.sidebarZ, 10) : NaN;
    const backdropZ = st ? Number.parseInt(st.backdropZ, 10) : NaN;
    const ok = Boolean(
      st
      && Number.isFinite(sidebarZ) && sidebarZ >= 40
      && Number.isFinite(backdropZ) && backdropZ === 35
      && sidebarZ > backdropZ,
    );
    addAssertion(assertions, 'V-1-1b', ok,
      `sidebarZ=${st && st.sidebarZ} backdropZ=${st && st.backdropZ} (要求 sidebarZ>=40、backdropZ==35 且 sidebarZ>backdropZ)`);
  }

  // ---------- V-1-1c ----------
  {
    let st = await readState();
    if (!st || !st.isOpen) {
      await ensureMenuClick();
      st = await readState();
    }
    const outside = await hitAt(350, 400);
    await clickAt(350, 400);
    const afterOutside = await readState();
    await ensureMenuClick();
    const reopened = await readState();
    await pressEscape();
    const afterEscape = await readState();
    await ensureMenuClick();
    const finalOpen = await readState();
    const ok = Boolean(
      outside && outside.inBackdrop && !outside.inSidebar
      && afterOutside && afterOutside.isOpen === false && afterOutside.backdropHidden === true
      && reopened && reopened.isOpen === true && reopened.backdropHidden === false
      && afterEscape && afterEscape.isOpen === false && afterEscape.backdropHidden === true
      && finalOpen && finalOpen.isOpen === true && finalOpen.backdropHidden === false,
    );
    addAssertion(assertions, 'V-1-1c', ok,
      `outsideHit: ${formatHit(outside)} | afterOutside: ${formatState(afterOutside)} | reopened: ${formatState(reopened)} | afterEscape: ${formatState(afterEscape)} | finalOpen: ${formatState(finalOpen)}`);
  }

  // ---------- V-1-2（桌面 850x844） ----------
  {
    await setViewport(850, 844);
    await pressEscape(); // 确保收起（R-2 已收时为空操作）
    const st = await readState();
    const nav = await navRect();
    const hit = nav ? await hitAt(nav.x, nav.y) : null;
    const ok = Boolean(
      st
      && st.sidebarPosition !== 'fixed'
      && st.sidebarTransform === 'none'
      && st.sidebarZ === '30'
      && st.backdropHidden === true
      && st.menuDisplay === 'none'
      && hit && hit.inSidebar && !hit.inBackdrop,
    );
    addAssertion(assertions, 'V-1-2', ok,
      `${formatState(st)} | navHit: ${formatHit(hit)} (要求 position!=fixed、transform=none、z-index=30、backdrop 隐藏、menu 隐藏、命中 #sidebar)`);
  }

  // ---------- V-1-2s（900x844 seats 边界腿） ----------
  {
    await setViewport(900, 844);
    let zs = null;
    let injectError = null;
    try {
      await evalJs(`(() => {
        document.body.insertAdjacentHTML('beforeend',
          '<div class="seats" id="__b6_seats"></div><div class="seats-backdrop" id="__b6_seats_bd"></div>');
        return true;
      })()`);
      await evalJs('new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(() => r(true))))');
      zs = await evalJs(`(() => {
        const a = document.getElementById('__b6_seats');
        const b = document.getElementById('__b6_seats_bd');
        if (!a || !b) return null;
        return { seatsZ: getComputedStyle(a).zIndex, backdropZ: getComputedStyle(b).zIndex };
      })()`);
    } catch (err) {
      injectError = err.message || String(err);
    } finally {
      try {
        await evalJs(`(() => {
          for (const id of ['__b6_seats', '__b6_seats_bd']) {
            const el = document.getElementById(id);
            if (el) el.remove();
          }
          return true;
        })()`);
      } catch { /* ignore */ }
    }
    const ok = Boolean(zs && zs.seatsZ === '40' && zs.backdropZ === '39');
    addAssertion(assertions, 'V-1-2s', ok,
      `seatsZ=${zs && zs.seatsZ} seatsBackdropZ=${zs && zs.backdropZ}${injectError ? ` injectError=${injectError}` : ''} (要求 40/39)`);
  }

  // ---------- V-2-1a（跨回不自动开） ----------
  {
    await setViewport(390, 844);
    const st = await readState();
    const ok = Boolean(st && st.isOpen === false && st.backdropHidden === true);
    addAssertion(assertions, 'V-2-1a', ok,
      `${formatState(st)} (要求 is-open=false 且 backdrop.hidden=true，不得自动展开)`);
  }

  // ---------- V-2-1（跨断点自动收起） ----------
  {
    let opened390 = null;
    try {
      await ensureMenuClick();
      opened390 = await readState();
    } catch (err) {
      opened390 = { error: err.message || String(err) };
    }
    await setViewport(850, 844);
    const st850 = await readState();
    const ok = Boolean(
      opened390 && opened390.isOpen === true
      && st850 && st850.isOpen === false && st850.backdropHidden === true,
    );
    addAssertion(assertions, 'V-2-1', ok,
      `openAt390=${formatState(opened390)} | after850=${formatState(st850)} (要求 390 展开后到 850 自动收起)`);
  }

  // ---------- V-2-1b（跨回后可再开） ----------
  {
    await setViewport(390, 844);
    const back = await readState();
    const wasClosed = Boolean(back && back.isOpen === false && back.backdropHidden === true);
    let reopened = null;
    let hit = null;
    try {
      await ensureMenuClick();
      reopened = await readState();
      const nav = await navRect();
      hit = nav ? await hitAt(nav.x, nav.y) : null;
    } catch (err) {
      reopened = { error: err.message || String(err) };
    }
    const z = reopened ? Number.parseInt(reopened.sidebarZ, 10) : NaN;
    const ok = Boolean(
      wasClosed
      && reopened && reopened.isOpen === true
      && Number.isFinite(z) && z >= 40
      && hit && hit.inSidebar && !hit.inBackdrop,
    );
    addAssertion(assertions, 'V-2-1b', ok,
      `back390: ${formatState(back)} | reopened: ${formatState(reopened)} | navHit: ${formatHit(hit)} (要求跨回后仍关闭、再点可开且 z>=40、命中 #sidebar)`);
  }

  // 收尾：关掉抽屉
  try {
    await pressEscape();
  } catch { /* ignore */ }
}

function prepareMutation(tree, version) {
  const layoutPath = path.join(layoutOf(tree).webui, 'css', 'layout.css');
  const hashBefore = md5File(layoutPath);
  const hashAfter = md5File(layoutPath);
  const base = {
    applied: null,
    mutationRed: false,
    restored: hashBefore !== null && hashBefore === hashAfter,
    treeHashBefore: hashBefore,
    treeHashAfter: hashAfter,
  };
  if (!version || !/^\d+\.\d+\.\d+$/.test(String(version))) {
    return {
      ok: false,
      error: `mutation 前置失败：树版本不可读（${version}；${tree}）`,
      base,
    };
  }
  if (!fs.existsSync(layoutPath)) {
    return {
      ok: false,
      error: `mutation 前置失败：缺 ${layoutPath}`,
      base,
    };
  }
  let css;
  try {
    css = fs.readFileSync(layoutPath, 'utf8');
  } catch (err) {
    return {
      ok: false,
      error: `mutation 前置失败：读 layout.css 失败：${err.message || err}`,
      base,
    };
  }
  const hits = findSidebarZ40(css);
  if (hits.length !== 1) {
    return {
      ok: false,
      error: `mutation 前置失败：≤768 的 .sidebar 块内 z-index:40; 命中 ${hits.length} 处（要求恰好 1 处）`,
      base,
    };
  }
  const hit = hits[0];
  const mutated = `${css.slice(0, hit.start)}z-index: 30;${css.slice(hit.start + hit.length)}`;
  const tempRoot = fs.mkdtempSync(path.join(edgeTempRoot(), 'b6w1-mutation-'));
  const src = layoutOf(tree).webui;
  const dst = path.join(tempRoot, 'webui');
  try {
    fs.cpSync(src, dst, { recursive: true });
    fs.writeFileSync(path.join(dst, 'css', 'layout.css'), mutated, 'utf8');
  } catch (err) {
    removeDir(tempRoot);
    return {
      ok: false,
      error: `mutation 副本准备失败：${err.message || err}`,
      base,
    };
  }
  return {
    ok: true,
    serveRoot: dst,
    tempRoot,
    layoutPath,
    base: { ...base, applied: 'sidebar-z30' },
  };
}

async function main() {
  const parsed = parseArgs(process.argv.slice(2));
  if (parsed.help) {
    printHelp();
    process.exitCode = 0;
    return;
  }

  const result = {
    probe: PROBE,
    mode: parsed.mode,
    ok: false,
    exit: 1,
    version: null,
    expectedVersion: null,
    browser: null,
    tree: null,
    assertions: [],
  };
  if (parsed.mode === 'mutation') {
    result.mutation = {
      applied: null,
      mutationRed: false,
      restored: false,
      treeHashBefore: null,
      treeHashAfter: null,
    };
  }

  const finish = async (code, error) => {
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (parsed.error) result.error = parsed.error;
    const line = `__B6_RESULT__=${JSON.stringify(result)}\n`;
    await new Promise((resolve) => process.stdout.write(line, resolve));
    process.exit(code);
  };

  if (parsed.error) {
    process.stderr.write(`[b6] ${parsed.error}\n`);
    await finish(3, parsed.error);
    return;
  }

  const tree = resolveTree(parsed.dir);
  if (!tree) {
    const msg = parsed.dir
      ? `被测树无效：${path.resolve(parsed.dir)}（需含 code/webui/index.html 与 code/common_config.py）`
      : `未找到被测树（从 ${__dirname} 向上 3 层均无 code/webui/index.html + code/common_config.py）`;
    process.stderr.write(`[b6] ${msg}\n`);
    await finish(3, msg);
    return;
  }
  result.tree = tree;
  result.version = readVersion(tree);
  // 批60 T2：post/mutation 动态取树内真源版本（去静态字面量，退第三锚）；
  // pre 档对照旧 flat 树仍钉 LEGACY_PRE_VERSION='1.4.0'。
  result.expectedVersion = parsed.mode === 'pre'
    ? LEGACY_PRE_VERSION : result.version;

  addAssertion(
    result.assertions,
    'VERSION',
    Boolean(result.version) && result.version === result.expectedVersion,
    `MQTT_AGENT_VERSION=${result.version} expected=${result.expectedVersion}`,
  );

  if (typeof WebSocket !== 'function') {
    const msg = `Node ${process.version} 无全局 WebSocket（需 Node >= 22）`;
    process.stderr.write(`[b6] ${msg}\n`);
    await finish(3, msg);
    return;
  }

  const browserPath = findBrowser();
  if (!browserPath) {
    const msg = process.env.WEBUI_BROWSER
      ? `浏览器不可用：WEBUI_BROWSER=${process.env.WEBUI_BROWSER} 不存在`
      : `浏览器不可用：未找到 Edge/Chrome（可用 WEBUI_BROWSER 覆盖）`;
    process.stderr.write(`[b6] ${msg}\n`);
    await finish(3, msg);
    return;
  }
  result.browser = browserPath;

  let mutationPrep = null;
  if (parsed.mode === 'mutation') {
    mutationPrep = prepareMutation(tree, result.version);
    result.mutation = { ...result.mutation, ...mutationPrep.base };
    if (!mutationPrep.ok) {
      process.stderr.write(`[b6] ${mutationPrep.error}\n`);
      await finish(1, mutationPrep.error);
      return;
    }
    result.mutation.applied = 'sidebar-z30';
  }

  const serveRoot = mutationPrep ? mutationPrep.serveRoot : layoutOf(tree).webui;
  let server = null;
  let child = null;
  let userDir = null;
  const failedDirs = new Set();
  let cdp = null;
  let browserVersion = null;
  let runError = null;
  let envError = null;

  const cleanup = async () => {
    if (cdp) {
      try {
        await Promise.race([
          cdp.send('Browser.close').catch(() => {}),
          sleep(1500),
        ]);
      } catch { /* ignore */ }
      try { cdp.close(); } catch { /* ignore */ }
      cdp = null;
    }
    if (child && child.pid) {
      try {
        execFileSync('taskkill', ['/PID', String(child.pid), '/T', '/F'], { stdio: 'ignore' });
      } catch { /* ignore */ }
    }
    if (server) {
      try { server.close(); } catch { /* ignore */ }
    }
    await sleep(300);
    const allDirs = new Set(failedDirs);
    if (userDir) allDirs.add(userDir);
    for (const dir of allDirs) {
      const gone = await cleanupProfileDir(dir);
      if (gone) {
        failedDirs.delete(dir);
        if (userDir === dir) userDir = null;
      }
    }
    if (mutationPrep && mutationPrep.tempRoot) {
      for (let i = 0; i < 3 && fs.existsSync(mutationPrep.tempRoot); i += 1) {
        removeDir(mutationPrep.tempRoot);
        if (fs.existsSync(mutationPrep.tempRoot)) await sleep(300);
      }
      mutationPrep.tempRoot = null;
    }
  };

  try {
    const started = await startServer(serveRoot);
    server = started.srv;
    let info = null;
    let lastStartErr = null;
    let debugPort = 0;
    for (let attempt = 1; attempt <= 3 && !info; attempt += 1) {
      await cleanupProfileDir(userDir);
      if (userDir && !fs.existsSync(userDir)) userDir = null;
      if (child && child.pid) {
        try {
          execFileSync('taskkill', ['/PID', String(child.pid), '/T', '/F'], { stdio: 'ignore' });
        } catch { /* ignore */ }
      }
      child = null;
      debugPort = 35000 + Math.floor(Math.random() * 10000);
      userDir = fs.mkdtempSync(path.join(edgeTempRoot(), 'b6w1-edge-'));
      failedDirs.add(userDir);
      let spawnError = null;
      try {
        child = spawn(browserPath, [
          '--headless=new',
          '--disable-gpu',
          '--disable-extensions',
          '--no-first-run',
          '--no-default-browser-check',
          '--remote-allow-origins=*',
          ...EDGE_FLAGS,
          `--user-data-dir=${userDir}`,
          `--remote-debugging-port=${debugPort}`,
          '--window-size=390,844',
          'about:blank',
        ], { stdio: 'ignore' });
      } catch (err) {
        throw new EnvError(`浏览器启动失败：${err.message || err}`);
      }
      child.on('error', (err) => { spawnError = err; });
      try {
        info = await waitFor(async () => {
          if (spawnError) throw new EnvError(`浏览器启动失败：${spawnError.message || spawnError}`);
          // ⚠️ Edge 157+ 的启动 stub 会立刻 exit 0，真实浏览器进程继续运行且 DevTools
          // 端口可用（2026-11-20 实测）。判环境可用性以 /json/version 轮询为准；
          // 隔离 HOME 下首次冷启动可较慢，失败重试并清旧 profile。
          try {
            return await httpJson(`http://127.0.0.1:${debugPort}/json/version`);
          } catch {
            return null;
          }
        }, 15000, `DevTools /json/version (attempt ${attempt})`);
      } catch (err) {
        lastStartErr = err;
        try {
          if (child && child.pid) {
            execFileSync('taskkill', ['/PID', String(child.pid), '/T', '/F'], { stdio: 'ignore' });
          }
        } catch { /* ignore */ }
        child = null;
        await cleanupProfileDir(userDir);
        if (userDir && !fs.existsSync(userDir)) userDir = null;
        await sleep(300);
      }
    }
    if (!info) {
      throw new EnvError(`DevTools 启动失败（3 次重试）：${lastStartErr ? lastStartErr.message : 'unknown'}`);
    }
    browserVersion = info && info.Browser ? String(info.Browser) : null;

    const list = await waitFor(async () => {
      const targets = await httpJson(`http://127.0.0.1:${debugPort}/json/list`);
      const page = Array.isArray(targets) ? targets.find((t) => t.type === 'page') : null;
      return page || null;
    }, 10000, 'DevTools page target');

    try {
      cdp = cdpClient(list.webSocketDebuggerUrl);
      await cdp.ready;
    } catch (err) {
      throw err && err.env ? err : new EnvError(`CDP 连接失败：${err.message || err}`);
    }
    await cdp.send('Page.enable');
    await cdp.send('Runtime.enable');
    await cdp.send('Emulation.setDeviceMetricsOverride', {
      width: 390, height: 844, deviceScaleFactor: 1, mobile: true,
    });
    await cdp.send('Page.navigate', { url: `http://127.0.0.1:${started.port}/index.html` });

    await runBrowserAssertions({ cdp, assertions: result.assertions, browserPath });
  } catch (err) {
    if (err && err.env) envError = err;
    else runError = err;
  } finally {
    await cleanup();
  }

  result.browserVersion = browserVersion;

  if (parsed.mode === 'mutation') {
    const layoutPath = path.join(layoutOf(tree).webui, 'css', 'layout.css');
    const hashAfter = md5File(layoutPath);
    result.mutation.treeHashAfter = hashAfter;
    result.mutation.restored = result.mutation.treeHashBefore !== null
      && result.mutation.treeHashBefore === hashAfter;
    if (envError || runError) {
      result.mutation.mutationRed = false;
    } else {
      const a = result.assertions.find((x) => x.id === 'V-1-1a');
      const b = result.assertions.find((x) => x.id === 'V-1-1b');
      result.mutation.mutationRed = !(a && a.ok && b && b.ok);
    }
  }

  if (envError) {
    process.stderr.write(`[b6] 环境不可用：${envError.message}\n`);
    await finish(3, envError.message);
    return;
  }
  if (runError) {
    process.stderr.write(`[b6] 探针执行错误：${runError.stack || runError.message || runError}\n`);
    await finish(1, runError.message || String(runError));
    return;
  }

  const allGreen = result.assertions.every((a) => a.ok);
  const code = parsed.mode === 'mutation' ? 1 : (allGreen ? 0 : 1);
  const failed = result.assertions.filter((a) => !a.ok).map((a) => a.id);
  process.stderr.write(`[b6] mode=${parsed.mode} version=${result.version} assertions=${result.assertions.length} failed=${failed.join(',') || 'none'}${parsed.mode === 'mutation' ? ` mutationRed=${result.mutation.mutationRed} restored=${result.mutation.restored}` : ''}\n`);
  await finish(code);
}

main().catch((err) => {
  process.stderr.write(`[b6] 未捕获错误：${err && err.stack ? err.stack : err}\n`);
  const result = {
    probe: PROBE,
    mode: 'post',
    ok: false,
    exit: 1,
    version: null,
    browser: null,
    tree: null,
    assertions: [],
    error: String(err && err.message ? err.message : err),
  };
  const line = `__B6_RESULT__=${JSON.stringify(result)}\n`;
  process.stdout.write(line, () => process.exit(1));
});

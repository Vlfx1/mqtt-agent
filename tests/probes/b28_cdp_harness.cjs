#!/usr/bin/env node
/**
 * b28 探针 CDP 底座（批34 4a 五拆：入口/断言模块共用）。
 *
 * 职责：参数/树解析、浏览器与 CDP 生命周期、mock 服务端装配、mutation 副本。
 * 断言逻辑一律放 b28_assert_*.cjs；本文件不含任何业务断言。
 * 行数预算：≤550（spec P-3）。
 */
'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const { spawn, execFileSync } = require('node:child_process');

const PROBE = 'b28_webui_ui_probe';
const DEFAULT_BROWSER = 'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe';
const ALT_BROWSERS = [
  'C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe',
  'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',
];

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const EDGE_FLAGS = [
  '--disable-component-update', '--disable-background-networking',
  '--disk-cache-size=1', '--disable-crash-reporter', '--no-crash-upload',
];

function edgeTempRoot() {
  return process.env.MQTT_MATRIX_TMP || process.env.TEMP || os.tmpdir();
}

// 批52 T1：矩阵隔离把 USERPROFILE/HOME 指向新空目录，Windows Edge 首次启动会慢到
// >10s；预建三个基础 AppData 目录后首启即 <1s，避免无谓的启动重试与多余冷启。
function ensureEdgeAppData() {
  if (!process.env.MQTT_MATRIX_TMP) return;
  const home = process.env.USERPROFILE || process.env.HOME;
  if (!home) return;
  for (const rel of [['AppData', 'Local'], ['AppData', 'LocalLow'], ['AppData', 'Roaming']]) {
    try { fs.mkdirSync(path.join(home, ...rel), { recursive: true }); } catch { /* ignore */ }
  }
}

let activeLegPool = null;
function setActiveLegPool(pool) { activeLegPool = pool; }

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
    'b28 T1 WebUI 视觉/交互探针（真实浏览器 CDP）',
    '',
    '用法:',
    '  node b28_webui_ui_probe.cjs --post [dir]',
    '  node b28_webui_ui_probe.cjs --batch [dir]',
    '  node b28_webui_ui_probe.cjs --mutation [dir]',
    '',
    '  dir  被测树根（含 code/webui/index.html）；缺省=脚本所在目录（向上 3 层）',
    '  退出码: 0=全绿；1=断言红（mutation 预期红）；3=环境不可用。',
    '  末行: __B28_UI_RESULT__={json}',
    '',
  ].join('\n'));
}

function parseArgs(argv) {
  const out = { mode: 'post', dir: null, help: false, error: null };
  let modeFlag = null;
  for (const arg of argv) {
    if (arg === '--help' || arg === '-h') { out.help = true; continue; }
    if (arg === '--post' || arg === '--mutation' || arg === '--batch') {
      if (modeFlag) { out.error = `模式互斥：${modeFlag} 与 ${arg}`; return out; }
      modeFlag = arg;
      out.mode = arg.slice(2);
      continue;
    }
    if (arg.startsWith('-')) { out.error = `未知参数：${arg}`; return out; }
    if (out.dir) { out.error = `多余参数：${arg}`; return out; }
    out.dir = arg;
  }
  return out;
}

function layoutOf(tree) {
  if (fs.existsSync(path.join(tree, 'code', 'common_config.py')) ||
      fs.existsSync(path.join(tree, 'code', 'common.py'))) {
    return { code: path.join(tree, 'code'), webui: path.join(tree, 'code', 'webui') };
  }
  return { code: tree, webui: path.join(tree, 'webui') };
}

function isTreeRoot(dir) {
  try {
    const lay = layoutOf(dir);
    return fs.existsSync(path.join(lay.webui, 'index.html'));
  } catch { return false; }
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

function findBrowser() {
  if (process.env.WEBUI_BROWSER) {
    return fs.existsSync(process.env.WEBUI_BROWSER) ? process.env.WEBUI_BROWSER : null;
  }
  for (const p of [DEFAULT_BROWSER, ...ALT_BROWSERS]) {
    if (fs.existsSync(p)) return p;
  }
  return null;
}

// 批33 T4：mock 服务端已抽至 b28_mock_server.cjs（本文件行数预算）
const { startServer } = require('./b28_mock_server.cjs');

function httpJson(url) {
  return new Promise((resolve, reject) => {
    const req = http.get(url, (res) => {
      let data = '';
      res.on('data', (c) => { data += c; });
      res.on('end', () => {
        try { resolve(JSON.parse(data)); } catch (e) { reject(e); }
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
      const v = await fn();
      if (v) return v;
    } catch (err) {
      if (err && err.env) throw err;
      last = err;
    }
    await sleep(100);
  }
  throw new Error(`waitFor 超时: ${label}${last ? ` (${last.message || last})` : ''}`);
}

function cdpClient(wsUrl) {
  let ws;
  try { ws = new WebSocket(wsUrl); } catch (err) {
    throw new EnvError(`CDP WebSocket 创建失败: ${err.message || err}`);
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
    try { msg = JSON.parse(ev.data); } catch { return; }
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
        id += 1;
        const mid = id;
        const timer = setTimeout(() => {
          pending.delete(mid);
          reject(new Error(`CDP 超时: ${method}`));
        }, 15000);
        pending.set(mid, { resolve, reject, timer });
        try { ws.send(JSON.stringify({ id: mid, method, params })); } catch (err) { clearTimeout(timer); pending.delete(mid); reject(err); }
      });
    },
    close() { try { ws.close(); } catch { /* ignore */ } },
  };
}

function add(assertions, id, ok, detail) {
  assertions.push({ id, ok: Boolean(ok), detail: String(detail) });
}

/** 断言模块共用的页面操作上下文（串行共享同一页面态）。 */
function makeCtx(cdp) {
  const evalJs = async (expression) => {
    const r = await cdp.send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
    if (r.exceptionDetails) {
      const desc = r.exceptionDetails.exception && r.exceptionDetails.exception.description;
      throw new Error(`页面 JS 异常: ${desc || r.exceptionDetails.text || ''}`);
    }
    return r.result ? r.result.value : undefined;
  };
  const setViewport = async (width, height, mobile, opts = {}) => {
    await cdp.send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile });
    if (opts.touch === true) {
      await cdp.send('Emulation.setTouchEmulationEnabled', { enabled: true, maxTouchPoints: 5 });
    } else if (opts.touch === false) {
      await cdp.send('Emulation.setTouchEmulationEnabled', { enabled: false });
    }
    await sleep(320);
  };
  const key = async (k, code, vk) => {
    await cdp.send('Input.dispatchKeyEvent', { type: 'keyDown', key: k, code, windowsVirtualKeyCode: vk, nativeVirtualKeyCode: vk });
    await cdp.send('Input.dispatchKeyEvent', { type: 'keyUp', key: k, code, windowsVirtualKeyCode: vk, nativeVirtualKeyCode: vk });
    await sleep(120);
  };
  const click = async (expr) => {
    await evalJs(`(() => { const el = ${expr}; if (el) el.click(); return true; })()`);
    await sleep(260);
  };
  return { evalJs, setViewport, key, click };
}

// 批33 T2（V-2-2）：两套变异，互不影响——
//   hdr        ：.stream-filter 高度 26→80（既有红锚，打 HDR-*）
//   avatar     ：.group-msg--short 的 align-items 改回 flex-start（新红锚，打 SELF-AVATAR-symmetry-*）
//   avatar-geom：批34 4h 红锚——恢复高亮行旧盒模型并去掉非短行光学下移（打 V-4-8-*）
function prepareMutation(tree, variant = 'hdr') {
  const root = edgeTempRoot();
  const tempRoot = fs.mkdtempSync(path.join(root, `b28-t1-mutation-${variant}-`));
  const src = layoutOf(tree).webui;
  const dst = path.join(tempRoot, 'webui');
  try {
    fs.cpSync(src, dst, { recursive: true });
    const cssPath = path.join(dst, 'css', 'group.css');
    const before = fs.readFileSync(cssPath, 'utf8');
    if (variant === 'avatar') {
      const oldA = '.group-msg--short {\n  align-items: center;\n}';
      if (!before.includes(oldA)) {
        removeDir(tempRoot);
        return { ok: false, error: 'mutation 前置失败：group.css 未找到 .group-msg--short { align-items: center; }' };
      }
      fs.writeFileSync(cssPath,
        before.replace(oldA, '.group-msg--short {\n  align-items: flex-start;\n}'), 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    if (variant === 'avatar-geom') {
      const newBox = 'border-left: 0;\n  margin-left: 0;\n  padding-left: 8px;\n'
        + '  box-shadow: inset 0 0 0 1px var(--group-self-border);';
      const newTop = 'margin-top: var(--group-avatar-top-offset, 3px);';
      if (!before.includes(newBox) || !before.includes(newTop)) {
        removeDir(tempRoot);
        return { ok: false, error: 'mutation 前置失败：group.css 未找到 4h 新盒模型/光学下移块' };
      }
      const broken = before.replace(newBox,
        'border-left: 3px solid var(--accent);\n  padding-left: 10px;\n  margin-left: 2px;\n'
        + '  box-shadow: inset 0 0 0 1px var(--group-self-border);')
        .replace(newTop, 'margin-top: 0;');
      fs.writeFileSync(cssPath, broken, 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    // v1.0.1：旧 `.space-view-toggle` 已随视图切换退役，头部红锚改打
    // `.stream-filter`（顶栏三态筛选胶囊）——把 min-height 26→80 撑破紧凑约束，
    // HDR-*-height 断言（要求 ≤40px）必红。
    const old = '.stream-filter {\n  min-height: 26px;';
    if (!before.includes(old)) {
      removeDir(tempRoot);
      return { ok: false, error: 'mutation 前置失败：group.css 未找到 .stream-filter min-height: 26px;' };
    }
    fs.writeFileSync(cssPath, before.replace(old, '.stream-filter {\n  min-height: 80px;'), 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    removeDir(tempRoot);
    return { ok: false, error: `mutation 副本准备失败：${err.message || err}` };
  }
}

/** 启动无头浏览器并连上 CDP；失败时自行清掉半开资源再抛 EnvError。
 *  opts（批38 T3，向后兼容）：{width,height,mobile,initScript,media}
 *  · width/height/mobile：**导航前**预置视口（移动首屏不得 1440 先载再切 390）；
 *  · initScript：导航前经 Page.addScriptToEvaluateOnNewDocument 注入（rAF 首帧采样）；
 *  · media：导航前 Emulation.setEmulatedMedia（批38 必须 no-preference，防 reduce 假绿）。 */
async function launchBrowser(browserPath, url, opts = {}) {
  if (activeLegPool && typeof activeLegPool.openLeg === 'function') return activeLegPool.openLeg(url, opts);
  ensureEdgeAppData();
  const { width = 1440, height = 900, mobile = false, initScript = null, media = null } = opts || {};
  const handle = { cdp: null, child: null, userDir: null, failedDirs: new Set() };
  try {
    let info = null;
    let lastSpawnErr = null;
    let debugPort = 0;
    for (let attempt = 1; attempt <= 3 && !info; attempt += 1) {
      await cleanupProfileDir(handle.userDir);
      if (handle.userDir && !fs.existsSync(handle.userDir)) handle.userDir = null;
      debugPort = 35000 + Math.floor(Math.random() * 10000);
      handle.userDir = fs.mkdtempSync(path.join(edgeTempRoot(), 'b28-t1-edge-'));
      handle.failedDirs.add(handle.userDir);
      let spawnError = null;
      try {
        handle.child = spawn(browserPath, [
          '--headless=new', '--disable-gpu', '--disable-extensions',
          '--no-first-run', '--no-default-browser-check', '--remote-allow-origins=*',
          ...EDGE_FLAGS,
          `--user-data-dir=${handle.userDir}`, `--remote-debugging-port=${debugPort}`,
          `--window-size=${width},${height}`, 'about:blank',
        ], { stdio: 'ignore' });
      } catch (err) {
        throw new EnvError(`浏览器启动失败：${err.message || err}`);
      }
      handle.child.on('error', (err) => { spawnError = err; });
      try {
        info = await waitFor(async () => {
          if (spawnError) throw new EnvError(`浏览器启动失败：${spawnError.message || spawnError}`);
          try { return await httpJson(`http://127.0.0.1:${debugPort}/json/version`); } catch { return null; }
        }, 10000, `DevTools /json/version (attempt ${attempt})`);
      } catch (err) {
        lastSpawnErr = err;
        try {
          if (handle.child && handle.child.pid) execFileSync('taskkill', ['/PID', String(handle.child.pid), '/T', '/F'], { stdio: 'ignore' });
        } catch { /* ignore */ }
        handle.child = null;
        await cleanupProfileDir(handle.userDir);
        if (handle.userDir && !fs.existsSync(handle.userDir)) handle.userDir = null;
        await sleep(300);
      }
    }
    if (!info) throw new EnvError(`DevTools 启动失败（3 次重试）：${lastSpawnErr ? lastSpawnErr.message : 'unknown'}`);

    const list = await waitFor(async () => {
      const targets = await httpJson(`http://127.0.0.1:${debugPort}/json/list`);
      const page = Array.isArray(targets) ? targets.find((t) => t.type === 'page') : null;
      return page || null;
    }, 10000, 'DevTools page target');

    try {
      handle.cdp = cdpClient(list.webSocketDebuggerUrl);
      await handle.cdp.ready;
    } catch (err) {
      throw err && err.env ? err : new EnvError(`CDP 连接失败：${err.message || err}`);
    }
    await handle.cdp.send('Page.enable');
    await handle.cdp.send('Runtime.enable');
    await handle.cdp.send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile });
    if (media) {
      await handle.cdp.send('Emulation.setEmulatedMedia', { features: media });
    }
    if (initScript) {
      await handle.cdp.send('Page.addScriptToEvaluateOnNewDocument', { source: String(initScript) });
    }
    await handle.cdp.send('Page.navigate', { url });
    return handle;
  } catch (err) {
    await stopBrowser(handle);
    throw err;
  }
}

async function stopBrowser(handle) {
  if (!handle) return;
  if (typeof handle.closeLeg === 'function') { try { await handle.closeLeg(); } catch { /* ignore */ } return; }
  if (handle.cdp) {
    try {
      await Promise.race([
        handle.cdp.send('Browser.close').catch(() => {}),
        sleep(1500),
      ]);
    } catch { /* ignore */ }
    try { handle.cdp.close(); } catch { /* ignore */ }
    handle.cdp = null;
  }
  if (handle.child && handle.child.pid) {
    try { execFileSync('taskkill', ['/PID', String(handle.child.pid), '/T', '/F'], { stdio: 'ignore' }); } catch { /* ignore */ }
  }
  await sleep(300);
  const dirs = new Set(handle.failedDirs || []);
  if (handle.userDir) dirs.add(handle.userDir);
  for (const dir of dirs) {
    const gone = await cleanupProfileDir(dir);
    if (gone) {
      if (handle.failedDirs) handle.failedDirs.delete(dir);
      if (handle.userDir === dir) handle.userDir = null;
    }
  }
}

module.exports = {
  PROBE, EnvError, sleep, printHelp, parseArgs, layoutOf, resolveTree,
  findBrowser, startServer, httpJson, waitFor, cdpClient, add, makeCtx,
  prepareMutation, launchBrowser, stopBrowser, removeDir,
  edgeTempRoot, cleanupProfileDir, EDGE_FLAGS, ensureEdgeAppData, setActiveLegPool,
};

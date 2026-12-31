// b28_cdp_session.cjs —— 批52 T1：单 Edge 进程 + BrowserContext 隔离的多腿 CDP 池。
// 仅使用 Node 22 内置 WebSocket；不替代 harness 的单腿 launchBrowser（b44/b45 仍锚定它）。
'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { spawn, execFileSync } = require('node:child_process');
const H = require('./b28_cdp_harness.cjs');

function browserClient(wsUrl) {
  let ws;
  try { ws = new WebSocket(wsUrl); } catch (err) {
    throw new H.EnvError(`CDP browser WebSocket 创建失败: ${err.message || err}`);
  }
  let id = 0;
  const pending = new Map();
  const ready = new Promise((resolve, reject) => {
    ws.addEventListener('open', () => resolve());
    ws.addEventListener('error', () => reject(new H.EnvError('CDP browser WebSocket 连接失败')));
    ws.addEventListener('close', () => {
      for (const { reject: rej, timer } of pending.values()) {
        clearTimeout(timer);
        rej(new Error('CDP browser WebSocket 已关闭'));
      }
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
    send(method, params = {}, sessionId = null) {
      return new Promise((resolve, reject) => {
        id += 1;
        const mid = id;
        const timer = setTimeout(() => {
          pending.delete(mid);
          reject(new Error(`CDP 超时: ${method}`));
        }, 15000);
        pending.set(mid, { resolve, reject, timer });
        const payload = { id: mid, method, params };
        if (sessionId) payload.sessionId = sessionId;
        try { ws.send(JSON.stringify(payload)); } catch (err) {
          clearTimeout(timer);
          pending.delete(mid);
          reject(err);
        }
      });
    },
    close() { try { ws.close(); } catch { /* ignore */ } },
  };
}

async function openPoolLeg(handle, url, legOpts = {}) {
  const { width = 1440, height = 900, mobile = false, initScript = null, media = null } = legOpts || {};
  let browserContextId = null;
  let targetId = null;
  let sessionId = null;
  let closed = false;
  const closeLeg = async () => {
    if (closed) return;
    closed = true;
    if (targetId) { try { await handle.ws.send('Target.closeTarget', { targetId }); } catch { /* ignore */ } }
    if (sessionId) { try { await handle.ws.send('Target.detachFromTarget', { sessionId }); } catch { /* ignore */ } }
    if (browserContextId) { try { await handle.ws.send('Target.disposeBrowserContext', { browserContextId }); } catch { /* ignore */ } }
  };
  try {
    const bc = await handle.ws.send('Target.createBrowserContext', {});
    browserContextId = bc && bc.browserContextId;
    if (!browserContextId) throw new Error('Target.createBrowserContext 未返回 browserContextId');
    const target = await handle.ws.send('Target.createTarget', { url: 'about:blank', browserContextId });
    targetId = target && target.targetId;
    if (!targetId) throw new Error('Target.createTarget 未返回 targetId');
    const attached = await handle.ws.send('Target.attachToTarget', { targetId, flatten: true });
    sessionId = attached && attached.sessionId;
    if (!sessionId) throw new Error('Target.attachToTarget 未返回 sessionId');
    const cdp = { send(method, params = {}) { return handle.ws.send(method, params, sessionId); } };
    await cdp.send('Page.enable');
    await cdp.send('Runtime.enable');
    await cdp.send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile });
    if (media) await cdp.send('Emulation.setEmulatedMedia', { features: media });
    if (initScript) await cdp.send('Page.addScriptToEvaluateOnNewDocument', { source: String(initScript) });
    await cdp.send('Page.navigate', { url });
    return { cdp, browserContextId, targetId, sessionId, legOpts: legOpts || {}, closeLeg };
  } catch (err) {
    await closeLeg();
    throw err;
  }
}

async function launchPoolBrowser(browserPath) {
  H.ensureEdgeAppData();
  const handle = { ws: null, child: null, userDir: null, failedDirs: new Set(), debugPort: 0 };
  let info = null;
  let lastSpawnErr = null;
  for (let attempt = 1; attempt <= 3 && !info; attempt += 1) {
    await H.cleanupProfileDir(handle.userDir);
    if (handle.userDir && !fs.existsSync(handle.userDir)) handle.userDir = null;
    handle.debugPort = 35000 + Math.floor(Math.random() * 10000);
    handle.userDir = fs.mkdtempSync(path.join(H.edgeTempRoot(), 'b28-t1-edge-'));
    handle.failedDirs.add(handle.userDir);
    let spawnError = null;
    try {
      handle.child = spawn(browserPath, [
        '--headless=new', '--disable-gpu', '--disable-extensions',
        '--no-first-run', '--no-default-browser-check', '--remote-allow-origins=*',
        ...H.EDGE_FLAGS,
        `--user-data-dir=${handle.userDir}`, `--remote-debugging-port=${handle.debugPort}`,
        '--window-size=1280,800', 'about:blank',
      ], { stdio: 'ignore' });
    } catch (err) {
      await closePoolHandle(handle);
      throw new H.EnvError(`浏览器启动失败：${err.message || err}`);
    }
    handle.child.on('error', (err) => { spawnError = err; });
    try {
      info = await H.waitFor(async () => {
        if (spawnError) throw new H.EnvError(`浏览器启动失败：${spawnError.message || spawnError}`);
        try {
          return await H.httpJson(`http://127.0.0.1:${handle.debugPort}/json/version`);
        } catch { return null; }
      }, 10000, `DevTools /json/version (attempt ${attempt})`);
    } catch (err) {
      lastSpawnErr = err;
      try {
        if (handle.child && handle.child.pid) {
          execFileSync('taskkill', ['/PID', String(handle.child.pid), '/T', '/F'], { stdio: 'ignore' });
        }
      } catch { /* ignore */ }
      handle.child = null;
      await H.cleanupProfileDir(handle.userDir);
      if (handle.userDir && !fs.existsSync(handle.userDir)) handle.userDir = null;
      await H.sleep(300);
    }
  }
  if (!info) {
    throw new H.EnvError(`DevTools 启动失败（3 次重试）：${lastSpawnErr ? lastSpawnErr.message : 'unknown'}`);
  }
  const wsUrl = info.webSocketDebuggerUrl
    || `ws://127.0.0.1:${handle.debugPort}/devtools/browser/${info.id || ''}`;
  try {
    handle.ws = browserClient(wsUrl);
    await handle.ws.ready;
  } catch (err) {
    await closePoolHandle(handle);
    throw err && err.env ? err : new H.EnvError(`CDP browser 连接失败：${err.message || err}`);
  }
  return handle;
}

async function closePoolHandle(handle) {
  if (!handle) return;
  if (handle.ws) {
    try {
      await Promise.race([
        handle.ws.send('Browser.close').catch(() => {}),
        H.sleep(1500),
      ]);
    } catch { /* ignore */ }
    try { handle.ws.close(); } catch { /* ignore */ }
    handle.ws = null;
  }
  if (handle.child && handle.child.pid) {
    try { execFileSync('taskkill', ['/PID', String(handle.child.pid), '/T', '/F'], { stdio: 'ignore' }); } catch { /* ignore */ }
  }
  await H.sleep(300);
  const dirs = new Set(handle.failedDirs || []);
  if (handle.userDir) dirs.add(handle.userDir);
  for (const dir of dirs) {
    const gone = await H.cleanupProfileDir(dir);
    if (gone) {
      if (handle.failedDirs) handle.failedDirs.delete(dir);
      if (handle.userDir === dir) handle.userDir = null;
    }
  }
}

/**
 * 启动一个无头浏览器进程，后续所有 runLeg 共享该进程但各用独立 BrowserContext。
 * legOpts: { width, height, mobile, initScript, media }
 */
async function openBrowserPool(browserPath, opts = {}) {
  if (!browserPath) throw new H.EnvError('浏览器不可用：未找到 Edge/Chrome');
  const handle = await launchPoolBrowser(browserPath);
  let closed = false;
  let legs = 0;
  return {
    launchCount: 1,
    get legCount() { return legs; },
    async runLeg(url, legOpts = {}, fn) {
      if (closed) throw new H.EnvError('浏览器池已关闭');
      const leg = await openPoolLeg(handle, url, legOpts);
      legs += 1;
      try {
        return await fn(leg.cdp, {
          browserContextId: leg.browserContextId, targetId: leg.targetId,
          sessionId: leg.sessionId, legOpts: leg.legOpts,
        });
      } finally { await leg.closeLeg(); }
    },
    async openLeg(url, legOpts = {}) {
      if (closed) throw new H.EnvError('浏览器池已关闭');
      const leg = await openPoolLeg(handle, url, legOpts);
      legs += 1;
      return leg;
    },
    async close() {
      if (closed) return;
      closed = true;
      await closePoolHandle(handle);
    },
  };
}

module.exports = { openBrowserPool };

#!/usr/bin/env node
/**
 * b28 T1 WebUI 视觉/交互探针（零依赖 Node 内置 CDP）。
 *
 * 批34 4a 五拆：本文件为薄入口，仅做参数/树/浏览器生命周期编排与结果输出；
 * CDP 底座在 b28_cdp_harness.cjs，断言按职责拆到：
 *   b28_assert_layout.cjs  —— 头部几何 / 唯一底栏 / @ 浮层 / loadMore 补偿
 *   b28_assert_avatar.cjs  —— 头像对称 / 长行不沉底 / 4h 0.00px + ID 上沿
 *   b28_assert_stream.cjs  —— 单流混排 / 筛选 / wake×track / 4c/4f/4g
 *
 * 用法：
 *   node b28_webui_ui_probe.cjs --post [dir]
 *   node b28_webui_ui_probe.cjs --mutation [dir]
 *
 * dir 缺省 = 脚本所在目录（向上最多找 3 层，需含 code/webui/index.html）。
 * 退出码：0=全绿；1=有断言红（mutation 档的预期红也走 1）；3=环境不可用。
 * stdout 末行固定为 __B28_UI_RESULT__={单行 JSON}。
 */
'use strict';

const {
  PROBE, EnvError, sleep, waitFor, printHelp, parseArgs, layoutOf, resolveTree,
  findBrowser, startServer, prepareMutation, add, makeCtx, removeDir, setActiveLegPool,
} = require('./b28_cdp_harness.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');
const { runLayout } = require('./b28_assert_layout.cjs');
const { runAvatar } = require('./b28_assert_avatar.cjs');
const { runStream } = require('./b28_assert_stream.cjs');
const { runMarkdown } = require('./b36_assert_markdown.cjs');

async function runIsolationCheck(pool, serveRoot, assertions) {
  const stats = { a: { connects: 0, closes: 0 }, b: { connects: 0, closes: 0 } };
  const html = '<!doctype html><meta charset="utf-8"><title>iso</title><body>iso</body>';
  const makeHandler = (tag) => (req, res, p) => {
    if (p === '/iso.html') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(html); return true;
    }
    if (p === '/sse') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-store', Connection: 'keep-alive' });
      res.write(': ready\n\n');
      stats[tag].connects += 1;
      res.on('close', () => { stats[tag].closes += 1; });
      return true;
    }
    return false;
  };
  const evalIso = async (cdp, expression) => {
    const r = await cdp.send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
    if (r.exceptionDetails) throw new Error(`iso JS 异常：${r.exceptionDetails.text || ''}`);
    return r.result ? r.result.value : undefined;
  };
  let srvA = null;
  let srvB = null;
  try {
    srvA = await startServer(serveRoot, { handle: makeHandler('a') });
    srvB = await startServer(serveRoot, { handle: makeHandler('b') });
    const urlA = `http://127.0.0.1:${srvA.port}/iso.html`;
    const urlB = `http://127.0.0.1:${srvB.port}/iso.html`;
    let cookieA = '';
    let lsA = '';
    await pool.runLeg(urlA, { width: 800, height: 600, mobile: false }, async (cdp) => {
      await waitFor(async () => evalIso(cdp, "document.readyState === 'complete'"), 5000, 'iso A load');
      cookieA = await evalIso(cdp, "document.cookie = 'iso_a=1; path=/'; document.cookie");
      lsA = await evalIso(cdp, "localStorage.setItem('iso_a', '1'); localStorage.getItem('iso_a')");
      await evalIso(cdp, "window.__isoEs = new EventSource('/sse'); true");
      await waitFor(async () => stats.a.connects >= 1, 5000, 'iso A sse connect');
    });
    await waitFor(async () => stats.a.closes >= 1, 3000, 'iso A sse close');
    await sleep(300);
    let cookieB = '';
    let lsB = '';
    let cookieAorigin = '';
    let lsAorigin = '';
    await pool.runLeg(urlB, { width: 800, height: 600, mobile: false }, async (cdp) => {
      await waitFor(async () => evalIso(cdp, "document.readyState === 'complete'"), 5000, 'iso B load');
      cookieB = await evalIso(cdp, "document.cookie");
      lsB = await evalIso(cdp, "localStorage.getItem('iso_a') ?? ''");
      await cdp.send('Page.navigate', { url: urlA });
      await waitFor(async () => evalIso(cdp, `location.href.startsWith(${JSON.stringify(urlA)}) && document.readyState === 'complete'`), 5000, 'iso B at A origin');
      cookieAorigin = await evalIso(cdp, "document.cookie");
      lsAorigin = await evalIso(cdp, "localStorage.getItem('iso_a') ?? ''");
    });
    add(assertions, 'B28-ISO-cookie-isolated',
      cookieA.includes('iso_a=1') && !cookieB.includes('iso_a') && !cookieAorigin.includes('iso_a'),
      `A=${JSON.stringify(cookieA)} B=${JSON.stringify(cookieB)} B@A=${JSON.stringify(cookieAorigin)}`);
    add(assertions, 'B28-ISO-localstorage-isolated',
      lsA === '1' && lsB === '' && lsAorigin === '',
      `A=${JSON.stringify(lsA)} B=${JSON.stringify(lsB)} B@A=${JSON.stringify(lsAorigin)}`);
    add(assertions, 'B28-ISO-sse-closed-no-reconnect',
      stats.a.connects === 1 && stats.a.closes >= 1 && stats.b.connects === 0,
      `A connects=${stats.a.connects} closes=${stats.a.closes}`);
  } finally {
    if (srvA) { try { srvA.close(); } catch { /* ignore */ } }
    if (srvB) { try { srvB.close(); } catch { /* ignore */ } }
  }
}

async function main() {
  const parsed = parseArgs(process.argv.slice(2));
  if (parsed.help) { printHelp(); process.exitCode = 0; return; }

  const result = {
    probe: PROBE,
    mode: parsed.mode,
    ok: false,
    exit: 1,
    tree: null,
    browser: null,
    assertions: [],
  };

  const finish = async (code, error) => {
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (parsed.error) result.error = parsed.error;
    await new Promise((resolve) => process.stdout.write(
      `__B28_UI_RESULT__=${JSON.stringify(result)}\n`, resolve));
    process.exit(code);
  };

  if (parsed.error) { process.stderr.write(`[b28-ui] ${parsed.error}\n`); await finish(3, parsed.error); return; }
  const tree = resolveTree(parsed.dir);
  if (!tree) {
    const msg = parsed.dir
      ? `被测树无效：${pathOf(parsed.dir)}（需含 code/webui/index.html）`
      : `未找到被测树（从 ${__dirname} 向上 3 层均无 code/webui/index.html）`;
    process.stderr.write(`[b28-ui] ${msg}\n`);
    await finish(3, msg);
    return;
  }
  result.tree = tree;

  if (typeof WebSocket !== 'function') {
    const msg = `Node ${process.version} 无全局 WebSocket（需 Node >= 22）`;
    process.stderr.write(`[b28-ui] ${msg}\n`);
    await finish(3, msg);
    return;
  }
  const browserPath = findBrowser();
  if (!browserPath) {
    const msg = `浏览器不可用：未找到 Edge/Chrome（可用 WEBUI_BROWSER 覆盖）`;
    process.stderr.write(`[b28-ui] ${msg}\n`);
    await finish(3, msg);
    return;
  }
  result.browser = browserPath;

  let mutationPrep = null;
  if (parsed.mode === 'mutation') {
    mutationPrep = prepareMutation(tree, process.env.B28_MUTATION || 'hdr');
    if (!mutationPrep.ok) {
      process.stderr.write(`[b28-ui] ${mutationPrep.error}\n`);
      await finish(1, mutationPrep.error);
      return;
    }
  }
  const serveRoot = mutationPrep ? mutationPrep.serveRoot : layoutOf(tree).webui;
  let server = null;
  let pool = null;
  let runError = null;
  let envError = null;

  const cleanup = async () => {
    setActiveLegPool(null);
    if (pool) { try { await pool.close(); } catch { /* ignore */ } }
    if (server) { try { server.close(); } catch { /* ignore */ } }
    if (mutationPrep && mutationPrep.tempRoot) {
      removeDir(mutationPrep.tempRoot);
    }
  };

  try {
    pool = await openBrowserPool(browserPath);
    setActiveLegPool(pool);
    const started = await startServer(serveRoot);
    server = started;
    await pool.runLeg(`http://127.0.0.1:${started.port}/index.html#/space/demo`,
      { width: 1440, height: 900, mobile: false }, async (cdp) => {
        const ctx = makeCtx(cdp);
        await runLayout(ctx, result.assertions);
        await runAvatar(ctx, result.assertions);
        await runStream(ctx, result.assertions, started, { pool, tree });
        await runMarkdown(ctx, result.assertions, started);
      });
    await runIsolationCheck(pool, serveRoot, result.assertions);
  } catch (err) {
    if (err && err.env) envError = err;
    else runError = err;
  } finally {
    await cleanup();
  }

  if (parsed.mode === 'mutation') {
    // hdr → HDR-*；avatar → SELF-AVATAR-symmetry-*；avatar-geom → V-4-8-*。
    const variant = process.env.B28_MUTATION || 'hdr';
    const prefix = variant === 'avatar' ? 'SELF-AVATAR-symmetry-'
      : (variant === 'avatar-geom' ? 'V-4-8-' : 'HDR-');
    const watched = result.assertions.filter((a) => a.id.startsWith(prefix));
    result.mutationRed = watched.length > 0 && watched.some((a) => !a.ok);
  }

  if (envError) {
    process.stderr.write(`[b28-ui] 环境不可用：${envError.message}\n`);
    await finish(3, envError.message);
    return;
  }
  if (runError) {
    process.stderr.write(`[b28-ui] 探针执行错误：${runError.stack || runError.message || runError}\n`);
    await finish(1, runError.message || String(runError));
    return;
  }

  const allGreen = result.assertions.every((a) => a.ok);
  const code = parsed.mode === 'mutation' ? 1 : (allGreen ? 0 : 1);
  const failed = result.assertions.filter((a) => !a.ok).map((a) => a.id);
  process.stderr.write(`[b28-ui] mode=${parsed.mode} assertions=${result.assertions.length} `
    + `failed=${failed.join(',') || 'none'}`
    + `${parsed.mode === 'mutation' ? ` mutationRed=${result.mutationRed}` : ''}\n`);
  await finish(code);
}

main().catch((err) => {
  process.stderr.write(`[b28-ui] 未捕获错误：${err && err.stack ? err.stack : err}\n`);
  const result = { probe: PROBE, mode: 'post', ok: false, exit: 1, assertions: [],
    error: String(err && err.message ? err.message : err) };
  process.stdout.write(`__B28_UI_RESULT__=${JSON.stringify(result)}\n`, () => process.exit(1));
});

// 仅用于错误文案的绝对路径展示（避免入口再引 path 常量）。
function pathOf(p) {
  try { return require('node:path').resolve(p); } catch { return String(p); }
}

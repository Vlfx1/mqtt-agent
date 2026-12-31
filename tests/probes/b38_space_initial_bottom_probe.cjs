#!/usr/bin/env node
/**
 * b38 T3：Space 首屏即时置底 + load() 分层 + loadMore 锚点（真实浏览器 CDP）。
 *
 * 防假绿铁律（批38 exp P0-1）：
 *   · 必须 `prefers-reduced-motion: no-preference`（tokens.css 在 reduce 下强制
 *     scroll-behavior:auto，bug 会整段消失）；
 *   · 严禁 `sc.style.scrollBehavior='auto'`（b28_assert_layout 的量测手法会掩盖 smooth）；
 *   · rAF 采样器必须**导航前**注入（Page.addScriptToEvaluateOnNewDocument）。
 *
 * 用法：
 *   node b38_space_initial_bottom_probe.cjs --post [dir] [--out dir]
 *   node b38_space_initial_bottom_probe.cjs --mutate smooth|no-stick [dir]
 * 退出码：0=post 全绿；1=post 有红 / mutation 档（预期红）；3=环境不可用。
 * 末行：__B38_RESULT__={json}
 */
'use strict';

const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const H = require('./b28_cdp_harness.cjs');
const { startServer } = require('./b28_mock_server.cjs');
const { openBrowserPool } = require('./b28_cdp_session.cjs');

const PROBE = 'b38_space_initial_bottom_probe';
const MEDIA = [{ name: 'prefers-reduced-motion', value: 'no-preference' }];
const VIEWPORTS = [
  { tag: 'desktop', width: 1280, height: 800, mobile: false },
  { tag: 'mobile', width: 390, height: 844, mobile: true },
];

const RECORDER = `(() => {
  const state = { frames: [], esOpens: 0 };
  window.__b38 = state;
  const NativeES = window.EventSource;
  if (NativeES) {
    const Wrapped = function (...args) {
      const es = new NativeES(...args);
      es.addEventListener('open', () => { state.esOpens += 1; });
      return es;
    };
    Wrapped.prototype = NativeES.prototype;
    Wrapped.CONNECTING = 0; Wrapped.OPEN = 1; Wrapped.CLOSED = 2;
    window.EventSource = Wrapped;
  }
  const tick = () => {
    const sc = document.querySelector('.group-panel__scroll');
    const list = document.querySelector('.group-panel__list');
    state.frames.push({
      t: performance.now(),
      top: sc ? sc.scrollTop : null,
      sh: sc ? sc.scrollHeight : null,
      ch: sc ? sc.clientHeight : null,
      n: document.querySelectorAll('.group-msg').length,
      vis: list ? getComputedStyle(list).visibility : null,
      sb: sc ? getComputedStyle(sc).scrollBehavior : null,
    });
    requestAnimationFrame(tick);
  };
  requestAnimationFrame(tick);
})();`;

function parseArgs(argv) {
  const out = { mode: 'post', mutate: null, dir: null, outDir: null, help: false, error: null };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--help' || a === '-h') { out.help = true; continue; }
    if (a === '--post') { out.mode = 'post'; continue; }
    if (a === '--batch') { out.mode = 'batch'; continue; }
    if (a === '--mutate') {
      out.mode = 'mutate';
      out.mutate = argv[i + 1] || null;
      i += 1;
      if (!['smooth', 'no-stick', 'error-reveal'].includes(out.mutate)) {
        out.error = `--mutate 只支持 smooth|no-stick|error-reveal（收到 ${out.mutate}）`;
      }
      continue;
    }
    if (a === '--out') { out.outDir = argv[i + 1] || null; i += 1; continue; }
    if (a.startsWith('-')) { out.error = `未知参数：${a}`; continue; }
    if (out.dir) { out.error = `多余参数：${a}`; continue; }
    out.dir = a;
  }
  return out;
}

function add(list, id, ok, detail) {
  list.push({ id, ok: Boolean(ok), detail: String(detail) });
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

function dist(f) {
  return f && Number.isFinite(f.sh) && Number.isFinite(f.top) && Number.isFinite(f.ch)
    ? f.sh - f.top - f.ch : null;
}

/** CSS/JS 变异副本：smooth=恢复全局平滑滚动；no-stick=去掉首屏置底调用。 */
function prepareMutation(tree, variant) {
  const src = H.layoutOf(tree).webui;
  const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), `b38-mut-${variant}-`));
  const dst = path.join(tempRoot, 'webui');
  try {
    fs.cpSync(src, dst, { recursive: true });
    if (variant === 'smooth') {
      const p = path.join(dst, 'css', 'group.css');
      const before = fs.readFileSync(p, 'utf8');
      const anchor = '.group-panel__scroll {\n  flex: 1;\n  min-height: 0;\n  overflow-y: auto;\n  overscroll-behavior: contain;\n  padding: 10px 14px 16px;';
      if (!before.includes(anchor)) {
        H.removeDir(tempRoot);
        return { ok: false, error: 'smooth 变异前置失败：未找到 .group-panel__scroll 块' };
      }
      fs.writeFileSync(p, before.replace(anchor, `${anchor}\n  scroll-behavior: smooth;`), 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    const p = path.join(dst, 'js', 'pages', 'space_stream.js');
    const before = fs.readFileSync(p, 'utf8');
    if (variant === 'error-reveal') {
      const revealCall = 'if (!initialLoaded) reveal({ more: false });';
      if (!before.includes(revealCall)) {
        H.removeDir(tempRoot);
        return { ok: false, error: 'error-reveal 变异前置失败：未找到首轮错误 reveal 调用' };
      }
      fs.writeFileSync(p, before.replace(revealCall, 'if (false) reveal({ more: false });'), 'utf8');
      return { ok: true, serveRoot: dst, tempRoot };
    }
    const call = '    render();\n    if (wantStick) stickToBottom();\n    if (!initialLoaded) reveal();';
    if (!before.includes(call)) {
      H.removeDir(tempRoot);
      return { ok: false, error: 'no-stick 变异前置失败：未找到首屏 wantStick 置底调用' };
    }
    fs.writeFileSync(p, before.replace(call,
      '    render();\n    if (false) stickToBottom();\n    if (!initialLoaded) reveal();'), 'utf8');
    return { ok: true, serveRoot: dst, tempRoot };
  } catch (err) {
    H.removeDir(tempRoot);
    return { ok: false, error: `变异副本准备失败：${err.message || err}` };
  }
}

function shotName(tag, vp) {
  return `b38-${tag}-${vp.width}x${vp.height}.png`;
}

async function capture(cdp, file) {
  const r = await cdp.send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false });
  fs.writeFileSync(file, Buffer.from(r.data, 'base64'));
}

/** 服务端 ground truth：两路 messages 的请求数（页面 fetch 包装可被改代码绕过）。 */
function msgHitCounts(started) {
  let g = 0;
  let d = 0;
  for (const h of started.hits || []) {
    if (h.path === '/api/ns/demo/group/messages') g += 1;
    else if (h.path === '/api/ns/demo/messages') d += 1;
  }
  return { g, d };
}

async function runViewport(pool, serveRoot, vp, outDir, { interactions = true, expectSmooth = false } = {}) {
  const started = await H.startServer(serveRoot);
  const assertions = [];
  const screenshots = [];
  try {
    const url = `http://127.0.0.1:${started.port}/index.html#/space/demo`;
    await pool.runLeg(url, {
      width: vp.width, height: vp.height, mobile: vp.mobile,
      initScript: RECORDER, media: MEDIA,
    }, async (cdp) => {
    await H.waitFor(async () => evalJs(cdp, "Boolean(document.querySelector('.group-panel__scroll'))"),
      12000, `${vp.tag} 流面板挂载`);
    await H.waitFor(async () => evalJs(cdp, "document.querySelectorAll('.group-msg').length >= 50"),
      15000, `${vp.tag} 首屏消息 ≥50`);
    await H.sleep(900);                       // 给 smooth 变异充分动画帧

    const snap = await evalJs(cdp, '({reduce: matchMedia("(prefers-reduced-motion: reduce)").matches,'
      + ' frames: (window.__b38 && window.__b38.frames) || [], esOpens: (window.__b38 && window.__b38.esOpens) || 0})');
    const frames = snap.frames || [];
    const sbNow = await evalJs(cdp, "getComputedStyle(document.querySelector('.group-panel__scroll')).scrollBehavior");
    const loadingHidden = await evalJs(cdp, "Boolean(document.querySelector('.group-panel__loading') && document.querySelector('.group-panel__loading').hidden)");
    const initialHits = msgHitCounts(started);
    add(assertions, `B38-FETCH-${vp.tag}-initial`, initialHits.g === 1 && initialHits.d === 1,
      `首屏 messages 请求 group=${initialHits.g} dm=${initialHits.d}（必须各 1）`);

    add(assertions, `B38-MEDIA-${vp.tag}`, snap.reduce === false,
      `prefers-reduced-motion reduce=${snap.reduce}（必须 false）`);
    add(assertions, `B38-CSS-${vp.tag}-scroll-behavior`,
      sbNow === (expectSmooth ? 'smooth' : 'auto'),
      `computed scroll-behavior=${sbNow}（期望 ${expectSmooth ? 'smooth' : 'auto'}）`);
    add(assertions, `B38-FIRST-${vp.tag}-loading-hidden`, loadingHidden,
      `首轮加载占位 hidden=${loadingHidden}`);

    const content = frames.filter((f) => f.n >= 50 && f.vis !== 'hidden');
    const first = content[0] || null;
    const firstD = dist(first);
    add(assertions, `B38-FIRST-${vp.tag}-bottom`, first !== null && Math.abs(firstD) <= 2,
      `首个可见内容帧=${first ? `t=${Math.round(first.t)} d=${firstD}` : '无'}（距底 ≤2px）`);
    const far = content.filter((f) => Math.abs(dist(f)) > 2);
    add(assertions, `B38-FIRST-${vp.tag}-no-fly`, content.length > 0 && far.length === 0,
      `内容后 ${content.length} 帧，距底 >2px 的帧=${far.length}`
      + `（首帧 d=${firstD}，最大 d=${content.length ? Math.max(...content.map((f) => Math.abs(dist(f)))) : 'n/a'}）`);

    const shot = path.join(outDir, shotName(vp.tag, vp));
    await capture(cdp, shot);
    screenshots.push(shot);

    if (interactions) {
      // ── loadMore 锚点（目标：同 id 消息 top 漂移 ≤4px）──
      await evalJs(cdp, "(() => { const sc = document.querySelector('.group-panel__scroll'); sc.scrollTop = 0; return sc.scrollTop; })()");
      await H.sleep(250);
      const before = await evalJs(cdp, `(() => {
        const el = document.querySelector('.group-msg');
        return el ? { id: el.dataset.msgId, top: el.getBoundingClientRect().top,
                      n: document.querySelectorAll('.group-msg').length } : null;
      })()`);
      let drift = 999;
      if (before && before.id) {
        await evalJs(cdp, "document.querySelector('.group-panel__more .btn').click()");
        await H.waitFor(async () => evalJs(cdp,
          `document.querySelectorAll('.group-msg').length > ${before.n}`), 8000, `${vp.tag} loadMore`);
        await H.sleep(500);
        const after = await evalJs(cdp, `(() => {
          const el = document.querySelector('.group-msg[data-msg-id="${String(before.id).replace(/"/g, '')}"]');
          return el ? el.getBoundingClientRect().top : null;
        })()`);
        if (after !== null) drift = Math.abs(after - before.top);
      }
      add(assertions, `B38-LOADMORE-${vp.tag}-anchor`, before !== null && drift <= 4,
        `锚点=${before && before.id} top ${before && before.top} -> 漂移 ${drift}px（≤4px）`);

      // ── 上滑时新 SSE 不强拉（目标：scrollTop ±2px 且未回底）──
      const mid = await evalJs(cdp, `(() => {
        const sc = document.querySelector('.group-panel__scroll');
        sc.scrollTop = Math.round((sc.scrollHeight - sc.clientHeight) * 0.4);
        return { top: sc.scrollTop, d: sc.scrollHeight - sc.scrollTop - sc.clientHeight };
      })()`);
      started.broadcast('group_message', { ns: 'demo', msg: {
        msg_id: 'b38'.padEnd(32, '0') + vp.tag.slice(0, 3), seq: 2001, ns: 'demo', room: 'default',
        from: 'zcode-task', from_ns: 'demo', body: `b38 no-yank ${vp.tag}`,
        ts: new Date().toISOString(), received_at: new Date().toISOString(),
      } });
      await H.sleep(450);
      const midAfter = await evalJs(cdp, `(() => {
        const sc = document.querySelector('.group-panel__scroll');
        return { top: sc.scrollTop, d: sc.scrollHeight - sc.scrollTop - sc.clientHeight };
      })()`);
      add(assertions, `B38-NOYANK-${vp.tag}-sse`,
        Math.abs(midAfter.top - mid.top) <= 2 && midAfter.d > 80,
        `上滑 top ${mid.top} -> ${midAfter.top}（≤2px），距底 ${midAfter.d}（>80）`);

      // ── 重连不强拉：真断 SSE 连接（closeAllConnections）→ EventSource 自动重连 ──
      const opens0 = await evalJs(cdp, 'window.__b38 ? window.__b38.esOpens : 0');
      const top0 = await evalJs(cdp, "document.querySelector('.group-panel__scroll').scrollTop");
      const hitsBefore = msgHitCounts(started);
      started.srv.closeAllConnections();
      let reopened = false;
      try {
        reopened = await H.waitFor(async () => {
          const r = await evalJs(cdp, '({opens: window.__b38 ? window.__b38.esOpens : 0,'
            + ' txt: ((document.querySelector(".group-panel") || {}).dataset || {}).sseState || ""})');
          return r.opens > opens0 ? r : null;
        }, 15000, `${vp.tag} SSE 重连`);
      } catch { reopened = null; }
      await H.sleep(900);                       // 等 app connected -> page.refresh 的 load()
      const rec = await evalJs(cdp, `(() => {
        const sc = document.querySelector('.group-panel__scroll');
        return { top: sc.scrollTop, d: sc.scrollHeight - sc.scrollTop - sc.clientHeight,
                 opens: window.__b38 ? window.__b38.esOpens : 0 };
      })()`);
      add(assertions, `B38-NOYANK-${vp.tag}-reconnect`,
        Boolean(reopened) && Math.abs(rec.top - top0) <= 2 && rec.d > 80,
        `重连 opens ${opens0}->${rec.opens}；top ${top0}->${rec.top}（≤2px），距底 ${rec.d}（>80）`);
      const hitsAfter = msgHitCounts(started);
      add(assertions, `B38-FETCH-${vp.tag}-reconnect`,
        hitsAfter.g === hitsBefore.g + 1 && hitsAfter.d === hitsBefore.d + 1,
        `重连补偿请求 group ${hitsBefore.g}->${hitsAfter.g} dm ${hitsBefore.d}->${hitsAfter.d}（必须各 +1）`);

      // ── 贴底新 SSE 自动跟底（距底 ≤2px）──
      await evalJs(cdp, "(() => { const sc = document.querySelector('.group-panel__scroll'); sc.scrollTop = sc.scrollHeight; })()");
      await H.sleep(250);
      started.broadcast('group_message', { ns: 'demo', msg: {
        msg_id: 'c38'.padEnd(32, '0') + vp.tag.slice(0, 3), seq: 2002, ns: 'demo', room: 'default',
        from: 'zcode-coord', from_ns: 'demo', body: `b38 follow ${vp.tag}`,
        ts: new Date().toISOString(), received_at: new Date().toISOString(),
      } });
      await H.sleep(450);
      const followD = await evalJs(cdp,
        "(() => { const sc = document.querySelector('.group-panel__scroll'); return sc.scrollHeight - sc.scrollTop - sc.clientHeight; })()");
      add(assertions, `B38-FOLLOW-${vp.tag}-sse`, Math.abs(followD) <= 2,
        `贴底收 SSE 后距底 ${followD}px（≤2px）`);
    }
    });
  } finally {
    try { started.close(); } catch { /* ignore */ }
  }
  return { assertions, screenshots };
}

/** V-2-3 ②：messages 两路 503 → 首轮错误态显形、加载占位隐藏、加载更早隐藏。 */
async function runErrorViewport(pool, serveRoot, vp) {
  const started = await H.startServer(serveRoot);
  started.state.failMessages = true;          // 必须在导航前打开
  const assertions = [];
  try {
    const url = `http://127.0.0.1:${started.port}/index.html#/space/demo`;
    await pool.runLeg(url, {
      width: vp.width, height: vp.height, mobile: vp.mobile,
      initScript: RECORDER, media: MEDIA,
    }, async (cdp) => {
    try {
      await H.waitFor(async () => evalJs(cdp, `(() => {
        const l = document.querySelector('.group-panel__list');
        const ld = document.querySelector('.group-panel__loading');
        return Boolean(l && ld && ld.hidden && getComputedStyle(l).visibility !== 'hidden');
      })()`), 15000, `${vp.tag} 错误态显形`);
    } catch { /* 变异档允许不显形，由断言证红 */ }
    await H.sleep(300);
    const s = await evalJs(cdp, `(() => {
      const l = document.querySelector('.group-panel__list');
      const sc = document.querySelector('.group-panel__scroll');
      const more = document.querySelector('.group-panel__more');
      const btn = document.querySelector('.group-panel__more .btn');
      return {
        loadingHidden: Boolean(document.querySelector('.group-panel__loading')?.hidden),
        vis: l ? getComputedStyle(l).visibility : null,
        text: l ? l.textContent : '',
        count: document.querySelectorAll('.group-msg').length,
        moreHidden: Boolean(more && more.hidden),
        btnHidden: Boolean(btn && btn.hidden),
        d: sc ? sc.scrollHeight - sc.scrollTop - sc.clientHeight : null,
      };
    })()`);
    const hits = msgHitCounts(started);
    add(assertions, `B38-ERROR-${vp.tag}-reveal`, s.loadingHidden && s.vis !== 'hidden',
      `loadingHidden=${s.loadingHidden} listVis=${s.vis}（必须隐藏占位且显形列表）`);
    add(assertions, `B38-ERROR-${vp.tag}-text`,
      String(s.text).includes('读取消息失败') && s.count === 0,
      `错误文案命中=${String(s.text).includes('读取消息失败')} 消息行=${s.count}（必须 0）`);
    add(assertions, `B38-ERROR-${vp.tag}-more-hidden`, s.moreHidden && s.btnHidden,
      `loadMoreWrap.hidden=${s.moreHidden} loadMoreBtn.hidden=${s.btnHidden}`);
    add(assertions, `B38-ERROR-${vp.tag}-fetch`, hits.g === 1 && hits.d === 1,
      `错误态请求 group=${hits.g} dm=${hits.d}（必须各 1）`);
    add(assertions, `B38-ERROR-${vp.tag}-bottom`, Number.isFinite(s.d) && Math.abs(s.d) <= 2,
      `错误态距底 d=${s.d}（≤2px）`);
    });
  } finally {
    try { started.close(); } catch { /* ignore */ }
  }
  return { assertions };
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const result = { probe: PROBE, mode: args.mode, mutation: args.mutate, ok: false, exit: 1,
    tree: null, browser: null, assertions: [], screenshots: [] };
  let autoOutDir = null;
  const finish = (code, error) => {
    if (autoOutDir) { H.removeDir(autoOutDir); autoOutDir = null; }
    result.exit = code;
    result.ok = code === 0 && result.assertions.every((a) => a.ok);
    if (error) result.error = String(error);
    if (args.error) result.error = args.error;
    process.stdout.write(`__B38_RESULT__=${JSON.stringify(result)}\n`);
    process.exit(code);
  };
  if (args.help) {
    process.stdout.write('用法: b38_space_initial_bottom_probe.cjs --post [dir] [--out dir] | --batch [dir] [--out dir] | --mutate smooth|no-stick|error-reveal\n');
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
    outDir = fs.mkdtempSync(path.join(os.tmpdir(), 'b38-shots-'));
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
        const run = await runViewport(pool, serveRoot, vp, outDir, { interactions: true });
        postA.push(...run.assertions);
        postS.push(...run.screenshots);
      }
      for (const vp of VIEWPORTS) {
        const er = await runErrorViewport(pool, serveRoot, vp);
        postA.push(...er.assertions);
      }
      const postOk = postA.every((a) => a.ok);
      legs.post = { assertions: postA, screenshots: postS, ok: postOk, exit: postOk ? 0 : 1 };
      for (const variant of ['smooth', 'no-stick', 'error-reveal']) {
        const mp = prepareMutation(tree, variant);
        if (!mp.ok) {
          legs[variant] = { error: mp.error, assertions: [], mutationRed: false, redIds: [], ok: false, exit: 1 };
          continue;
        }
        try {
          const ma = [];
          const run = await runViewport(pool, mp.serveRoot, VIEWPORTS[0], mutOut, {
            interactions: false, expectSmooth: variant === 'smooth',
          });
          ma.push(...run.assertions);
          if (variant === 'error-reveal') {
            const er = await runErrorViewport(pool, mp.serveRoot, VIEWPORTS[0]);
            ma.push(...er.assertions);
          }
          const prefix = variant === 'error-reveal' ? 'B38-ERROR-' : 'B38-FIRST-';
          const watched = ma.filter((a) => a.id.startsWith(prefix));
          const redIds = watched.filter((a) => !a.ok).map((a) => a.id);
          legs[variant] = { mutation: variant, assertions: ma,
            mutationRed: watched.length > 0 && redIds.length > 0, redIds,
            ok: watched.length > 0 && redIds.length > 0, exit: 1 };
        } finally {
          if (mp.tempRoot) H.removeDir(mp.tempRoot);
        }
      }
      result.legs = legs;
      result.assertions = legs.post.assertions;
      result.screenshots = legs.post.screenshots;
      result.ok = postOk && ['smooth', 'no-stick', 'error-reveal'].every((v) => legs[v].mutationRed);
      result.exit = result.ok ? 0 : 1;
    } else {
      const viewports = args.mode === 'mutate' ? [VIEWPORTS[0]] : VIEWPORTS;
      for (const vp of viewports) {
        const run = await runViewport(pool, serveRoot, vp, outDir, {
          interactions: args.mode !== 'mutate',
          expectSmooth: args.mode === 'mutate' && args.mutate === 'smooth',
        });
        result.assertions.push(...run.assertions);
        result.screenshots.push(...run.screenshots);
      }
      if (args.mode !== 'mutate') {
        for (const vp of VIEWPORTS) {
          const er = await runErrorViewport(pool, serveRoot, vp);
          result.assertions.push(...er.assertions);
        }
      } else if (args.mutate === 'error-reveal') {
        const er = await runErrorViewport(pool, serveRoot, VIEWPORTS[0]);
        result.assertions.push(...er.assertions);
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
    process.stderr.write(`[b38-space] batch post=${result.legs.post.assertions.length} `
      + `mutations=${['smooth', 'no-stick', 'error-reveal'].map((v) => `${v}:${result.legs[v].mutationRed}`).join(',')}\n`);
    return finish(result.ok ? 0 : 1);
  }

  if (args.mode === 'mutate') {
    const prefix = args.mutate === 'error-reveal' ? 'B38-ERROR-' : 'B38-FIRST-';
    const watched = result.assertions.filter((a) => a.id.startsWith(prefix));
    result.mutationRed = watched.length > 0 && watched.some((a) => !a.ok);
    result.redIds = watched.filter((a) => !a.ok).map((a) => a.id);
    const failed = result.assertions.filter((a) => !a.ok).map((a) => a.id);
    process.stderr.write(`[b38-space] mutate=${args.mutate} assertions=${result.assertions.length} `
      + `failed=${failed.join(',') || 'none'} mutationRed=${result.mutationRed}\n`);
    return finish(1);
  }

  const failed = result.assertions.filter((a) => !a.ok);
  process.stderr.write(`[b38-space] post assertions=${result.assertions.length} `
    + `failed=${failed.map((a) => a.id).join(',') || 'none'}\n`);
  return finish(failed.length ? 1 : 0);
}

main().catch((err) => {
  process.stdout.write(`__B38_RESULT__=${JSON.stringify({ probe: PROBE, ok: false, exit: 1,
    error: String(err && err.message ? err.message : err) })}\n`);
  process.exit(1);
});

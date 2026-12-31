#!/usr/bin/env node
/**
 * b45_webui_cache_probe.mjs —— 批45 T2 轻量纯 Node 单测（L-90）。
 *
 * 覆盖：
 *   · cache.js：1000 个不同 key 后 gensSize 有界（limit*2），LRU 淘汰/失效后
 *     旧在途 token commit===false（防 ABA），新代次可正常写入；
 *   · api.js：updateRebuild/Rollback/Cleanup/Keep 成功后仅失效 CACHE_KEYS.overview，
 *     保留 manage:mcp/space:messages 等；请求失败不误失效。
 *
 * 用法：node b45_webui_cache_probe.mjs [tree]；末行 __B45_CACHE_RESULT__={json}。
 * 退出码：0 全绿；1 断言红；3 环境不可用。
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const PROBE = 'b45_webui_cache_probe';
const tree = path.resolve(process.argv[2] || process.cwd());
const cacheFile = path.join(tree, 'code', 'webui', 'js', 'cache.js');
const apiFile = path.join(tree, 'code', 'webui', 'js', 'api.js');
const assertions = [];
function add(id, ok, detail) {
  assertions.push({ id, ok: Boolean(ok), detail: String(detail) });
}
function finish(code, error) {
  const result = { probe: PROBE, ok: code === 0 && assertions.every((a) => a.ok),
    exit: code, assertions };
  if (error) result.error = String(error);
  process.stdout.write(`__B45_CACHE_RESULT__=${JSON.stringify(result)}\n`);
  process.exit(code);
}

if (!fs.existsSync(cacheFile) || !fs.existsSync(apiFile)) {
  finish(3, `被测树无效：${tree}（缺 code/webui/js/cache.js 或 api.js）`);
}

globalThis.window = {
  location: { pathname: '/' },
  dispatchEvent() {},
};
let fetchMode = 'ok';
globalThis.fetch = async () => {
  if (fetchMode === 'fail') {
    return { ok: false, status: 422, text: async () => JSON.stringify({ error: 'mock-fail' }) };
  }
  return { ok: true, status: 200, text: async () => JSON.stringify({ ok: true }) };
};

try {
  const { createSwrCache, swrCache, CACHE_KEYS } = await import(pathToFileURL(cacheFile).href);
  const { api } = await import(pathToFileURL(apiFile).href);

  // ── 1) cache.js：1000 key 后 gensSize 有界（begin+commit）──
  {
    const c = createSwrCache({ maxEntries: 4 });
    for (let i = 0; i < 1000; i += 1) {
      const t = c.begin(`k${i}`);
      c.commit(t, { i });
    }
    const st = c.stats();
    add('B45-CACHE-gens-bounded-commit',
      st.size === 4 && st.gensSize <= 8 && st.gensSize >= 1,
      `size=${st.size} gensSize=${st.gensSize} maxEntries=${st.maxEntries}`);
  }

  // ── 2) cache.js：1000 个未提交 begin 也不无界增长 ──
  {
    const c = createSwrCache({ maxEntries: 4 });
    for (let i = 0; i < 1000; i += 1) c.begin(`b${i}`);
    const st = c.stats();
    add('B45-CACHE-gens-bounded-begin', st.gensSize <= 8, `gensSize=${st.gensSize}`);
  }

  // ── 3) cache.js：LRU 淘汰后旧在途 token 不得复活（防 ABA）──
  {
    const c = createSwrCache({ maxEntries: 2 });
    const oldT = c.begin('a');
    const ok1 = c.commit(oldT, { v: 'old' });
    const inflight = c.begin('a');
    c.commit(c.begin('b'), { v: 'b' });
    c.commit(c.begin('c'), { v: 'c' });
    const staleOk = c.commit(inflight, { v: 'stale' });
    const peekStale = c.peek('a');
    const newT = c.begin('a');
    const newOk = c.commit(newT, { v: 'new' });
    const staleAgain = c.commit(inflight, { v: 'stale2' });
    const peekNew = c.peek('a');
    add('B45-CACHE-evict-aba',
      ok1 && staleOk === false && peekStale === null && newOk === true
        && staleAgain === false && peekNew && peekNew.v === 'new',
      `ok1=${ok1} staleOk=${staleOk} peekStale=${JSON.stringify(peekStale)} `
        + `newOk=${newOk} staleAgain=${staleAgain} peekNew=${JSON.stringify(peekNew)}`);
  }

  // ── 4) cache.js：invalidate 后旧 token 失效、新 token 可写 ──
  {
    const c = createSwrCache({ maxEntries: 4 });
    const t1 = c.begin('x');
    c.commit(t1, { v: 1 });
    const t2 = c.begin('x');
    c.invalidate('x');
    const stale = c.commit(t2, { v: 'stale' });
    const t3 = c.begin('x');
    const fresh = c.commit(t3, { v: 'fresh' });
    const staleAgain = c.commit(t2, { v: 'stale2' });
    const got = c.peek('x');
    add('B45-CACHE-invalidate-gen',
      stale === false && fresh === true && staleAgain === false && got && got.v === 'fresh',
      `stale=${stale} fresh=${fresh} staleAgain=${staleAgain} got=${JSON.stringify(got)}`);
  }

  // ── 4b) runDedup：旧 gate=false 在途 + 新 gate=true 复用 → 新消费者提交并取到值 ──
  {
    const c = createSwrCache();
    let release;
    let fetches = 0;
    const p1 = c.runDedup('dedup-gate', () => {
      fetches += 1;
      return new Promise((resolve) => { release = () => resolve({ v: 'first' }); });
    }, { shouldCommit: () => false });
    const p2 = c.runDedup('dedup-gate', () => {
      fetches += 100;
      return Promise.resolve({ v: 'should-not-run' });
    }, { shouldCommit: () => true });
    release();
    const [r1, r2] = await Promise.all([p1, p2]);
    const peek = c.peek('dedup-gate');
    add('B51-CACHE-dedup-consumer-gate',
      fetches === 1 && r1.value && r1.value.v === 'first' && r1.committed === false
        && r2.value && r2.value.v === 'first' && r2.committed === true
        && peek && peek.v === 'first',
      `fetches=${fetches} r1=${JSON.stringify(r1)} r2=${JSON.stringify(r2)} peek=${JSON.stringify(peek)}`);
  }

  // ── 4c) runDedup：同页并发 load()（旧 seq gate=false → 新 seq gate=true）不丢结果 ──
  {
    const c = createSwrCache();
    let release;
    let seq = 1;
    const oldLoad = c.runDedup('page-dedup',
      () => new Promise((resolve) => { release = () => resolve({ v: 'snap' }); }),
      { shouldCommit: () => seq === 1 });
    seq = 2;
    const newLoad = c.runDedup('page-dedup', () => Promise.resolve({ v: 'dupe' }),
      { shouldCommit: () => seq === 2 });
    release();
    const [oldRes, newRes] = await Promise.all([oldLoad, newLoad]);
    const peek = c.peek('page-dedup');
    add('B51-CACHE-dedup-concurrent-load',
      oldRes.committed === false && newRes.committed === true
        && newRes.value && newRes.value.v === 'snap' && peek && peek.v === 'snap',
      `old=${JSON.stringify(oldRes)} new=${JSON.stringify(newRes)} peek=${JSON.stringify(peek)}`);
  }

  // ── 4d) runDedup：多消费者在途期间 invalidate，回包全部丢弃 ──
  {
    const c = createSwrCache();
    let release;
    const p1 = c.runDedup('gen-dedup',
      () => new Promise((resolve) => { release = () => resolve({ v: 'stale' }); }),
      { shouldCommit: () => true });
    const p2 = c.runDedup('gen-dedup', () => Promise.resolve({ v: 'dupe' }),
      { shouldCommit: () => true });
    c.invalidate('gen-dedup');
    release();
    const [r1, r2] = await Promise.all([p1, p2]);
    add('B51-CACHE-dedup-generation-discard',
      r1.committed === false && r2.committed === false && c.peek('gen-dedup') === null,
      `r1=${JSON.stringify(r1)} r2=${JSON.stringify(r2)} peek=${JSON.stringify(c.peek('gen-dedup'))}`);
  }

  // ── 5) api.js：4 个 update* 成功后仅失效 overview ──
  {
    const calls = [
      ['rebuild', () => api.updateRebuild('v1.6.2', 'v1.6.2')],
      ['rollback', () => api.updateRollback('rollback-20261218-000000')],
      ['cleanup', () => api.updateCleanup('rollback-20261218-000000')],
      ['keep', () => api.updateKeep(3)],
    ];
    const bad = [];
    for (const [name, fn] of calls) {
      fetchMode = 'ok';
      swrCache.clear();
      for (const k of [CACHE_KEYS.overview, CACHE_KEYS.manageMcp,
        CACHE_KEYS.spaceMessages('demo'), CACHE_KEYS.manageHealth]) {
        swrCache.commit(swrCache.begin(k), { m: k });
      }
      await fn();
      const p = {
        overview: swrCache.peek(CACHE_KEYS.overview),
        mcp: swrCache.peek(CACHE_KEYS.manageMcp),
        space: swrCache.peek(CACHE_KEYS.spaceMessages('demo')),
        health: swrCache.peek(CACHE_KEYS.manageHealth),
      };
      if (!(p.overview === null && p.mcp !== null && p.space !== null && p.health !== null)) {
        bad.push(`${name}:${JSON.stringify(Object.fromEntries(
          Object.entries(p).map(([k, v]) => [k, v === null])))}`);
      }
    }
    add('B45-API-update-invalidate-overview-only', bad.length === 0,
      bad.length ? bad.join(' | ') : '4 写方法均仅清 overview，保留 manage:mcp/space/health');
  }

  // ── 6) api.js：请求失败不误失效 ──
  {
    const calls = [
      ['rebuild', () => api.updateRebuild('v1.6.2', 'bad')],
      ['rollback', () => api.updateRollback('bad-image')],
      ['cleanup', () => api.updateCleanup('bad-image')],
      ['keep', () => api.updateKeep(99)],
    ];
    const bad = [];
    for (const [name, fn] of calls) {
      fetchMode = 'fail';
      swrCache.clear();
      swrCache.commit(swrCache.begin(CACHE_KEYS.overview), { m: 'ov' });
      swrCache.commit(swrCache.begin(CACHE_KEYS.manageMcp), { m: 'mcp' });
      let threw = false;
      try { await fn(); } catch { threw = true; }
      const ov = swrCache.peek(CACHE_KEYS.overview);
      const mcp = swrCache.peek(CACHE_KEYS.manageMcp);
      if (!(threw && ov !== null && mcp !== null)) bad.push(`${name}:threw=${threw} ov=${JSON.stringify(ov)}`);
    }
    add('B45-API-update-fail-no-invalidate', bad.length === 0,
      bad.length ? bad.join(' | ') : '4 写方法失败均保留 overview/manage:mcp');
  }
} catch (err) {
  finish(3, `探针执行错误：${err && err.stack ? err.stack : err}`);
}

const failed = assertions.filter((a) => !a.ok);
process.stderr.write(`[b45-cache] assertions=${assertions.length} failed=${failed.map((a) => a.id).join(',') || 'none'}\n`);
finish(failed.length ? 1 : 0);

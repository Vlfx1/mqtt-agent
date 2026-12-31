// cache.js —— 全站 WebUI 纯内存 SWR 秒切缓存（批43 T2 / L-85）
// 仅存进程内存：不落任何浏览器持久存储，刷新页面即自然清空。
// 代次契约：begin(key) 采样 → 请求回包 commit(token, value)；
//   invalidate(prefix) / clear() 推进代次，在途旧回包自动 commit=false 丢弃。
// 批51 T1：key 级 inflight 去重 + 一次性预取鲜窗（不改变普通 SWR revalidate 语义）。

const DEFAULT_MAX_ENTRIES = 64;
const DEFAULT_PREFETCH_FRESH_MS = 5000;

function cloneValue(value) {
  try {
    if (typeof structuredClone === 'function') return structuredClone(value);
  } catch { /* fall through to JSON */ }
  try {
    return JSON.parse(JSON.stringify(value));
  } catch {
    return value;
  }
}

function stableQuery(params) {
  const obj = params && typeof params === 'object' ? params : {};
  return Object.keys(obj)
    .filter((k) => obj[k] !== undefined && obj[k] !== null && obj[k] !== '')
    .sort()
    .map((k) => `${k}=${encodeURIComponent(String(obj[k]))}`)
    .join('&');
}

let _authEpoch = 0;
let _instanceId = 'local';

export function currentAuthEpoch() { return _authEpoch; }
export function setCacheInstanceId(id) {
  const next = String(id || 'local');
  const prev = _instanceId;
  _instanceId = next;
  if (prev === 'local' && next !== 'local') {
    const epoch = _authEpoch;
    swrCache.invalidateWhere((k) => {
      const s = String(k);
      return s.startsWith(`space:seats:${epoch}:local:`)
        || s.startsWith(`space:messages:${epoch}:local:`);
    });
  }
}
export function bumpAuthEpoch() {
  _authEpoch += 1;
  swrCache.clear();
  return _authEpoch;
}

export const CACHE_KEYS = {
  overview: 'overview',
  namespaces: (incHidden = false) => (incHidden ? 'namespaces:hidden' : 'namespaces'),
  // 批68：space 维度一律以不可变 space_id 为键（调用方传 space_id；展示名不参与键）。
  routes: (spaceId) => `routes:${encodeURIComponent(String(spaceId ?? ''))}`,
  tasklog: (params = {}) => `tasklog:${stableQuery(params)}`,
  dashboard: (win, gran) => `dashboard:${encodeURIComponent(String(win))}:${encodeURIComponent(String(gran))}`,
  manageHealth: 'manage:health',
  manageMcp: 'manage:mcp',
  spaceSeatsPrefix: 'space:seats:',
  spaceMessagesPrefix: 'space:messages:',
  spaceSeatsLegacy: (spaceId) => `space:seats:${encodeURIComponent(String(spaceId ?? ''))}`,
  spaceMessagesLegacy: (spaceId) => `space:messages:${encodeURIComponent(String(spaceId ?? ''))}`,
  spaceSeats: (spaceId, authEpoch = _authEpoch, instanceId = _instanceId) => `space:seats:${authEpoch}:${instanceId}:${encodeURIComponent(String(spaceId ?? ''))}`,
  spaceMessages: (spaceId, room = 'default', instanceId = _instanceId, authEpoch = _authEpoch) => `space:messages:${authEpoch}:${instanceId}:${encodeURIComponent(String(spaceId ?? ''))}:${encodeURIComponent(String(room ?? 'default'))}`,
};

export function createSwrCache({ maxEntries = DEFAULT_MAX_ENTRIES } = {}) {
  const limit = Math.max(1, Math.trunc(Number(maxEntries)) || DEFAULT_MAX_ENTRIES);
  const entries = new Map();   // key -> { value }；Map 插入序即 LRU 序
  const gens = new Map();      // key -> 当前代次（单调递增，永不复用）
  const inflight = new Map();  // key -> { token, epoch, gen, prefetched, consumed, promise }
  const prefetchFresh = new Map(); // key -> { at, gen, epoch, freshMs }
  let globalEpoch = 0;
  let genSeq = 0;

  function touch(key, entry) {
    entries.delete(key);
    entries.set(key, entry);
  }

  function peek(key) {
    const entry = entries.get(String(key));
    if (!entry) return null;
    touch(String(key), entry);
    return cloneValue(entry.value);
  }

  function pruneGens(keepKey) {
    if (gens.size <= limit * 2) return;
    for (const gk of Array.from(gens.keys())) {
      if (gens.size <= limit * 2) break;
      if (gk !== keepKey && !entries.has(gk)) gens.delete(gk);
    }
  }

  function begin(key) {
    const k = String(key);
    if (!gens.has(k)) gens.set(k, ++genSeq);
    pruneGens(k);
    return { key: k, gen: gens.get(k), epoch: globalEpoch };
  }

  function commit(token, value) {
    if (!token || token.epoch !== globalEpoch) return false;
    const k = String(token.key);
    if (gens.get(k) !== token.gen) return false;
    if (!entries.has(k) && entries.size >= limit) {
      const oldest = entries.keys().next().value;
      if (oldest !== undefined) {
        entries.delete(oldest);
        gens.delete(oldest);
      }
    }
    touch(k, { value: cloneValue(value) });
    while (entries.size > limit) {
      const oldest = entries.keys().next().value;
      if (oldest === undefined) break;
      entries.delete(oldest);
      gens.delete(oldest);
    }
    prefetchFresh.delete(k);  // 任何新提交都使旧预取鲜窗失效
    return true;
  }

  function dropKeyMeta(prefix, all = false) {
    for (const k of Array.from(inflight.keys())) {
      if (all || k.startsWith(prefix)) inflight.delete(k);
    }
    for (const k of Array.from(prefetchFresh.keys())) {
      if (all || k.startsWith(prefix)) prefetchFresh.delete(k);
    }
  }

  function invalidate(prefix) {
    const p = String(prefix ?? '');
    if (!p) return clear();
    let removed = 0;
    for (const k of Array.from(entries.keys())) {
      if (k.startsWith(p)) {
        entries.delete(k);
        removed += 1;
      }
    }
    for (const k of Array.from(gens.keys())) {
      if (k.startsWith(p)) gens.set(k, ++genSeq);
    }
    dropKeyMeta(p);
    return removed;
  }

  /** 按谓词精准失效（带维度键/多实例同 ns 写后清理；同样推进代次并清在途元数据）。 */
  function invalidateWhere(predicate) {
    const match = typeof predicate === 'function' ? predicate : () => false;
    let removed = 0;
    for (const k of Array.from(entries.keys())) {
      if (match(k)) { entries.delete(k); removed += 1; }
    }
    for (const k of Array.from(gens.keys())) {
      if (match(k)) gens.set(k, ++genSeq);
    }
    for (const k of Array.from(inflight.keys())) {
      if (match(k)) inflight.delete(k);
    }
    for (const k of Array.from(prefetchFresh.keys())) {
      if (match(k)) prefetchFresh.delete(k);
    }
    return removed;
  }

  function clear() {
    const removed = entries.size;
    entries.clear();
    gens.clear();
    globalEpoch += 1;
    dropKeyMeta('', true);
    return removed;
  }

  function stats() {
    return { size: entries.size, maxEntries: limit, globalEpoch, gensSize: gens.size };
  }

  /**
   * key 级在途去重：同 key 复用同一 fetcher；每个消费者独立挂入自己的 shouldCommit gate，
   * 任一生效消费者允许且 token 未被 invalidate/clear 推进时 commit 一次，各消费者再按自身 gate
   * 与代次拿到独立 { value, committed, token }。prefetched=true 时成功 commit 后登记
   * 5000ms 一次性预取鲜窗（供 mount consumePrefetch）。
   */
  function runDedup(key, fetcher, { prefetched = false, freshMs = DEFAULT_PREFETCH_FRESH_MS, shouldCommit = null, signal = null } = {}) {
    const k = String(key);
    const cur = inflight.get(k);
    let entry = cur && !cur.settled && cur.epoch === globalEpoch && gens.get(k) === cur.gen ? cur : null;
    let resolve;
    let reject;
    const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
    const consumer = {
      gate: typeof shouldCommit === 'function' ? shouldCommit : () => true,
      resolve, reject, prefetch: Boolean(prefetched),
    };
    if (entry) {
      if (!prefetched) entry.consumed = true;  // mount 已消费该在途预取，不再留鲜窗
      entry.consumers.push(consumer);
      return promise;
    }
    const token = begin(k);
    entry = {
      token, epoch: token.epoch, gen: token.gen,
      prefetched: Boolean(prefetched), consumed: false, settled: false,
      consumers: [consumer], promise: null, signal: signal || null,
    };
    inflight.set(k, entry);
    entry.promise = (async () => {
      try {
        const value = await fetcher();
        const allowed = entry.consumers.map((c) => {
          try { return Boolean(c.gate()); } catch { return false; }
        });
        const committed = allowed.some(Boolean) ? commit(token, value) : false;
        if (committed && entry.prefetched && !entry.consumed) {
          prefetchFresh.set(k, {
            at: Date.now(), gen: token.gen, epoch: token.epoch,
            freshMs: Math.max(0, Number(freshMs) || DEFAULT_PREFETCH_FRESH_MS),
          });
        }
        const stillValid = token.epoch === globalEpoch && gens.get(k) === token.gen;
        entry.consumers.forEach((c, i) => {
          c.resolve({ value, committed: Boolean(committed && allowed[i] && stillValid), token });
        });
      } catch (err) {
        entry.consumers.forEach((c) => c.reject(err));
      } finally {
        entry.settled = true;
      }
    })();
    const cleanup = () => { if (inflight.get(k) === entry) inflight.delete(k); };
    entry.promise.then(cleanup, cleanup);
    return promise;
  }

  function canAbortPrefetchSignal(signal) {
    if (!signal) return false;
    let found = false;
    for (const entry of inflight.values()) {
      if (entry.signal !== signal) continue;
      found = true;
      if (entry.consumers.some((c) => !c.prefetch)) return false;
    }
    return found;
  }

  function dropPrefetchSignal(signal) {
    if (!signal) return false;
    let dropped = false;
    for (const [k, entry] of Array.from(inflight.entries())) {
      if (entry.signal !== signal) continue;
      if (entry.consumers.some((c) => !c.prefetch)) continue;
      inflight.delete(k);
      dropped = true;
    }
    return dropped;
  }

  /** 一次性消费预取鲜窗：命中即清除并返回 true；过期/代次变更/普通缓存返回 false。 */
  function consumePrefetch(key) {
    const k = String(key);
    const m = prefetchFresh.get(k);
    if (!m) return false;
    prefetchFresh.delete(k);
    if (m.epoch !== globalEpoch || gens.get(k) !== m.gen) return false;
    return (Date.now() - m.at) <= m.freshMs;
  }

  return { peek, begin, commit, invalidate, invalidateWhere, clear, stats, runDedup,
           consumePrefetch, canAbortPrefetchSignal, dropPrefetchSignal };
}

export const swrCache = createSwrCache();

export default swrCache;

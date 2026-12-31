// 批 51 T2（V-2-2 / D-3=A）：Antigravity 在途 lease 跟踪 + 关闭串行 offline + lease_offline 自愈。
// 与 ZCode lib/lease_guard.js 对称；独立小模块守 cloud_sse.mjs ≤780 行；纯 Node stdlib。
import { LEASE_RE, requestJson } from "./config.mjs";
import { normalizeWakeError } from "./wake_core.mjs";
import { dropReusableLease } from "./lease_store.mjs";

function ensureState(client) {
  if (!client.inflightLeases) client.inflightLeases = new Set();
  if (!client.offlineSent) client.offlineSent = new Map();
  return client.inflightLeases;
}

function _norm(res) {
  return normalizeWakeError(res && res.status, (res && (res.json ?? res.text)) || "", (res && res.headers) || {});
}

export function isLeaseOffline(res) {
  const n = _norm(res);
  return Boolean(res && res.status === 404 && n.code === "lease_offline");
}

export function isLeaseUnknownSeat(res) {
  const n = _norm(res);
  return Boolean(res && res.status === 404 && n.code === "unknown_seat");
}

export function leaseErrorCode(res) {
  if (isLeaseOffline(res)) return "lease_offline";
  if (isLeaseUnknownSeat(res)) return "unknown_seat";
  return "unknown_lease";
}

export function noteLeaseError(client, res) {
  const code = leaseErrorCode(res);
  const prev = client.lastError;
  const n = _norm(res);
  const seat = n.details && typeof n.details.seat === "string" && n.details.seat
    ? n.details.seat : (res && res.json && typeof res.json.seat === "string" ? res.json.seat : null);
  client.setError(code);
  if (code === "unknown_seat" && prev !== "unknown_seat"
      && typeof client.diagEvent === "function") {
    try { client.diagEvent("lease_404", { ...(seat ? { seat } : {}), code }); } catch { /* ignore */ }
  }
  return code;
}

// 404 统一收口：仅 lease_offline 清 reusable/持久 lease 并立即无退避换新 ID；unknown_seat/unknown_lease 保持原语义。
export function lease404(client, res, { abort = false, schedule = "always" } = {}) {
  const offline = isLeaseOffline(res);
  const unknownSeat = isLeaseUnknownSeat(res);
  if (offline) dropReusableLease(client, client.lease?.leaseId || client.reusableLeaseId || undefined);
  client.lease = null; client.leaseLost = true; client.needBacklog = true;
  if (abort || unknownSeat) { client.abortStream(); client.state = "reconnecting"; }
  noteLeaseError(client, res);
  if (schedule === "always" || (schedule === "offline" && (offline || unknownSeat))) {
    client.scheduleReconnect(offline ? 0 : undefined);
  }
  return offline;
}

export function fireOffline(client, leaseId, timeoutMs = 400) {
  if (!client?.config?.token || !client?.config?.url || !leaseId) return Promise.resolve();
  ensureState(client);
  const existing = client.offlineSent.get(leaseId);
  if (existing) return existing;
  const p = requestJson(`${client.config.url}/mcp/wake/offline`, {
    method: "POST", headers: client.headers(), body: { v: 1, lease_id: leaseId },
    timeoutMs,
  }).catch(() => {});
  client.offlineSent.set(leaseId, p);
  return p;
}

export function trackLease(client, promise) {
  const inflight = ensureState(client);
  const rec = { promise, leaseId: null };
  inflight.add(rec);
  promise.then((res) => {
    const lid = res && res.status === 200 && res.json && res.json.ok === true
      && typeof res.json.lease_id === "string" && LEASE_RE.test(res.json.lease_id)
      ? res.json.lease_id : null;
    rec.leaseId = lid;
    if (!lid) return;
    if (client.disposed || client.closing || client.stopped) {
      void fireOffline(client, lid, 400);
    } else {
      client.offlineSent?.delete(lid);
    }
  }).catch(() => {}).finally(() => { inflight.delete(rec); });
  return promise;
}

export function beginShutdown(client) {
  client.closing = true;
  if (typeof client.abortStream === "function") client.abortStream();
}

function sleep(ms) {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, Math.max(0, Number(ms) || 0));
    if (typeof timer.unref === "function") timer.unref();
  });
}

export function coldWaitMsFor(client) {
  const rt = Number(client?.options?.requestTimeoutMs);
  const raw = Number.isFinite(rt) && rt > 0 ? rt : 3000;
  return Math.min(Math.max(raw, 1500), 3000);
}

export async function waitInflightAndOffline(client, { waitMs = 150, coldWaitMs, offlineTimeoutMs = 400 } = {}) {
  beginShutdown(client);
  const inflight = ensureState(client);
  const recs = [...inflight];
  const collectIds = () => {
    const ids = new Set();
    const add = (id) => { if (typeof id === "string" && LEASE_RE.test(id)) ids.add(id); };
    add(client.lease?.leaseId);
    add(client.reusableLeaseId);
    for (const rec of recs) add(rec.leaseId);
    for (const rec of inflight) add(rec.leaseId);
    return ids;
  };
  if (recs.length) {
    const settled = Promise.allSettled(recs.map((r) => r.promise));
    if (collectIds().size > 0) {
      // 情况 2：已有已知 lease，续租最多等 waitMs；随后 offline 旧 ID 落墓碑，迟到续租必撞 lease_offline。
      await Promise.race([settled, sleep(waitMs)]);
    } else {
      // 情况 3：冷启无 ID 首租在途，不得提前退出；给足 coldWaitMs 等首个 200 lease_id 落地后补 offline。
      const explicitCold = coldWaitMs === undefined || coldWaitMs === null ? NaN : Number(coldWaitMs);
      const coldBudget = Number.isFinite(explicitCold) ? Math.max(0, explicitCold) : coldWaitMsFor(client);
      const first = Math.min(Math.max(0, Number(waitMs) || 0), coldBudget);
      await Promise.race([settled, sleep(first)]);
      if (collectIds().size === 0) {
        const remaining = coldBudget - first;
        if (remaining > 0) await Promise.race([settled, sleep(remaining)]);
      }
    }
  }
  const ids = collectIds();
  if (ids.size) {
    const calls = [...ids].map((id) => fireOffline(client, id, offlineTimeoutMs));
    await Promise.race([
      Promise.allSettled(calls),
      sleep(Math.max(0, Number(offlineTimeoutMs) || 0) + 50),
    ]);
  }
}

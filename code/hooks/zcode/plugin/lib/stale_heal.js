// 批 53 T2：ZCode 首启 stale 席位低频周期自愈（H5）。
// 单定时器、仅 staleReasons 非空挂起、60s→300s 退避；仅 idle/busy 判恢复；
// 恢复四步：clearStale → 重建 SeatGate → 重入租约 → needBacklog + 补收。
import { SeatGate } from "./idle_gate.js";

const BASE_MS = 60000;
const MAX_MS = 300000;

function baseMs(client) {
  const raw = Number(client?.options?.staleHealBaseMs);
  return Number.isFinite(raw) && raw > 0 ? raw : BASE_MS;
}

function maxMs(client, base) {
  const raw = Number(client?.options?.staleHealMaxMs);
  return Number.isFinite(raw) && raw > 0 ? Math.max(base, raw) : Math.max(base, MAX_MS);
}

export function cancelStaleHeal(client) {
  if (!client) return;
  if (client.staleHealTimer) {
    clearTimeout(client.staleHealTimer);
    client.staleHealTimer = null;
  }
  client.staleHealAttempt = 0;
}

export function scheduleStaleHeal(client) {
  if (!client || client.disposed || client.stopped || !client.config
      || typeof client.probeFn !== "function") return;
  if (!client.staleReasons || client.staleReasons.size === 0) {
    cancelStaleHeal(client);
    return;
  }
  if (client.staleHealTimer || client.staleHealBusy) return;
  const base = baseMs(client);
  const cap = maxMs(client, base);
  const attempt = Math.max(0, Math.min(8, Number(client.staleHealAttempt) || 0));
  const delay = Math.min(cap, base * (2 ** attempt));
  client.staleHealTimer = setTimeout(() => {
    client.staleHealTimer = null;
    if (client.staleHealBusy) { scheduleStaleHeal(client); return; }
    void runStaleHeal(client);
  }, delay);
  if (typeof client.staleHealTimer.unref === "function") client.staleHealTimer.unref();
}

export function maybeScheduleStaleHeal(client) {
  if (!client) return;
  if (!client.staleReasons || client.staleReasons.size === 0) {
    cancelStaleHeal(client);
    return;
  }
  if (client.disposed || client.stopped || !client.config
      || typeof client.probeFn !== "function") return;
  if (client.staleHealTimer || client.staleHealBusy) return;
  scheduleStaleHeal(client);
}

function rebuildGate(client, key, entry) {
  if (!client.gates) client.gates = new Map();
  if (!client.gateMeta) client.gateMeta = new Map();
  const old = client.gates.get(key);
  if (old) {
    try { old.dispose(); } catch { /* ignore */ }
  }
  client.gates.set(key, new SeatGate({
    seat: key,
    probe: () => client.probeFn ? client.probeFn(entry.sessionId)
      : Promise.resolve({ state: "unknown", reason: "no-session-api" }),
    dispatch: (batch) => client.deliver(key, batch),
    waitIdle: entry.waitIdle, waitIdleTimeoutS: entry.waitIdleTimeoutS,
    timings: client.options, now: client.now, monoNow: client.monoNow,
    log: (m) => client.logLine(m),
  }));
  client.gateMeta.set(key, JSON.stringify(entry));
  if (client.seatsState.get(key) === "stale") client.seatsState.set(key, "pending");
}

async function probeOne(client, sessionId) {
  try {
    if (typeof client.safeProbe === "function") return await client.safeProbe(sessionId);
    return await client.probeFn(sessionId);
  } catch {
    return { state: "unknown", reason: "probe-error" };
  }
}

async function reenterLease(client) {
  if (client.lease?.leaseId) {
    if (client.heartbeatTimer) {
      clearTimeout(client.heartbeatTimer);
      client.heartbeatTimer = null;
    }
    await client.renewLease();
  } else {
    await client.connect();
  }
}

async function runStaleHeal(client) {
  if (!client || client.staleHealBusy) return;
  if (client.disposed || client.stopped || !client.config
      || typeof client.probeFn !== "function") return;
  if (!client.staleReasons || client.staleReasons.size === 0) {
    cancelStaleHeal(client);
    return;
  }
  client.staleHealBusy = true;
  const recovered = [];
  try {
    for (const key of [...client.staleReasons.keys()]) {
      if (client.disposed || client.stopped) break;
      const entry = client.config?.seats?.[key];
      if (!entry || typeof entry.sessionId !== "string" || !entry.sessionId) continue;
      const snapEpoch = client.configEpoch;
      const snapSessionId = entry.sessionId;
      const result = await probeOne(client, snapSessionId);
      if (client.disposed || client.stopped) break;
      if (client.configEpoch !== snapEpoch) continue;
      const current = client.config?.seats?.[key];
      if (!current || current.sessionId !== snapSessionId) continue;
      if (!client.staleReasons.has(key)) continue;
      if (!result || (result.state !== "idle" && result.state !== "busy")) continue;
      client.clearStale(key);
      rebuildGate(client, key, current);
      recovered.push(key);
    }
    if (recovered.length && !client.disposed && !client.stopped) {
      client.needBacklog = true;
      await reenterLease(client);
      if (!client.disposed && !client.stopped && client.lease?.leaseId
          && client.state !== "auth_error") {
        client.needBacklog = true;
        void client.syncBacklog();
        for (const key of recovered) client.logLine(`stale_heal_ok seat=${key}`);
      }
    }
  } finally {
    client.staleHealBusy = false;
    if (!client.disposed && !client.stopped && client.staleReasons
        && client.staleReasons.size > 0) {
      client.staleHealAttempt = (Number(client.staleHealAttempt) || 0) + 1;
      scheduleStaleHeal(client);
    } else if (client.staleReasons && client.staleReasons.size === 0) {
      cancelStaleHeal(client);
    }
  }
}

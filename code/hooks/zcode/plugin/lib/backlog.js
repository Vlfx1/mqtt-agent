// 批 52 T2 / 批59 T3：ZCode backlog 补收（H2 有界回溯 + keyset 分页 + 非 200 退避重试）。
import { fetchBacklogPages } from "./backlog_pager.js";
import { backlogSinceMs } from "./wake_health.js";

export async function syncBacklog(client) {
  if (client.disposed || client.stopped || !client.config || !client.lease?.leaseId) return;
  if (client.backlogInFlight) {
    client.needBacklog = true;
    client.backlogPendingAgain = true;
    return;
  }
  const epoch = client.networkEpoch;
  const leaseId = client.lease.leaseId;
  const flightId = (client._backlogFlightSeq || 0) + 1;
  client._backlogFlightSeq = flightId;
  client._backlogFlightId = flightId;
  client.backlogInFlight = true;
  client.backlogPendingAgain = false;
  let ok = false;
  let auth401 = false;
  try {
    const nowMs = client.now();
    const sinceMs = backlogSinceMs({
      nowMs, lastSyncAt: client.lastSyncAt,
      minLookbackMs: client.options.backlogSinceMinMs,
      maxLookbackMs: client.options.backlogSinceMaxMs,
    });
    const since = encodeURIComponent(new Date(sinceMs).toISOString());
    const base = client.endpoint(
      `/mcp/wake/backlog?lease_id=${encodeURIComponent(leaseId)}&since=${since}`
      + `&limit=${client.options.backlogLimit}`);
    const urlFor = (cursor) => base + (cursor ? `&cursor=${encodeURIComponent(cursor)}` : "");
    const live = () => !client.disposed && !client.stopped
      && client.networkEpoch === epoch && client.lease?.leaseId === leaseId;
    const result = await fetchBacklogPages({
      client, urlFor, timeoutMs: client.options.requestTimeoutMs, isLive: live,
      onPage: (j) => {
        if (typeof j.epoch === "string" && client.lease) client.lease.epoch = j.epoch;
        for (const item of Array.isArray(j.items) ? j.items : []) {
          if (item && typeof item === "object") client.onWakeEvent(item, item.kind || "message");
        }
      },
    });
    if (result.stale) return;
    if (result.status === 401) {
      auth401 = true;
      client.state = "auth_error"; client.setError("unauthorized");
      client.needBacklog = true;
      client.scheduleReconnect(client.options.reconnectMaxMs);
      return;
    }
    if (!result.ok) {
      const status = result.status || 0;
      client.setError(`backlog_http_${status}`);
      client.needBacklog = true;
      client.diagEvent("backlog_fail", {
        code: status && status !== 200 ? `http_${status}` : (result.error || "backlog_error"),
      });
      scheduleBacklogRetry(client);
      return;
    }
    if (result.highWater && client.lease) client.lease.lastEventId = result.highWater;
    client.lastSyncAt = nowMs;
    ok = true;
    client.backlogRetries = 0;
    if (client.backlogRetryTimer) {
      clearTimeout(client.backlogRetryTimer); client.backlogRetryTimer = null;
    }
  } finally {
    if (client._backlogFlightId === flightId) {
      const again = Boolean(client.backlogPendingAgain);
      const live = !client.disposed && !client.stopped && Boolean(client.config)
        && client.networkEpoch === epoch && client.lease?.leaseId === leaseId;
      client._backlogFlightId = 0;
      client.backlogPendingAgain = false;
      client.backlogInFlight = false;
      if (ok && !again) client.needBacklog = false;
      if (again && live) client.needBacklog = true;
      if (!ok && !auth401 && live) {
        client.needBacklog = true;
        if (!client.backlogRetryTimer) scheduleBacklogRetry(client);
      }
      if (ok && again && live) void syncBacklog(client);
    }
  }
}

export function scheduleBacklogRetry(client) {
  if (client.disposed || client.stopped || !client.config || !client.lease?.leaseId) return;
  if (client.backlogRetryTimer) return;
  const base = Number(client.options.backlogRetryBaseMs) || 1000;
  const cap = Number(client.options.backlogRetryMaxMs) || 30000;
  const attempt = Math.min(client.backlogRetries, 6);
  const delay = Math.min(cap, base * (2 ** attempt));
  client.backlogRetries += 1;
  try { client.diag.bump("backlogRetries"); } catch { /* ignore */ }
  client.diagEvent("backlog_retry", {
    elapsed_ms: delay, code: `attempt_${client.backlogRetries}`,
  });
  client.backlogRetryTimer = setTimeout(() => {
    client.backlogRetryTimer = null;
    if (client.disposed || client.stopped || !client.config) return;
    void syncBacklog(client);
  }, delay);
  if (typeof client.backlogRetryTimer.unref === "function") {
    client.backlogRetryTimer.unref();
  }
}

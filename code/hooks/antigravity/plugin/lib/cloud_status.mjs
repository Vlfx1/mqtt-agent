// 批 52 T2：AGY /cloud/status 视图（保留全部既有键，增量透出 stream/diag/逐席诊断）。
import { tokenId, urlWarnings } from "./config.mjs";
import { conversationIdOf } from "./seats.mjs";
import { scrubDeliverError } from "./wake_health.mjs";

function emptyDiag() {
  return { clock_jumps: 0, backlog_retries: 0, send_timeouts: 0, recent_events: [] };
}

function streamView(client) {
  const state = !client.config ? "disabled"
    : (client.streamAbort ? (client.state === "connected" ? "connected" : "connecting")
      : (client.state === "connected" ? "disconnected" : (client.state || "disconnected")));
  let age = null;
  if (client.lastStreamDataAt !== null && client.lastStreamDataAt !== undefined
      && typeof client.monoNow === "function") {
    const ms = Number(client.monoNow()) - Number(client.lastStreamDataAt);
    if (Number.isFinite(ms)) age = Math.max(0, Math.round(ms) / 1000);
  }
  return {
    state,
    connected_at: client.streamConnectedAt || null,
    last_data_age_s: age,
    reconnect_attempts: Number(client.streamReconnects) || 0,
  };
}

export function buildStatus(client) {
  const seats = {};
  const tokens = typeof client.redactTokens === "function" ? client.redactTokens() : [];
  for (const [key, entry] of Object.entries(client.config?.seats || {})) {
    const gate = client.gates.get(key);
    const gs = gate ? gate.status()
      : { gateState: "idle", pendingCount: 0, inflight: false,
        lastDeliverAt: null, lastDeliverError: null, deliverFailStreak: 0 };
    const state = client.seatsState.get(key) || "pending";
    const conv = conversationIdOf(entry);
    const row = {
      sessionId: conv, conversationId: conv,
      space_name: entry.space_name || null, seat_name: entry.seat_name || null,
      waitIdle: entry.waitIdle,
      leaseState: state, gateState: gs.gateState, pendingCount: gs.pendingCount,
      inflight: Boolean(gs.inflight),
      last_deliver_at: gs.lastDeliverAt ?? null,
      last_deliver_error: gs.lastDeliverError == null ? null
        : scrubDeliverError(gs.lastDeliverError, tokens, "unknown", 64),
      deliverFailStreak: Number(gs.deliverFailStreak) || 0,
    };
    if (state === "stale") row.staleReason = client.staleReasons.get(key) || "session_not_found";
    seats[key] = row;
  }
  const diag = client.diag && typeof client.diag.stats === "function"
    ? client.diag.stats() : emptyDiag();
  return {
    ok: true, configured: Boolean(client.config),
    connected: client.state === "connected",
    state: client.config ? client.state : "disabled",
    url: client.config?.url || null,
    token_id: client.config ? tokenId(client.config.token) : null,
    machine: client.config?.machine || null,
    lease_id: client.lease?.leaseId || null, epoch: client.lease?.epoch || null,
    last_error: client.lastError ? scrubDeliverError(client.redact(client.lastError),
      tokens, "unknown", 300) : null,
    seats, credentialsReady: client.credentialsReady(),
    credentialsSource: client.credentialsSource(),
    warnings: client.config ? urlWarnings(client.config.url) : [],
    stream: streamView(client),
    diag,
  };
}

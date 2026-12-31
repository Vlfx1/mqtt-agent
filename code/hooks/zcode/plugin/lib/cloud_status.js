// 批 52 T2：ZCode /cloud/status 视图（保留全部既有键，增量透出 stream/diag/逐席诊断）。
import { tokenId } from "./config.js";
import { scrubDeliverError, withReviveDiag } from "./wake_health.js";

function emptyDiag() {
  return withReviveDiag(
    { clock_jumps: 0, backlog_retries: 0, send_timeouts: 0, recent_events: [] },
    { attempts: 0, ok: 0, fail: 0, cooldown_skip: 0 },
  );
}

function streamView(cloud) {
  const state = !cloud.config ? "disabled"
    : (cloud.streamAbort ? (cloud.state === "connected" ? "connected" : "connecting")
      : (cloud.state === "connected" ? "disconnected" : (cloud.state || "disconnected")));
  let age = null;
  if (cloud.lastStreamDataAt !== null && cloud.lastStreamDataAt !== undefined
      && typeof cloud.monoNow === "function") {
    const ms = Number(cloud.monoNow()) - Number(cloud.lastStreamDataAt);
    if (Number.isFinite(ms)) age = Math.max(0, Math.round(ms) / 1000);
  }
  return {
    state,
    connected_at: cloud.streamConnectedAt || null,
    last_data_age_s: age,
    reconnect_attempts: Number(cloud.streamReconnects) || 0,
  };
}

export function disabledCloudStatus() {
  return {
    ok: true, configured: false, connected: false, state: "disabled",
    url: null, token_id: null, machine: null, lease_id: null, epoch: null,
    last_error: null, seats: {},
    stream: { state: "disabled", connected_at: null, last_data_age_s: null,
      reconnect_attempts: 0 },
    diag: emptyDiag(),
  };
}

export function buildCloudStatus(cloud) {
  if (!cloud) return disabledCloudStatus();
  const seats = {};
  const tokens = typeof cloud.redactTokens === "function" ? cloud.redactTokens() : [];
  for (const [key, entry] of Object.entries(cloud.config?.seats || {})) {
    const gate = cloud.gates.get(key);
    const gs = gate ? gate.status()
      : { gateState: "idle", pendingCount: 0, inflight: false,
        lastDeliverAt: null, lastDeliverError: null, deliverFailStreak: 0 };
    seats[key] = {
      sessionId: entry.sessionId,
      space_name: entry.space_name || null,
      seat_name: entry.seat_name || null,
      waitIdle: entry.waitIdle,
      leaseState: cloud.seatsState.get(key) || "pending",
      gateState: gs.gateState,
      pendingCount: gs.pendingCount,
      inflight: Boolean(gs.inflight),
      last_deliver_at: gs.lastDeliverAt ?? null,
      last_deliver_error: gs.lastDeliverError == null ? null
        : scrubDeliverError(gs.lastDeliverError, tokens, "unknown", 64),
      deliverFailStreak: Number(gs.deliverFailStreak) || 0,
    };
    if (seats[key].leaseState === "stale") {
      seats[key].staleReason = cloud.staleReason(key) || "session_not_found";
    }
  }
  let diag = cloud.diag && typeof cloud.diag.stats === "function"
    ? cloud.diag.stats() : emptyDiag();
  if (!diag || typeof diag !== "object") diag = emptyDiag();
  else if (!Object.prototype.hasOwnProperty.call(diag, "revive")) {
    diag = withReviveDiag(diag, { attempts: 0, ok: 0, fail: 0, cooldown_skip: 0 });
  }
  return {
    ok: true,
    configured: Boolean(cloud.config),
    connected: cloud.state === "connected",
    state: cloud.config ? cloud.state : "disabled",
    url: cloud.config?.url || null,
    token_id: cloud.config ? tokenId(cloud.config.token) : null,
    machine: cloud.config?.machine || null,
    lease_id: cloud.lease?.leaseId || null,
    epoch: cloud.lease?.epoch || null,
    last_error: cloud.lastError ? scrubDeliverError(cloud.redact(cloud.lastError),
      tokens, "unknown", 300) : null,
    seats,
    stream: streamView(cloud),
    diag,
  };
}

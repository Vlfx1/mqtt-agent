// Antigravity 插件 —— 租约续期与 lease_lost 处理（批60 T3 从 cloud_sse.mjs 拆出，统一职责切面）。
import { clearPersistedLease, dropReusableLease } from "./lease_store.mjs";
import { scheduleConflictProbe } from "./conflict_probe.mjs";
import { lease404 } from "./lease_guard.mjs";
import { normalizeWakeError } from "./wake_core.mjs";

export async function renewLeaseImpl(client) {
  if (client.disposed || client.stopped || client.closing || !client.config || !client.lease?.leaseId) return;
  if (client.checkClockJump()) {
    client.needBacklog = true;
    client.abortStream(); client.openStream();
  }
  const seats = client.eligibleSeats();
  if (seats.length === 0) {
    if (client.hasConflictSeats()) scheduleConflictProbe(client);
    client.scheduleHeartbeat(); return;
  }
  const res = await client.leaseRequest({ seats, leaseId: client.lease.leaseId });
  if (client.disposed || client.closing) return;
  if (res.status === 200 && res.json && res.json.ok === true) {
    const oldEpoch = client.lease.epoch;
    if (!client.applyLease(res, "renew", seats)) {
      client.setError("lease_renew_invalid"); client.scheduleHeartbeat(); return;
    }
    if (client.streamIsStale()) {
      client.needBacklog = true;
      client.diagEvent("stream_rebuild", { code: "renew_stale" });
      client.abortStream(); client.openStream();
    } else if (client.lease.epoch && oldEpoch && client.lease.epoch !== oldEpoch) {
      client.abortStream(); client.openStream();
    }
    return;
  }
  if (res.status === 401) {
    client.state = "auth_error"; client.setError("unauthorized");
    client.diagEvent("renew_401", { code: "unauthorized" });
    client.abortStream(); client.scheduleReconnect(client.options.reconnectMaxMs); return;
  }
  const norm = normalizeWakeError(res.status, res.json ?? res.text ?? "", res.headers || {});
  if (res.status === 409) {
    const seat = norm.details?.seat || (res.json && typeof res.json.seat === "string" ? res.json.seat : null);
    if (seat && client.config.seats[seat]) client.seatsState.set(seat, "conflict");
    client.setError("lease_conflict"); scheduleConflictProbe(client);
    client.scheduleHeartbeat(); return;
  }
  if (res.status === 403 && norm.code === "lease_forbidden") {
    const bad = client.lease?.leaseId || client.reusableLeaseId || undefined;
    client.lease = null; client.abortStream();
    dropReusableLease(client, bad);
    client.state = "reconnecting"; client.setError("lease_forbidden");
    client.scheduleReconnect(); return;
  }
  if (res.status === 404) { lease404(client, res, { abort: true }); return; }
  if (client.lease && client.now() - client.lease.lastRenewAt >= client.lease.ttlMs) {
    client.lease = null; client.leaseLost = true; client.abortStream(); client.state = "reconnecting";
    client.setError(norm.code || res.error || `lease_http_${res.status || 0}`); client.scheduleReconnect(); return;
  }
  client.setError(norm.code || res.error || `lease_http_${res.status || 0}`);
  client.scheduleHeartbeat();
}

export function onLeaseLostImpl(client, data) {
  const seat = typeof data.seat === "string" ? data.seat : "*";
  const reason = typeof data.reason === "string" ? data.reason : "lease_lost";
  client.setError(`lease_lost:${reason}`);
  client.logLine(`lease_lost seat=${seat} reason=${reason}`);
  if (reason === "replaced") {
    const replacedId = client.lease?.leaseId || null;
    client.lease = null; client.leaseLost = true;
    client.reusableLeaseId = null;
    if (replacedId) clearPersistedLease(client, replacedId);
    for (const key of Object.keys(client.config?.seats || {})) {
      if (!client.staleReasons.has(key)) client.seatsState.set(key, "conflict");
    }
    client.abortStream();
    scheduleConflictProbe(client);
    return;
  }
  const resetAll = reason === "expired"
    || ((reason === "shutdown" || reason === "hidden_namespace") && seat === "*");
  if (seat === "*") {
    for (const key of Object.keys(client.config?.seats || {})) {
      if (client.staleReasons.has(key)) continue;
      client.seatsState.set(key, resetAll ? "pending" : "conflict");
    }
  } else if (client.config?.seats?.[seat]) client.seatsState.set(seat, "conflict");
  if (reason === "expired" || ((reason === "shutdown" || reason === "hidden_namespace")
      && seat === "*")) {
    if (client.lease) { client.lease.leaseId = null; client.lease.lastEventId = null; }
    client.needBacklog = true; client.leaseLost = true; client.abortStream();
    client.scheduleReconnect();
  }
  if (client.hasConflictSeats()) scheduleConflictProbe(client);
}

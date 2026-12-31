// Antigravity 插件 —— 手动/自动切绑（批48 T3）：configEpoch 竞态闭合 + stale 守卫 +
// 先 applyLease 再写盘 + 过滤 conflict/stale 席；从 cloud_sse.mjs 拆出以满足行预算。
import { ConfigError, cloneConfig } from "./config.mjs";
import { scheduleConflictProbe } from "./conflict_probe.mjs";
import { dropReusableLease } from "./lease_store.mjs";
import { isLeaseOffline, isLeaseUnknownSeat, lease404, noteLeaseError } from "./lease_guard.mjs";
import { normalizeWakeError } from "./wake_core.mjs";
import { resolveLeaseSeat } from "./seat_names.mjs";
import {
  conversationIdOf, normalizeBindInput, resolveAutoBindInput, seatKeys, withSeatBound,
  withSeatConversation,
} from "./seats.mjs";

export async function bindManual(client, body) {
  if (!client.config) throw new ConfigError("cloud_not_configured", "cloud config is not configured");
  const input = normalizeBindInput(body);
  const epoch = client.configEpoch;
  const proposed = withSeatBound(client.config, input);
  const seats = client.leaseSeatsFor(proposed, input.seatKey);
  const result = await client.leaseRequest({
    seats, leaseId: client.currentLeaseId(), force: input.force,
  });
  if (client.disposed || client.closing) return { status: 503, json: { ok: false, error: "shutting_down" } };
  if (result.status === 401) return { status: 401, json: { ok: false, error: "unauthorized" } };
  const norm = normalizeWakeError(result.status, result.json ?? result.text ?? "", result.headers || {});
  if (result.status === 403 && norm.code === "lease_forbidden") {
    const bad = client.lease?.leaseId || client.reusableLeaseId || undefined;
    client.lease = null; dropReusableLease(client, bad); client.setError("lease_forbidden");
    const out = result.json && typeof result.json === "object"
      ? { ok: false, ...result.json } : { ok: false, error: "lease_forbidden" };
    return { status: 403, json: out };
  }
  if (result.status === 409) {
    const seat = norm.details?.seat || (result.json && typeof result.json.seat === "string"
      ? result.json.seat : input.seatKey);
    if (client.config.seats[seat]) client.seatsState.set(seat, "conflict");
    client.setError("lease_conflict"); scheduleConflictProbe(client);
    const out = result.json && typeof result.json === "object"
      ? { ok: false, ...result.json } : { ok: false, error: "lease_conflict" };
    return { status: 409, json: out };
  }
  if (result.status !== 200 || !result.json || result.json.ok !== true) {
    if (isLeaseOffline(result)) lease404(client, result, { schedule: "offline" });
    else if (isLeaseUnknownSeat(result)) noteLeaseError(client, result);
    const out = result.json && typeof result.json === "object"
      ? { ok: false, ...result.json }
      : { ok: false, error: result.error || `lease_http_${result.status || 0}` };
    return { status: result.status === 0 ? 503 : (result.status || 503), json: out };
  }
  if (client.configEpoch !== epoch) {
    return { status: 409, json: { ok: false, error: "config_changed" } };
  }
  if (!client.applyLease(result, "bind", seats)) {
    return { status: 503, json: { ok: false, error: "lease_invalid" } };
  }
  const merged = cloneConfig(proposed);
  for (const item of client.lease?.seatInfo || []) {
    const entry = merged.seats[item.key];
    if (!entry) continue;
    if (item.space_name) entry.space_name = item.space_name;
    if (item.seat_name) entry.seat_name = item.seat_name;
  }
  client.clearStale(input.seatKey);
  client.writeConfig(merged);
  client.useConfig(merged);
  client.markSeatState(input.seatKey, "active");
  client.needBacklog = true;
  void client.syncBacklog();
  if (!client.streamAbort || client.state !== "connected") {
    client.abortStream();
    client.openStream();
  }
  return { status: 200, json: {
    ok: true, v: 1, seat: input.seatKey,
    conversationId: input.entry.conversationId,
    sessionId: input.entry.conversationId,
    lease_id: client.lease.leaseId, holder: client.lease.holder, epoch: client.lease.epoch,
  } };
}
export async function runAutoBind(client, job) {
  if (client.disposed || !client.config) return;
  const { seatKey, conversationId } = job;
  const epoch = job.configEpoch !== undefined ? job.configEpoch : client.configEpoch;
  if (epoch !== client.configEpoch) {
    client.logLine(`auto_bind_skip seat=${seatKey} reason=config_changed`); return;
  }
  const existing = client.config.seats[seatKey];
  const oldConv = existing ? conversationIdOf(existing) : "";
  const state = client.seatsState.get(seatKey) || (existing ? "pending" : null);
  if (oldConv === conversationId && state !== "stale" && state !== "conflict") return;
  if (oldConv && oldConv !== conversationId) {
    if (client.isRunningActivity(oldConv)) {
      client.noteAutoSkip(seatKey, "old_running"); return;
    }
    if (client.credentialsReady()) {
      const meta = await client.agentapi.getConversationMetadata(oldConv, {
        credentials: client.credentials, timeoutMs: 10000,
      });
      if (client.disposed) return;
      if (client.configEpoch !== epoch) {
        client.logLine(`auto_bind_skip seat=${seatKey} reason=config_changed`); return;
      }
      if (meta.state === "ok") {
        if (client.isRunningActivity(oldConv)) {
          client.noteAutoSkip(seatKey, "old_running"); return;
        }
      } else if (meta.state !== "not_found" && client.isRunningActivity(oldConv)) {
        client.noteAutoSkip(seatKey, "old_running"); return;
      }
    }
  }
  if (client.disposed || !client.config) return;
  if (client.configEpoch !== epoch) {
    client.logLine(`auto_bind_skip seat=${seatKey} reason=config_changed`); return;
  }
  const latest = client.config.seats[seatKey];
  if (existing && !latest) {
    client.logLine(`auto_bind_skip seat=${seatKey} reason=unbound`); return;
  }
  if (latest && conversationIdOf(latest) === conversationId
      && !client.staleReasons.has(seatKey)
      && client.seatsState.get(seatKey) !== "stale"
      && client.seatsState.get(seatKey) !== "conflict") return;
  const baseExisting = latest || existing;
  const proposed = withSeatConversation(client.config, seatKey, conversationId, baseExisting);
  const activeLease = Boolean(client.lease?.leaseId && client.lease.seats?.has(seatKey)
    && client.seatsState.get(seatKey) === "active");
  if (activeLease) {
    client.writeConfig(proposed);
    client.clearStale(seatKey);
    client.useConfig(proposed);
    client.markSeatState(seatKey, "active");
    client.needBacklog = true;
    void client.syncBacklog();
    client.kickGates();
    return;
  }
  const seats = client.leaseSeatsFor(proposed, seatKey);
  const beforeKeys = new Set(Object.keys(client.config.seats));
  const result = await client.leaseRequest({
    seats, leaseId: client.currentLeaseId(), force: false,
  });
  if (client.disposed || client.closing) return;
  if (client.configEpoch !== epoch) {
    client.logLine(`auto_bind_skip seat=${seatKey} reason=config_changed`); return;
  }
  if (result.status === 401) {
    client.state = "auth_error"; client.setError("unauthorized"); return;
  }
  const norm = normalizeWakeError(result.status, result.json ?? result.text ?? "", result.headers || {});
  if (result.status === 403 && norm.code === "lease_forbidden") {
    const bad = client.lease?.leaseId || client.reusableLeaseId || undefined;
    client.lease = null; dropReusableLease(client, bad); client.setError("lease_forbidden"); return;
  }
  if (result.status === 409) {
    const seat = norm.details?.seat || (result.json && typeof result.json.seat === "string"
      ? result.json.seat : seatKey);
    client.seatsState.set(seat, "conflict");
    client.setError("lease_conflict"); scheduleConflictProbe(client); return;
  }
  if (result.status !== 200 || !result.json || result.json.ok !== true) {
    if (isLeaseOffline(result)) lease404(client, result, { schedule: "offline" });
    else if (isLeaseUnknownSeat(result)) noteLeaseError(client, result);
    else client.setError(result.error || `lease_http_${result.status || 0}`);
    return;
  }
  if (!client.applyLease(result, "auto", seats)) {
    client.setError("lease_invalid"); return;
  }
  const resolved = resolveLeaseSeat(client.config, client.lease, seatKey, beforeKeys);
  const targetKey = resolved?.key || seatKey;
  const finalExisting = client.config.seats[targetKey] || existing;
  if (resolved && targetKey !== seatKey && finalExisting
      && conversationIdOf(finalExisting) !== conversationId) {
    const oldConv = conversationIdOf(finalExisting);
    if (client.isRunningActivity(oldConv)) {
      client.noteAutoSkip(targetKey, "old_running"); return;
    }
    if (client.credentialsReady()) {
      const meta = await client.agentapi.getConversationMetadata(oldConv, {
        credentials: client.credentials, timeoutMs: 10000,
      });
      if (client.disposed) return;
      if (client.configEpoch !== epoch) {
        client.logLine(`auto_bind_skip seat=${targetKey} reason=config_changed`); return;
      }
      if (meta.state === "ok") {
        if (client.isRunningActivity(oldConv)) {
          client.noteAutoSkip(targetKey, "old_running"); return;
        }
      } else if (meta.state !== "not_found" && client.isRunningActivity(oldConv)) {
        client.noteAutoSkip(targetKey, "old_running"); return;
      }
    }
  }
  const finalProposed = withSeatConversation(client.config, targetKey, conversationId,
    finalExisting || existing);
  if (resolved && resolved.space_name) finalProposed.seats[targetKey].space_name = resolved.space_name;
  if (resolved && resolved.seat_name) finalProposed.seats[targetKey].seat_name = resolved.seat_name;
  if (targetKey !== seatKey && Object.hasOwn(finalProposed.seats, seatKey)
      && !Object.hasOwn(client.config.seats, seatKey)) {
    delete finalProposed.seats[seatKey];
  }
  client.clearStale(targetKey);
  client.writeConfig(finalProposed);
  client.useConfig(finalProposed);
  client.markSeatState(targetKey, "active");
  client.needBacklog = true;
  void client.syncBacklog();
  if (!client.streamAbort || client.state !== "connected") {
    client.abortStream();
    client.openStream();
  }
  client.kickGates();
}
export function autoBindJob(client, body) {
  let resolved;
  try {
    resolved = resolveAutoBindInput(client.config, body);
  } catch (error) {
    const code = error && error.code ? error.code : "invalid-input";
    return { status: code === "cloud_not_configured" ? 409 : 400,
      json: { ok: false, error: code, message: error.message || code } };
  }
  if (resolved.skip) {
    return { status: 200, json: { ok: true, skipped: true, reason: resolved.reason } };
  }
  const { seatKey, conversationId } = resolved;
  const existing = client.config.seats[seatKey];
  const state = client.seatsState.get(seatKey) || (existing ? "pending" : null);
  if (existing && existing.conversationId === conversationId
      && state !== "stale" && state !== "conflict") {
    return { status: 200, json: { ok: true, unchanged: true, seat: seatKey } };
  }
  client.enqueueAuto(seatKey, { seatKey, conversationId, configEpoch: client.configEpoch });
  return { status: 202, json: { ok: true, queued: true, seat: seatKey } };
}

export function enqueueAutoJob(client, seatKey, job) {
  const prev = client.autoQueues.get(seatKey) || Promise.resolve();
  const next = prev.then(() => client.runAutoBind(job)).catch((error) => {
    client.logLine(`auto_bind_failed seat=${seatKey} error=${error && error.code || "error"}`);
  });
  client.autoQueues.set(seatKey, next);
  void next.finally(() => {
    if (client.autoQueues.get(seatKey) === next) client.autoQueues.delete(seatKey);
  });
}

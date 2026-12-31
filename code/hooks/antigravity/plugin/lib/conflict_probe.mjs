// Antigravity 插件 —— conflict 60s 低频非 force 自愈探针（批48 T3 / R-3）。
// 覆盖全席 conflict（无活跃 lease）与部分席 conflict（已有 lease）；
// 请求必带「当前活跃非 stale 席 + 目标 conflict 席」防服务端剪席；绝无 force:true；
// 401 立即停探转 auth_error；stale 席排除且不被 applyLease 复活。
import { dropReusableLease } from "./lease_store.mjs";
import { lease404 } from "./lease_guard.mjs";
import { normalizeWakeError } from "./wake_core.mjs";

export function scheduleConflictProbe(client) {
  if (client.disposed || client.stopped || !client.config || client.conflictTimer) return;
  if (client.state === "auth_error" || !client.hasConflictSeats()) return;
  const interval = Math.max(1, Number(client.options.conflictProbeIntervalMs) || 60000);
  client.conflictTimer = setTimeout(() => {
    client.conflictTimer = null;
    void probeConflicts(client);
  }, interval);
  if (typeof client.conflictTimer.unref === "function") client.conflictTimer.unref();
}

export async function probeConflicts(client) {
  if (client.disposed || client.stopped || !client.config
      || client.state === "auth_error") return;
  const targets = Object.keys(client.config.seats || {}).filter((key) =>
    !client.staleReasons.has(key) && client.seatsState.get(key) === "conflict");
  for (const target of targets) {
    if (client.disposed || client.stopped || !client.config
        || client.state === "auth_error") break;
    if (client.staleReasons.has(target)
        || client.seatsState.get(target) !== "conflict") continue;
    await probeOneConflict(client, target);
  }
  if (client.hasConflictSeats() && client.state !== "auth_error") {
    scheduleConflictProbe(client);
  }
}

function probeSeatList(client, target) {
  const seats = new Set(Object.keys(client.config.seats || {}).filter((key) =>
    !client.staleReasons.has(key)
    && !["conflict", "stale"].includes(client.seatsState.get(key))));
  seats.add(target);
  return [...seats].sort();
}

export async function probeOneConflict(client, target) {
  if (!client.config?.seats?.[target] || client.staleReasons.has(target)) return;
  const seats = probeSeatList(client, target);
  const prevLeaseId = client.lease?.leaseId || null;
  const prevEpoch = client.lease?.epoch || null;
  const res = await client.leaseRequest({ seats, force: false });
  if (client.disposed || client.closing) return;
  if (res.status === 200 && res.json && res.json.ok === true) {
    if (!client.applyLease(res, "probe", seats)) {
      client.logLine(`conflict_probe_invalid seat=${target}`);
      return;
    }
    const changed = prevLeaseId !== client.lease.leaseId
      || (prevEpoch && client.lease.epoch && prevEpoch !== client.lease.epoch);
    client.needBacklog = true;
    if (changed || !client.streamAbort || client.state !== "connected") {
      client.abortStream(); client.openStream();
    }
    void client.syncBacklog();
    client.logLine(`conflict_probe_ok seat=${target} lease=${client.lease.leaseId.slice(0, 8)}`);
    return;
  }
  if (res.status === 401) {
    client.state = "auth_error"; client.setError("unauthorized"); return;
  }
  const norm = normalizeWakeError(res.status, res.json ?? res.text ?? "", res.headers || {});
  if (res.status === 403 && norm.code === "lease_forbidden") {
    dropReusableLease(client, prevLeaseId || client.reusableLeaseId || undefined);
    client.lease = null; client.setError("lease_forbidden"); return;
  }
  if (res.status === 404) { lease404(client, res, { schedule: "offline" }); return; }
  if (res.status === 409) {
    const seat = norm.details?.seat || (res.json && typeof res.json.seat === "string" ? res.json.seat : target);
    if (client.config?.seats?.[seat]) client.seatsState.set(seat, "conflict");
    client.setError("lease_conflict");
    client.logLine(`conflict_probe_blocked seat=${seat}`);
    return;
  }
  client.setError(norm.code || res.error || `lease_http_${res.status || 0}`);
}

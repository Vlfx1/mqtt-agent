// mqtt-agent Gemini 插件 —— 租约申请/续租循环（批60 T3 从 cloud.mjs 拆出，统一职责切面）。
import crypto from "node:crypto";
import {
  endpoint, persistCloudNames, tokenId, validCachedName, writeLeaseRecordAtomic,
} from "./config.mjs";
import { normalizeWakeError } from "./wake_core.mjs";

export const FATAL_SEAT_CODES = new Set([
  "unknown_seat", "reserved_seat", "hidden_namespace", "seat_archived",
]);

function num(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function seatKeyOf(item) {
  if (!item || typeof item !== "object" || Array.isArray(item)) return "";
  const id = typeof item.id === "string" ? item.id : "";
  const ns = typeof item.ns === "string" ? item.ns : "";
  return id && ns ? `${id}@${ns}` : "";
}

/** 从 lease/ready 四元组刷新本席缓存展示名（不可变 seat key 不变，原子回写配置）。 */
export function applyLeaseSeatNames(client, seats) {
  if (!Array.isArray(seats) || !client?.config) return false;
  let spaceName = "";
  let seatName = "";
  for (const item of seats) {
    if (seatKeyOf(item) !== client.config.seat) continue;
    spaceName = validCachedName(item.space_name);
    seatName = validCachedName(item.seat_name);
    break;
  }
  if (!spaceName && !seatName) return false;
  let changed = false;
  if (spaceName && client.config.space_name !== spaceName) {
    client.config.space_name = spaceName;
    changed = true;
  }
  if (seatName && client.config.seat_name !== seatName) {
    client.config.seat_name = seatName;
    changed = true;
  }
  if (changed) {
    try {
      persistCloudNames(client.configFile, client.config.seat,
        client.config.space_name, client.config.seat_name);
    } catch { /* 缓存回写失败不影响主路 */ }
    client.log("seat_names", `${client.config.space_name || ""}/${client.config.seat_name || ""}`);
  }
  return changed;
}

/** 处理 cursorless `renamed`：仅匹配本席/本 space 时刷新缓存名，不推进游标。 */
export function applyRenamedEvent(client, renamed) {
  if (!renamed || typeof renamed !== "object" || Array.isArray(renamed)) return false;
  const cfg = client.config;
  if (!cfg) return false;
  const spaceId = typeof renamed.space_id === "string" ? renamed.space_id : "";
  const spaceName = validCachedName(renamed.space_name);
  if (!spaceId || !spaceName) return false;
  const at = typeof cfg.seat === "string" ? cfg.seat.indexOf("@") : -1;
  const cfgSeatId = cfg.seatId || (at > 0 ? cfg.seat.slice(0, at) : "");
  const cfgSpaceId = cfg.namespace || (at > 0 ? cfg.seat.slice(at + 1) : "");
  if (spaceId !== cfgSpaceId) return false;
  const hasSeat = typeof renamed.seat_id === "string" && renamed.seat_id;
  if (hasSeat && renamed.seat_id !== cfgSeatId) return false;
  let changed = false;
  if (cfg.space_name !== spaceName) { cfg.space_name = spaceName; changed = true; }
  const seatName = validCachedName(renamed.seat_name);
  if (hasSeat && seatName && cfg.seat_name !== seatName) {
    cfg.seat_name = seatName;
    changed = true;
  }
  if (changed) {
    try {
      persistCloudNames(client.configFile, cfg.seat, cfg.space_name, cfg.seat_name);
    } catch { /* ignore */ }
    client.log("renamed", `${spaceName}/${cfg.seat_name || ""}`);
  }
  return changed;
}

/** 租约直到成功；返回 "ok" | "fatal"（"stale" 视为 ok，交回 _run 重新判断）。 */
export async function leaseUntilOkImpl(client) {
  client._clearRenew();
  for (;;) {
    if (client.stopped || client.fatal) return client.fatal ? "fatal" : "ok";
    if (!client.leaseId) client.leaseId = crypto.randomBytes(16).toString("hex");
    client.state = "leasing";
    const result = await client._leaseOnce();
    if (result === "fatal") return "fatal";
    if (result === "ok" || result === "stale") return "ok";
    client.leaseFails += 1;
    const raMs = Number(client._leaseRetryAfterMs || 0);
    client._leaseRetryAfterMs = 0;
    const delay = raMs > 0 ? Math.min(60000, raMs)
      : client._backoff(client.leaseFails, client.options.leaseBackoffBaseMs,
                         client.options.leaseBackoffMaxMs);
    await client._sleep(delay);
  }
}

export async function leaseOnceImpl(client) {
  const gen = client.generation;
  const url = endpoint(client.config.url, "/mcp/wake/lease");
  const body = {
    v: 1,
    lease_id: client.leaseId,
    seats: [client.config.seat],
    caps: ["ack", "group"],
  };
  if (client.config.machine) body.machine = client.config.machine;
  let resp;
  try {
    resp = await client.http.requestJson(url, {
      method: "POST", token: client.config.token, body,
      timeoutMs: client.options.requestTimeoutMs, signal: client.stopCtl.signal,
    });
  } catch (error) {
    client.log("lease_net_error", (error && error.code) || "io");
    return "retry";                  // 瞬时失败：保留 lease_id，TTL 窗内继续
  }
  const status = Number(resp && resp.status) || 0;
  const data = (resp && resp.body) || {};
  if (status === 200 && data.ok === true) {
    if (gen !== client.generation || client.stopped) return "stale";
    const ttl = Math.max(1, num(data.ttl_s, 120));
    const heartbeat = Math.max(0.2, num(data.heartbeat_s, 30));
    client.lease = {
      ttl, heartbeat,
      epoch: String(data.epoch || ""),
      holder: String(data.holder || ""),
    };
    applyLeaseSeatNames(client, data.seats);
    client.leaseAt = client.now();
    client.renewFails = 0;
    client.epoch = client.lease.epoch || client.epoch;
    const serverEid = typeof data.last_event_id === "string" ? data.last_event_id : "";
    if (!client.cursor && serverEid) client.cursor = serverEid;
    client.leaseFails = 0;
    client.reconnectAttempt = 0;
    if (client.streamState !== "connected") client.streamState = "leased";
    client.state = "streaming";
    client.lastError = "";
    client._scheduleRenew(ttl, heartbeat);
    try {
      writeLeaseRecordAtomic(client.leaseFile, {
        lease_id: client.leaseId,
        url: client.config.url,
        token_id: tokenId(client.config.token),
        pid: process.pid,
        updated_at: new Date(client.now()).toISOString(),
      });
    } catch { /* 诊断快照失败不影响主路 */ }
    client.log("lease_ok", `id=${client.leaseId.slice(0, 8)} ttl=${ttl}`);
    return "ok";
  }
  const norm = normalizeWakeError(status, data, (resp && resp.headers) || {});
  const code = String(norm.code || "");
  client.log("lease_error", `${status} ${code}`);
  client.lastError = `lease:${status}:${code || "unknown"}`;
  if (status === 401) {
    client.fatal = "unauthorized";
    client.state = "error";
    return "fatal";
  }
  if (status === 429 && norm.retryAfterMs) client._leaseRetryAfterMs = norm.retryAfterMs;
  if (FATAL_SEAT_CODES.has(code)) {
    client.fatal = code;
    client.state = "error";
    return "fatal";
  }
  if (status === 409 || code === "lease_conflict") {
    client.leaseId = "";              // 服务端已 tombstone 旧 lease_id
    return "rebuild";
  }
  if (code === "lease_offline" || code === "lease_forbidden"
      || status === 403 || status === 404) {
    client.leaseId = "";
    return "rebuild";
  }
  return "retry";                    // 5xx/其他：保留 lease_id 重试
}

export async function renewTickImpl(client) {
  if (client.stopped || !client.lease || !client.leaseId) return;
  if (client.checkClockJump()) {
    client.log("stream_rebuild", "clock_jump");
    client.pendingResync = true;
    if (client.abort) {
      try { client.abort.abort(); } catch { /* ignore */ }
    }
  }
  const result = await client._leaseOnce();
  if (result === "ok" || result === "stale") {
    if (client.streamIsStale()) {
      client.log("stream_rebuild", "stale");
      client.pendingResync = true;
      if (client.abort) {
        try { client.abort.abort(); } catch { /* ignore */ }
      }
    }
    return;
  }
  if (result === "fatal") {
    client._clearRenew();
    client.state = "error";
    if (client.abort) {
      try { client.abort.abort(); } catch { /* ignore */ }
    }
    return;
  }
  if (result === "rebuild") {
    client.leaseId = "";
    client._clearRenew();
    if (client.abort) {
      try { client.abort.abort(); } catch { /* ignore */ }
    }
    return;
  }
  // 瞬时失败：保留 lease_id，TTL 安全窗内指数退避重试（不中断健康 SSE）。
  client.renewFails += 1;
  const ttlMs = Math.max(1000, Math.round(num(client.lease.ttl, 120) * 1000));
  const age = client.now() - client.leaseAt;
  if (age >= ttlMs * 0.9) {
    client.leaseId = "";
    if (client.abort) {
      try { client.abort.abort(); } catch { /* ignore */ }
    }
    return;
  }
  const raMs = Number(client._leaseRetryAfterMs || 0);
  client._leaseRetryAfterMs = 0;
  const base = raMs > 0 ? Math.min(60000, raMs) : Math.min(client.options.renewBackoffMaxMs,
    500 * (2 ** Math.min(client.renewFails - 1, 5)));
  client._scheduleRenewAt(Math.min(base, ttlMs - age));
}

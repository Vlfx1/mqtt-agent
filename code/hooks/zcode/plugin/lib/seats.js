// zcode-mqtt-wake 多席位映射（批46 T2 / 契约 B）：seat -> {sessionId,…} 校验与增删。
// seat key = "<id>@<ns>"；所有校验与 lib/config.js 同源（纯 Node stdlib）。

import {
  ConfigError, cloneConfig, normalizeSeatEntry, parseSeatKey, validAgentId,
  validSessionId,
} from "./config.js";

export function seatKeys(config) {
  return config && config.seats ? Object.keys(config.seats).sort() : [];
}

export function getSeat(config, seatKey) {
  if (!config || !config.seats) return null;
  return config.seats[seatKey] || null;
}

export function normalizeBindInput(input) {
  if (!input || typeof input !== "object" || Array.isArray(input)) {
    throw new ConfigError("invalid-input", "bind input must be an object");
  }
  const parsed = parseSeatKey(input.seat);
  if (!parsed) throw new ConfigError("invalid-seat", "seat must be id@namespace");
  if (!validSessionId(input.sessionId)) {
    throw new ConfigError("invalid-session", "sessionId is required");
  }
  const entry = normalizeSeatEntry({
    sessionId: input.sessionId,
    waitIdle: input.waitIdle,
    waitIdleTimeoutS: input.waitIdleTimeoutS,
  });
  if (!entry) {
    throw new ConfigError("invalid-input", "waitIdle/waitIdleTimeoutS invalid");
  }
  return { seatKey: parsed.key, parsed, entry, force: input.force === true };
}

/** <space>/<seat> 名称切绑：命中本地缓存名返回不可变 key，否则返回临时 seat@space。 */
function resolveSlashAutoSeatKey(config, raw) {
  if (/\s/.test(raw) || /[\u0000-\u001f\u007f]/.test(raw)) return null;
  const slash = raw.lastIndexOf("/");
  const spacePart = raw.slice(0, slash);
  const seatPart = raw.slice(slash + 1);
  if (!spacePart || !seatPart) return null;
  const lowerSeat = seatPart.toLowerCase();
  const lowerSpace = spacePart.toLowerCase();
  const matches = Object.keys(config?.seats || {}).filter((key) => {
    const at = key.indexOf("@");
    if (at <= 0 || at === key.length - 1) return false;
    const id = key.slice(0, at);
    const ns = key.slice(at + 1);
    if (id === seatPart && ns === spacePart) return true;
    const entry = config.seats[key] || {};
    return typeof entry.seat_name === "string" && typeof entry.space_name === "string"
      && entry.seat_name.toLowerCase() === lowerSeat
      && entry.space_name.toLowerCase() === lowerSpace;
  });
  if (matches.length === 1) return matches[0];
  if (matches.length > 1) return null;
  return `${seatPart}@${spacePart}`;
}

/** auto 席位解析：显式 seat / 带 @ 的 agent 优先；裸 id 仅唯一命中才切；seat 与 agent 均支持 <space>/<seat> 名称。 */
export function resolveAutoSeatKey(config, body) {
  if (body.seat !== undefined) {
    const raw = typeof body.seat === "string" ? body.seat.trim() : "";
    if (raw && !raw.includes("@") && raw.includes("/")) return resolveSlashAutoSeatKey(config, raw);
    const parsed = parseSeatKey(body.seat);
    if (!parsed) throw new ConfigError("invalid-seat", "seat must be id@namespace or <space>/<seat>");
    return parsed.key;
  }
  const raw = typeof body.agent === "string" ? body.agent.trim() : "";
  if (!raw) return null;
  if (raw.includes("@")) {
    const parsed = parseSeatKey(raw);
    if (!parsed) throw new ConfigError("invalid-seat", "agent seat must be id@namespace");
    return parsed.key;
  }
  if (raw.includes("/")) return resolveSlashAutoSeatKey(config, raw);
  if (!validAgentId(raw)) return null;
  const matches = Object.keys(config?.seats || {}).filter((key) => {
    const parsed = parseSeatKey(key);
    return parsed && parsed.id === raw;
  });
  return matches.length === 1 ? matches[0] : null;
}

/** 自动切绑入参校验；保留既有 waitIdle/waitIdleTimeoutS，仅更新 sessionId。 */
export function normalizeAutoBindInput(body, config) {
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    throw new ConfigError("invalid-input", "bind input must be an object");
  }
  if (body.force === true) {
    throw new ConfigError("auto_force_forbidden", "auto bind must not force");
  }
  const seatKey = resolveAutoSeatKey(config, body);
  if (!seatKey) return { skipped: true, reason: "ambiguous_or_unknown_agent" };
  const sessionId = body.sessionId !== undefined ? body.sessionId : body.conversationId;
  if (!validSessionId(sessionId)) {
    throw new ConfigError("invalid-session", "sessionId is required");
  }
  const old = config?.seats?.[seatKey];
  const entry = old ? { ...old, sessionId }
    : { sessionId, waitIdle: true, waitIdleTimeoutS: 300 };
  return {
    skipped: false, seatKey, sessionId, entry,
    provisional: !old,
    tool: typeof body.tool === "string" ? body.tool : "",
  };
}

/** 返回新配置（不改原对象）；已存在同席位则更新 session/选项。 */
export function withSeatBound(config, bind) {
  if (!config) throw new ConfigError("cloud_not_configured",
    "cloud config is not configured");
  const next = cloneConfig(config);
  next.seats[bind.seatKey] = { ...bind.entry };
  return next;
}

export function withSeatRemoved(config, seat) {
  const parsed = parseSeatKey(seat);
  if (!parsed) throw new ConfigError("invalid-seat", "seat must be id@namespace");
  if (!config || !config.seats || !Object.hasOwn(config.seats, parsed.key)) {
    throw new ConfigError("seat_not_found", "seat is not bound");
  }
  const next = cloneConfig(config);
  delete next.seats[parsed.key];
  return { config: next, seatKey: parsed.key };
}

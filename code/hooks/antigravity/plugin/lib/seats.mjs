// mqtt-agent Antigravity 插件 —— 多席位映射（批47 T1 / 契约 A）。
// seat key = "<id>@<ns>"；Antigravity 条目为
// {"conversationId": "<uuid>", "waitIdle": true, "waitIdleTimeoutS": 300}，
// 兼容同构 sessionId 别名入参并归一化为 conversationId。

import {
  ConfigError, cloneConfig, normalizeSeatEntry, parseSeatKey,
  validAgentId, validConversationId,
} from "./config.mjs";

export function seatKeys(config) {
  return config && config.seats ? Object.keys(config.seats).sort() : [];
}

export function getSeat(config, seatKey) {
  if (!config || !config.seats) return null;
  return config.seats[seatKey] || null;
}

export function conversationIdOf(entry) {
  if (!entry || typeof entry !== "object") return "";
  return String(entry.conversationId || entry.sessionId || "");
}

export function normalizeBindInput(input) {
  if (!input || typeof input !== "object" || Array.isArray(input)) {
    throw new ConfigError("invalid-input", "bind input must be an object");
  }
  const parsed = parseSeatKey(input.seat);
  if (!parsed) throw new ConfigError("invalid-seat", "seat must be id@namespace");
  const conv = input.conversationId !== undefined ? input.conversationId : input.sessionId;
  if (!validConversationId(conv)) {
    throw new ConfigError("invalid-session", "conversationId/sessionId is required");
  }
  const entry = normalizeSeatEntry({
    conversationId: conv,
    waitIdle: input.waitIdle,
    waitIdleTimeoutS: input.waitIdleTimeoutS,
  });
  if (!entry) throw new ConfigError("invalid-input", "waitIdle/waitIdleTimeoutS invalid");
  return { seatKey: parsed.key, parsed, entry, force: input.force === true };
}

/**
 * 自动切绑入参解析（契约 A auto:true）：
 *   - force:true 硬拒（auto_force_forbidden）
 *   - 席位优先 seat / 含 @ 的 agent；裸 id 仅在本地 seats 唯一同 id 键时采用
 *   - 多匹配/零匹配 -> {skip:true, reason:"ambiguous_or_unknown_agent"}
 */
export function resolveAutoBindInput(config, input) {
  if (!input || typeof input !== "object" || Array.isArray(input)) {
    throw new ConfigError("invalid-input", "bind input must be an object");
  }
  if (input.force === true) {
    throw new ConfigError("auto_force_forbidden", "auto bind must never carry force:true");
  }
  if (!config) throw new ConfigError("cloud_not_configured", "cloud config is not configured");
  const raw = typeof input.seat === "string" && input.seat.trim()
    ? input.seat.trim()
    : (typeof input.agent === "string" && input.agent.trim() ? input.agent.trim() : "");
  if (!raw) throw new ConfigError("invalid-input", "seat or agent is required");
  let seatKey;
  if (raw.includes("@")) {
    const parsed = parseSeatKey(raw);
    if (!parsed) throw new ConfigError("invalid-seat", "seat must be id@namespace");
    seatKey = parsed.key;
  } else if (raw.includes("/")) {
    if (/\s/.test(raw) || /[\u0000-\u001f\u007f]/.test(raw)) {
      throw new ConfigError("invalid-input", "agent must be <space>/<seat>");
    }
    const slash = raw.lastIndexOf("/");
    const spacePart = raw.slice(0, slash);
    const seatPart = raw.slice(slash + 1);
    if (!spacePart || !seatPart) {
      throw new ConfigError("invalid-input", "agent must be <space>/<seat>");
    }
    const lowerSeat = seatPart.toLowerCase();
    const lowerSpace = spacePart.toLowerCase();
    const matches = seatKeys(config).filter((key) => {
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
    if (matches.length > 1) {
      return { ok: false, skip: true, reason: "ambiguous_or_unknown_agent" };
    }
    seatKey = matches.length === 1 ? matches[0] : `${seatPart}@${spacePart}`;
  } else {
    if (!validAgentId(raw)) {
      throw new ConfigError("invalid-input", "agent must be id or id@namespace");
    }
    const matches = seatKeys(config).filter((key) => {
      const parsed = parseSeatKey(key);
      return parsed && parsed.id === raw;
    });
    if (matches.length !== 1) {
      return { ok: false, skip: true, reason: "ambiguous_or_unknown_agent" };
    }
    seatKey = matches[0];
  }
  const conv = input.conversationId !== undefined ? input.conversationId : input.sessionId;
  if (!validConversationId(conv)) {
    throw new ConfigError("invalid-session", "conversationId/sessionId is required");
  }
  return { ok: true, seatKey, conversationId: conv, tool: input.tool || null };
}

/** 返回新配置（不改原对象）；已存在同席位则更新会话映射（保留 waitIdle 选项）。 */
export function withSeatBound(config, bind) {
  if (!config) throw new ConfigError("cloud_not_configured",
    "cloud config is not configured");
  const next = cloneConfig(config);
  next.seats[bind.seatKey] = { ...bind.entry };
  return next;
}

export function withSeatConversation(config, seatKey, conversationId, existing) {
  if (!config) throw new ConfigError("cloud_not_configured",
    "cloud config is not configured");
  const next = cloneConfig(config);
  const base = existing || next.seats[seatKey] || {};
  const entry = normalizeSeatEntry({
    ...base,
    conversationId,
    waitIdle: base.waitIdle === undefined ? true : base.waitIdle,
    waitIdleTimeoutS: base.waitIdleTimeoutS === undefined ? 300 : base.waitIdleTimeoutS,
  });
  if (!entry) throw new ConfigError("invalid-input", "seat entry invalid");
  next.seats[seatKey] = entry;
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

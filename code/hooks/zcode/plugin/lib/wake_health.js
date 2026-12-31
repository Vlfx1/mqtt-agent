// 批 52 T2：流活性/时钟跳变判定 + 白名单脱敏诊断环（cap=64）。
// 纯 Node stdlib；诊断事件只允许白名单字段，字符串双 Token + 64hex 脱敏。
import { performance } from "node:perf_hooks";
import { clockJump } from "./wake_core.mjs";

export const DIAG_CAP = 64;
const MAX_STR = 120;
// 批54 R-1a：诊断与投递错误共用 URL 脱敏正则（防 a//b 等普通文本误伤）。
const URL_SCHEME_RE = /[a-z][a-z0-9+.-]*:\/\/[^\s"'<>]+/gi;
const PROTO_REL_URL_RE = /(?<![:\w])\/\/[^\s"'<>]+/g;

export function defaultMonoNow() {
  try { return performance.now(); } catch { return Date.now(); }
}

export function redactDiagText(value, tokens = []) {
  let out = typeof value === "string" ? value : String(value ?? "");
  for (const t of tokens || []) {
    if (typeof t === "string" && t.length >= 8) out = out.split(t).join("[REDACTED]");
  }
  return out.replace(/[0-9a-fA-F]{64}/g, "[REDACTED]")
    .replace(URL_SCHEME_RE, "[REDACTED_URL]")
    .replace(PROTO_REL_URL_RE, "[REDACTED_URL]");
}

function clip(value, redact) {
  const text = redactDiagText(String(redact(String(value))));
  return text.length > MAX_STR ? text.slice(0, MAX_STR) : text;
}

/** 批55 T1：diag 兼容视图：旧顶层键保持可枚举，revive 以非枚举属性暴露并经 toJSON 透出。
 * 注意 {...diag}/Object.keys/structuredClone 不含 revive；生产序列化统一经 JSON.stringify。 */
export function withReviveDiag(base, revive) {
  const out = { ...base };
  Object.defineProperty(out, "revive", {
    value: revive, enumerable: false, configurable: true, writable: true,
  });
  Object.defineProperty(out, "toJSON", {
    value() { return { ...out, revive: out.revive }; },
    enumerable: false, configurable: true, writable: true,
  });
  return out;
}

/** 诊断/投递错误码统一 scrub：先遮显式秘密，再拒绝 URL/64hex，字符白名单并截断。 */
export function scrubDeliverError(value, tokens = [], fallback = "unknown", maxLen = 64) {
  let s = typeof value === "string" ? value : String(value ?? "");
  for (const t of tokens || []) {
    if (typeof t === "string" && t.length >= 8) s = s.split(t).join("_redacted_");
  }
  s = s.replace(URL_SCHEME_RE, "_redacted_url_")
    .replace(PROTO_REL_URL_RE, "_redacted_url_")
    .replace(/[0-9a-fA-F]{64}/g, "_redacted_")
    .replace(/[^A-Za-z0-9._:@/-]+/g, "_")
    .replace(/^_+|_+$/g, "");
  return s.slice(0, maxLen) || fallback;
}

export class WakeDiag {
  constructor({ cap = DIAG_CAP, redact = (x) => x } = {}) {
    this.cap = Math.max(1, Number(cap) || DIAG_CAP);
    this.redact = typeof redact === "function" ? redact : (x) => x;
    this.events = [];
    this.clockJumps = 0;
    this.backlogRetries = 0;
    this.sendTimeouts = 0;
    this.reviveAttempts = 0;
    this.reviveOk = 0;
    this.reviveFail = 0;
    this.reviveCooldownSkip = 0;
  }

  bump(key, n = 1) {
    if (key === "clockJumps" || key === "backlogRetries" || key === "sendTimeouts"
        || key === "reviveAttempts" || key === "reviveOk"
        || key === "reviveFail" || key === "reviveCooldownSkip") {
      this[key] += n;
    }
  }

  push(entry) {
    if (!entry || typeof entry !== "object") return null;
    const out = {};
    out.ts = entry.ts === undefined ? new Date().toISOString()
      : (typeof entry.ts === "string" ? clip(entry.ts, this.redact) : Number(entry.ts));
    out.type = clip(entry.type || "event", this.redact);
    if (typeof entry.seat === "string" && entry.seat) out.seat = clip(entry.seat, this.redact);
    if (typeof entry.msg_id_prefix === "string" && entry.msg_id_prefix) {
      out.msg_id_prefix = clip(entry.msg_id_prefix, this.redact);
    }
    if (typeof entry.code === "string" && entry.code) out.code = clip(entry.code, this.redact);
    if (entry.elapsed_ms !== undefined && entry.elapsed_ms !== null
        && Number.isFinite(Number(entry.elapsed_ms))) {
      out.elapsed_ms = Math.max(0, Math.round(Number(entry.elapsed_ms)));
    }
    const tail = this.events[this.events.length - 1];
    if (tail && tail.type === out.type
        && (tail.seat || "") === (out.seat || "")
        && (tail.code || "") === (out.code || "")) {
      tail.count = (Number(tail.count) || 1) + 1;
      tail.last_ts = out.ts;
      return tail;
    }
    this.events.push(out);
    while (this.events.length > this.cap) this.events.shift();
    return out;
  }

  /** 仅解析已知 key=value 白名单字段，丢弃原始日志其余文本（绝不存正文/URL）。 */
  pushLogLine(line) {
    const text = String(line || "").trim();
    if (!text) return null;
    const parts = text.split(/\s+/);
    const type = parts.shift() || "log";
    // 批55 T1：revive_* 结构化事件只经 diagEvent/push 入环，日志行不二次折叠 count。
    if (type.startsWith("revive_")) return null;
    const fields = { type };
    for (const part of parts) {
      const eq = part.indexOf("=");
      if (eq <= 0) continue;
      const key = part.slice(0, eq);
      const value = part.slice(eq + 1);
      if (key === "seat") fields.seat = value;
      else if (key === "code") fields.code = value;
      else if (key === "error" && !fields.code) fields.code = value;
      else if (key === "msg_id_prefix") fields.msg_id_prefix = value;
      else if (key === "elapsed_ms" && Number.isFinite(Number(value))) {
        fields.elapsed_ms = Number(value);
      }
    }
    return this.push(fields);
  }

  snapshot() { return this.events.map((e) => ({ ...e })); }

  stats() {
    return withReviveDiag({
      clock_jumps: this.clockJumps,
      backlog_retries: this.backlogRetries,
      send_timeouts: this.sendTimeouts,
      recent_events: this.snapshot(),
    }, {
      attempts: this.reviveAttempts,
      ok: this.reviveOk,
      fail: this.reviveFail,
      cooldown_skip: this.reviveCooldownSkip,
    });
  }
}

export function makeClockChecker({ now, monoNow, thresholdMs = 5000 } = {}) {
  let lastWall = Number(now());
  let lastMono = Number(monoNow());
  const raw = Number(thresholdMs);
  const limit = Number.isFinite(raw) && raw > 0 ? raw : 5000;
  return function check() {
    const wall = Number(now());
    const mono = Number(monoNow());
    const dWall = wall - lastWall;
    const dMono = mono - lastMono;
    lastWall = wall;
    lastMono = mono;
    if (!Number.isFinite(dWall) || !Number.isFinite(dMono)) return false;
    return clockJump({
      wall_delta_ms: dWall, mono_delta_ms: dMono, threshold_ms: limit,
    }).jump;
  };
}

export function backlogSinceMs({
  nowMs, lastSyncAt, minLookbackMs = 600000, maxLookbackMs = 86400000,
}) {
  const minMs = Math.max(0, Number(minLookbackMs) || 0);
  const maxMs = Math.max(minMs, Number(maxLookbackMs) || minMs);
  const fallback = nowMs - minMs;
  const rawAnchor = lastSyncAt === null || lastSyncAt === undefined || lastSyncAt === ""
    ? NaN : Number(lastSyncAt);
  const anchor = Number.isFinite(rawAnchor) ? rawAnchor : fallback;
  return Math.max(nowMs - maxMs, Math.min(nowMs - minMs, anchor));
}

export function streamStaleLimit(options = {}) {
  const explicit = Number(options.streamStaleMs);
  if (Number.isFinite(explicit) && explicit > 0) return explicit;
  const idle = Number(options.sseIdleTimeoutMs);
  return Math.max(Number.isFinite(idle) && idle > 0 ? idle : 45000, 45000);
}

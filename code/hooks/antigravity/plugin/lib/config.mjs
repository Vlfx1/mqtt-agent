// mqtt-agent Antigravity 单插件 —— 云端配置与有界传输工具（批47 T1 / 契约 A/B）。
// 纯 Node stdlib 零第三方依赖。默认落 %USERPROFILE%/.mqtt-agent/
// antigravity-wake-cloud.json（POSIX $HOME/.mqtt-agent/），0600 原子写；
// 所有出站文本经 redactSecrets 双 Token 脱敏。

import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import https from "node:https";
import os from "node:os";
import path from "node:path";
import { planConfigMigration, validateInstanceId, validateNs } from "./wake_core.mjs";

/** 单源读取 ../plugin.json 的 version；读失败优雅回退 "0.0.0"。 */
export function readPluginVersion(manifest = new URL("../plugin.json", import.meta.url)) {
  try {
    const raw = JSON.parse(fs.readFileSync(manifest, "utf8"));
    return typeof raw.version === "string" && raw.version ? raw.version : "0.0.0";
  } catch {
    return "0.0.0";
  }
}

export const PLUGIN_VERSION = readPluginVersion();
export const CLOUD_CONFIG_VERSION = 1;
export const CLOUD_CONFIG_FILE = "antigravity-wake-cloud.json";
export const BRIDGE_FILE = "antigravity-wake-bridge.json";
export const LEASE_FILE_NAME = "antigravity-wake-lease.json";
export const LEASE_VERSION = 1;
export const LEASE_RE = /^[0-9a-f]{32}$/;
export const TARGET = "antigravity";
export const TOKEN_RE = /^[0-9a-f]{64}$/;
export const AGENT_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const MAX_JSON_RESPONSE = 2 * 1024 * 1024;
const MAX_SSE_BUFFER = 2 * 1024 * 1024;

export class ConfigError extends Error {
  constructor(code, message) {
    super(message || code);
    this.code = code;
  }
}

export function resolveStateDir(opts = {}) {
  if (opts && typeof opts.dataDir === "string" && opts.dataDir) {
    return path.resolve(opts.dataDir);
  }
  if (process.env.ANTIGRAVITY_WAKE_HOME) {
    return path.resolve(process.env.ANTIGRAVITY_WAKE_HOME);
  }
  const home = process.env.USERPROFILE || process.env.HOME || os.homedir();
  return path.join(home, ".mqtt-agent");
}

export function resolveCloudConfigFile(opts = {}) {
  if (opts && typeof opts.cloudConfigFile === "string" && opts.cloudConfigFile) {
    return path.resolve(opts.cloudConfigFile);
  }
  return path.join(resolveStateDir(opts), CLOUD_CONFIG_FILE);
}

export function resolveBridgeFile(opts = {}) {
  if (opts && typeof opts.bridgeFile === "string" && opts.bridgeFile) {
    return path.resolve(opts.bridgeFile);
  }
  return path.join(resolveStateDir(opts), BRIDGE_FILE);
}

/** 持久化 lease_id 文件：默认与 cloudConfigFile 同目录（测试隔离），可显式覆盖。 */
export function defaultLeaseFile(cloudConfigFile, explicit) {
  if (typeof explicit === "string" && explicit) return path.resolve(explicit);
  if (typeof cloudConfigFile === "string" && cloudConfigFile) {
    return path.join(path.dirname(path.resolve(cloudConfigFile)), LEASE_FILE_NAME);
  }
  return path.join(resolveStateDir(), LEASE_FILE_NAME);
}

/** 与 code/common_config.py:_validate_agent_id/_validate_namespace 同口径。 */
export function validAgentId(id) {
  return typeof id === "string" && AGENT_ID_RE.test(id);
}

export function validNamespace(ns) {
  if (typeof ns !== "string" || !ns) return false;
  if (/[+#]/.test(ns) || /\s/.test(ns)) return false;
  if (ns.startsWith("/") || ns.endsWith("/") || ns.includes("//")) return false;
  return !ns.split("/").some((seg) => seg === "." || seg === "..");
}

/** "id@ns" 按**首个** @ 切分（ns 可嵌套含 @ /，见 common_config）。 */
export function parseSeatKey(key) {
  if (typeof key !== "string") return null;
  const at = key.indexOf("@");
  if (at <= 0 || at === key.length - 1) return null;
  const id = key.slice(0, at);
  const ns = key.slice(at + 1);
  if (!validAgentId(id) || !validNamespace(ns)) return null;
  return { id, ns, key: `${id}@${ns}` };
}

export function makeSeatKey(id, ns) {
  return `${id}@${ns}`;
}

export function validateUrl(raw) {
  if (typeof raw !== "string" || !raw.trim()) return null;
  const text = raw.trim();
  if (/\s/.test(text)) return null;
  try {
    const u = new URL(text);
    if (u.protocol !== "http:" && u.protocol !== "https:") return null;
    return u.toString().replace(/\/+$/, "");
  } catch {
    return null;
  }
}

export function isLoopbackHost(hostname) {
  const h = String(hostname || "").toLowerCase().replace(/^\[|\]$/g, "");
  return h === "localhost" || h === "127.0.0.1" || h === "::1";
}

/** 非回环 http:// 返回 ["insecure_http_url"]；https 或回环 http 返回 []。 */
export function urlWarnings(rawUrl) {
  try {
    const u = new URL(String(rawUrl || ""));
    if (u.protocol === "http:" && !isLoopbackHost(u.hostname)) {
      return ["insecure_http_url"];
    }
  } catch {
    /* 非法 URL 不产生警告（由 validateUrl 拒绝） */
  }
  return [];
}

export function validConversationId(raw) {
  return typeof raw === "string" && raw.length > 0
    && raw.length <= 256 && !/[\u0000-\u001f\u007f]/.test(raw);
}

/** 可选缓存展示名：仅做轻量字符串校验，不套不可变 id 小写正则（允许中文/大写/历史名）。 */
export function validCachedName(raw) {
  if (typeof raw !== "string") return "";
  const s = raw.trim();
  if (!s || s.length > 128 || /[\u0000-\u001f\u007f]/.test(s)) return "";
  return s;
}

export function normalizeSeatEntry(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const conv = raw.conversationId !== undefined ? raw.conversationId : raw.sessionId;
  if (!validConversationId(conv)) return null;
  const waitIdle = raw.waitIdle === undefined ? true : raw.waitIdle;
  if (typeof waitIdle !== "boolean") return null;
  const timeoutS = raw.waitIdleTimeoutS === undefined ? 300 : raw.waitIdleTimeoutS;
  if (typeof timeoutS !== "number" || !Number.isFinite(timeoutS) || timeoutS < 0) {
    return null;
  }
  const extra = { ...raw };
  delete extra.conversationId;
  delete extra.sessionId;
  delete extra.waitIdle;
  delete extra.waitIdleTimeoutS;
  delete extra.space_name;
  delete extra.seat_name;
  const out = {
    ...extra,
    conversationId: conv,
    waitIdle,
    waitIdleTimeoutS: Math.floor(timeoutS),
  };
  const spaceName = validCachedName(raw.space_name);
  const seatName = validCachedName(raw.seat_name);
  if (spaceName) out.space_name = spaceName;
  if (seatName) out.seat_name = seatName;
  return out;
}

export function validateCloudConfig(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return { ok: false, error: "config-not-object" };
  }
  if (raw.version !== CLOUD_CONFIG_VERSION) {
    return { ok: false, error: "config-bad-version" };
  }
  if (raw.config_schema_version !== undefined
      && raw.config_schema_version !== 1 && raw.config_schema_version !== 2) {
    return { ok: false, error: "config-bad-version" };
  }
  const url = validateUrl(raw.url);
  if (!url) return { ok: false, error: "config-bad-url" };
  if (typeof raw.token !== "string" || !TOKEN_RE.test(raw.token)) {
    return { ok: false, error: "config-bad-token" };
  }
  let machine = "";
  if (raw.machine !== undefined) {
    if (typeof raw.machine !== "string" || raw.machine.length > 128
        || /[\u0000-\u001f\u007f]/.test(raw.machine)) {
      return { ok: false, error: "config-bad-machine" };
    }
    machine = raw.machine.trim();
  }
  const sourceSeats = raw.seats === undefined ? {} : raw.seats;
  if (!sourceSeats || typeof sourceSeats !== "object" || Array.isArray(sourceSeats)) {
    return { ok: false, error: "config-bad-seats" };
  }
  const seats = {};
  for (const [key, entry] of Object.entries(sourceSeats)) {
    const parsed = parseSeatKey(key);
    const norm = normalizeSeatEntry(entry);
    if (!parsed || parsed.key !== key || !validateNs(parsed.ns) || !norm) {
      return { ok: false, error: "config-bad-seats" };
    }
    seats[key] = norm;
  }
  return {
    ok: true,
    config: { ...raw, version: CLOUD_CONFIG_VERSION, url, token: raw.token, machine, seats },
  };
}

export function loadCloudConfig(file) {
  let text;
  try {
    text = fs.readFileSync(file, "utf8");
  } catch (error) {
    if (error && error.code === "ENOENT") return { exists: false, config: null, error: null };
    return { exists: true, config: null, error: "config-unreadable" };
  }
  let raw;
  try { raw = JSON.parse(text); } catch {
    return { exists: true, config: null, error: "config-bad-json" };
  }
  const envId = process.env.MQTT_AGENT_INSTANCE_ID;
  const plan = planConfigMigration(raw, {
    selfInstanceId: validateInstanceId(envId) ? envId : "",
  });
  if (!plan.ok) {
    return { exists: true, config: null, error: "config-invalid",
      hint: plan.hint, invalidNs: plan.invalidNs };
  }
  const checked = validateCloudConfig(plan.config);
  if (!checked.ok) return { exists: true, config: null, error: checked.error };
  if (plan.action === "migrate") {
    try {
      const backup = `${file}.v1.bak`;
      if (!fs.existsSync(backup)) {
        fs.writeFileSync(backup, text, { encoding: "utf8", mode: 0o600 });
        try { fs.chmodSync(backup, 0o600); } catch { /* Windows no-op */ }
      }
      writeJsonAtomic(file, plan.config);
    } catch {
      return { exists: true, config: null, error: "config-migrate-failed" };
    }
  }
  return { exists: true, config: checked.config, error: null };
}

/** 原子写 JSON：同目录 tmp（0600）+ rename；失败清 tmp，不动原文件。 */
export function writeJsonAtomic(file, value) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = `${file}.${process.pid}.${crypto.randomBytes(4).toString("hex")}.tmp`;
  try {
    fs.writeFileSync(tmp, `${JSON.stringify(value, null, 2)}\n`,
      { encoding: "utf8", mode: 0o600 });
    try { fs.chmodSync(tmp, 0o600); } catch { /* Windows no-op */ }
    fs.renameSync(tmp, file);
  } catch (error) {
    try { fs.unlinkSync(tmp); } catch { /* best-effort */ }
    throw error;
  }
  try { fs.chmodSync(file, 0o600); } catch { /* best-effort */ }
}

export function writeCloudConfigAtomic(file, config) {
  writeJsonAtomic(file, config);
}

/** 旧 PID 存活判定：ESRCH 才算已退出；EPERM 视为仍存活（保守防双活）。 */
export function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return Boolean(error && error.code === "EPERM");
  }
}

export function loadLeaseRecord(file) {
  try {
    const raw = JSON.parse(fs.readFileSync(file, "utf8"));
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
    if (raw.v !== LEASE_VERSION) return null;
    if (typeof raw.lease_id !== "string" || !LEASE_RE.test(raw.lease_id)) return null;
    if (typeof raw.url !== "string" || !raw.url) return null;
    if (typeof raw.token_id !== "string" || !/^[0-9a-f]{8}$/.test(raw.token_id)) return null;
    if (!Number.isInteger(raw.pid) || raw.pid <= 0) return null;
    return {
      v: LEASE_VERSION, lease_id: raw.lease_id, url: raw.url,
      token_id: raw.token_id, pid: raw.pid,
      updated_at: typeof raw.updated_at === "string" ? raw.updated_at : "",
    };
  } catch {
    return null;
  }
}

export function writeLeaseRecordAtomic(file, rec) {
  writeJsonAtomic(file, rec);
}

/** 清持久 lease 文件；带 expectedLeaseId 时仅当磁盘记录匹配才删（防误删新进程记录）。 */
export function clearLeaseRecord(file, expectedLeaseId) {
  try {
    if (expectedLeaseId !== undefined) {
      const rec = loadLeaseRecord(file);
      if (rec && rec.lease_id !== expectedLeaseId) return false;
    }
    fs.unlinkSync(file);
    return true;
  } catch {
    return false;
  }
}

export function cloneConfig(config) {
  if (!config) return null;
  return {
    ...config,
    version: config.version, url: config.url, token: config.token,
    machine: config.machine,
    seats: Object.fromEntries(
      Object.entries(config.seats).map(([k, v]) => [k, { ...v }])),
  };
}

export function tokenId(token) {
  if (typeof token !== "string" || !TOKEN_RE.test(token)) return null;
  return crypto.createHash("sha256").update(token).digest("hex").slice(0, 8);
}

/** 出站文本脱敏：把给定 token 列表全部替换为 [REDACTED]（幂等）。 */
export function redactSecrets(text, tokens) {
  if (typeof text !== "string") return text;
  let out = text;
  for (const t of tokens || []) {
    if (typeof t === "string" && t.length >= 8) {
      out = out.split(t).join("[REDACTED]");
    }
  }
  return out;
}

/** 兜底：任意 64 位 hex 串（机器 Token 形状）与已知秘密一并遮蔽。 */
export function redactAll(text, tokens) {
  let out = redactSecrets(typeof text === "string" ? text : String(text ?? ""), tokens);
  out = out.replace(/[0-9a-fA-F]{64}/g, "[REDACTED]");
  return out;
}

function httpLibFor(url) {
  return url.protocol === "https:" ? https : http;
}

/** 有界 JSON HTTP 请求（≤2MiB 响应）；网络错误返回 {status:0,error}。 */
export function requestJson(urlStr, {
  method = "GET", headers = {}, body, timeoutMs = 10000, signal,
} = {}) {
  return new Promise((resolve) => {
    let target;
    try { target = new URL(urlStr); } catch {
      resolve({ status: 0, error: "bad-url", text: "", json: null });
      return;
    }
    const payload = body === undefined ? null
      : Buffer.from(typeof body === "string" ? body : JSON.stringify(body), "utf8");
    const hdrs = { Accept: "application/json", ...headers };
    if (payload) {
      hdrs["Content-Type"] = hdrs["Content-Type"] || "application/json; charset=utf-8";
      hdrs["Content-Length"] = String(payload.length);
    }
    let settled = false;
    let timer = null;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (signal && onAbort) signal.removeEventListener("abort", onAbort);
      resolve(result);
    };
    const req = httpLibFor(target).request(target, {
      method, headers: hdrs, agent: false,
    }, (res) => {
      const chunks = [];
      let size = 0;
      res.on("data", (chunk) => {
        size += chunk.length;
        if (size > MAX_JSON_RESPONSE) {
          req.destroy();
          finish({ status: res.statusCode || 0, error: "response-too-large",
            text: "", json: null });
          return;
        }
        chunks.push(chunk);
      });
      res.on("end", () => {
        const text = Buffer.concat(chunks).toString("utf8");
        let json = null;
        try { json = text ? JSON.parse(text) : null; } catch { /* 非 JSON */ }
        finish({ status: res.statusCode || 0, json, text, headers: res.headers,
          contentType: String(res.headers["content-type"] || "") });
      });
      res.on("error", (err) => finish({
        status: res.statusCode || 0, error: err.code || "response-error",
        text: "", json: null,
      }));
    });
    const onAbort = () => {
      req.destroy();
      finish({ status: 0, error: "aborted", text: "", json: null });
    };
    if (signal) {
      if (signal.aborted) { onAbort(); return; }
      signal.addEventListener("abort", onAbort, { once: true });
    }
    req.on("error", (err) => finish({
      status: 0, error: err.code || err.message || "network-error",
      text: "", json: null,
    }));
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        req.destroy();
        finish({ status: 0, error: "timeout", text: "", json: null });
      }, timeoutMs);
      if (typeof timer.unref === "function") timer.unref();
    }
    if (payload) req.write(payload);
    req.end();
  });
}

function parseSseBlock(raw) {
  let event = "message";
  let id = null;
  let retry = null;
  const dataLines = [];
  for (const line of raw.split(/\r?\n/)) {
    if (!line || line.startsWith(":")) continue;
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    if (field === "event") event = value;
    else if (field === "data") dataLines.push(value);
    else if (field === "id") id = value;
    else if (field === "retry") retry = value;
  }
  if (!dataLines.length && event === "message") return null;
  return { event, id, retry, data: dataLines.join("\n") };
}

/** 解析整段 text/event-stream 响应体（供 MCP Streamable HTTP 代理用）。 */
export function parseSseText(text) {
  const blocks = [];
  const norm = String(text || "").replace(/\r\n/g, "\n");
  for (const raw of norm.split("\n\n")) {
    const block = parseSseBlock(raw);
    if (block) blocks.push(block);
  }
  return blocks;
}

/** 打开 SSE 长连：Promise 在连接结束/中止/失败时 resolve（非 reject）。 */
export function openSse(urlStr, {
  headers, signal, idleTimeoutMs, connectTimeoutMs = 15000, onEvent, onOpen, onActivity,
} = {}) {
  let target;
  try { target = new URL(urlStr); } catch {
    return Promise.resolve({ status: 0, endedBy: "error", error: "bad-url" });
  }
  return new Promise((resolve) => {
    const req = httpLibFor(target).request(target, {
      method: "GET",
      headers: { Accept: "text/event-stream", ...headers },
      agent: false,
    });
    let settled = false;
    let status = 0;
    let endedBy = null;
    let error = null;
    let buffer = "";
    let idleTimer = null;
    let connectTimer = null;
    const decoder = new TextDecoder("utf-8");
    const done = (result) => {
      if (settled) return;
      settled = true;
      if (idleTimer) clearTimeout(idleTimer);
      if (connectTimer) clearTimeout(connectTimer);
      if (signal && onAbort) signal.removeEventListener("abort", onAbort);
      resolve(result);
    };
    req.on("socket", (socket) => {
      try { socket.setKeepAlive(true, 30000); } catch { /* ignore */ }
    });
    const connectMs = Number(connectTimeoutMs);
    if (Number.isFinite(connectMs) && connectMs > 0) {
      connectTimer = setTimeout(() => {
        if (settled) return;
        endedBy = "connect_timeout";
        error = "connect_timeout";
        req.destroy();
        done({ status: 0, endedBy: "connect_timeout", error: "connect_timeout" });
      }, connectMs);
      if (typeof connectTimer.unref === "function") connectTimer.unref();
    }
    const touch = () => {
      if (!(idleTimeoutMs > 0)) return;
      if (idleTimer) clearTimeout(idleTimer);
      idleTimer = setTimeout(() => {
        endedBy = "idle";
        error = "idle_timeout";
        req.destroy();
      }, idleTimeoutMs);
      if (typeof idleTimer.unref === "function") idleTimer.unref();
    };
    const onAbort = () => { endedBy = "abort"; req.destroy(); };
    if (signal) {
      if (signal.aborted) { done({ status: 0, endedBy: "abort", error: null }); return; }
      signal.addEventListener("abort", onAbort, { once: true });
    }
    req.on("response", (res) => {
      status = res.statusCode || 0;
      if (status !== 200) {
        let text = "";
        res.setEncoding("utf8");
        res.on("data", (chunk) => { if (text.length < 4096) text += chunk; });
        res.on("end", () => done({ status, endedBy: "status", error: null, text, headers: res.headers }));
        res.on("error", (err) => done({
          status, endedBy: "error", error: err.code || "response-error", text, headers: res.headers,
        }));
        return;
      }
      if (connectTimer) { clearTimeout(connectTimer); connectTimer = null; }
      if (onOpen) onOpen(status, res.headers);
      touch();
      res.on("data", (chunk) => {
        touch();
        if (onActivity) { try { onActivity(chunk.length); } catch { /* ignore */ } }
        buffer += decoder.decode(chunk, { stream: true });
        if (Buffer.byteLength(buffer, "utf8") > MAX_SSE_BUFFER) {
          endedBy = "toolarge";
          error = "sse-buffer-too-large";
          req.destroy();
          return;
        }
        for (;;) {
          const m = /\r?\n\r?\n/.exec(buffer);
          if (!m) break;
          const raw = buffer.slice(0, m.index);
          buffer = buffer.slice(m.index + m[0].length);
          const block = parseSseBlock(raw);
          if (block && onEvent) onEvent(block);
        }
      });
      res.on("end", () => done({ status, endedBy: endedBy || "eof", error }));
      res.on("error", (err) => {
        if (!endedBy) endedBy = "error";
        error = error || err.code || "response-error";
        done({ status, endedBy, error });
      });
      res.on("close", () => {
        if (!settled) done({ status, endedBy: endedBy || "eof", error });
      });
    });
    req.on("error", (err) => {
      if (!endedBy) endedBy = signal && signal.aborted ? "abort" : "error";
      error = error || err.code || "network-error";
      done({ status, endedBy, error });
    });
    req.end();
  });
}

export const CLOUD_DEFAULTS = Object.freeze({
  requestTimeoutMs: 10000, sseIdleTimeoutMs: 45000, reconnectBaseMs: 1000,
  reconnectMaxMs: 30000, reconnectJitter: 0.2, heartbeatFallbackMs: 30000,
  backlogLimit: 50, pollIntervalMs: 2000, idleSettleMs: 2000,
  postPushCooldownMs: 2000, queuedCooldownMs: 30000, waitIdleTimeoutS: 300,
  errorCooldownMs: 5000, activityTtlMs: 180000,
  deliveryTimeoutMs: 60000, proxyTimeoutMs: 30000, hookHttpTimeoutMs: 150,
  conflictProbeIntervalMs: 60000,
  connectTimeoutMs: 15000, clockJumpThresholdMs: 5000,
  backlogSinceMinMs: 600000, backlogSinceMaxMs: 86400000,
  backlogRetryBaseMs: 1000, backlogRetryMaxMs: 30000, streamStaleMs: 0,
});

// zcode-mqtt-wake —— ZCode 官方 Extension Host 桥接插件（批25 R-4，T3）
//
// 定位：在 ZCode 4.x 的 Extension Host（全 App 常驻 utilityProcess）里运行云端
// `/mcp/wake/*` 客户端，经官方 `ctx.sessions.sendToSession` 把云端事件投递进
// 目标桌面会话；本地仅保留 127.0.0.1 的 `/health` 与 `/cloud/*` 管理/只读端点。
//
// 安全边界（spec §四 T3 / req v1.1 §七）：
//   · 仅绑定 127.0.0.1:0（随机端口），绝不监听 0.0.0.0；
//   · 每次激活生成 256-bit 随机 Bearer token，全端点强校验（先判等长再 timingSafeEqual）；
//   · 带非空且非 "null" 的 Origin 一律 403（零 CORS 头，防浏览器跨源）；
//   · 请求体 > 2MB 返回 413；
//   · 桥描述文件原子写（tmp + rename），字段 {port, token, pid, started_at, api_version}，
//     POSIX 0600 best-effort；deactivate 仅当 pid == process.pid 时删除；
//   · 零第三方依赖，仅 Node stdlib。

import http from "node:http";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  CLOUD_CONFIG_VERSION, ConfigError, TOKEN_RE, cloneConfig,
  resolveCloudConfigFile, requestJson, tokenId, urlWarnings, validateCloudConfig,
  validateUrl, writeCloudConfigAtomic,
} from "./lib/config.js";
import { createCloudClient } from "./lib/cloud_sse.js";
import { buildCloudStatus } from "./lib/cloud_status.js";
import { createDeliver } from "./lib/deliver.js";
import { WakeDiag } from "./lib/wake_health.js";
import { isLeaseOffline, isLeaseUnknownSeat, lease404, noteLeaseError, waitInflightAndOffline } from "./lib/lease_guard.js";
import {
  normalizeAutoBindInput, normalizeBindInput, seatKeys, withSeatBound,
  withSeatRemoved,
} from "./lib/seats.js";
import { normalizeWakeError } from "./lib/wake_core.mjs";

export const API_VERSION = "1";
const MAX_BODY_BYTES = 2 * 1024 * 1024;

/** 模块级单例：扩展宿主一次只激活一个扩展实例。 */
let server = null;
let bridgeFile = null;
let token = null;
let cloud = null;
let ctxRef = null;
let diag = null;
let deliverer = null;
let cloudOptionsRef = {};

/** 桥描述文件默认落点：USERPROFILE || HOME || os.homedir() 下的 .mqtt-agent/。 */
function resolveBridgeFile(testOpts) {
  if (testOpts && typeof testOpts.bridgeFile === "string" && testOpts.bridgeFile) {
    return path.resolve(testOpts.bridgeFile);
  }
  const home = process.env.USERPROFILE || process.env.HOME || os.homedir();
  return path.join(home, ".mqtt-agent", "zcode-wake-bridge.json");
}

/** 原子写 JSON：同目录临时文件 + rename；失败清 tmp，不影响主文件。 */
function writeJsonAtomic(file, value) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = `${file}.${process.pid}.${crypto.randomBytes(4).toString("hex")}.tmp`;
  try {
    fs.writeFileSync(tmp, JSON.stringify(value), { encoding: "utf8", mode: 0o600 });
    fs.renameSync(tmp, file);
  } catch (error) {
    try { fs.unlinkSync(tmp); } catch { /* best-effort */ }
    throw error;
  }
  try { fs.chmodSync(file, 0o600); } catch { /* Windows 上多为 no-op */ }
}

/** Bearer 校验：长度不等直接 false，等长再 timingSafeEqual。 */
function authorized(req) {
  const header = req.headers.authorization;
  if (typeof header !== "string") return false;
  const expected = `Bearer ${token}`;
  const got = Buffer.from(header, "utf8");
  const want = Buffer.from(expected, "utf8");
  if (got.length !== want.length) return false;
  return crypto.timingSafeEqual(got, want);
}

/** 跨源拒绝：带 Origin 且非空且非 "null" 一律拒（不发 CORS 头）。 */
function originRejected(req) {
  const origin = req.headers.origin;
  return typeof origin === "string" && origin.length > 0 && origin !== "null";
}

/** 任何出站文本都不得含 bridge/cloud token（含上游错误原样回显的场景）。 */
function redactToken(text) {
  if (typeof text !== "string") return text;
  let out = token ? text.split(token).join("[REDACTED]") : text;
  if (cloud) out = cloud.redact(out);
  return out;
}

function sendJson(res, status, body) {
  const text = redactToken(JSON.stringify(body));
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
  });
  res.end(text);
}

/** ExtensionError.code → HTTP 状态（spec §四 T3）。 */
function statusForCode(code) {
  switch (code) {
    case "not-granted":
    case "forbidden":
      return 403;
    case "invalid-input":
      return 400;
    case "unavailable":
      return 503;
    case "not-declared":
    case "incompatible":
      return 501;
    default:
      return 500;
  }
}

function errorPayload(error) {
  const code = error && typeof error.code === "string" ? error.code : "internal";
  const message = error && typeof error.message === "string" ? error.message : "internal error";
  return { code, message };
}

/**
 * 读取请求体。超过 2MB 不 buffer 全量：立即返回 {tooLarge:true}，由上层回 413 并 drain。
 */
function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    let tooLarge = false;
    req.on("data", (chunk) => {
      size += chunk.length;
      if (tooLarge) return;
      if (size > MAX_BODY_BYTES) {
        tooLarge = true;
        chunks.length = 0; // 不再保留已收内容
        resolve({ tooLarge: true, body: "" });
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (!tooLarge) resolve({ tooLarge: false, body: Buffer.concat(chunks).toString("utf8") });
    });
    req.on("error", (error) => {
      if (!tooLarge) reject(error);
    });
  });
}

/** 解析 JSON 对象；非对象/非法 JSON 返回 null。 */
function parseJsonObject(text) {
  try {
    const value = JSON.parse(text);
    return value && typeof value === "object" && !Array.isArray(value) ? value : null;
  } catch {
    return null;
  }
}

async function handleRequest(ctx, req, res) {
  try {
    // 顺序：先 Origin（403），再鉴权（401）——都不产生任何 CORS 头。
    if (originRejected(req)) {
      sendJson(res, 403, { ok: false, code: "forbidden", message: "cross-origin request rejected" });
      return;
    }
    if (!authorized(req)) {
      sendJson(res, 401, { ok: false, code: "unauthorized", message: "invalid or missing bearer token" });
      return;
    }
    const url = new URL(req.url || "/", "http://127.0.0.1");
    if (req.method === "GET" && url.pathname === "/health") {
      sendJson(res, 200, { ok: true, pid: process.pid, api_version: API_VERSION });
      return;
    }
    if (req.method === "GET" && url.pathname === "/cloud/status") {
      sendJson(res, 200, buildCloudStatus(cloud));
      return;
    }
    if (req.method === "POST" && url.pathname === "/cloud/config") {
      await handleCloudConfig(req, res);
      return;
    }
    if (req.method === "POST" && url.pathname === "/cloud/bind") {
      await handleCloudBind(req, res);
      return;
    }
    if (req.method === "POST" && url.pathname === "/cloud/unbind") {
      await handleCloudUnbind(req, res);
      return;
    }
    sendJson(res, 404, { ok: false, code: "not-found", message: "unknown route" });
  } catch (error) {
    const payload = errorPayload(error);
    sendJson(res, statusForCode(payload.code), { ok: false, ...payload });
  }
}

function cloudErrorStatus(code) {
  if (["bad-url", "bad-token", "bad-machine", "token-required", "invalid-input",
       "invalid-seat", "invalid-session", "auto_force_forbidden"].includes(code)) return 400;
  if (code === "seat_not_found") return 404;
  if (code === "cloud_not_configured") return 409;
  return 500;
}

function sendCloudError(res, error) {
  const code = error && typeof error.code === "string" ? error.code : "internal";
  const message = error && error.message ? String(error.message) : "error";
  sendJson(res, cloudErrorStatus(code), { ok: false, code, message });
}

function cloudProbeOptions(testOpts) {
  const opts = testOpts && testOpts.cloudOptions ? testOpts.cloudOptions : {};
  return { probeTimeoutMs: opts.probeTimeoutMs ?? 1500 };
}

function ensureCloud() {
  if (cloud) return cloud;
  if (!diag) diag = new WakeDiag({ cap: 64, redact: (text) => redactToken(String(text)) });
  if (!deliverer) {
    deliverer = createDeliver({
      getCtx: () => ctxRef, getCloud: () => cloud, options: cloudOptionsRef,
    });
  }
  cloud = createCloudClient({
    ctx: ctxRef,
    bridgeToken: token,
    cloudConfigFile: resolveCloudConfigFile(null),
    options: cloudOptionsRef,
    probe: (sessionId) => probeCloudSession(ctxRef, sessionId, cloudProbeOptions(null)),
    deliver: deliverer.deliver,
    log: (line) => diag.pushLogLine(line),
    diag,
  });
  return cloud;
}

async function readCloudBody(req, res) {
  const read = await readBody(req);
  if (read.tooLarge) {
    req.resume();
    sendJson(res, 413, { ok: false, code: "too-large", message: "request body exceeds 2MB" });
    return null;
  }
  const body = parseJsonObject(read.body);
  if (!body) {
    sendJson(res, 400, { ok: false, code: "invalid-input", message: "invalid JSON body" });
    return null;
  }
  return body;
}

async function handleCloudConfig(req, res) {
  const body = await readCloudBody(req, res);
  if (!body) return;
  try {
    const client = ensureCloud();
    const url = validateUrl(body.url);
    if (!url) throw new ConfigError("bad-url", "url must be http(s) URL");
    let nextToken;
    if (body.token !== undefined) {
      if (typeof body.token !== "string" || !TOKEN_RE.test(body.token)) {
        throw new ConfigError("bad-token", "token must be 64 lowercase hex");
      }
      nextToken = body.token;
    } else if (client.config?.token && TOKEN_RE.test(client.config.token)) {
      nextToken = client.config.token;
    } else {
      throw new ConfigError("token-required", "token is required on first setup");
    }
    let machine;
    if (body.machine !== undefined) {
      if (typeof body.machine !== "string" || body.machine.length > 128
          || /[\u0000-\u001f\u007f]/.test(body.machine)) {
        throw new ConfigError("bad-machine", "machine must be a short string");
      }
      machine = body.machine.trim();
    } else if (client.config?.machine) {
      machine = client.config.machine;
    } else {
      machine = os.hostname().slice(0, 128);
    }
    const base = client.config ? cloneConfig(client.config) : {
      version: CLOUD_CONFIG_VERSION, url, token: nextToken, machine, seats: {},
    };
    base.url = url;
    base.token = nextToken;
    base.machine = machine;
    const checked = validateCloudConfig(base);
    if (!checked.ok) throw new ConfigError(checked.error, checked.error);
    writeCloudConfigAtomic(client.configFile, checked.config);
    client.useConfig(checked.config);
    client.setError(null);
    client.reconnectAttempt = 0;
    client.restart();
    sendJson(res, 200, {
      ok: true, configured: true, url, token_id: tokenId(nextToken), machine,
      warnings: urlWarnings(url),
    });
  } catch (error) {
    sendCloudError(res, error);
  }
}

async function handleCloudBind(req, res) {
  const body = await readCloudBody(req, res);
  if (!body) return;
  try {
    const client = ensureCloud();
    if (body.auto !== undefined && typeof body.auto !== "boolean") {
      throw new ConfigError("invalid-input", "auto must be boolean");
    }
    if (body.auto === true) {
      if (body.force === true) {
        sendJson(res, 400, { ok: false, error: "auto_force_forbidden" });
        return;
      }
      if (!client.config) {
        throw new ConfigError("cloud_not_configured", "cloud config is not configured");
      }
      const input = normalizeAutoBindInput(body, client.config);
      if (input.skipped) {
        sendJson(res, 200, { ok: true, skipped: true, reason: input.reason });
        return;
      }
      const entry = client.config.seats[input.seatKey];
      const state = client.seatsState.get(input.seatKey);
      if (entry && entry.sessionId === input.sessionId
          && !client.staleReasons.has(input.seatKey)
          && state !== "stale" && state !== "conflict") {
        sendJson(res, 200, { ok: true, unchanged: true, seat: input.seatKey });
        return;
      }
      void client.enqueueAutoBind({ ...input, configEpoch: client.configEpoch });
      sendJson(res, 202, { ok: true, queued: true, seat: input.seatKey });
      return;
    }
    const input = normalizeBindInput(body);
    if (!client.config) {
      throw new ConfigError("cloud_not_configured", "cloud config is not configured");
    }
    const epoch = client.configEpoch;
    const proposed = withSeatBound(client.config, input);
    const seats = seatKeys(proposed).filter((key) => key === input.seatKey
      || (!client.staleReasons.has(key) && client.seatsState.get(key) !== "stale"
          && client.seatsState.get(key) !== "conflict"));
    const result = await client.leaseRequest({
      seats,
      leaseId: client.currentLeaseId(),
      force: input.force,
    });
    if (client.disposed || client.closing) {
      sendJson(res, 503, { ok: false, error: "shutting_down" });
      return;
    }
    if (result.status === 401) {
      sendJson(res, 401, { ok: false, error: "unauthorized" });
      return;
    }
    const norm = normalizeWakeError(result.status, result.json ?? result.text ?? "", result.headers || {});
    if (result.status === 403 && norm.code === "lease_forbidden") {
      const bad = client.lease?.leaseId || client.reusableLeaseId || undefined;
      client.lease = null;
      client.dropReusableLease(bad);
      client.setError("lease_forbidden");
      const out = result.json && typeof result.json === "object"
        ? { ok: false, ...result.json } : { ok: false, error: "lease_forbidden" };
      sendJson(res, 403, out);
      return;
    }
    if (result.status === 409) {
      const seat = norm.details?.seat || (result.json && typeof result.json.seat === "string"
        ? result.json.seat : input.seatKey);
      if (client.config.seats[seat]) client.seatsState.set(seat, "conflict");
      client.setError("lease_conflict");
      client.scheduleConflictProbe();
      const out = result.json && typeof result.json === "object"
        ? { ok: false, ...result.json } : { ok: false, error: "lease_conflict" };
      sendJson(res, 409, out);
      return;
    }
    if (result.status !== 200 || !result.json || result.json.ok !== true) {
      if (isLeaseOffline(result)) lease404(client, result, { schedule: "offline" });
      else if (isLeaseUnknownSeat(result)) noteLeaseError(client, result);
      const out = result.json && typeof result.json === "object"
        ? { ok: false, ...result.json }
        : { ok: false, error: result.error || `lease_http_${result.status || 0}` };
      sendJson(res, result.status === 0 ? 503 : (result.status || 503), out);
      return;
    }
    if (client.configEpoch !== epoch) {
      sendJson(res, 409, { ok: false, error: "config_changed" });
      return;
    }
    if (!client.applyLease(result, "bind", seats)) {
      sendJson(res, 503, { ok: false, error: "lease_invalid" });
      return;
    }
    const merged = cloneConfig(proposed);
    for (const item of client.lease?.seatInfo || []) {
      const entry = merged.seats[item.key];
      if (!entry) continue;
      if (item.space_name) entry.space_name = item.space_name;
      if (item.seat_name) entry.seat_name = item.seat_name;
    }
    writeCloudConfigAtomic(client.configFile, merged);
    client.clearStale(input.seatKey);
    client.useConfig(merged);
    client.markSeatState(input.seatKey, "active");
    client.needBacklog = true;
    void client.syncBacklog();
    if (!client.streamAbort || client.state !== "connected") {
      client.abortStream();
      client.openStream();
    }
    sendJson(res, 200, {
      ok: true, v: 1, seat: input.seatKey,
      lease_id: client.lease.leaseId,
      holder: client.lease.holder,
      epoch: client.lease.epoch,
    });
  } catch (error) {
    sendCloudError(res, error);
  }
}

async function handleCloudUnbind(req, res) {
  const body = await readCloudBody(req, res);
  if (!body) return;
  try {
    const client = ensureCloud();
    if (!client.config) {
      throw new ConfigError("cloud_not_configured", "cloud config is not configured");
    }
    const { config: next, seatKey } = withSeatRemoved(client.config, body.seat);
    writeCloudConfigAtomic(client.configFile, next);
    const leaseId = client.lease?.leaseId || client.reusableLeaseId || null;
    client.useConfig(next);
    client.markSeatState(seatKey, null);
    let notified = false;
    if (leaseId) {
      const result = await requestJson(client.endpoint("/mcp/wake/offline"), {
        method: "POST", headers: client.headers(),
        body: { v: 1, lease_id: leaseId, seats: [seatKey] },
        timeoutMs: client.options.requestTimeoutMs,
      });
      notified = result.status === 200;
    }
    if (seatKeys(next).length === 0) {
      client.dropReusableLease(leaseId || undefined);
      client.teardownNetwork();
      client.state = "connecting";
    }
    sendJson(res, 200, {
      ok: true, v: 1, released: [seatKey], cloud_notified: notified,
    });
  } catch (error) {
    sendCloudError(res, error);
  }
}

const TRUSTED_SCOPE_RE = /(trusted scope|not in the local session store|session not found)/i;

async function probeCloudSession(ctx, sessionId, opts = {}) {
  if (!ctx?.sessions?.readSession) {
    return { state: "unknown", reason: "no-session-api" };
  }
  const timeoutMs = Number.isFinite(opts.probeTimeoutMs) ? opts.probeTimeoutMs : 1500;
  let timer = null;
  try {
    const result = await Promise.race([
      Promise.resolve().then(() => ctx.sessions.readSession({ sessionId, view: "summary" })),
      new Promise((resolve) => {
        timer = setTimeout(() => resolve({ __timeout: true }), timeoutMs);
        if (typeof timer.unref === "function") timer.unref();
      }),
    ]);
    if (timer) { clearTimeout(timer); timer = null; }
    if (result && result.__timeout) return { state: "unknown", reason: "timeout" };
    if (result && result.degraded) {
      return { state: "busy", reason: String(result.degraded) };
    }
    const status = result && result.summary ? result.summary.status : undefined;
    if (status === "idle") return { state: "idle", reason: "idle" };
    if (status === "running" || status === "needs_attention") {
      return { state: "busy", reason: status };
    }
    if (status === undefined) return { state: "unknown", reason: "legacy-no-status" };
    return { state: "unknown", reason: `status=${status}` };
  } catch (error) {
    if (timer) clearTimeout(timer);
    const code = error && typeof error.code === "string" ? error.code : "";
    const message = error && typeof error.message === "string" ? error.message : "";
    if (code === "internal") return { state: "busy", reason: "summary-internal" };
    if (code === "forbidden" && TRUSTED_SCOPE_RE.test(message)) {
      return { state: "missing", reason: "session_not_found" };
    }
    return { state: "unknown", reason: `probe-error:${code || "error"}` };
  }
}

/** 扩展入口：ESM `export function activate(ctx)`（官方 Extension Host 动态 import 调用）。 */
export async function activate(ctx, testOpts) {
  if (server) throw new Error("zcode-mqtt-wake is already active");
  token = crypto.randomBytes(32).toString("hex");
  bridgeFile = resolveBridgeFile(testOpts);
  const instance = http.createServer((req, res) => {
    void handleRequest(ctx, req, res);
  });
  // 短超时防慢速客户端长期占用回环管理端点（/cloud/* 2MB 上限不受影响）。
  instance.requestTimeout = 10000;
  instance.headersTimeout = 10000;
  await new Promise((resolve, reject) => {
    const onError = (error) => reject(error);
    instance.once("error", onError);
    instance.listen(0, "127.0.0.1", () => {
      instance.removeListener("error", onError);
      resolve();
    });
  });
  server = instance;
  const address = server.address();
  try {
    writeJsonAtomic(bridgeFile, {
      port: address.port,
      token,
      pid: process.pid,
      started_at: new Date().toISOString(),
      api_version: API_VERSION,
      target: "zcode",
    });
  } catch (error) {
    // 批27 T1（L-45 #7）：桥文件写失败 ⇒ 关服并复位 server，避免「半激活」
    // 状态（端口已监听但桥描述不存在，后续 activate 会被 already active 挡住）。
    server = null;
    try {
      if (typeof instance.closeAllConnections === "function") instance.closeAllConnections();
      await new Promise((resolve) => instance.close(() => resolve()));
    } catch {
      // 关服失败不掩盖原始写盘错误
    }
    throw error;
  }
  ctxRef = ctx;
  const cloudOptions = (testOpts && testOpts.cloudOptions) || {};
  cloudOptionsRef = cloudOptions;
  diag = new WakeDiag({ cap: 64, redact: (text) => redactToken(String(text)) });
  deliverer = createDeliver({
    getCtx: () => ctxRef, getCloud: () => cloud, options: cloudOptions,
  });
  const suppressed = Boolean(testOpts && typeof testOpts === "object"
    && !testOpts.cloudConfigFile);
  if (!suppressed) {
    cloud = createCloudClient({
      ctx,
      bridgeToken: token,
      cloudConfigFile: resolveCloudConfigFile(testOpts),
      options: cloudOptions,
      probe: (sessionId) => probeCloudSession(ctx, sessionId, cloudProbeOptions(testOpts)),
      deliver: deliverer.deliver,
      log: (line) => diag.pushLogLine(line),
      diag,
    });
    cloud.start();
  } else {
    cloud = null;
  }
}

/** 扩展退出：关服 + 仅删本进程写的桥文件。 */
export async function deactivate() {
  const instance = server;
  const file = bridgeFile;
  const cloudClient = cloud;
  server = null;
  bridgeFile = null;
  cloud = null;
  ctxRef = null;
  if (cloudClient) {
    await waitInflightAndOffline(cloudClient);
    cloudClient.close();
  }
  if (deliverer) { try { deliverer.dispose(); } catch { /* ignore */ } }
  deliverer = null;
  diag = null;
  cloudOptionsRef = {};
  token = null;
  if (instance) {
    if (typeof instance.closeAllConnections === "function") instance.closeAllConnections();
    await new Promise((resolve) => instance.close(() => resolve()));
  }
  if (file) {
    try {
      const info = JSON.parse(fs.readFileSync(file, "utf8"));
      if (info && info.pid === process.pid) fs.unlinkSync(file);
    } catch {
      // ENOENT / 坏 JSON / 他人 PID：都不动。
    }
  }
}

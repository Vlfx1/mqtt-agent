// mqtt-agent Gemini 桌面端伴生插件 —— 配置/路径/脱敏/HTTP 有界工具（批57 T1 / 契约 B）。
// 纯 Node stdlib 零第三方依赖。状态目录默认 ~/.mqtt-agent（GEMINI_WAKE_HOME 覆盖），
// 凭据文件一律 0600 原子写；所有出站文本经 redactSecrets 脱敏（绝不打印 64hex Token）。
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
export const TARGET = "gemini";
export const CLOUD_CONFIG_VERSION = 1;
export const CLOUD_CONFIG_FILE = "gemini-wake-cloud.json";
export const LEASE_FILE_NAME = "gemini-wake-lease.json";
export const BRIDGE_FILE_NAME = "gemini-wake-bridge.json";
export const DEDUP_FILE_NAME = "gemini-wake-dedup.json";
export const BACKUP_DIR_NAME = "gemini-shortcut-backup";
export const STATE_DIR_ENV = "GEMINI_WAKE_HOME";
export const TOKEN_RE = /^[0-9a-f]{64}$/;
export const LEASE_RE = /^[0-9a-f]{32}$/;
export const MACHINE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
export const AGENT_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
export const MSG_ID_RE = /^[A-Za-z0-9._:-]{4,128}$/;
export const MAX_JSON_RESPONSE = 2 * 1024 * 1024;
const TOKENISH_RE = /[0-9a-f]{64}/g;

export class ConfigError extends Error {
  constructor(code, message) {
    super(message || code);
    this.name = "ConfigError";
    this.code = code;
  }
}

/** 状态目录：显式 dataDir > GEMINI_WAKE_HOME > $HOME/.mqtt-agent。 */
export function resolveStateDir(opts = {}) {
  if (opts && typeof opts.dataDir === "string" && opts.dataDir) {
    return path.resolve(opts.dataDir);
  }
  const env = (opts && opts.env) || process.env;
  const envDir = String(env[STATE_DIR_ENV] || "").trim();
  if (envDir) return path.resolve(envDir);
  const home = env.USERPROFILE || env.HOME || os.homedir();
  return path.join(home, ".mqtt-agent");
}

export function resolveCloudConfigFile(opts = {}) {
  if (opts && typeof opts.file === "string" && opts.file) return path.resolve(opts.file);
  return path.join(resolveStateDir(opts), CLOUD_CONFIG_FILE);
}

export function resolveLeaseFile(opts = {}) {
  return path.join(resolveStateDir(opts), LEASE_FILE_NAME);
}

export function resolveBridgeFile(opts = {}) {
  return path.join(resolveStateDir(opts), BRIDGE_FILE_NAME);
}

export function resolveDedupFile(opts = {}) {
  return path.join(resolveStateDir(opts), DEDUP_FILE_NAME);
}

/** 规范化云端基址：仅 http(s)、禁 userinfo/query/fragment，去尾部斜杠。 */
export function normalizeBaseUrl(raw) {
  if (typeof raw !== "string" || !raw.trim()) {
    throw new ConfigError("invalid-url", "url 不能为空");
  }
  let parsed;
  try {
    parsed = new URL(raw.trim());
  } catch {
    throw new ConfigError("invalid-url", "url 必须为绝对 http(s) 地址");
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new ConfigError("invalid-url", "url 协议仅允许 http/https");
  }
  if (parsed.username || parsed.password || parsed.search || parsed.hash) {
    throw new ConfigError("invalid-url", "url 不得携带 userinfo/query/fragment");
  }
  const pathname = parsed.pathname.replace(/\/+$/, "");
  return `${parsed.protocol}//${parsed.host}${pathname}`;
}

/** 可选缓存展示名：仅做轻量字符串校验，不套不可变 id 小写正则（允许中文/大写/历史名）。 */
export function validCachedName(raw) {
  if (typeof raw !== "string") return "";
  const s = raw.trim();
  if (!s || s.length > 128 || /[\u0000-\u001f\u007f]/.test(s)) return "";
  return s;
}

/** `<id>@<ns>` 解析与轻量校验（云端租约 seat 契约同构，按首个 @ 切分）。 */
export function parseSeat(raw) {
  const value = typeof raw === "string" ? raw.trim() : "";
  const at = value.indexOf("@");
  if (at <= 0 || at === value.length - 1) {
    throw new ConfigError("invalid-seat", "seat 需为 <id>@<ns>");
  }
  const id = value.slice(0, at);
  const ns = value.slice(at + 1);
  if (!AGENT_ID_RE.test(id)) throw new ConfigError("invalid-seat", "seat id 非法");
  if (!ns || ns.length > 128 || /\s/.test(ns) || ns.includes("+") || ns.includes("#")
      || ns.includes("\\") || ns.startsWith("/") || ns.endsWith("/")
      || ns.includes("//") || ns.split("/").some((seg) => seg === "." || seg === "..")) {
    throw new ConfigError("invalid-seat", "seat namespace 非法");
  }
  return { id, ns, ref: `${id}@${ns}` };
}

/** 云端配置整体校验；兼容 `seat` 单键与 `agentc wake setup` 写入的 `seats` 映射。 */
export function validateCloudConfig(raw) {
  try {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
      throw new ConfigError("config-bad-json", "配置需为 JSON 对象");
    }
    const version = raw.version === undefined ? CLOUD_CONFIG_VERSION : Number(raw.version);
    if (version !== CLOUD_CONFIG_VERSION) {
      throw new ConfigError("config-version", `不支持的配置版本：${raw.version}`);
    }
    if (raw.config_schema_version !== undefined
        && raw.config_schema_version !== 1 && raw.config_schema_version !== 2) {
      throw new ConfigError("config-version", `不支持的 config_schema_version：${raw.config_schema_version}`);
    }
    const url = normalizeBaseUrl(raw.url);
    const token = typeof raw.token === "string" ? raw.token.trim() : "";
    if (!TOKEN_RE.test(token)) {
      throw new ConfigError("config-token", "token 须为 64 位十六进制机器 Token");
    }
    const machine = typeof raw.machine === "string" ? raw.machine.trim() : "";
    if (machine && !MACHINE_RE.test(machine)) {
      throw new ConfigError("config-machine", "machine 非法");
    }
    let seatRaw = typeof raw.seat === "string" ? raw.seat.trim() : "";
    if (raw.seats && typeof raw.seats === "object" && !Array.isArray(raw.seats)) {
      const seatKeys = Object.keys(raw.seats);
      if (seatKeys.length > 1) {
        throw new ConfigError("config-multi-seat",
          "Gemini 插件仅支持单席配置；多席配置请拆分文件，拒绝静默丢席");
      }
      if (!seatRaw) seatRaw = seatKeys[0] || "";
    }
    const seat = parseSeat(seatRaw);
    if (!validateNs(seat.ns)) {
      throw new ConfigError("invalid-seat", `seat namespace 非法：${seat.ns}`);
    }
    const geminiExe = typeof raw.geminiExe === "string" ? raw.geminiExe.trim() : "";
    if (geminiExe && !path.isAbsolute(geminiExe)) {
      throw new ConfigError("config-exe", "geminiExe 须为绝对路径");
    }
    // 批66 D-2=B：旧配置 oversizeDir 已退役，静默忽略（不报错/不告警/不写入归一化配置）。
    const normalizedRaw = { ...raw };
    delete normalizedRaw.oversizeDir;
    delete normalizedRaw.space_name;
    delete normalizedRaw.seat_name;
    let spaceName = validCachedName(raw.space_name);
    let seatName = validCachedName(raw.seat_name);
    if (raw.seats && typeof raw.seats === "object" && !Array.isArray(raw.seats)) {
      const seatEntry = raw.seats[seat.ref];
      if (seatEntry && typeof seatEntry === "object" && !Array.isArray(seatEntry)) {
        if (!spaceName) spaceName = validCachedName(seatEntry.space_name);
        if (!seatName) seatName = validCachedName(seatEntry.seat_name);
      }
    }
    const chatTitle = typeof raw.chatTitle === "string" ? raw.chatTitle.trim() : "";
    if (chatTitle.length > 200) throw new ConfigError("config-chat", "chatTitle 过长");
    const waitIdleTimeoutS = raw.waitIdleTimeoutS === undefined ? 180 : Number(raw.waitIdleTimeoutS);
    if (!Number.isFinite(waitIdleTimeoutS) || waitIdleTimeoutS < 5 || waitIdleTimeoutS > 3600) {
      throw new ConfigError("config-wait", "waitIdleTimeoutS 需在 5..3600");
    }
    return {
      ok: true,
      config: {
        ...normalizedRaw,
        version,
        url,
        token,
        machine,
        seat: seat.ref,
        seatId: seat.id,
        namespace: seat.ns,
        geminiExe,
        chatTitle,
        ...(spaceName ? { space_name: spaceName } : {}),
        ...(seatName ? { seat_name: seatName } : {}),
        fallbackToCurrentChat: raw.fallbackToCurrentChat === true,
        strictBackground: raw.strictBackground === true,
        waitIdle: raw.waitIdle !== false,
        waitIdleTimeoutS,
      },
    };
  } catch (error) {
    return { ok: false, error: error instanceof ConfigError ? error.code : "config-invalid" };
  }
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
  try {
    raw = JSON.parse(text);
  } catch {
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
  fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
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

/** 原子回写缓存名到现有配置（保留未知键/0600；文件缺失或损坏不覆盖）。 */
export function persistCloudNames(file, seatRef, spaceName, seatName) {
  if (!file) return false;
  const space = validCachedName(spaceName);
  const seat = validCachedName(seatName);
  if (!space && !seat) return false;
  let raw = null;
  try {
    const parsed = JSON.parse(fs.readFileSync(file, "utf8"));
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) raw = parsed;
  } catch { /* 文件缺失/损坏：不覆盖 */ }
  if (!raw) return false;
  let changed = false;
  if (space && raw.space_name !== space) { raw.space_name = space; changed = true; }
  if (seat && raw.seat_name !== seat) { raw.seat_name = seat; changed = true; }
  if (raw.seats && typeof raw.seats === "object" && !Array.isArray(raw.seats)) {
    const entry = raw.seats[seatRef];
    if (entry && typeof entry === "object" && !Array.isArray(entry)) {
      if (space && entry.space_name !== space) { entry.space_name = space; changed = true; }
      if (seat && entry.seat_name !== seat) { entry.seat_name = seat; changed = true; }
    }
  }
  if (!changed) return false;
  try { writeJsonAtomic(file, raw); return true; } catch { return false; }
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

/** 日志用 token 指纹（8hex），与云端 token_id 口径一致。 */
export function tokenId(token) {
  return crypto.createHash("sha256").update(String(token)).digest("hex").slice(0, 8);
}

/** 文本脱敏：已知凭据整体替换 + 兜底遮蔽任意 64hex。 */
export function redactSecrets(text, secrets = []) {
  let out = String(text);
  for (const secret of secrets) {
    if (typeof secret === "string" && secret.length >= 16) {
      out = out.split(secret).join("[redacted]");
    }
  }
  out = out.replace(TOKENISH_RE, "[redacted-token]");
  return out;
}

/** 深拷贝并逐字符串脱敏（状态输出/JSON 打印前统一过一遍）。 */
export function redactObject(value, secrets = []) {
  const walk = (item) => {
    if (typeof item === "string") return redactSecrets(item, secrets);
    if (Array.isArray(item)) return item.map(walk);
    if (item && typeof item === "object") {
      const out = {};
      for (const [key, val] of Object.entries(item)) out[key] = walk(val);
      return out;
    }
    return item;
  };
  return walk(value);
}

/** 租约诊断快照（仅用于 status/排障，绝不复用 lease_id 重建租约）。 */
export function loadLeaseRecord(file) {
  try {
    const raw = JSON.parse(fs.readFileSync(file, "utf8"));
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
    if (raw.v !== 1) return null;
    if (typeof raw.lease_id !== "string" || !LEASE_RE.test(raw.lease_id)) return null;
    if (typeof raw.url !== "string" || !raw.url) return null;
    if (typeof raw.token_id !== "string" || !/^[0-9a-f]{8}$/.test(raw.token_id)) return null;
    if (!Number.isInteger(raw.pid) || raw.pid <= 0) return null;
    return {
      v: 1,
      lease_id: raw.lease_id,
      url: raw.url,
      token_id: raw.token_id,
      pid: raw.pid,
      updated_at: typeof raw.updated_at === "string" ? raw.updated_at : "",
    };
  } catch {
    return null;
  }
}

export function writeLeaseRecordAtomic(file, rec) {
  writeJsonAtomic(file, { v: 1, ...rec });
}

/** 清租约快照；带 expectedLeaseId 时仅当磁盘记录匹配才删（防误删新进程记录）。 */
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

/** 基址 + 路径拼接（基址已去尾斜杠）。 */
export function endpoint(baseUrl, pathname) {
  const base = String(baseUrl || "").replace(/\/+$/, "");
  return `${base}${pathname.startsWith("/") ? pathname : `/${pathname}`}`;
}

/** 有界 JSON 请求：超时/响应上限/无第三方依赖；返回 {status, headers, body, text}。 */
export function requestJson(url, { method = "GET", token, body, timeoutMs = 10000, signal } = {}) {
  return new Promise((resolve, reject) => {
    let parsedUrl;
    try {
      parsedUrl = new URL(url);
    } catch (error) {
      reject(new ConfigError("bad-url", String((error && error.message) || error)));
      return;
    }
    const mod = parsedUrl.protocol === "https:" ? https : http;
    const payload = body === undefined ? null : Buffer.from(JSON.stringify(body), "utf8");
    const headers = { Accept: "application/json" };
    if (token) headers.Authorization = `Bearer ${token}`;
    if (payload) {
      headers["Content-Type"] = "application/json";
      headers["Content-Length"] = String(payload.length);
    }
    let settled = false;
    let timer = null;
    const onAbort = () => {
      req.destroy(new ConfigError("aborted", "请求已取消"));
    };
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (signal) signal.removeEventListener("abort", onAbort);
      fn(value);
    };
    const req = mod.request({
      protocol: parsedUrl.protocol,
      hostname: parsedUrl.hostname,
      port: parsedUrl.port,
      path: `${parsedUrl.pathname}${parsedUrl.search}`,
      method,
      headers,
    }, (res) => {
      const chunks = [];
      let size = 0;
      res.on("data", (chunk) => {
        size += chunk.length;
        if (size > MAX_JSON_RESPONSE) {
          req.destroy(new ConfigError("response-too-large", "响应体过大"));
          return;
        }
        chunks.push(chunk);
      });
      res.on("end", () => {
        const text = Buffer.concat(chunks).toString("utf8");
        let parsed = null;
        if (text) {
          try { parsed = JSON.parse(text); } catch { parsed = null; }
        }
        finish(resolve, { status: res.statusCode || 0, headers: res.headers, body: parsed, text });
      });
      res.on("error", (error) => finish(reject, error));
    });
    timer = setTimeout(() => {
      req.destroy(new ConfigError("timeout", `请求超时：${method} ${parsedUrl.pathname}`));
    }, Math.max(1, timeoutMs));
    req.on("error", (error) => finish(reject, error));
    if (signal) {
      if (signal.aborted) {
        finish(reject, new ConfigError("aborted", "请求已取消"));
        return;
      }
      signal.addEventListener("abort", onAbort, { once: true });
    }
    if (payload) req.write(payload);
    req.end();
  });
}

/** 打开原始 SSE 连接（不做缓冲/解析，由调用方按帧消费）。 */
export function openSse(url, { token, lastEventId, headers = {}, signal } = {}) {
  return new Promise((resolve, reject) => {
    let parsedUrl;
    try {
      parsedUrl = new URL(url);
    } catch (error) {
      reject(new ConfigError("bad-url", String((error && error.message) || error)));
      return;
    }
    const mod = parsedUrl.protocol === "https:" ? https : http;
    const merged = { Accept: "text/event-stream", "Cache-Control": "no-store", ...headers };
    if (token) merged.Authorization = `Bearer ${token}`;
    if (lastEventId) merged["Last-Event-ID"] = String(lastEventId);
    const req = mod.request({
      protocol: parsedUrl.protocol,
      hostname: parsedUrl.hostname,
      port: parsedUrl.port,
      path: `${parsedUrl.pathname}${parsedUrl.search}`,
      method: "GET",
      headers: merged,
      signal,
    }, (res) => resolve({ status: res.statusCode || 0, headers: res.headers, res, req }));
    req.on("error", (error) => reject(error));
    if (signal) {
      signal.addEventListener("abort", () => {
        req.destroy(new ConfigError("aborted", "SSE 已取消"));
      }, { once: true });
    }
    req.end();
  });
}

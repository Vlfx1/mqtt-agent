#!/usr/bin/env node
// mqtt-agent ZCode 单插件 —— 正面 Stdio MCP 代理（批50 T3 / R-1）。
// 透传云端 <url>/mcp（Streamable HTTP，Bearer 64hex）；每次请求热读
// %USERPROFILE%/.mqtt-agent/zcode-wake-cloud.json（支持 --cloud-config 覆盖）。
// 纯 Node stdlib、零第三方依赖；stdout 仅输出 MCP JSON-RPC 行；所有出站对象
// 与上游错误文本递归脱敏 token。

import { StringDecoder } from "node:string_decoder";
import fs from "node:fs";
import http from "node:http";
import https from "node:https";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const SUPPORTED_VERSIONS = ["2024-11-05", "2025-03-26", "2025-06-18"];
const LATEST_VERSION = "2025-06-18";
const TOKEN_RE = /^[0-9a-f]{64}$/;
const MAX_RESPONSE = 2 * 1024 * 1024;
const MAX_LINE_BYTES = 8 * 1024 * 1024;
const DEFAULT_TIMEOUT_MS = 30000;
const CLOUD_CONFIG_FILE = "zcode-wake-cloud.json";
const SERVER_NAME = "mqtt-agent-zcode";

export function readPluginVersion() {
  try {
    const pkg = JSON.parse(fs.readFileSync(new URL("../package.json", import.meta.url), "utf8"));
    return typeof pkg.version === "string" && pkg.version ? pkg.version : "0.0.0";
  } catch {
    return "0.0.0";
  }
}

/** 与 lib/config.js 同口径：只认 USERPROFILE/HOME（不依赖 MQTT_AGENT_HOME）。 */
export function resolveCloudConfigFile(explicit) {
  if (typeof explicit === "string" && explicit) return path.resolve(explicit);
  const home = process.env.USERPROFILE || process.env.HOME || os.homedir();
  return path.join(home, ".mqtt-agent", CLOUD_CONFIG_FILE);
}

export function readCloudConfig(file) {
  let text;
  try {
    text = fs.readFileSync(file, "utf8");
  } catch (err) {
    return { ok: false, error: "cloud_not_configured",
      reason: err && err.code ? err.code : "read_error" };
  }
  let raw;
  try {
    raw = JSON.parse(text);
  } catch {
    return { ok: false, error: "cloud_not_configured", reason: "invalid_json" };
  }
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return { ok: false, error: "cloud_not_configured", reason: "invalid_config" };
  }
  const urlRaw = typeof raw.url === "string" ? raw.url.trim().replace(/\/+$/, "") : "";
  let parsed;
  try {
    parsed = new URL(urlRaw);
  } catch {
    return { ok: false, error: "cloud_not_configured", reason: "bad_url" };
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return { ok: false, error: "cloud_not_configured", reason: "bad_url" };
  }
  const token = typeof raw.token === "string" ? raw.token.trim() : "";
  if (!TOKEN_RE.test(token)) {
    return { ok: false, error: "cloud_not_configured", reason: "bad_token" };
  }
  return { ok: true, url: parsed.toString().replace(/\/+$/, ""), token };
}

export function redactSecrets(text, tokens) {
  if (typeof text !== "string") return text;
  let out = text;
  for (const token of tokens || []) {
    if (typeof token === "string" && token.length >= 8) {
      out = out.split(token).join("[REDACTED]");
    }
  }
  return out;
}

export function redactDeep(value, tokens) {
  if (typeof value === "string") return redactSecrets(value, tokens);
  if (Array.isArray(value)) return value.map((item) => redactDeep(item, tokens));
  if (value && typeof value === "object") {
    const out = {};
    for (const [key, item] of Object.entries(value)) {
      out[redactSecrets(key, tokens)] = redactDeep(item, tokens);
    }
    return out;
  }
  return value;
}

export function rpcResult(id, result) {
  return { jsonrpc: "2.0", id, result };
}

export function rpcError(id, code, message, data) {
  const error = { code, message };
  if (data !== undefined) error.data = data;
  return { jsonrpc: "2.0", id, error };
}

/** 解析 SSE 文本为 [{event,id,data}]（data 按 SSE 规范用 \n 拼接）。 */
export function parseSseText(text) {
  const blocks = [];
  let event = "message";
  let id = null;
  let data = [];
  const flush = () => {
    if (data.length || event !== "message" || id !== null) {
      blocks.push({ event, id, data: data.join("\n") });
    }
    event = "message";
    id = null;
    data = [];
  };
  for (const line of String(text || "").split(/\r?\n/)) {
    if (line === "") {
      flush();
      continue;
    }
    if (line.startsWith(":")) continue;
    const idx = line.indexOf(":");
    const field = idx === -1 ? line : line.slice(0, idx);
    let value = idx === -1 ? "" : line.slice(idx + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    if (field === "event") event = value || "message";
    else if (field === "data") data.push(value);
    else if (field === "id") id = value;
  }
  flush();
  return blocks;
}

/** 仅匹配 JSON-RPC 响应（排除 notifications/progress 与方法调用帧）。 */
function isResponseMessage(item, id) {
  if (!item || typeof item !== "object" || Array.isArray(item)) return false;
  if (Object.hasOwn(item, "method")) return false;
  if (!Object.hasOwn(item, "result") && !Object.hasOwn(item, "error")) return false;
  return Object.hasOwn(item, "id") && item.id === id;
}

export function pickResponse(payload, id) {
  const candidates = Array.isArray(payload) ? payload : [payload];
  for (const item of candidates) {
    if (isResponseMessage(item, id)) return item;
  }
  return null;
}

/** POST JSON（必带 Content-Length、绝不发 Origin、不跟随 3xx；响应 ≤2MiB）。 */
export function postJson(urlStr, { token, payload, timeoutMs = DEFAULT_TIMEOUT_MS } = {}) {
  return new Promise((resolve) => {
    let target;
    try {
      target = new URL(urlStr);
    } catch {
      resolve({ status: 0, error: "bad-url", text: "", json: null, contentType: "" });
      return;
    }
    const body = Buffer.from(JSON.stringify(payload), "utf8");
    const headers = {
      "Content-Type": "application/json; charset=utf-8",
      "Content-Length": String(body.length),
      "Accept": "application/json, text/event-stream",
      "Authorization": `Bearer ${token}`,
      "Connection": "close",
    };
    const lib = target.protocol === "https:" ? https : http;
    let settled = false;
    let timer = null;
    let req = null;
    const finish = (out) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      resolve(out);
    };
    try {
      req = lib.request(target, { method: "POST", headers, agent: false }, (res) => {
        const chunks = [];
        let size = 0;
        const contentType = String(res.headers["content-type"] || "");
        res.on("data", (chunk) => {
          size += chunk.length;
          if (size > MAX_RESPONSE) {
            try { req.destroy(); } catch { /* ignore */ }
            finish({ status: res.statusCode || 0, error: "response-too-large",
              text: "", json: null, contentType });
            return;
          }
          chunks.push(chunk);
        });
        res.on("end", () => {
          const text = Buffer.concat(chunks).toString("utf8");
          let json = null;
          try { json = text ? JSON.parse(text) : null; } catch { /* non-JSON */ }
          finish({ status: res.statusCode || 0, text, json, contentType });
        });
        res.on("error", (err) => finish({
          status: res.statusCode || 0, error: err.code || "response-error",
          text: "", json: null, contentType,
        }));
      });
    } catch (err) {
      finish({ status: 0, error: err.code || err.message || "request-error",
        text: "", json: null, contentType: "" });
      return;
    }
    req.on("error", (err) => finish({
      status: 0, error: err.code || err.message || "network-error",
      text: "", json: null, contentType: "",
    }));
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        try { req.destroy(); } catch { /* ignore */ }
        finish({ status: 0, error: "timeout", text: "", json: null, contentType: "" });
      }, timeoutMs);
      if (typeof timer.unref === "function") timer.unref();
    }
    try {
      req.end(body);
    } catch (err) {
      finish({ status: 0, error: err.code || "request-error",
        text: "", json: null, contentType: "" });
    }
  });
}

export class McpProxy {
  constructor({ cloudConfigFile, send = () => {}, timeoutMs = DEFAULT_TIMEOUT_MS } = {}) {
    this.cloudConfigFile = cloudConfigFile || resolveCloudConfigFile();
    this.send = send;
    this.timeoutMs = timeoutMs;
    this.tokens = new Set();
  }

  /** 唯一出站口：无论本地/上游/错误对象均递归脱敏后写 stdout。 */
  emit(obj) {
    this.send(redactDeep(obj, [...this.tokens]));
  }

  loadConfig() {
    const cfg = readCloudConfig(this.cloudConfigFile);
    if (cfg.ok) this.tokens.add(cfg.token);
    return cfg;
  }

  async handleMessage(msg) {
    if (!msg || typeof msg !== "object" || Array.isArray(msg)) {
      this.emit(rpcError(null, -32600, "Invalid Request"));
      return;
    }
    const hasId = Object.hasOwn(msg, "id");
    const id = hasId ? msg.id : null;
    const method = typeof msg.method === "string" ? msg.method : "";
    if (!method) {
      if (hasId) this.emit(rpcError(id, -32600, "Invalid Request"));
      return;
    }
    if (!hasId || method.startsWith("notifications/")) return;
    if (method === "initialize") {
      const params = msg.params && typeof msg.params === "object" ? msg.params : {};
      const requested = String(params.protocolVersion || "");
      const version = SUPPORTED_VERSIONS.includes(requested) ? requested : LATEST_VERSION;
      this.emit(rpcResult(id, {
        protocolVersion: version,
        capabilities: { tools: {} },
        serverInfo: { name: SERVER_NAME, version: readPluginVersion() },
      }));
      return;
    }
    if (method === "ping") {
      this.emit(rpcResult(id, {}));
      return;
    }
    await this.forward(id, msg, method);
  }

  async forward(id, msg, method) {
    const cfg = this.loadConfig();
    if (!cfg.ok) {
      this.emit(rpcError(id, -32603, "cloud_not_configured", { reason: cfg.reason }));
      return;
    }
    const payload = { jsonrpc: "2.0", id, method, params: msg.params ?? {} };
    const res = await postJson(`${cfg.url}/mcp`, {
      token: cfg.token, payload, timeoutMs: this.timeoutMs,
    });
    if (res.status === 0) {
      this.emit(rpcError(id, -32000, "cloud_unreachable", { error: res.error || "network-error" }));
      return;
    }
    if (res.status !== 200) {
      const upstream = res.json && typeof res.json === "object"
        ? res.json : (res.text ? String(res.text).slice(0, 500) : null);
      this.emit(rpcError(id, -32000, `cloud_http_${res.status}`,
        { status: res.status, error: upstream }));
      return;
    }
    let parsed = null;
    if (String(res.contentType || "").toLowerCase().includes("text/event-stream")) {
      for (const block of parseSseText(res.text)) {
        let data;
        try { data = JSON.parse(block.data); } catch { continue; }
        const hit = pickResponse(data, id);
        if (hit) { parsed = hit; break; }
      }
    } else if (res.json !== null && res.json !== undefined) {
      parsed = pickResponse(res.json, id);
    } else if (res.text) {
      try { parsed = pickResponse(JSON.parse(res.text), id); } catch { parsed = null; }
    }
    if (!parsed || typeof parsed !== "object") {
      this.emit(rpcError(id, -32603, "invalid_upstream_response"));
      return;
    }
    if (Object.hasOwn(parsed, "error") && parsed.error !== undefined) {
      const err = parsed.error;
      const out = err && typeof err === "object" && !Array.isArray(err)
        ? { code: Object.hasOwn(err, "code") ? err.code : -32000,
            message: typeof err.message === "string" ? err.message : "error" }
        : { code: -32000, message: String(err) };
      if (err && typeof err === "object" && err.data !== undefined) out.data = err.data;
      this.emit({ jsonrpc: "2.0", id, error: out });
      return;
    }
    if (Object.hasOwn(parsed, "result")) {
      this.emit(rpcResult(id, parsed.result));
      return;
    }
    this.emit(rpcError(id, -32603, "invalid_upstream_response"));
  }

  handleLine(line) {
    const text = String(line || "").trim();
    if (!text) return Promise.resolve();
    let msg;
    try {
      msg = JSON.parse(text);
    } catch {
      this.emit(rpcError(null, -32700, "Parse error"));
      return Promise.resolve();
    }
    return this.handleMessage(msg);
  }
}

/** 把代理挂到 stdin/stdout（换行分隔 JSON；StringDecoder 处理 UTF-8 分片）。 */
export function attachStdioProxy(proxy, {
  input = process.stdin, output = process.stdout, onClose = null,
} = {}) {
  const send = (obj) => {
    try { output.write(`${JSON.stringify(obj)}\n`); } catch { /* EPIPE */ }
  };
  proxy.send = send;
  const decoder = new StringDecoder("utf8");
  let buffer = "";
  let settled = false;
  const drainLines = () => {
    for (;;) {
      const idx = buffer.indexOf("\n");
      if (idx < 0) break;
      const line = buffer.slice(0, idx).replace(/\r$/, "");
      buffer = buffer.slice(idx + 1);
      if (line.trim()) void proxy.handleLine(line);
    }
  };
  const onData = (chunk) => {
    buffer += typeof chunk === "string" ? chunk : decoder.write(chunk);
    if (Buffer.byteLength(buffer, "utf8") > MAX_LINE_BYTES) {
      buffer = "";
      send(rpcError(null, -32600, "message too large"));
      return;
    }
    drainLines();
  };
  return new Promise((resolve) => {
    const cleanup = () => {
      if (settled) return;
      settled = true;
      input.removeListener("data", onData);
      input.removeListener("end", onEnd);
      input.removeListener("close", cleanup);
      input.removeListener("error", cleanup);
      if (typeof onClose === "function") onClose();
      resolve();
    };
    const onEnd = () => {
      try { buffer += decoder.end(); } catch { /* ignore */ }
      drainLines();
      if (buffer.trim()) {
        const rest = buffer;
        buffer = "";
        void proxy.handleLine(rest);
      }
      cleanup();
    };
    input.on("data", onData);
    input.on("end", onEnd);
    input.on("close", cleanup);
    input.on("error", cleanup);
    if (typeof input.resume === "function") input.resume();
  });
}

export function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--cloud-config" && argv[i + 1]) {
      out.cloudConfigFile = argv[i + 1];
      i += 1;
    } else if (arg.startsWith("--cloud-config=")) {
      out.cloudConfigFile = arg.slice("--cloud-config=".length);
    } else if (arg === "--timeout-ms" && argv[i + 1]) {
      const value = Number(argv[i + 1]);
      if (Number.isFinite(value) && value > 0) out.timeoutMs = value;
      i += 1;
    }
  }
  return out;
}

function isMain() {
  try {
    if (!process.argv[1]) return false;
    const entry = fs.realpathSync(process.argv[1]);
    const self = fs.realpathSync(fileURLToPath(import.meta.url));
    return entry.toLowerCase() === self.toLowerCase();
  } catch {
    return false;
  }
}

if (isMain()) {
  process.stdout.on("error", () => { /* EPIPE */ });
  const args = parseArgs(process.argv.slice(2));
  const proxy = new McpProxy({
    cloudConfigFile: resolveCloudConfigFile(args.cloudConfigFile),
    timeoutMs: args.timeoutMs || DEFAULT_TIMEOUT_MS,
  });
  void attachStdioProxy(proxy, { input: process.stdin, output: process.stdout });
}

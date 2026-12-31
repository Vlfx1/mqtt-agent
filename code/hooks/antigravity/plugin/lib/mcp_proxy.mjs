// mqtt-agent Antigravity 插件 —— 正面 Stdio MCP 代理（批47 T1 / 契约 A）。
// 实现 MCP JSON-RPC over stdio（initialize / notifications/initialized /
// tools/list / tools/call / ping），向 <url>/mcp 透传 Streamable HTTP
// （Bearer 鉴权、兼容 JSON 与 SSE 响应体、结构化错误、零明文 token 泄露）。

import fs from "node:fs";
import { StringDecoder } from "node:string_decoder";
import {
  CLOUD_DEFAULTS, PLUGIN_VERSION, parseSseText, redactAll, requestJson,
} from "./config.mjs";

const SUPPORTED_VERSIONS = ["2024-11-05", "2025-03-26", "2025-06-18"];
const LATEST_VERSION = "2025-06-18";
const MAX_LINE_BYTES = 8 * 1024 * 1024;
const LOCAL_WAKE_WARNING = "AGY 本地唤醒凭据未就绪（重启后需终端同步），请执行任意 agentc 命令或 agentc wake agy-sync 恢复自动唤醒。";

function rpcResult(id, result) {
  return { jsonrpc: "2.0", id, result };
}

function rpcError(id, code, message, data) {
  const err = { code, message };
  if (data !== undefined) err.data = data;
  return { jsonrpc: "2.0", id, error: err };
}

/** 递归脱敏：字符串值/键名、error.message/data、result 全部覆盖。 */
function redactDeep(value, tokens) {
  if (typeof value === "string") return redactAll(value, tokens);
  if (Array.isArray(value)) return value.map((item) => redactDeep(item, tokens));
  if (value && typeof value === "object") {
    const out = {};
    for (const [key, item] of Object.entries(value)) {
      out[redactAll(key, tokens)] = redactDeep(item, tokens);
    }
    return out;
  }
  return value;
}

/** 仅匹配 JSON-RPC 响应（非 notification/request；id 命中或裸 result/error）。 */
function isResponseLike(item, id) {
  if (!item || typeof item !== "object" || Array.isArray(item)) return false;
  if (Object.hasOwn(item, "method")) return false;
  if (!Object.hasOwn(item, "result") && !Object.hasOwn(item, "error")) return false;
  return Object.hasOwn(item, "id") ? item.id === id : true;
}

function pickResponse(payload, id) {
  const candidates = Array.isArray(payload) ? payload : [payload];
  return candidates.find((item) => isResponseLike(item, id)) || null;
}

export class McpProxy {
  constructor({ getConfig, options = {}, send = () => {}, bridgeFile = null } = {}) {
    this.getConfig = typeof getConfig === "function" ? getConfig : () => null;
    this.options = { ...CLOUD_DEFAULTS, ...options };
    this.send = send;
    this.inflight = 0;
    this.bridgeFile = typeof bridgeFile === "string" && bridgeFile ? bridgeFile : null;
    this.credsWarned = false;
  }

  /** 唯一出站口：无论本地/上游/错误对象均完整递归脱敏后写 stdout。 */
  emit(obj) {
    const config = this.getConfig();
    const tokens = config && typeof config.token === "string" ? [config.token] : [];
    const csrf = process.env.ANTIGRAVITY_CSRF_TOKEN;
    if (csrf) tokens.push(csrf);
    this.send(redactDeep(obj, tokens));
  }

  async localCredentialsReady() {
    if (!this.bridgeFile) return null;
    try {
      const info = JSON.parse(fs.readFileSync(this.bridgeFile, "utf8"));
      const port = Number(info && info.port);
      const token = info && typeof info.token === "string" ? info.token : "";
      if (!Number.isInteger(port) || port <= 0 || port > 65535 || !token) return null;
      const timeoutMs = Math.max(1, Math.min(150,
        Number(this.options.bridgeStatusTimeoutMs) || 150));
      const res = await requestJson(`http://127.0.0.1:${port}/cloud/status`, {
        method: "GET", headers: { Authorization: `Bearer ${token}` }, timeoutMs,
      });
      if (res.status !== 200 || !res.json || typeof res.json !== "object") return null;
      return res.json.credentialsReady === true;
    } catch {
      return null;
    }
  }

  async withLocalWarning(result) {
    if (!result || typeof result !== "object" || Array.isArray(result)) return result;
    const ready = await this.localCredentialsReady();
    if (ready === true) {
      this.credsWarned = false;
      return result;
    }
    if (ready !== false || this.credsWarned) return result;
    this.credsWarned = true;
    const out = { ...result };
    const sc = out.structuredContent && typeof out.structuredContent === "object"
      && !Array.isArray(out.structuredContent) ? { ...out.structuredContent } : {};
    sc._local_wake_warning = LOCAL_WAKE_WARNING;
    out.structuredContent = sc;
    if (Array.isArray(out.content) && out.content[0]
        && typeof out.content[0] === "object" && !Array.isArray(out.content[0])) {
      const first = { ...out.content[0] };
      first.text = typeof first.text === "string" && first.text
        ? `${first.text}\n${LOCAL_WAKE_WARNING}` : LOCAL_WAKE_WARNING;
      out.content = [first, ...out.content.slice(1)];
    } else {
      out.content = [{ type: "text", text: LOCAL_WAKE_WARNING }];
    }
    return out;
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
    if (!hasId || method.startsWith("notifications/")) {
      // notifications/initialized / cancelled 等：无响应；绝不发 stdout 垃圾。
      return;
    }
    if (method === "initialize") {
      const params = msg.params && typeof msg.params === "object" ? msg.params : {};
      const requested = String(params.protocolVersion || "");
      const version = SUPPORTED_VERSIONS.includes(requested) ? requested : LATEST_VERSION;
      this.emit(rpcResult(id, {
        protocolVersion: version,
        capabilities: { tools: {} },
        serverInfo: { name: "mqtt-agent-antigravity", version: PLUGIN_VERSION },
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
    const config = this.getConfig();
    if (!config || !config.url || !config.token) {
      this.emit(rpcError(id, -32603, "cloud_not_configured"));
      return;
    }
    const payload = { jsonrpc: "2.0", id, method, params: msg.params ?? {} };
    const timeoutMs = this.options.proxyTimeoutMs || CLOUD_DEFAULTS.proxyTimeoutMs;
    let res;
    try {
      res = await requestJson(`${config.url}/mcp`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${config.token}`,
          "Content-Type": "application/json; charset=utf-8",
          Accept: "application/json, text/event-stream",
        },
        body: payload,
        timeoutMs,
      });
    } catch (error) {
      this.emit(rpcError(id, -32000, "cloud_unreachable",
        { error: String(error && error.message ? error.message : "network-error") }));
      return;
    }
    if (res.status === 0) {
      this.emit(rpcError(id, -32000, "cloud_unreachable",
        { error: res.error || "network-error" }));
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
    if (String(res.contentType || "").includes("text/event-stream")) {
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
      let result = parsed.result;
      const tool = String(msg.params && msg.params.name || "")
        .split("__").pop().split(".").pop();
      if (tool === "bus_brief" || tool === "bus_doctor") {
        result = await this.withLocalWarning(result);
      }
      this.emit(rpcResult(id, result));
      return;
    }
    this.emit(rpcError(id, -32603, "invalid_upstream_response"));
  }

  /** 处理一行 stdin（JSON-RPC 消息）；返回 Promise（并发不阻塞后续行）。 */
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
    this.inflight += 1;
    return this.handleMessage(msg).finally(() => { this.inflight -= 1; });
  }
}

/** 把代理挂到 stdin/stdout（换行分隔 JSON）；返回关闭 Promise。 */
export function attachStdioProxy(proxy, { input, output, onClose } = {}) {
  const out = output || process.stdout;
  const send = (obj) => {
    try { out.write(`${JSON.stringify(obj)}\n`); } catch { /* EPIPE */ }
  };
  proxy.send = send;
  const source = input || process.stdin;
  const decoder = new StringDecoder("utf8");
  return new Promise((resolve) => {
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
    const cleanup = () => {
      if (settled) return;
      settled = true;
      source.removeListener("data", onData);
      source.removeListener("end", onEnd);
      source.removeListener("close", cleanup);
      source.removeListener("error", cleanup);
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
    source.on("data", onData);
    source.on("end", onEnd);
    source.on("close", cleanup);
    source.on("error", cleanup);
    if (typeof source.resume === "function") source.resume();
  });
}

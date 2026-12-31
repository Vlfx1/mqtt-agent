// mqtt-agent Gemini 桌面端伴生插件 —— 本地回环诊断桥（批57 T1 / 契约 B2）。
// 仅监听 127.0.0.1:<随机端口>；Bearer 严格 timingSafeEqual；拒绝任何 Origin；
// 仅两个端点：GET /cloud/status（只读）与 POST /cloud/config（热重载磁盘配置）。
// 严禁暴露任何「外部文本注入 Gemini」接口。纯 Node stdlib 零第三方依赖。
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { redactObject, writeJsonAtomic } from "./config.mjs";

export const BRIDGE_API_VERSION = 1;
export const BRIDGE_TOKEN_RE = /^[0-9a-f]{64}$/;
const MAX_BODY = 8 * 1024;
const ALLOWED_HOSTNAMES = new Set(["127.0.0.1", "localhost"]);
const HOST_RE = /^(127\.0\.0\.1|localhost):(\d{1,5})$/i;

/** 生成独立 64hex 本地桥密钥（与云端机器 Token 完全分离）。 */
export function bridgeToken() {
  return crypto.randomBytes(32).toString("hex");
}

function safeEqual(a, b) {
  const bufA = Buffer.from(String(a), "utf8");
  const bufB = Buffer.from(String(b), "utf8");
  if (bufA.length !== bufB.length) return false;
  try {
    return crypto.timingSafeEqual(bufA, bufB);
  } catch {
    return false;
  }
}

function sendJson(res, status, obj) {
  if (res.writableEnded) return;
  const text = JSON.stringify(obj);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "Content-Length": Buffer.byteLength(text),
    "X-Content-Type-Options": "nosniff",
  });
  res.end(text);
}

/** 读取桥文件（CLI status 用）；形状非法一律 null。 */
export function readBridgeFile(file) {
  let raw;
  try {
    raw = JSON.parse(fs.readFileSync(file, "utf8"));
  } catch {
    return null;
  }
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  if (raw.api_version !== BRIDGE_API_VERSION || raw.target !== "gemini") return null;
  if (!Number.isInteger(raw.port) || raw.port <= 0 || raw.port > 65535) return null;
  if (typeof raw.token !== "string" || !BRIDGE_TOKEN_RE.test(raw.token)) return null;
  if (!Number.isInteger(raw.pid) || raw.pid <= 0) return null;
  return {
    port: raw.port,
    token: raw.token,
    pid: raw.pid,
    started_at: typeof raw.started_at === "string" ? raw.started_at : "",
    api_version: BRIDGE_API_VERSION,
    target: "gemini",
  };
}

export class LocalBridge {
  constructor({
    file, token, getStatus, onConfigReload,
    log = () => {}, now = Date.now, host = "127.0.0.1",
  }) {
    this.file = file;
    this.token = String(token || "");
    if (!BRIDGE_TOKEN_RE.test(this.token)) {
      throw new Error("bridge token 须为 64 位十六进制");
    }
    this.getStatus = getStatus;
    this.onConfigReload = onConfigReload;
    this.log = log;
    this.now = now;
    this.host = host;
    this.server = null;
    this.port = 0;
  }

  async start() {
    if (this.server) return { ok: true, port: this.port };
    const server = http.createServer((req, res) => {
      this._handle(req, res).catch(() => {
        try { sendJson(res, 500, { ok: false, error: "internal" }); } catch { /* ignore */ }
      });
    });
    await new Promise((resolve, reject) => {
      const onError = (error) => {
        server.removeListener("listening", onListening);
        reject(error);
      };
      const onListening = () => {
        server.removeListener("error", onError);
        server.on("error", () => {});
        resolve();
      };
      server.once("error", onError);
      server.once("listening", onListening);
      server.listen(0, this.host);
    });
    this.server = server;
    this.port = server.address().port;
    writeJsonAtomic(this.file, {
      port: this.port,
      token: this.token,
      pid: process.pid,
      started_at: new Date(this.now()).toISOString(),
      api_version: BRIDGE_API_VERSION,
      target: "gemini",
    });
    return { ok: true, port: this.port };
  }

  async stop() {
    const server = this.server;
    this.server = null;
    if (server) {
      await new Promise((resolve) => {
        try { server.close(() => resolve()); } catch { resolve(); }
      });
    }
    try {
      const current = readBridgeFile(this.file);
      if (current && current.pid === process.pid) fs.unlinkSync(this.file);
    } catch { /* best-effort */ }
  }

  address() {
    return this.port ? `${this.host}:${this.port}` : "";
  }

  _hostOk(req) {
    const host = String(req.headers.host || "");
    const match = HOST_RE.exec(host);
    if (!match || !ALLOWED_HOSTNAMES.has(match[1].toLowerCase())) return false;
    return Number(match[2]) === this.port;
  }

  _authOk(req) {
    const raw = String(req.headers.authorization || "");
    const m = /^Bearer\s+(\S+)$/.exec(raw);
    if (!m) return false;
    return safeEqual(m[1], this.token);
  }

  async _handle(req, res) {
    if (!this._hostOk(req)) {
      sendJson(res, 400, { ok: false, error: "bad_host" });
      return;
    }
    if (req.headers.origin) {
      sendJson(res, 403, { ok: false, error: "origin_denied" });
      return;
    }
    if (!this._authOk(req)) {
      sendJson(res, 401, { ok: false, error: "unauthorized" });
      return;
    }
    const url = new URL(req.url || "/", `http://${this.host}:${this.port}`);
    const route = url.pathname;
    if (route === "/cloud/status") {
      if (req.method !== "GET") {
        res.setHeader("Allow", "GET");
        sendJson(res, 405, { ok: false, error: "method_not_allowed" });
        return;
      }
      let status;
      try {
        status = await this.getStatus();
      } catch {
        sendJson(res, 500, { ok: false, error: "status_failed" });
        return;
      }
      // 输出再过一层脱敏：状态里即便混入凭据也绝不外泄（桥密钥/64hex 一律遮蔽）。
      sendJson(res, 200, redactObject(status, [this.token]));
      return;
    }
    if (route === "/cloud/config") {
      if (req.method !== "POST") {
        res.setHeader("Allow", "POST");
        sendJson(res, 405, { ok: false, error: "method_not_allowed" });
        return;
      }
      const body = await this._readBody(req, res);
      if (body === null) return;
      try {
        const result = await this.onConfigReload(body);
        sendJson(res, 200, result && typeof result === "object"
          ? { ok: true, ...result } : { ok: true });
      } catch (error) {
        const code = (error && error.code) || "config_reload_failed";
        try { this.log(`桥热重载失败：${code}`); } catch { /* ignore */ }
        sendJson(res, 400, { ok: false, error: String(code) });
      }
      return;
    }
    sendJson(res, 404, { ok: false, error: "not_found" });
  }

  _readBody(req, res) {
    return new Promise((resolve) => {
      const chunks = [];
      let size = 0;
      let over = false;
      let done = false;
      const finish = (value) => {
        if (done) return;
        done = true;
        resolve(value);
      };
      req.on("data", (chunk) => {
        size += chunk.length;
        if (size > MAX_BODY) {
          // 413 后继续排空（不 destroy，避免客户端收到 RST 读不到响应体）。
          if (!over) {
            over = true;
            chunks.length = 0;
            sendJson(res, 413, { ok: false, error: "payload_too_large" });
          }
          return;
        }
        if (!over) chunks.push(chunk);
      });
      req.on("end", () => {
        if (over) {
          finish(null);
          return;
        }
        const text = Buffer.concat(chunks).toString("utf8").trim();
        if (!text) {
          finish({});
          return;
        }
        try {
          const parsed = JSON.parse(text);
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            sendJson(res, 400, { ok: false, error: "bad_json" });
            finish(null);
            return;
          }
          finish(parsed);
        } catch {
          sendJson(res, 400, { ok: false, error: "bad_json" });
          finish(null);
        }
      });
      req.on("error", () => finish(null));
    });
  }
}

export function bridgeFilePath(dataDir) {
  return path.join(dataDir, "gemini-wake-bridge.json");
}

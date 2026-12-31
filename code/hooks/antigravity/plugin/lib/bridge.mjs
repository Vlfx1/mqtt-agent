// mqtt-agent Antigravity 插件 —— 本地回环桥（批47 T1 / 契约 A）。
// 仅绑定 127.0.0.1:0；每次启动生成 256-bit 随机 Bearer token；带非空且非
// "null" 的 Origin 一律 403（零 CORS 头）；请求体 >2MB 返回 413；桥描述文件
// 原子写 0600（{port,token,pid,started_at,api_version,target}）；全响应脱敏。

import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { ConfigError, PLUGIN_VERSION, TARGET, redactAll, writeJsonAtomic } from "./config.mjs";

export const API_VERSION = 1;
const MAX_BODY_BYTES = 2 * 1024 * 1024;

function authorized(req, token) {
  const header = req.headers.authorization;
  if (typeof header !== "string") return false;
  const got = Buffer.from(header, "utf8");
  const want = Buffer.from(`Bearer ${token}`, "utf8");
  if (got.length !== want.length) return false;
  return crypto.timingSafeEqual(got, want);
}

function originRejected(req) {
  const origin = req.headers.origin;
  return typeof origin === "string" && origin.length > 0 && origin !== "null";
}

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
        chunks.length = 0;
        resolve({ tooLarge: true, body: "" });
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (!tooLarge) resolve({ tooLarge: false, body: Buffer.concat(chunks).toString("utf8") });
    });
    req.on("error", (error) => { if (!tooLarge) reject(error); });
  });
}

function parseJsonObject(text) {
  try {
    const value = JSON.parse(text);
    return value && typeof value === "object" && !Array.isArray(value) ? value : null;
  } catch {
    return null;
  }
}

function statusForCode(code) {
  if (["bad-url", "bad-token", "bad-machine", "token-required", "invalid-input",
    "invalid-seat", "invalid-session", "auto_force_forbidden"].includes(code)) return 400;
  if (code === "seat_not_found") return 404;
  if (code === "cloud_not_configured") return 409;
  return 500;
}

export function createBridge({ client, bridgeFile, log = () => {} }) {
  const token = crypto.randomBytes(32).toString("hex");
  let closed = false;
  const redact = (text) => redactAll(text,
    [token, ...(client && typeof client.redactTokens === "function"
      ? client.redactTokens() : [])]);
  const sendJson = (res, status, body) => {
    const text = redact(JSON.stringify(body));
    res.writeHead(status, {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      "Content-Length": Buffer.byteLength(text, "utf8"),
    });
    res.end(text);
  };
  const sendError = (res, error) => {
    const code = error && typeof error.code === "string" ? error.code : "internal";
    const message = error && error.message ? String(error.message) : "error";
    sendJson(res, statusForCode(code), { ok: false, code, message });
  };
  async function readJsonBody(req, res) {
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
  async function handleRequest(req, res) {
    try {
      if (originRejected(req)) {
        sendJson(res, 403, { ok: false, code: "forbidden", message: "cross-origin request rejected" });
        return;
      }
      if (!authorized(req, token)) {
        sendJson(res, 401, { ok: false, code: "unauthorized", message: "invalid or missing bearer token" });
        return;
      }
      const url = new URL(req.url || "/", "http://127.0.0.1");
      const route = `${req.method} ${url.pathname}`;
      if (route === "GET /health") {
        sendJson(res, 200, { ok: true, pid: process.pid, api_version: API_VERSION,
          target: TARGET, version: PLUGIN_VERSION });
        return;
      }
      if (route === "GET /cloud/status") {
        sendJson(res, 200, client.status());
        return;
      }
      if (route === "POST /cloud/config") {
        const body = await readJsonBody(req, res);
        if (!body) return;
        sendJson(res, 200, await client.configure(body));
        return;
      }
      if (route === "POST /cloud/bind") {
        const body = await readJsonBody(req, res);
        if (!body) return;
        const out = body.auto === true
          ? client.autoBind(body)
          : await client.bindManual(body);
        sendJson(res, out.status || 500, out.json || { ok: false, error: "internal" });
        return;
      }
      if (route === "POST /cloud/unbind") {
        const body = await readJsonBody(req, res);
        if (!body) return;
        sendJson(res, 200, await client.unbind(body));
        return;
      }
      if (route === "POST /cloud/credentials") {
        const body = await readJsonBody(req, res);
        if (!body) return;
        sendJson(res, 200, client.setCredentials(body));
        return;
      }
      if (route === "POST /cloud/activity") {
        const body = await readJsonBody(req, res);
        if (!body) return;
        sendJson(res, 200, client.setActivity(body));
        return;
      }
      sendJson(res, 404, { ok: false, code: "not-found", message: "unknown route" });
    } catch (error) {
      if (error instanceof ConfigError || (error && typeof error.code === "string")) {
        sendError(res, error);
      } else {
        log(`bridge_error:${error && error.name ? error.name : "error"}`);
        sendJson(res, 500, { ok: false, code: "internal", message: "internal error" });
      }
    }
  }
  const server = http.createServer((req, res) => { void handleRequest(req, res); });
  server.requestTimeout = 10000;
  server.headersTimeout = 10000;
  return new Promise((resolve, reject) => {
    const onError = (error) => reject(error);
    server.once("error", onError);
    server.listen(0, "127.0.0.1", () => {
      server.removeListener("error", onError);
      const address = server.address();
      try {
        writeJsonAtomic(bridgeFile, {
          port: address.port,
          token,
          pid: process.pid,
          started_at: new Date().toISOString(),
          api_version: API_VERSION,
          target: TARGET,
        });
      } catch (error) {
        try { server.close(); } catch { /* ignore */ }
        reject(error);
        return;
      }
      const close = () => new Promise((done) => {
        if (closed) { done(); return; }
        closed = true;
        try {
          if (typeof server.closeAllConnections === "function") server.closeAllConnections();
          server.close(() => done());
        } catch {
          done();
        }
        try {
          const info = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
          if (info && info.pid === process.pid) fs.unlinkSync(bridgeFile);
        } catch {
          /* ENOENT / 坏 JSON / 他人 PID：都不动 */
        }
      });
      resolve({ port: address.port, token, bridgeFile: path.resolve(bridgeFile), server, close });
    });
  });
}

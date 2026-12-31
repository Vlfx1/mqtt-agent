// Antigravity 插件测试共享非 test 夹具（批69 T2）：单调时钟 waitFor、withEnv 恢复、
// 临时目录登记、HTTP 辅助、hook 子进程、agentapi stub 与云 SSE mock。
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";

export const TMP_DIRS = [];
export function tmpDir(prefix = "agy-test-") {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TMP_DIRS.push(dir);
  return dir;
}
export function cleanupTmpDirs() {
  for (const dir of TMP_DIRS) {
    try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
}

export const wait = (ms) => new Promise((r) => setTimeout(r, ms));
export async function waitFor(fn, timeoutMs = 4000, step = 10, label = "") {
  const started = performance.now();
  let lastError = null;
  for (;;) {
    try {
      const v = await fn();
      if (v) return v;
      lastError = null;
    } catch (error) {
      lastError = error;
    }
    const elapsed = performance.now() - started;
    if (elapsed >= timeoutMs) {
      const who = label || String(fn).replace(/\s+/g, " ").slice(0, 140);
      throw new Error(`waitFor timeout after ${elapsed.toFixed(0)}ms (limit ${timeoutMs}ms): ${who}`
        + (lastError ? `; last error: ${lastError.message}` : ""));
    }
    await wait(step);
  }
}

/** 保存/覆盖/还原 process.env；值传 undefined 表示删除并在退出时按原状还原。 */
export function withEnv(overrides, fn) {
  const keys = Object.keys(overrides);
  const saved = new Map();
  for (const key of keys) {
    saved.set(key, Object.prototype.hasOwnProperty.call(process.env, key)
      ? process.env[key] : undefined);
    const value = overrides[key];
    if (value === undefined) delete process.env[key];
    else process.env[key] = String(value);
  }
  const restore = () => {
    for (const key of keys) {
      const prev = saved.get(key);
      if (prev === undefined) delete process.env[key];
      else process.env[key] = prev;
    }
  };
  let result;
  try {
    result = fn();
  } catch (error) {
    restore();
    throw error;
  }
  if (result && typeof result.then === "function") {
    return result.finally(restore);
  }
  restore();
  return result;
}

export function request(port, method, pathname, { headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const payload = body === undefined ? null
      : (Buffer.isBuffer(body) ? body : Buffer.from(body, "utf8"));
    const hdrs = { ...headers };
    if (payload) hdrs["Content-Length"] = String(payload.length);
    const req = http.request({ host: "127.0.0.1", port, path: pathname, method, headers: hdrs }, (res) => {
      const chunks = [];
      res.on("data", (c) => chunks.push(c));
      res.on("end", () => {
        const text = Buffer.concat(chunks).toString("utf8");
        let json = null;
        try { json = text ? JSON.parse(text) : null; } catch { /* ignore */ }
        resolve({ status: res.statusCode, headers: res.headers, text, json });
      });
    });
    req.on("error", reject);
    if (payload) req.write(payload);
    req.end();
  });
}

export function startServer(handler) {
  const server = http.createServer(handler);
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      resolve({
        port: server.address().port,
        close: () => new Promise((r) => {
          try { server.closeAllConnections(); } catch { /* ignore */ }
          server.close(() => r());
        }),
      });
    });
  });
}

export function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}

export function fakeAgentapi(overrides = {}) {
  return {
    buildSpawnEnv: (credentials, baseEnv = {}) => ({ ...baseEnv }),
    resolveBaseArgv: () => ["agentapi"],
    sendMessage: async () => ({ ok: true, mode: "direct" }),
    getConversationMetadata: async () => ({ state: "ok", detail: "" }),
    ...overrides,
  };
}

/** 运行 antigravity hook-handler 子进程；env 中 undefined 值删除，clearEnv 未显式覆盖时删除。 */
export function spawnHook({
  pluginDir, mode, payload, env = {}, clearEnv = [], nodeArgs = [],
}) {
  return new Promise((resolve, reject) => {
    const childEnv = { ...process.env };
    for (const key of clearEnv) if (!(key in env)) delete childEnv[key];
    for (const [key, value] of Object.entries(env)) {
      if (value === undefined) delete childEnv[key];
      else childEnv[key] = String(value);
    }
    const script = path.join(pluginDir, "hooks", "hook-handler.mjs");
    const child = spawn(process.execPath, [...nodeArgs, script, mode], {
      cwd: pluginDir, env: childEnv, stdio: ["pipe", "pipe", "pipe"],
    });
    let out = "";
    let err = "";
    child.stdout.on("data", (c) => { out += c.toString("utf8"); });
    child.stderr.on("data", (c) => { err += c.toString("utf8"); });
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, out, err }));
    child.stdin.end(typeof payload === "string" ? payload : JSON.stringify(payload));
  });
}

export function writeAgentapiStub(stubDir) {
  const stub = [
    'const fs = require("fs");',
    'const args = process.argv.slice(2);',
    'const rec = { args, hasLs: !!process.env.ANTIGRAVITY_LS_ADDRESS,',
    '  hasCsrf: !!process.env.ANTIGRAVITY_CSRF_TOKEN, hasExe: !!process.env.ANTIGRAVITY_AGENTAPI_EXE };',
    'fs.appendFileSync(process.env.STUB_LOG, JSON.stringify(rec) + "\\n");',
    'const mode = process.env.STUB_MODE || "ok";',
    'if (args[0] === "get-conversation-metadata") {',
    '  if (mode === "notfound") { process.stdout.write("NotFound"); process.exit(1); }',
    '  if (mode === "bad") { process.stderr.write("connect failed"); process.exit(2); }',
    '  process.stdout.write("{}"); process.exit(0);',
    '}',
    'if (mode === "fail") { process.stderr.write("boom " + process.env.ANTIGRAVITY_CSRF_TOKEN); process.exit(3); }',
    'process.exit(0);',
  ].join("\n");
  const file = path.join(stubDir, "agentapi");
  fs.writeFileSync(file, stub, "utf8");
  return file;
}

/** 启动 antigravity cloud_sse 单测用的全真 mock 云端（lease/stream/backlog/ack/offline）。 */
export async function startCloudSseMock({ token, state }) {
  return startServer(async (req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    const json = (code, obj) => {
      res.writeHead(code, { "Content-Type": "application/json" });
      res.end(JSON.stringify(obj));
    };
    if (req.headers.authorization !== `Bearer ${token}`) {
      json(401, { ok: false, error: "unauthorized" }); return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
      const body = JSON.parse(await readBody(req) || "{}");
      state.leaseCalls.push(body);
      if (state.conflictSeat && body.seats.includes(state.conflictSeat) && body.force !== true) {
        json(409, { ok: false, error: "lease_conflict", seat: state.conflictSeat });
        return;
      }
      if (state.malformedLease) {
        json(200, { ok: true, v: 1, seats: [] });
        return;
      }
      const leaseId = body.lease_id || crypto.randomBytes(16).toString("hex");
      json(200, { ok: true, v: 1, lease_id: leaseId, holder: `cloud-${leaseId.slice(0, 8)}`,
        machine: body.machine || "m", ttl_s: 5, heartbeat_s: 30, epoch: "e1",
        last_event_id: "e1-0", seats: body.seats.map((k) => {
          const at = k.indexOf("@"); return { id: k.slice(0, at), ns: k.slice(at + 1), state: "active" };
        }), warnings: [], caps: body.caps || [] });
      return;
    }
    if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      res.write(`event: ready\ndata: ${JSON.stringify({ v: 1, epoch: "e1", resync_required: false })}\n\n`);
      state.streams.push(res);
      req.on("close", () => {});
      return;
    }
    if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
      state.backlogCalls.push(Object.fromEntries(u.searchParams.entries()));
      json(200, { ok: true, v: 1, epoch: "e1", last_event_id: "e1-0", items: [] });
      return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
      const body = JSON.parse(await readBody(req) || "{}");
      state.acks.push(body);
      json(200, { ok: true, v: 1, acked: true });
      return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
      json(200, { ok: true, v: 1, released: [] }); return;
    }
    json(404, { ok: false, error: "not_found" });
  });
}

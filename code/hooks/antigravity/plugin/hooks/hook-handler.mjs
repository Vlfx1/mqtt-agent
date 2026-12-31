#!/usr/bin/env node
// mqtt-agent Antigravity 插件 —— 生命周期 hook 处理器（批47 T1 / 契约 B）。
// 用法：node ./hooks/hook-handler.mjs <session-start|post-tool|pre-invocation|stop>
// 严格输出 `{}` 且恒 exit 0；HTTP ≤150ms fail-open；绝不打印任何日志/凭据。

import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { BRIDGE_FILE, resolveStateDir } from "../lib/config.mjs";

const WHITELIST = new Set([
  "bus_brief", "bus_send", "bus_query", "bus_doctor",
]);
const HTTP_TIMEOUT_MS = 150;
const CREDS_THROTTLE_MS = 60000;

function finish() {
  try {
    process.stdout.write("{}", () => process.exit(0));
  } catch {
    process.exit(0);
  }
}

function readStdin(timeoutMs = 400) {
  return new Promise((resolve) => {
    let buffer = "";
    let settled = false;
    const done = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(buffer);
    };
    const timer = setTimeout(done, timeoutMs);
    try {
      process.stdin.setEncoding("utf8");
      process.stdin.on("data", (chunk) => {
        if (buffer.length < 2 * 1024 * 1024) buffer += chunk;
      });
      process.stdin.on("end", done);
      process.stdin.on("error", done);
      process.stdin.on("close", done);
      if (typeof process.stdin.resume === "function") process.stdin.resume();
    } catch {
      done();
    }
  });
}

function loadBridge() {
  const file = process.env.ANTIGRAVITY_WAKE_BRIDGE_FILE
    || path.join(resolveStateDir(), BRIDGE_FILE);
  try {
    const obj = JSON.parse(fs.readFileSync(file, "utf8"));
    if (!obj || typeof obj !== "object") return null;
    const port = Number(obj.port);
    if (!Number.isInteger(port) || port <= 0 || port > 65535) return null;
    if (typeof obj.token !== "string" || !obj.token) return null;
    const pid = Number(obj.pid);
    return { port, token: obj.token, pid: Number.isInteger(pid) && pid > 0 ? pid : 0 };
  } catch {
    return null;
  }
}

function postBridge(bridge, pathname, body, timeoutMs = HTTP_TIMEOUT_MS) {
  return new Promise((resolve) => {
    let settled = false;
    const done = (ok) => {
      if (settled) return;
      settled = true;
      resolve(ok);
    };
    let payload;
    try {
      payload = Buffer.from(JSON.stringify(body), "utf8");
    } catch {
      done(false);
      return;
    }
    let req;
    try {
      req = http.request({
        host: "127.0.0.1", port: bridge.port, path: pathname, method: "POST",
        headers: {
          Authorization: `Bearer ${bridge.token}`,
          "Content-Type": "application/json; charset=utf-8",
          "Content-Length": String(payload.length),
          Connection: "close",
        },
        agent: false,
      }, (res) => {
        res.resume();
        res.on("end", () => done(res.statusCode >= 200 && res.statusCode < 300));
        res.on("error", () => done(false));
      });
    } catch {
      done(false);
      return;
    }
    req.setTimeout(timeoutMs, () => {
      try { req.destroy(); } catch { /* ignore */ }
      done(false);
    });
    req.on("error", () => done(false));
    try { req.end(payload); } catch { done(false); }
  });
}

function parsePayload(raw) {
  try {
    const obj = JSON.parse(raw || "{}");
    return obj && typeof obj === "object" && !Array.isArray(obj) ? obj : {};
  } catch {
    return {};
  }
}

function conversationOf(payload) {
  const conv = payload.conversationId !== undefined
    ? payload.conversationId : payload.conversation_id;
  return typeof conv === "string" && conv.trim() && !/[\u0000-\u001f\u007f]/.test(conv)
    ? conv.trim() : "";
}

function extractToolCall(payload) {
  const tc = payload.toolCall && typeof payload.toolCall === "object"
    ? payload.toolCall : (payload.tool_call && typeof payload.tool_call === "object"
      ? payload.tool_call : {});
  let name = String(tc.name || payload.tool_name || "");
  let args = tc.args !== undefined ? tc.args
    : (tc.arguments !== undefined ? tc.arguments : {});
  if (!args || typeof args !== "object" || Array.isArray(args)) args = {};
  const wrapped = /^call_mcp_tool$/i.test(name) || args.ToolName || args.toolName || args.tool_name;
  if (wrapped) {
    const inner = args.ToolName || args.toolName || args.tool_name || "";
    if (inner) {
      name = String(inner);
      const innerArgs = args.Arguments !== undefined ? args.Arguments
        : (args.arguments !== undefined ? args.arguments : args.args);
      args = innerArgs && typeof innerArgs === "object" && !Array.isArray(innerArgs)
        ? innerArgs : {};
    }
  }
  const base = name.split("__").pop().split(".").pop();
  const agent = args.agent !== undefined ? args.agent : args.Agent;
  return {
    tool: base,
    agent: typeof agent === "string" ? agent.trim() : "",
  };
}

function credentialsFromEnv() {
  const ls = String(process.env.ANTIGRAVITY_LS_ADDRESS || "").trim();
  const csrf = String(process.env.ANTIGRAVITY_CSRF_TOKEN || "").trim();
  const exe = String(process.env.ANTIGRAVITY_AGENTAPI_EXE || "").trim();
  if (!ls || !csrf) return null;
  return { lsAddress: ls, csrfToken: csrf, agentapiExe: exe, source: "hook" };
}

function writeStampAtomic(file, value) {
  const tmp = `${file}.${process.pid}.${Date.now()}.${Math.floor(Math.random() * 1e9)}.tmp`;
  try {
    fs.writeFileSync(tmp, `${JSON.stringify(value)}\n`, { encoding: "utf8", mode: 0o600 });
    try { fs.chmodSync(tmp, 0o600); } catch { /* ignore */ }
    fs.renameSync(tmp, file);
    try { fs.chmodSync(file, 0o600); } catch { /* ignore */ }
  } catch (error) {
    try { fs.unlinkSync(tmp); } catch { /* ignore */ }
    throw error;
  }
}

function credentialFingerprint(creds) {
  return crypto.createHash("sha256")
    .update(`${creds.lsAddress}\0${creds.csrfToken}\0${creds.agentapiExe}`)
    .digest("hex");
}

function credentialsDue(bridge, fp) {
  try {
    const stateDir = resolveStateDir();
    const stamp = path.join(stateDir, ".antigravity-hook-credentials.stamp");
    let stampPid = 0;
    let stampFp = "";
    let mtimeMs = 0;
    try {
      const raw = fs.readFileSync(stamp, "utf8");
      mtimeMs = fs.statSync(stamp).mtimeMs;
      try {
        const parsed = JSON.parse(raw);
        stampPid = Number(parsed && parsed.pid) || 0;
        stampFp = typeof (parsed && parsed.fp) === "string" ? parsed.fp : "";
      } catch {
        stampPid = 0;
        stampFp = "";
      }
    } catch {
      mtimeMs = 0;
    }
    const samePid = bridge.pid > 0 ? stampPid === bridge.pid : true;
    if (samePid && stampFp === fp && mtimeMs && Date.now() - mtimeMs < CREDS_THROTTLE_MS) {
      return false;
    }
    return true;
  } catch {
    return true;
  }
}

function writeCredentialStamp(bridge, fp) {
  try {
    const stateDir = resolveStateDir();
    const stamp = path.join(stateDir, ".antigravity-hook-credentials.stamp");
    fs.mkdirSync(stateDir, { recursive: true });
    writeStampAtomic(stamp, { pid: bridge.pid, fp, at: Date.now() });
  } catch {
    /* stamp 失败不阻断凭据同步 */
  }
}

function credentialJob(bridge) {
  const creds = credentialsFromEnv();
  if (!creds) return null;
  const fp = credentialFingerprint(creds);
  if (!credentialsDue(bridge, fp)) return null;
  return postBridge(bridge, "/cloud/credentials", creds).then((ok) => {
    if (ok) writeCredentialStamp(bridge, fp);
    return ok;
  });
}

async function handle(mode, payload) {
  const bridge = loadBridge();
  if (!bridge) return;
  const conv = conversationOf(payload);
  const jobs = [];
  const cred = credentialJob(bridge);
  if (cred) jobs.push(cred);
  if (mode === "session-start") {
    await Promise.allSettled(jobs);
    return;
  }
  if (mode === "post-tool") {
    if (conv) {
      const { tool, agent } = extractToolCall(payload);
      if (WHITELIST.has(tool) && agent) {
        jobs.push(postBridge(bridge, "/cloud/bind", {
          auto: true, agent, conversationId: conv, tool,
        }));
      }
    }
    await Promise.allSettled(jobs);
    return;
  }
  if (mode === "pre-invocation") {
    if (conv) jobs.push(postBridge(bridge, "/cloud/activity", { conversationId: conv, state: "running" }));
    await Promise.allSettled(jobs);
    return;
  }
  if (mode === "stop") {
    if (conv) jobs.push(postBridge(bridge, "/cloud/activity", { conversationId: conv, state: "idle" }));
    await Promise.allSettled(jobs);
  }
}

const guard = setTimeout(finish, 1500);
void (async () => {
  try {
    const mode = process.argv[2] || "";
    const raw = await readStdin();
    const payload = parsePayload(raw);
    if (mode === "session-start" || mode === "post-tool"
        || mode === "pre-invocation" || mode === "stop") {
      await handle(mode, payload);
    }
  } catch {
    /* fail-open：绝不阻塞工具返回 */
  } finally {
    clearTimeout(guard);
    finish();
  }
})();

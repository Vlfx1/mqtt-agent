// zcode-mqtt-wake 插件单测（批25 T3 / V-4-1）。
// 零第三方依赖：node:test + 全局 fetch（Node >= 22）。
// 覆盖：127.0.0.1 随机端口、256-bit token、401/403(Origin)/413/400、
// /health 与 /cloud/* 管理端点契约、旧 /session /send /create 路由物理删除 404、同 PID 清理。

import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { activate, deactivate } from "../index.js";

const work = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-wake-test-"));
const bridgeFile = path.join(work, "bridge.json");

function extError(code, message) {
  const error = new Error(message || code);
  error.code = code;
  return error;
}

function sessionRef(sessionId) {
  return { kind: "app", workspacePath: work, sessionId };
}

const state = {
  readError: null,
  readErrorByView: null,
  readCalls: [],
  summaryStatus: "idle",
  sendError: null,
  createError: null,
  lastSend: null,
  sendResult: {
    requestId: "send-r1",
    session: sessionRef("sess_a"),
    operation: { session: sessionRef("sess_a"), sessionId: "sess_a", commandId: "cmd-1" },
    admission: "accepted",
    delivery: "start_now",
  },
  createResult: {
    requestId: "create-r1",
    creation: "created",
    firstInput: "accepted",
    delivery: "start_now",
    session: sessionRef("sess_new"),
    operation: { session: sessionRef("sess_new"), sessionId: "sess_new", commandId: "cmd-2" },
  },
};

const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.2.0", path: work, dataPath: work },
  sessions: {
    async readSession(input) {
      state.readCalls.push({ ...input });
      const byView = state.readErrorByView && state.readErrorByView[input.view];
      if (byView) throw byView;
      if (state.readError) throw state.readError;
      if (input.view === "messages") {
        return { view: "messages", session: sessionRef(input.sessionId), messages: [] };
      }
      return {
        view: "summary",
        summary: {
          session: sessionRef(input.sessionId),
          title: "SECRET-TITLE",
          status: state.summaryStatus,
          executionId: "exec-secret-id",
          availableActions: ["SECRET-ACTION"],
          body: "SECRET-BODY-TEXT",
        },
      };
    },
    async sendToSession(input) {
      state.lastSend = input;
      if (state.sendError) throw state.sendError;
      return state.sendResult;
    },
    async createSession(input) {
      if (state.createError) throw state.createError;
      return state.createResult;
    },
  },
};

await activate(ctx, { bridgeFile });
const info = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
const base = `http://127.0.0.1:${info.port}`;
const bearer = { Authorization: `Bearer ${info.token}` };

async function request(pathname, options = {}) {
  const response = await fetch(base + pathname, options);
  const text = await response.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* 非 JSON 响应 */ }
  return { status: response.status, json, text };
}

test("bridge file: loopback random port + 256-bit token + pid/api_version", () => {
  assert.match(info.token, /^[0-9a-f]{64}$/, "token 应为 64 位小写 hex（256-bit）");
  assert.ok(Number.isInteger(info.port) && info.port > 0, "port 应为随机正整数");
  assert.equal(info.pid, process.pid);
  assert.equal(info.api_version, "1");
  assert.equal(typeof info.started_at, "string");
  assert.ok(fs.existsSync(bridgeFile));
});

test("/health: missing or wrong token -> 401", async () => {
  const none = await request("/health");
  assert.equal(none.status, 401);
  assert.equal(none.json && none.json.code, "unauthorized");
  const wrong = await request("/health", { headers: { Authorization: "Bearer " + "0".repeat(64) } });
  assert.equal(wrong.status, 401);
});

test("/health: valid token -> 200 with pid/api_version", async () => {
  const ok = await request("/health", { headers: bearer });
  assert.equal(ok.status, 200);
  assert.deepEqual(
    { ok: ok.json.ok, pid: ok.json.pid, api_version: ok.json.api_version },
    { ok: true, pid: process.pid, api_version: "1" },
  );
});

test("cross-origin Origin -> 403 even with valid token", async () => {
  const bad = await request("/health", {
    headers: { ...bearer, Origin: "http://evil.example" },
  });
  assert.equal(bad.status, 403);
  assert.equal(bad.json && bad.json.code, "forbidden");
});

test("Origin: null -> allowed (non-network origin)", async () => {
  // 批27 T1（L-45 #10）：浏览器文件上下文会发 Origin: null；它不是跨源网络
  // 来源，插件应放行（仍走 Bearer 鉴权）。
  const ok = await request("/health", { headers: { ...bearer, Origin: "null" } });
  assert.equal(ok.status, 200);
  assert.equal(ok.json && ok.json.ok, true);
});

test("V-1-2 旧写路由 /session /send /create 物理删除 -> 404（非 409）", async () => {
  const probes = [
    ["GET", "/session/sess_a", undefined],
    ["POST", "/send", { sessionId: "sess_a", prompt: "hi" }],
    ["POST", "/create", { prompt: "hi" }],
    ["GET", "/status", undefined],
    ["POST", "/wake", { request_id: "x" }],
  ];
  for (const [method, pathname, payload] of probes) {
    const res = await request(pathname, {
      method,
      headers: { ...bearer, "Content-Type": "application/json" },
      body: payload === undefined ? undefined : JSON.stringify(payload),
    });
    assert.equal(res.status, 404, `${method} ${pathname} 必须 404`);
    assert.notEqual(res.json && res.json.code, "cloud_mode_active", "旧 409 占位不得残留");
  }
});

test("管理端点保留：GET /cloud/status 200，未配置 bind 409 cloud_not_configured", async () => {
  const st = await request("/cloud/status", { headers: bearer });
  assert.equal(st.status, 200);
  assert.equal(st.json.ok, true);
  assert.ok(!st.text.includes(info.token), "状态响应不得回显 bridge token");
  const bind = await request("/cloud/bind", {
    method: "POST",
    headers: { ...bearer, "Content-Type": "application/json" },
    body: JSON.stringify({ seat: "s@n", sessionId: "sess_a" }),
  });
  assert.equal(bind.status, 409);
  assert.equal(bind.json.code, "cloud_not_configured");
});

test("POST /cloud/config: 坏 JSON -> 400 invalid-input；>2MB -> 413 too-large", async () => {
  const bad = await request("/cloud/config", {
    method: "POST",
    headers: { ...bearer, "Content-Type": "application/json" },
    body: "{not-json",
  });
  assert.equal(bad.status, 400);
  assert.equal(bad.json.code, "invalid-input");
  const huge = JSON.stringify({ url: "http://127.0.0.1:9", token: "x".repeat(2 * 1024 * 1024 + 10) });
  const tooBig = await request("/cloud/config", {
    method: "POST",
    headers: { ...bearer, "Content-Type": "application/json" },
    body: huge,
  });
  assert.equal(tooBig.status, 413);
  assert.equal(tooBig.json.code, "too-large");
});

test("POST /cloud/config: 非回环 http url 校验/坏 token 均拒绝且不泄漏 token", async () => {
  const badUrl = await request("/cloud/config", {
    method: "POST",
    headers: { ...bearer, "Content-Type": "application/json" },
    body: JSON.stringify({ url: "ftp://example", token: "a".repeat(64) }),
  });
  assert.equal(badUrl.status, 400);
  assert.equal(badUrl.json.ok, false);
  const badToken = await request("/cloud/config", {
    method: "POST",
    headers: { ...bearer, "Content-Type": "application/json" },
    body: JSON.stringify({ url: "http://127.0.0.1:9", token: "zz" }),
  });
  assert.equal(badToken.status, 400);
  assert.ok(!badToken.text.includes("zz"), "错误响应不得回显输入 token");
  assert.ok(!badToken.text.includes(info.token));
});

test("unknown route -> 404", async () => {
  const miss = await request("/nope", { headers: bearer });
  assert.equal(miss.status, 404);
});

test("deactivate: leaves a bridge file owned by another PID", async () => {
  // 批27 T1（L-45 #10）：他 PID 写的桥文件不删；deactivate 后重新 activate
  // 供下一条同 PID 清理断言使用。
  fs.writeFileSync(bridgeFile, JSON.stringify({ ...info, pid: process.pid + 100000 }));
  await deactivate();
  assert.equal(fs.existsSync(bridgeFile), true, "他 PID 桥文件不得被删除");
  fs.unlinkSync(bridgeFile);
  await activate(ctx, { bridgeFile });
  const again = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
  assert.equal(again.pid, process.pid);
});

test("deactivate: closes server and removes only same-PID bridge file", async () => {
  await deactivate();
  assert.equal(fs.existsSync(bridgeFile), false, "deactivate 应删除本进程写的桥文件");
  await deactivate(); // 幂等
});

test("activate: bridge write failure resets server (not half-active)", async () => {
  // 批27 T1（L-45 #7）：父路径是普通文件 ⇒ writeJsonAtomic 的 mkdirSync 抛错；
  // activate 必须先关服/复位 server，再抛错——否则后续 activate 永远
  // "already active" 且端口泄漏。
  const blocker = path.join(work, "blocker.txt");
  fs.writeFileSync(blocker, "x");
  await assert.rejects(activate(ctx, { bridgeFile: path.join(blocker, "bridge.json") }));
  await activate(ctx, { bridgeFile });
  const info2 = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
  assert.equal(info2.pid, process.pid);
  await deactivate();
  assert.equal(fs.existsSync(bridgeFile), false);
});

test.after(() => {
  try { fs.rmSync(work, { recursive: true, force: true }); } catch { /* best-effort */ }
});

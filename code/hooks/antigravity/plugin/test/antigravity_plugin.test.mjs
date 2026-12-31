// mqtt-agent Antigravity 单插件 Node 单测（批47 T1）。
// 覆盖：配置/席位/agentapi（argv 预算+超长安全指针+stub 投递）/MCP 代理（JSON+SSE）/
// 回环桥（鉴权/Origin/413/脱敏）/云端客户端（自动切绑/忙闲表/凭据/投递 ack）/hook。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { PassThrough } from "node:stream";
import { fileURLToPath } from "node:url";

import * as C from "../lib/config.mjs";
import * as S from "../lib/seats.mjs";
import * as A from "../lib/agentapi.mjs";
import { McpProxy, attachStdioProxy } from "../lib/mcp_proxy.mjs";
import { createBridge } from "../lib/bridge.mjs";
import { CloudClient } from "../lib/cloud_sse.mjs";
import {
  cleanupTmpDirs, fakeAgentapi, readBody, request, spawnHook, startCloudSseMock,
  startServer, tmpDir, waitFor, withEnv, writeAgentapiStub,
} from "./agy_test_helpers.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const PLUGIN_DIR = path.resolve(HERE, "..");
const TOKEN = "b".repeat(64);

after(cleanupTmpDirs);

test("readPluginVersion: missing/corrupt/invalid manifest falls back to 0.0.0", () => {
  const dir = tmpDir("agy-version-");
  assert.equal(C.readPluginVersion(path.join(dir, "missing.json")), "0.0.0");
  const bad = path.join(dir, "bad.json");
  fs.writeFileSync(bad, "{broken", "utf8");
  assert.equal(C.readPluginVersion(bad), "0.0.0");
  const empty = path.join(dir, "empty.json");
  fs.writeFileSync(empty, JSON.stringify({ version: 123 }), "utf8");
  assert.equal(C.readPluginVersion(empty), "0.0.0");
  const good = path.join(dir, "good.json");
  fs.writeFileSync(good, JSON.stringify({ version: "9.9.9" }), "utf8");
  assert.equal(C.readPluginVersion(good), "9.9.9");
});

test("config: url/warnings/validation/atomic write/redact", () => {
  assert.equal(C.validateUrl("https://h.example/base/"), "https://h.example/base");
  assert.equal(C.validateUrl("ftp://h"), null);
  assert.equal(C.validateUrl("http://h/a b"), null);
  assert.deepEqual(C.urlWarnings("http://127.0.0.1:8080"), []);
  assert.deepEqual(C.urlWarnings("http://example.com"), ["insecure_http_url"]);
  assert.deepEqual(C.urlWarnings("https://example.com"), []);
  const cfg = {
    version: 1, url: "https://h.example", token: TOKEN, machine: "m1",
    seats: { "s1@ns": { sessionId: "conv-1" } },
  };
  const checked = C.validateCloudConfig(cfg);
  assert.equal(checked.ok, true);
  assert.deepEqual(checked.config.seats["s1@ns"],
    { conversationId: "conv-1", waitIdle: true, waitIdleTimeoutS: 300 });
  assert.equal(C.validateCloudConfig({ ...cfg, version: 2 }).ok, false);
  assert.equal(C.validateCloudConfig({ ...cfg, seats: { bad: { conversationId: "x" } } }).ok, false);
  const dir = tmpDir("agy-cfg-");
  const file = path.join(dir, "antigravity-wake-cloud.json");
  C.writeCloudConfigAtomic(file, checked.config);
  assert.equal(fs.readFileSync(file, "utf8").includes(TOKEN), true);
  assert.equal(fs.readdirSync(dir).filter((n) => n.endsWith(".tmp")).length, 0);
  assert.equal(C.loadCloudConfig(file).config.token, TOKEN);
  assert.equal(C.loadCloudConfig(path.join(dir, "missing.json")).exists, false);
  assert.equal(C.tokenId(TOKEN), crypto.createHash("sha256").update(TOKEN).digest("hex").slice(0, 8));
  const masked = C.redactAll(`tok=${TOKEN} csrf=SECRET-CSRF-1`, ["SECRET-CSRF-1"]);
  assert.equal(masked.includes(TOKEN), false);
  assert.equal(masked.includes("SECRET-CSRF-1"), false);
});

test("seats: parse/bind/auto resolution", () => {
  assert.equal(C.parseSeatKey("a@ns").key, "a@ns");
  assert.equal(C.parseSeatKey("a@ns/x").key, "a@ns/x");
  assert.equal(C.parseSeatKey("a@ns/x@y").key, "a@ns/x@y");
  assert.equal(C.parseSeatKey("a"), null);
  const bind = S.normalizeBindInput({ seat: "a@ns", sessionId: "conv-1", force: false });
  assert.equal(bind.seatKey, "a@ns");
  assert.equal(bind.entry.conversationId, "conv-1");
  assert.equal(bind.entry.waitIdle, true);
  assert.equal(bind.entry.waitIdleTimeoutS, 300);
  assert.equal(bind.force, false);
  assert.throws(() => S.normalizeBindInput({ seat: "a", conversationId: "c" }),
    (e) => e.code === "invalid-seat");
  const base = {
    version: 1, url: "https://h", token: TOKEN, machine: "m",
    seats: {
      "a@ns1": { conversationId: "c1", waitIdle: true, waitIdleTimeoutS: 300 },
      "a@ns2": { conversationId: "c2", waitIdle: true, waitIdleTimeoutS: 300 },
    },
  };
  assert.throws(() => S.resolveAutoBindInput(base, { force: true, agent: "a@ns1", conversationId: "c9" }),
    (e) => e.code === "auto_force_forbidden");
  const amb = S.resolveAutoBindInput(base, { agent: "a", conversationId: "c9" });
  assert.equal(amb.skip, true);
  assert.equal(amb.reason, "ambiguous_or_unknown_agent");
  const one = S.resolveAutoBindInput({ ...base, seats: { "a@ns1": base.seats["a@ns1"] } },
    { agent: "a", conversationId: "c9" });
  assert.equal(one.seatKey, "a@ns1");
  // 先解析 seat/agent 再校验 conversationId（裸 id 零/多匹配仍回 skipped）
  const ambNoConv = S.resolveAutoBindInput(base, { agent: "a" });
  assert.equal(ambNoConv.skip, true);
  assert.equal(ambNoConv.reason, "ambiguous_or_unknown_agent");
  assert.throws(() => S.resolveAutoBindInput({ ...base, seats: { "a@ns1": base.seats["a@ns1"] } },
    { agent: "a" }), (e) => e.code === "invalid-session");
  assert.throws(() => S.resolveAutoBindInput(base, {}),
    (e) => e.code === "invalid-input");
  const full = S.resolveAutoBindInput(base, { agent: "b@ns2", conversationId: "c9" });
  assert.equal(full.seatKey, "b@ns2");
  const next = S.withSeatConversation(base, "a@ns1", "c-new", base.seats["a@ns1"]);
  assert.equal(next.seats["a@ns1"].conversationId, "c-new");
  assert.equal(next.seats["a@ns1"].waitIdleTimeoutS, 300);
  assert.equal(base.seats["a@ns1"].conversationId, "c1");
  const removed = S.withSeatRemoved(base, "a@ns1");
  assert.equal(Object.hasOwn(removed.config.seats, "a@ns1"), false);
});

test("agentapi: list2cmdline parity, argv budget, pointer fallback, no disk write", async () => {
  const args = ["a", "b c", 'd"e', "f\\", 'g\\"', ""];
  assert.equal(A.list2cmdline(args), 'a "b c" d\\"e f\\ g\\\\\\" ""');
  assert.equal(A.lineUnits(args), 24);
  assert.throws(() => A.resolveBaseArgv({ ANTIGRAVITY_AGENTAPI_EXE: "C:/nope/x.exe" }),
    (e) => e.code === "exec_failed");
  assert.throws(() => A.resolveBaseArgv({ ANTIGRAVITY_AGENTAPI_EXE: "C:/x/agentapi.bat" }),
    (e) => e.code === "exec_failed");
  assert.deepEqual(A.resolveBaseArgv({ ANTIGRAVITY_AGENTAPI_EXE: process.execPath }),
    [process.execPath, "agentapi"]);
  const dir = tmpDir("agy-api-");
  const exePath = path.join(dir, "agentapi");
  fs.writeFileSync(exePath, "#!/bin/sh\n");
  assert.deepEqual(A.resolveBaseArgv({ ANTIGRAVITY_AGENTAPI_EXE: exePath }), [exePath]);
  const pathDir = path.join(dir, "bin");
  fs.mkdirSync(pathDir);
  const pathExe = path.join(pathDir, process.platform === "win32" ? "agentapi.exe" : "agentapi");
  fs.writeFileSync(pathExe, "x");
  if (process.platform !== "win32") fs.chmodSync(pathExe, 0o755);
  assert.deepEqual(A.resolveBaseArgv({ PATH: pathDir }), [pathExe]);
  assert.throws(() => A.resolveBaseArgv({ PATH: path.join(dir, "empty") }),
    (e) => e.code === "missing_env");

  const big = `${'引号"与\\\\反斜杠 😀 '.repeat(2200)}`;
  const small = A.prepareSendArgv([process.execPath, "agentapi"], "conv-1", "hello", dir);
  assert.equal(small.pointer, false);
  assert.equal(small.argv[3], "--title=mqtt-agent");
  assert.equal(small.argv[4], "conv-1");
  assert.equal(small.argv[5], "hello");
  const msgId = "a".repeat(32);
  const prep = A.prepareSendArgv([process.execPath, "agentapi"], "conv-1", big, dir,
    undefined, { msgId, kind: "message", ns: "mqtt-agent", seat: "s1" });
  assert.equal(prep.pointer, true);
  assert.ok(A.lineUnits(prep.argv) <= A.SAFE_LINE_UNITS);
  const pointer = prep.argv[prep.argv.length - 1];
  assert.ok(pointer.includes(msgId), "安全指针必须含完整 32hex msg_id");
  assert.ok(pointer.includes(`bus_query(agent="mqtt-agent/s1", scope="messages", msg_id="${msgId}")`));
  assert.ok(!pointer.includes("引号"), "安全指针不得含正文切片");
  assert.ok(pointer.length <= 512, `安全指针应极简：len=${pointer.length}`);
  assert.equal(fs.existsSync(path.join(dir, "wake-oversize")), false, "绝不写 wake-oversize");
  assert.equal(A.writeOversize, undefined, "writeOversize 必须物理删除");
  assert.equal(A.cleanupOversizeFiles, undefined, "cleanupOversizeFiles 必须物理删除");
});

test("agentapi: stub send-message / metadata / redaction / cwd", async () => {
  const dir = tmpDir("agy-stub-");
  const stubDir = path.join(dir, "stub");
  fs.mkdirSync(stubDir);
  const logFile = path.join(dir, "calls.jsonl");
  writeAgentapiStub(stubDir);
  const credentials = {
    lsAddress: "127.0.0.1:5387", csrfToken: "CSRF-SECRET-TOKEN",
    agentapiExe: process.execPath, source: "env",
  };
  await withEnv({
    ANTIGRAVITY_AGENTAPI_CWD: stubDir,
    STUB_LOG: logFile,
    STUB_MODE: undefined,
  }, async () => {
    const r = await A.sendMessage({
      conversationId: "conv-1", text: 'hello "quoted" 你好', credentials,
      dataDir: dir, timeoutMs: 5000,
    });
    assert.equal(r.ok, true);
    assert.equal(r.mode, "direct");
    const calls = fs.readFileSync(logFile, "utf8").trim().split("\n").map((x) => JSON.parse(x));
    assert.equal(calls[0].args[0], "send-message");
    assert.equal(calls[0].args[1], "--title=mqtt-agent");
    assert.equal(calls[0].args[2], "conv-1");
    assert.equal(calls[0].args[3], 'hello "quoted" 你好');
    assert.equal(calls[0].hasLs, true);
    assert.equal(calls[0].hasCsrf, true);
    assert.equal(calls[0].hasExe, true);
    const huge = "超长正文块".repeat(8000);
    const bigRes = await A.sendMessage({
      conversationId: "conv-1", text: huge, credentials, dataDir: dir,
      timeoutMs: 5000, msgId: "d".repeat(32), kind: "message", ns: "mqtt-agent", seat: "s1",
    });
    assert.equal(bigRes.ok, true);
    assert.equal(bigRes.pointer, true);
    const allCalls = fs.readFileSync(logFile, "utf8").trim().split("\n").map((x) => JSON.parse(x));
    const last = allCalls[allCalls.length - 1];
    assert.equal(last.args[0], "send-message");
    assert.ok(last.args[3].includes(`bus_query(agent="mqtt-agent/s1", scope="messages", msg_id="${"d".repeat(32)}")`));
    assert.ok(!last.args[3].includes("超长正文块"), "spawn argv 不得包含超长正文");
    process.env.STUB_MODE = "notfound";
    assert.equal((await A.getConversationMetadata("conv-old", { credentials })).state, "not_found");
    process.env.STUB_MODE = "bad";
    assert.equal((await A.getConversationMetadata("conv-old", { credentials })).state, "unreachable");
    process.env.STUB_MODE = "fail";
    await assert.rejects(
      A.sendMessage({ conversationId: "conv-1", text: "x", credentials, dataDir: dir }),
      (e) => e.code === "exec_failed" && !e.message.includes("CSRF-SECRET-TOKEN")
        && !e.message.includes("127.0.0.1:5387"));
  });
  assert.equal(process.env.ANTIGRAVITY_AGENTAPI_CWD, undefined, "withEnv 必须还原未定义 env");
  assert.equal(process.env.STUB_LOG, undefined, "withEnv 必须还原未定义 env");
  assert.equal(process.env.STUB_MODE, undefined, "withEnv 必须还原未定义 env");
});

test("mcp_proxy: initialize/ping/notifications + JSON/SSE forward + errors", async () => {
  const seen = [];
  const srv = await startServer(async (req, res) => {
    const text = await readBody(req);
    const body = JSON.parse(text || "{}");
    seen.push({ method: req.method, url: req.url, auth: req.headers.authorization,
      accept: req.headers.accept, body });
    if (req.url !== "/mcp") {
      res.writeHead(404); res.end(); return;
    }
    if (body.method === "tools/list") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id,
        result: { tools: [{ name: "bus_brief" }, { name: "bus_send" },
          { name: "bus_query" }, { name: "bus_doctor" }] } }));
      return;
    }
    if (body.method === "tools/call" && body.params?.name === "bus_brief") {
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      const payload = { jsonrpc: "2.0", id: body.id,
        result: { content: [{ type: "text", text: '{"ok":true}' }], isError: false } };
      res.end(`event: message\ndata: ${JSON.stringify(payload)}\n\n`);
      return;
    }
    if (body.method === "tools/call" && body.params?.name === "bus_doctor") {
      res.writeHead(401, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "unauthorized" }));
      return;
    }
    if (body.method === "tools/call" && body.params?.name === "bus_query" && body.params?.arguments?.agent !== "s@ns2") {
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      res.write(`event: message\ndata: ${JSON.stringify({ jsonrpc: "2.0",
        method: "notifications/progress", params: { progress: 1 } })}\n\n`);
      res.write(`event: message\ndata: ${JSON.stringify({ jsonrpc: "2.0",
        method: "notifications/message", params: { level: "info" } })}\n\n`);
      res.end(`event: message\ndata: ${JSON.stringify({ jsonrpc: "2.0", id: body.id,
        result: { content: [{ type: "text", text: `{"ok":true,"echo":"${TOKEN}"}` }],
          isError: false } })}\n\n`);
      return;
    }
    if (body.method === "tools/call" && body.params?.name === "bus_send") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id,
        error: { code: -32000, message: `boom ${TOKEN}`,
          data: { detail: `leak ${TOKEN}`, nested: { t: TOKEN } } } }));
      return;
    }
    if (body.method === "tools/call" && body.params?.name === "bus_query" && body.params?.arguments?.agent === "s@ns2") {
      res.writeHead(403, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: `forbidden ${TOKEN}`, detail: { token: TOKEN } }));
      return;
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: {} }));
  });
  try {
    const out = [];
    const proxy = new McpProxy({
      getConfig: () => ({ url: `http://127.0.0.1:${srv.port}`, token: TOKEN }),
      options: { proxyTimeoutMs: 2000 },
      send: (obj) => out.push(obj),
    });
    await proxy.handleMessage({ jsonrpc: "2.0", id: 1, method: "initialize",
      params: { protocolVersion: "2025-03-26" } });
    assert.equal(out[0].result.protocolVersion, "2025-03-26");
    assert.equal(out[0].result.serverInfo.version,
      JSON.parse(fs.readFileSync(path.join(PLUGIN_DIR, "plugin.json"), "utf8")).version);
    assert.equal(C.PLUGIN_VERSION,
      JSON.parse(fs.readFileSync(path.join(PLUGIN_DIR, "plugin.json"), "utf8")).version);
    await proxy.handleMessage({ jsonrpc: "2.0", id: 2, method: "ping" });
    assert.deepEqual(out[1].result, {});
    await proxy.handleMessage({ jsonrpc: "2.0", method: "notifications/initialized" });
    assert.equal(out.length, 2);
    await proxy.handleMessage({ jsonrpc: "2.0", id: 3, method: "tools/list" });
    assert.equal(out[2].result.tools.length, 4);
    assert.equal(seen[0].auth, `Bearer ${TOKEN}`);
    assert.equal(seen[0].accept.includes("text/event-stream"), true);
    await proxy.handleMessage({ jsonrpc: "2.0", id: 4, method: "tools/call",
      params: { name: "bus_brief", arguments: { agent: "s@ns" } } });
    assert.equal(out[3].result.content[0].text, '{"ok":true}');
    await proxy.handleMessage({ jsonrpc: "2.0", id: 5, method: "tools/call",
      params: { name: "bus_doctor", arguments: { agent: "s@ns" } } });
    assert.equal(out[4].error.message, "cloud_http_401");
    assert.equal(JSON.stringify(out[4]).includes(TOKEN), false);
    await proxy.handleMessage({ jsonrpc: "2.0", id: 7, method: "tools/call",
      params: { name: "bus_query", arguments: { agent: "s@ns" } } });
    assert.equal(out[5].id, 7);
    assert.equal(out[5].result.content[0].text.includes(TOKEN), false);
    assert.equal(out[5].result.content[0].text.includes("[REDACTED]"), true);
    await proxy.handleMessage({ jsonrpc: "2.0", id: 8, method: "tools/call",
      params: { name: "bus_send", arguments: { agent: "s@ns" } } });
    assert.equal(out[6].error.code, -32000);
    assert.equal(JSON.stringify(out[6]).includes(TOKEN), false);
    assert.equal(out[6].error.message.includes("[REDACTED]"), true);
    assert.equal(out[6].error.data.detail.includes("[REDACTED]"), true);
    assert.equal(out[6].error.data.nested.t, "[REDACTED]");
    await proxy.handleMessage({ jsonrpc: "2.0", id: 9, method: "tools/call",
      params: { name: "bus_query", arguments: { agent: "s@ns2" } } });
    assert.equal(out[7].error.message, "cloud_http_403");
    assert.equal(JSON.stringify(out[7]).includes(TOKEN), false);
    assert.equal(out[7].error.data.status, 403);
    const noCfg = new McpProxy({ getConfig: () => null, send: (obj) => out.push(obj) });
    await noCfg.handleMessage({ jsonrpc: "2.0", id: 6, method: "tools/list" });
    assert.equal(out[8].error.message, "cloud_not_configured");
  } finally {
    await srv.close();
  }
});

test("mcp_proxy: stdio StringDecoder splits multibyte UTF-8 across chunks", async () => {
  const input = new PassThrough();
  const out = [];
  const proxy = new McpProxy({ getConfig: () => null });
  const done = attachStdioProxy(proxy, { input, output: { write(s) { out.push(s); } } });
  const req1 = { jsonrpc: "2.0", id: "分片😀", method: "ping" };
  const req2 = { jsonrpc: "2.0", id: "尾字节😀", method: "ping" };
  const bytes = Buffer.from(`${JSON.stringify(req1)}\n${JSON.stringify(req2)}`, "utf8");
  for (let i = 0; i < bytes.length; i += 1) input.write(bytes.subarray(i, i + 1));
  input.end();
  await done;
  await waitFor(() => out.join("").split("\n").filter(Boolean).length >= 2);
  const lines = out.join("").split("\n").filter(Boolean);
  assert.equal(lines.length, 2);
  assert.equal(JSON.parse(lines[0]).id, "分片😀");
  assert.equal(JSON.parse(lines[1]).id, "尾字节😀");
  assert.equal(out.join("").includes("\uFFFD"), false);
});

test("bridge: auth/origin/413/redaction/routes/close", async () => {
  const dir = tmpDir("agy-bridge-");
  const bridgeFile = path.join(dir, "antigravity-wake-bridge.json");
  const calls = [];
  const fake = {
    redactTokens: () => [TOKEN],
    status: () => ({ ok: true, token: TOKEN, connected: false, state: "disabled" }),
    configure: async (b) => ({ ok: true, configured: true, url: b.url, warnings: [] }),
    bindManual: async (b) => ({ status: 200, json: { ok: true, seat: b.seat } }),
    autoBind: (b) => ({ status: 202, json: { ok: true, queued: true, seat: b.agent } }),
    unbind: async (b) => ({ ok: true, released: [b.seat] }),
    setCredentials: (b) => ({ ok: true, credentialsReady: true,
      credentialsSource: b.source || "hook" }),
    setActivity: (b) => { calls.push(b); return { ok: true }; },
  };
  const bridge = await createBridge({ client: fake, bridgeFile });
  try {
    const info = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
    assert.equal(info.target, "antigravity");
    assert.equal(info.api_version, 1);
    assert.equal(info.pid, process.pid);
    assert.equal(info.token, bridge.token);
    const noAuth = await request(bridge.port, "GET", "/cloud/status");
    assert.equal(noAuth.status, 401);
    const evil = await request(bridge.port, "GET", "/cloud/status",
      { headers: { Authorization: `Bearer ${bridge.token}`, Origin: "http://evil.example" } });
    assert.equal(evil.status, 403);
    const auth = { Authorization: `Bearer ${bridge.token}` };
    const health = await request(bridge.port, "GET", "/health", { headers: auth });
    assert.equal(health.status, 200);
    assert.equal(health.json.target, "antigravity");
    const status = await request(bridge.port, "GET", "/cloud/status", { headers: auth });
    assert.equal(status.status, 200);
    assert.equal(status.text.includes(TOKEN), false);
    assert.equal(status.json.token, "[REDACTED]");
    const auto = await request(bridge.port, "POST", "/cloud/bind", {
      headers: { ...auth, "Content-Type": "application/json" },
      body: JSON.stringify({ auto: true, agent: "s@ns", conversationId: "c" }),
    });
    assert.equal(auto.status, 202);
    assert.equal(auto.json.queued, true);
    const manual = await request(bridge.port, "POST", "/cloud/bind", {
      headers: { ...auth, "Content-Type": "application/json" },
      body: JSON.stringify({ seat: "s@ns", conversationId: "c" }),
    });
    assert.equal(manual.status, 200);
    const badJson = await request(bridge.port, "POST", "/cloud/activity", {
      headers: { ...auth, "Content-Type": "application/json" }, body: "{bad",
    });
    assert.equal(badJson.status, 400);
    const big = Buffer.alloc(2 * 1024 * 1024 + 16, 0x61);
    const tooLarge = await request(bridge.port, "POST", "/cloud/activity", {
      headers: { ...auth, "Content-Type": "application/json" }, body: big,
    });
    assert.equal(tooLarge.status, 413);
    const act = await request(bridge.port, "POST", "/cloud/activity", {
      headers: { ...auth, "Content-Type": "application/json" },
      body: JSON.stringify({ conversationId: "c", state: "running" }),
    });
    assert.equal(act.status, 200);
    assert.equal(calls[0].state, "running");
    const notFound = await request(bridge.port, "GET", "/nope", { headers: auth });
    assert.equal(notFound.status, 404);
  } finally {
    await bridge.close();
  }
  assert.equal(fs.existsSync(bridgeFile), false);
});

test("cloud_sse: lease/SSE/status/credentials/activity/auto-bind/deliver/ack", async () => {
  const dir = tmpDir("agy-cloud-");
  const cloudFile = path.join(dir, "antigravity-wake-cloud.json");
  const state = { leaseCalls: [], acks: [], conflictSeat: null, streams: [], seq: 0,
    backlogCalls: [], malformedLease: false };
  const srv = await startCloudSseMock({ token: TOKEN, state });
  const tokenId = C.tokenId(TOKEN);
  assert.ok(tokenId);
  const baseConfig = {
    version: 1, url: `http://127.0.0.1:${srv.port}`, token: TOKEN, machine: "m",
    seats: { "s1@ns": { conversationId: "c1", waitIdle: true, waitIdleTimeoutS: 300 } },
  };
  C.writeCloudConfigAtomic(cloudFile, baseConfig);
  const sent = [];
  const metaCalls = [];
  const agentapi = fakeAgentapi({
    sendMessage: async (args) => { sent.push(args); return { ok: true, mode: "direct" }; },
    getConversationMetadata: async (conv) => { metaCalls.push(conv); return { state: "ok", detail: "" }; },
  });
  const client = new CloudClient({
    cloudConfigFile: cloudFile, dataDir: dir, env: {}, agentapi,
    options: { reconnectBaseMs: 10, reconnectMaxMs: 50, heartbeatFallbackMs: 5000,
      sseIdleTimeoutMs: 5000, requestTimeoutMs: 1000, activityTtlMs: 120,
      pollIntervalMs: 10, idleSettleMs: 10, postPushCooldownMs: 10, queuedCooldownMs: 20,
      waitIdleTimeoutMs: 500, errorCooldownMs: 10 },
  });
  try {
    client.start();
    await waitFor(() => client.state === "connected"
      && client.seatsState.get("s1@ns") === "active");
    assert.equal(state.leaseCalls.length, 1);
    assert.deepEqual(state.leaseCalls[0].seats, ["s1@ns"]);
    assert.equal(state.leaseCalls[0].force, undefined);
    assert.equal(state.streams.length, 1);
    await waitFor(() => state.backlogCalls.length >= 1);
    assert.equal(state.backlogCalls[0].lease_id, state.leaseCalls[0].lease_id || client.lease.leaseId,
      "冷启动首次拿 lease 必须自动补 backlog");
    const st = client.status();
    assert.equal(st.configured, true);
    assert.equal(st.connected, true);
    assert.equal(st.token_id, tokenId);
    assert.equal(st.seats["s1@ns"].conversationId, "c1");
    assert.equal(st.seats["s1@ns"].sessionId, "c1");
    assert.equal(st.seats["s1@ns"].leaseState, "active");
    assert.equal(st.credentialsReady, false);
    assert.equal(st.credentialsSource, "none");
    const creds = client.setCredentials({
      lsAddress: "127.0.0.1:5387", csrfToken: "CSRF-SECRET-XYZ",
      agentapiExe: "/x/agentapi.exe", source: "sync",
    });
    assert.equal(creds.credentialsReady, true);
    assert.equal(creds.credentialsSource, "sync");
    const st2 = client.status();
    assert.equal(st2.credentialsSource, "sync");
    assert.equal(JSON.stringify(st2).includes("CSRF-SECRET-XYZ"), false);
    assert.equal(JSON.stringify(st2).includes(TOKEN), false);
    const force = client.autoBind({ auto: true, force: true, agent: "s1@ns", conversationId: "c2" });
    assert.equal(force.status, 400);
    assert.equal(force.json.error, "auto_force_forbidden");
    const same = client.autoBind({ auto: true, agent: "s1@ns", conversationId: "c1" });
    assert.equal(same.status, 200);
    assert.equal(same.json.unchanged, true);
    assert.equal(client.setActivity({ conversationId: "c1", state: "running" }).ok, true);
    const q1 = client.autoBind({ auto: true, agent: "s1@ns", conversationId: "c2" });
    assert.equal(q1.status, 202);
    assert.equal(q1.json.queued, true);
    await waitFor(() => !client.autoQueues?.has("s1@ns"), 1000, 5, "queued auto bind settled");
    assert.equal(JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats["s1@ns"].conversationId, "c1");
    client.setActivity({ conversationId: "c1", state: "idle" });
    const beforeLease = state.leaseCalls.length;
    const q2 = client.autoBind({ auto: true, agent: "s1@ns", conversationId: "c2" });
    assert.equal(q2.status, 202);
    await waitFor(() => JSON.parse(fs.readFileSync(cloudFile, "utf8"))
      .seats["s1@ns"].conversationId === "c2");
    assert.equal(state.leaseCalls.length, beforeLease, "same-seat active switch must be 0 cloud lease");
    assert.ok(metaCalls.includes("c1"));
    const unchanged2 = client.autoBind({ auto: true, agent: "s1@ns", conversationId: "c2" });
    assert.equal(unchanged2.json.unchanged, true);
    state.conflictSeat = "s2@ns";
    const q3 = client.autoBind({ auto: true, agent: "s2@ns", conversationId: "c9" });
    assert.equal(q3.status, 202);
    await waitFor(() => client.seatsState.get("s2@ns") === "conflict");
    assert.equal(Object.hasOwn(JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats, "s2@ns"), false);
    assert.equal(client.eligibleSeats().includes("s2@ns"), false);
    client.seatsState.set("s1@ns", "stale");
    client.staleReasons.set("s1@ns", "session_not_found");
    assert.equal(client.status().seats["s1@ns"].staleReason, "session_not_found");
    assert.equal(client.eligibleSeats().includes("s1@ns"), false);
    client.seatsState.set("s1@ns", "active");
    const mid = crypto.randomBytes(16).toString("hex");
    const deliver = await client.deliver("s1@ns", [{ msg_id: mid, kind: "message", prompt: "hello", ns: "ns", seat: "s1" }]);
    assert.equal(deliver.ok, true);
    assert.equal(deliver.mode, "direct");
    assert.equal(sent.length, 1);
    assert.equal(sent[0].conversationId, "c2");
    assert.equal(sent[0].text, "hello");
    assert.equal(sent[0].msgId, mid, "投递必须透传 msg_id 供超长指针使用"); assert.equal(sent[0].kind, "message"); assert.equal(sent[0].agent, "ns/s1", "投递必须透传接收席位 <ns>/<seat>");
    assert.deepEqual([sent[0].items[0].msgId, sent[0].items[0].ns, sent[0].items[0].seat, sent[0].items[0].agent],
      [mid, "ns", "s1", "ns/s1"]);
    await waitFor(() => state.acks.length >= 1);
    assert.equal(state.acks[0].msg_id, mid);
    assert.equal(state.acks[0].seat, "s1@ns");
    assert.equal(state.acks[0].kind, "message");
    assert.equal(state.acks[0].delivery, "direct");
    state.malformedLease = true;
    const badBind = await client.bindManual({ seat: "s3@ns", conversationId: "c3" });
    assert.equal(badBind.status, 503);
    assert.equal(badBind.json.error, "lease_invalid");
    assert.equal(Object.hasOwn(JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats,
      "s3@ns"), false);
    await client.runAutoBind({ seatKey: "s4@ns", conversationId: "c4" });
    assert.equal(Object.hasOwn(JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats,
      "s4@ns"), false);
    assert.equal(client.lastError, "lease_invalid");
    state.malformedLease = false;
  } finally {
    client.close();
    await srv.close();
  }
});

test("hook-handler: post-tool/pre-invocation/stop fail-open + whitelist + throttle", async () => {
  const dir = tmpDir("agy-hook-");
  const home = path.join(dir, "state");
  fs.mkdirSync(home);
  const bridgeFile = path.join(dir, "bridge.json");
  const got = [];
  const srv = await startServer(async (req, res) => {
    const body = JSON.parse(await readBody(req) || "{}");
    got.push({ path: req.url, body });
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
  });
  fs.writeFileSync(bridgeFile, JSON.stringify({ port: srv.port, token: "t".repeat(32) }));
  const runHook = (mode, payload, extraEnv = {}) => spawnHook({
    pluginDir: PLUGIN_DIR, mode, payload,
    env: { ANTIGRAVITY_WAKE_HOME: home, ANTIGRAVITY_WAKE_BRIDGE_FILE: bridgeFile, ...extraEnv },
    clearEnv: ["ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE"],
  });
  try {
    const r1 = await runHook("post-tool", { conversationId: "conv-1",
      toolCall: { name: "bus_send", args: { agent: "s1@ns", to: "x", body: "hi" } } });
    assert.equal(r1.code, 0);
    assert.equal(r1.out, "{}");
    assert.deepEqual(got[0].path, "/cloud/bind");
    assert.deepEqual(got[0].body, { auto: true, agent: "s1@ns",
      conversationId: "conv-1", tool: "bus_send" });
    const r2 = await runHook("post-tool", { conversationId: "conv-2",
      toolCall: { name: "call_mcp_tool", args: { ServerName: "bus",
        ToolName: "bus_brief", Arguments: { agent: "s2@ns" } } } });
    assert.equal(r2.out, "{}");
    assert.deepEqual(got[1].body, { auto: true, agent: "s2@ns",
      conversationId: "conv-2", tool: "bus_brief" });
    const r2b = await runHook("post-tool", { conversationId: "conv-2q",
      toolCall: { name: "call_mcp_tool", args: { ToolName: "bus_query",
        Arguments: { agent: "sq@ns" } } } });
    assert.equal(r2b.out, "{}");
    assert.deepEqual(got[2].body, { auto: true, agent: "sq@ns",
      conversationId: "conv-2q", tool: "bus_query" });
    const before = got.length;
    for (const retired of ["bus_inbox", "bus_reply", "bus_group_send"]) {
      const rr = await runHook("post-tool", { conversationId: "conv-3",
        toolCall: { name: "call_mcp_tool", args: { ToolName: retired,
          Arguments: { agent: "s3@ns" } } } });
      assert.equal(rr.out, "{}");
    }
    assert.equal(got.length, before);
    const envCreds = { ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:5387",
      ANTIGRAVITY_CSRF_TOKEN: "HOOK-CSRF-SECRET", ANTIGRAVITY_AGENTAPI_EXE: "/x/agentapi.exe" };
    const r4 = await runHook("pre-invocation", { conversationId: "conv-1" }, envCreds);
    assert.equal(r4.out, "{}");
    const activity = got.find((x) => x.path === "/cloud/activity" && x.body.state === "running");
    assert.equal(activity.body.conversationId, "conv-1");
    const cred = got.find((x) => x.path === "/cloud/credentials");
    assert.equal(cred.body.lsAddress, "127.0.0.1:5387");
    assert.equal(cred.body.csrfToken, "HOOK-CSRF-SECRET");
    assert.equal(cred.body.source, "hook");
    assert.equal(r4.out.includes("HOOK-CSRF-SECRET"), false);
    const credCount = got.filter((x) => x.path === "/cloud/credentials").length;
    const r5 = await runHook("pre-invocation", { conversationId: "conv-1" }, envCreds);
    assert.equal(r5.out, "{}");
    assert.equal(got.filter((x) => x.path === "/cloud/credentials").length, credCount);
    const r6 = await runHook("stop", { conversationId: "conv-1" });
    assert.equal(r6.out, "{}");
    const idle = got.filter((x) => x.path === "/cloud/activity").pop();
    assert.equal(idle.body.state, "idle");
    const r7 = await runHook("post-tool", { conversationId: "conv-1",
      toolCall: { name: "bus_send", args: { agent: "s1@ns" } } },
      { ANTIGRAVITY_WAKE_BRIDGE_FILE: path.join(dir, "missing.json") });
    assert.equal(r7.code, 0);
    assert.equal(r7.out, "{}");
    const r8 = await runHook("post-tool", "{not-json");
    assert.equal(r8.code, 0);
    assert.equal(r8.out, "{}");
  } finally {
    await srv.close();
  }
});

test("cloud_sse: lease_lost scope keeps seats reconnectable; per-seat conflict", () => {
  const dir = tmpDir("agy-lost-");
  const cloudFile = path.join(dir, "c.json");
  C.writeCloudConfigAtomic(cloudFile, {
    version: 1, url: "http://127.0.0.1:1", token: TOKEN, machine: "m",
    seats: { "s1@ns": { conversationId: "c1", waitIdle: true, waitIdleTimeoutS: 300 } },
  });
  const client = new CloudClient({
    cloudConfigFile: cloudFile, dataDir: dir, env: {}, agentapi: fakeAgentapi(),
    options: { reconnectBaseMs: 60000, reconnectMaxMs: 60000 },
  });
  try {
    client.useConfig(C.loadCloudConfig(cloudFile).config);
    client.seatsState.set("s1@ns", "active");
    // 批48 统一 onLeaseLost：replaced 全席 conflict 停互踢；expired 非 stale 重置 pending
    client.onLeaseLost({ reason: "replaced", seat: "*" });
    assert.equal(client.seatsState.get("s1@ns"), "conflict");
    client.onLeaseLost({ reason: "expired", seat: "*" });
    assert.equal(client.seatsState.get("s1@ns"), "pending");
    client.onLeaseLost({ reason: "holder_overwritten", seat: "s1@ns" });
    assert.equal(client.seatsState.get("s1@ns"), "conflict");
    assert.equal(client.eligibleSeats().length, 0);
    client.close();
  } finally {
    client.close();
  }
});

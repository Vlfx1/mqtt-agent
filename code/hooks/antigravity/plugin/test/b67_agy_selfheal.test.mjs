// 批67 T2：AGY D-5=B 零落盘自愈（hook 竞态/指纹 stamp/session-start/bus_doctor +
// setCredentials 幂等 + mcp_proxy 一次性缺失提示/脱敏）。
import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { McpProxy } from "../lib/mcp_proxy.mjs";
import { CloudClient } from "../lib/cloud_sse.mjs";
import { spawnHook, withEnv } from "./agy_test_helpers.mjs";

const PLUGIN_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const TMP_DIRS = [];
test.after(() => { for (const d of TMP_DIRS) {
  try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* ignore */ }
} });
function tmpDir(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TMP_DIRS.push(dir);
  return dir;
}
function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}
async function startServer(handler) {
  const srv = http.createServer(handler);
  await new Promise((resolve) => srv.listen(0, "127.0.0.1", resolve));
  return srv;
}
function runHook({ home, bridgeFile, mode, payload = {}, env = {} }) {
  return spawnHook({
    pluginDir: PLUGIN_DIR, mode, payload,
    env: { ANTIGRAVITY_WAKE_HOME: home, ANTIGRAVITY_WAKE_BRIDGE_FILE: bridgeFile, ...env },
    clearEnv: ["ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE"],
  });
}

test("b67 AGY hook: POST 失败不落 stamp；2xx 落指纹；变凭据 60s 内立重推；session-start 只推凭据", async () => {
  const dir = tmpDir("b67-agy-hook-");
  const home = path.join(dir, "state");
  fs.mkdirSync(home);
  const bridgeFile = path.join(dir, "bridge.json");
  const got = [];
  let failCred = true;
  let pid = 4242;
  const srv = await startServer(async (req, res) => {
    const body = JSON.parse(await readBody(req) || "{}");
    got.push({ path: req.url, body });
    if (req.url === "/cloud/credentials" && failCred) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false }));
      return;
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
  });
  try {
    const writeBridge = (p) => fs.writeFileSync(bridgeFile, JSON.stringify({
      port: srv.address().port, token: "t".repeat(32), pid: p,
    }));
    writeBridge(pid);
    const creds = { ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:5387",
      ANTIGRAVITY_CSRF_TOKEN: "HOOK-CSRF-SECRET-1", ANTIGRAVITY_AGENTAPI_EXE: "/x/agentapi.exe" };
    const stampFile = path.join(home, ".antigravity-hook-credentials.stamp");
    const r1 = await runHook({ home, bridgeFile, mode: "pre-invocation",
      payload: { conversationId: "c1" }, env: creds });
    assert.equal(r1.code, 0);
    assert.equal(r1.out, "{}");
    assert.equal(fs.existsSync(stampFile), false, "POST 失败不得落 stamp");
    failCred = false;
    const r2 = await runHook({ home, bridgeFile, mode: "pre-invocation",
      payload: { conversationId: "c1" }, env: creds });
    assert.equal(r2.out, "{}");
    assert.equal(fs.existsSync(stampFile), true);
    const stamp = JSON.parse(fs.readFileSync(stampFile, "utf8"));
    assert.equal(stamp.pid, pid);
    assert.match(stamp.fp, /^[0-9a-f]{64}$/);
    const expectedFp = crypto.createHash("sha256")
      .update([creds.ANTIGRAVITY_LS_ADDRESS, creds.ANTIGRAVITY_CSRF_TOKEN,
        creds.ANTIGRAVITY_AGENTAPI_EXE].join(String.fromCharCode(0))).digest("hex");
    assert.equal(stamp.fp, expectedFp, "stamp 必须存 SHA-256(ls\0csrf\0exe) 指纹");
    assert.equal(stamp.fp.includes("HOOK-CSRF"), false);
    assert.equal(JSON.stringify(stamp).includes("HOOK-CSRF"), false);
    assert.equal(fs.readdirSync(home).filter((n) => /cred/i.test(n)
      && !n.endsWith(".stamp")).length, 0, "D-5=B 不得生成 CSRF 缓存文件");
    const credCalls = () => got.filter((x) => x.path === "/cloud/credentials").length;
    assert.equal(credCalls(), 2);
    const r3 = await runHook({ home, bridgeFile, mode: "pre-invocation",
      payload: { conversationId: "c1" }, env: creds });
    assert.equal(r3.out, "{}");
    assert.equal(credCalls(), 2, "同指纹 60s 内节流");
    const creds2 = { ...creds, ANTIGRAVITY_CSRF_TOKEN: "HOOK-CSRF-SECRET-2" };
    await runHook({ home, bridgeFile, mode: "stop",
      payload: { conversationId: "c1" }, env: creds2 });
    assert.equal(credCalls(), 3, "凭据变更必须 60s 内立即重推");
    assert.notEqual(JSON.parse(fs.readFileSync(stampFile, "utf8")).fp, stamp.fp);
    pid += 1;
    writeBridge(pid);
    await runHook({ home, bridgeFile, mode: "pre-invocation",
      payload: { conversationId: "c1" }, env: creds2 });
    assert.equal(credCalls(), 4, "bridge.pid 变更立即重推");
    assert.equal(JSON.parse(fs.readFileSync(stampFile, "utf8")).pid, pid);

    pid += 1;
    writeBridge(pid);
    const beforeAct = got.filter((x) => x.path === "/cloud/activity").length;
    const beforeCred = credCalls();
    const rs = await runHook({ home, bridgeFile, mode: "session-start", env: creds2 });
    assert.equal(rs.code, 0);
    assert.equal(rs.out, "{}");
    assert.equal(credCalls(), beforeCred + 1, "session-start 应在指纹/pid 变化时推送凭据");
    assert.equal(got.filter((x) => x.path === "/cloud/activity").length, beforeAct,
      "session-start 绝不得写 activity=running");
    const bindBefore = got.filter((x) => x.path === "/cloud/bind").length;
    const rb = await runHook({ home, bridgeFile, mode: "post-tool",
      payload: { conversationId: "conv-d", toolCall: { name: "call_mcp_tool",
        args: { ToolName: "bus_doctor", Arguments: { agent: "sd@ns" } } } },
      env: creds2 });
    assert.equal(rb.code, 0);
    assert.equal(rb.out, "{}");
    const binds = got.filter((x) => x.path === "/cloud/bind");
    assert.equal(binds.length, bindBefore + 1, "PostToolUse 必须覆盖 bus_doctor");
    assert.deepEqual(binds[binds.length - 1].body, { auto: true, agent: "sd@ns",
      conversationId: "conv-d", tool: "bus_doctor" });
  } finally {
    await new Promise((resolve) => srv.close(resolve));
  }
});

test("b67 AGY hooks.json: SessionStart/session-start 与 PostToolUse bus_doctor 覆盖；ZCode matcher 零改动", () => {
  const agy = JSON.parse(fs.readFileSync(path.join(PLUGIN_DIR, "hooks.json"), "utf8"))["mqtt-agent"];
  assert.ok(Array.isArray(agy.SessionStart) && agy.SessionStart.length >= 1);
  const sessionEntry = agy.SessionStart[0];
  assert.equal(sessionEntry.type, "command");
  assert.equal(sessionEntry.command, "node ./hooks/hook-handler.mjs session-start");
  assert.equal(sessionEntry.timeout, 5);
  assert.ok(Array.isArray(agy.PostToolUse) && agy.PostToolUse.length >= 1);
  const postEntry = agy.PostToolUse[0];
  assert.ok(Array.isArray(postEntry.hooks) && postEntry.hooks.length >= 1);
  assert.equal(postEntry.hooks[0].type, "command");
  assert.equal(postEntry.hooks[0].command, "node ./hooks/hook-handler.mjs post-tool");
  assert.equal(postEntry.hooks[0].timeout, 5);
  assert.equal(typeof postEntry.matcher, "string");
  const matcher = new RegExp(postEntry.matcher);
  for (const tool of ["call_mcp_tool", "mcp__mqtt-agent__bus_brief",
    "mcp__mqtt-agent__bus_send", "mcp__mqtt-agent__bus_query",
    "mcp__mqtt-agent__bus_doctor", "bus_brief", "foo.bus_doctor"]) {
    assert.equal(matcher.test(tool), true, `matcher 应命中 ${tool}`);
  }
  for (const tool of ["read_file", "write_file", "call_other_tool",
    "mcp__mqtt-agent__bus_inbox", "mcp__mqtt-agent__bus_reply",
    "mcp__mqtt-agent__bus_group_send"]) {
    assert.equal(matcher.test(tool), false, `matcher 不应命中 ${tool}`);
  }
  for (const [key, cmd] of [["PreInvocation", "pre-invocation"], ["Stop", "stop"]]) {
    assert.ok(Array.isArray(agy[key]) && agy[key].length >= 1);
    assert.equal(agy[key][0].type, "command");
    assert.equal(agy[key][0].command, `node ./hooks/hook-handler.mjs ${cmd}`);
    assert.equal(agy[key][0].timeout, 5);
  }
  const zcodePath = path.resolve(PLUGIN_DIR, "..", "..", "zcode", "plugin", "hooks", "hooks.json");
  const zcode = fs.readFileSync(zcodePath, "utf8");
  assert.equal(zcode.includes("bus_doctor"), false, "ZCode hook matcher 不得改动");
  const zcodeJson = JSON.parse(zcode);
  const zcodeMatcher = zcodeJson?.hooks?.PostToolUse?.[0]?.matcher;
  assert.equal(typeof zcodeMatcher, "string");
  const zRe = new RegExp(zcodeMatcher);
  assert.equal(zRe.test("mcp__mqtt-agent__bus_doctor"), false,
    "ZCode matcher 不得纳入 bus_doctor");
  for (const tool of ["mcp__mqtt-agent__bus_brief", "mcp__mqtt-agent__bus_send",
    "mcp__mqtt-agent__bus_query"]) {
    assert.equal(zRe.test(tool), true, `ZCode matcher 应命中 ${tool}`);
  }
});
test("b67 AGY setCredentials: 同三元组幂等不改 source/不踢 gate；变更才更新", () => {
  const dir = tmpDir("b67-agy-creds-");
  const calls = [];
  const fakeAgentapi = {
    buildSpawnEnv: (credentials) => ({ ...credentials }),
    resolveBaseArgv: () => ["agentapi"],
  };
  const client = new CloudClient({
    cloudConfigFile: path.join(dir, "cloud.json"), dataDir: dir, env: {},
    agentapi: fakeAgentapi, options: {}, log: () => {},
  });
  const origKick = client.kickGates.bind(client);
  client.kickGates = () => { calls.push(1); origKick(); };
  const r1 = client.setCredentials({ lsAddress: "127.0.0.1:1",
    csrfToken: "CSRF-A", source: "hook" });
  assert.equal(r1.ok, true);
  assert.equal(r1.credentialsReady, true);
  assert.equal(r1.credentialsSource, "hook");
  assert.equal(calls.length, 1);
  const r2 = client.setCredentials({ lsAddress: "127.0.0.1:1",
    csrfToken: "CSRF-A", source: "sync" });
  assert.equal(r2.unchanged, true);
  assert.equal(r2.credentialsSource, "hook", "同凭据不得覆盖原 source");
  assert.equal(calls.length, 1, "幂等调用不得重复踢 gate");
  const r3 = client.setCredentials({ lsAddress: "127.0.0.1:1",
    csrfToken: "CSRF-B", source: "sync" });
  assert.equal(r3.unchanged, undefined);
  assert.equal(r3.credentialsSource, "sync");
  assert.equal(calls.length, 2);
  client.close();
});

test("b67 AGY mcp_proxy: bus_brief/bus_doctor 缺失一次性提示、就绪复位、零明文 csrf", async () => {
  const dir = tmpDir("b67-agy-proxy-");
  const bridgeFile = path.join(dir, "bridge.json");
  let ready = false;
  const bridge = await startServer((req, res) => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, credentialsReady: ready }));
  });
  const cloud = await startServer(async (req, res) => {
    const body = JSON.parse(await readBody(req) || "{}");
    const result = { content: [{ type: "text", text: `{"ok":true,"csrf":"PROXY-CSRF-SECRET"}` }],
      structuredContent: { ok: true } };
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result }));
  });
  fs.writeFileSync(bridgeFile, JSON.stringify({
    port: bridge.address().port, token: "b".repeat(32), pid: 1,
  }));
  const originalCsrf = process.env.ANTIGRAVITY_CSRF_TOKEN;
  try {
    await withEnv({ ANTIGRAVITY_CSRF_TOKEN: "PROXY-CSRF-SECRET" }, async () => {
      const out = [];
      const proxy = new McpProxy({
        getConfig: () => ({ url: `http://127.0.0.1:${cloud.address().port}`, token: "c".repeat(64) }),
        bridgeFile, options: { proxyTimeoutMs: 1000, bridgeStatusTimeoutMs: 100 },
        send: (obj) => out.push(obj),
      });
      const call = async (id, name) => {
        await proxy.handleMessage({ jsonrpc: "2.0", id, method: "tools/call",
          params: { name, arguments: { agent: "s@ns" } } });
        return out.find((m) => m.id === id).result;
      };
      const a = await call(1, "bus_brief");
    assert.equal(a.structuredContent.ok, true);
    assert.match(a.structuredContent._local_wake_warning, /本地唤醒凭据未就绪/);
    assert.match(a.content[0].text, /_local_wake_warning|本地唤醒凭据未就绪/);
    assert.equal(a.content[0].text.includes("PROXY-CSRF-SECRET"), false);
    assert.equal(a.content[0].text.includes("[REDACTED]"), true);
    const b = await call(2, "bus_doctor");
    assert.equal(b.structuredContent._local_wake_warning, undefined,
      "同进程生命周期内仅提示一次");
    const q = await call(3, "bus_query");
    assert.equal(q.structuredContent._local_wake_warning, undefined);
    ready = true;
    const c = await call(4, "bus_doctor");
    assert.equal(c.structuredContent._local_wake_warning, undefined);
    assert.equal(proxy.credsWarned, false, "就绪后复位提示状态");
    ready = false;
    const d = await call(5, "bus_doctor");
    assert.ok(d.structuredContent._local_wake_warning, "再次缺失重新提示一次");
    });
    assert.equal(process.env.ANTIGRAVITY_CSRF_TOKEN, originalCsrf,
      "withEnv 必须还原 ANTIGRAVITY_CSRF_TOKEN");
  } finally {
    await new Promise((resolve) => bridge.close(resolve));
    await new Promise((resolve) => cloud.close(resolve));
  }
});

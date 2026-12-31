// zcode-mqtt-wake 单插件内附 MCP 代理单测（批50 T3 / R-1）。
// 覆盖：配置解析/热读轮换、initialize/ping/notifications、JSON/SSE 透传、
// notifications/progress 跳过、递归脱敏、UTF-8 跨片、缺配置结构化错误、子进程 stdio。

import test, { after } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

import {
  McpProxy, attachStdioProxy, parseArgs, parseSseText, pickResponse,
  readCloudConfig, readPluginVersion, redactDeep,
} from "../bin/mcp-proxy.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const PLUGIN_DIR = path.resolve(HERE, "..");
const TOKEN = "a".repeat(64);
const TOKEN2 = "b".repeat(64);
const TMP_DIRS = [];
const SERVERS = [];

function tmpDir(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  TMP_DIRS.push(dir);
  return dir;
}

function writeConfig(dir, url, token, name = "cloud.json") {
  const file = path.join(dir, name);
  fs.writeFileSync(file, JSON.stringify({ version: 1, url, token, machine: "t", seats: {} }));
  return file;
}

function startMock(handler) {
  return new Promise((resolve) => {
    const server = http.createServer(handler);
    server.listen(0, "127.0.0.1", () => {
      SERVERS.push(server);
      resolve({ server, port: server.address().port });
    });
  });
}

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}

after(() => {
  for (const server of SERVERS) {
    try { server.close(); } catch { /* ignore */ }
  }
  for (const dir of TMP_DIRS) {
    try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
});

test("config: valid/missing/corrupt/bad token", () => {
  const dir = tmpDir("zcode-proxy-cfg-");
  const file = writeConfig(dir, "http://127.0.0.1:9/base/", TOKEN);
  const ok = readCloudConfig(file);
  assert.equal(ok.ok, true);
  assert.equal(ok.url, "http://127.0.0.1:9/base");
  assert.equal(ok.token, TOKEN);
  assert.equal(ok.error, undefined);
  assert.ok(ok.raw === undefined);

  const missing = readCloudConfig(path.join(dir, "missing.json"));
  assert.equal(missing.ok, false);
  assert.equal(missing.error, "cloud_not_configured");

  const badJson = path.join(dir, "bad.json");
  fs.writeFileSync(badJson, "{bad");
  assert.equal(readCloudConfig(badJson).reason, "invalid_json");

  const badUrl = path.join(dir, "badurl.json");
  fs.writeFileSync(badUrl, JSON.stringify({ url: "ftp://x", token: TOKEN }));
  assert.equal(readCloudConfig(badUrl).reason, "bad_url");

  const badToken = path.join(dir, "badtok.json");
  fs.writeFileSync(badToken, JSON.stringify({ url: "http://x", token: "zz" }));
  assert.equal(readCloudConfig(badToken).reason, "bad_token");
  assert.equal(readCloudConfig(badToken).error, "cloud_not_configured");
});

test("plugin version comes from package.json (single source)", () => {
  const pkg = JSON.parse(fs.readFileSync(path.join(PLUGIN_DIR, "package.json"), "utf8"));
  assert.equal(readPluginVersion(), pkg.version);
  assert.equal(readPluginVersion(), "0.9.0");
});

test("SSE parser and response picker skip notifications/progress", () => {
  const blocks = parseSseText(
    'event: message\ndata: {"jsonrpc":"2.0","method":"notifications/progress",\n'
    + 'data: "params":{"progress":1}}\n\n'
    + 'event: message\ndata: {"jsonrpc":"2.0","id":7,"result":{"ok":true}}\n\n',
  );
  assert.equal(blocks.length, 2);
  const first = JSON.parse(blocks[0].data);
  const second = JSON.parse(blocks[1].data);
  assert.equal(pickResponse(first, 7), null);
  assert.deepEqual(pickResponse(second, 7), second);
  assert.equal(pickResponse(JSON.parse(blocks[1].data), 8), null);
  assert.equal(pickResponse({ jsonrpc: "2.0", result: { ok: true } }, 7), null);
  assert.equal(pickResponse({ jsonrpc: "2.0", error: { code: -1 } }, 7), null);
});

test("initialize/ping local, notifications silent, default protocol", async () => {
  const out = [];
  const proxy = new McpProxy({
    cloudConfigFile: path.join(tmpDir("zcode-proxy-init-"), "missing.json"),
    send: (obj) => out.push(obj),
  });
  for (const version of ["2024-11-05", "2025-03-26", "2025-06-18"]) {
    await proxy.handleMessage({ jsonrpc: "2.0", id: version,
      method: "initialize", params: { protocolVersion: version } });
  }
  const init = out[out.length - 1];
  assert.equal(init.result.protocolVersion, "2025-06-18");
  assert.equal(init.result.serverInfo.version, "0.9.0");
  await proxy.handleMessage({ jsonrpc: "2.0", id: 99,
    method: "initialize", params: { protocolVersion: "1999-01-01" } });
  assert.equal(out[out.length - 1].result.protocolVersion, "2025-06-18");
  await proxy.handleMessage({ jsonrpc: "2.0", id: 2, method: "ping" });
  assert.deepEqual(out[out.length - 1].result, {});
  const before = out.length;
  await proxy.handleMessage({ jsonrpc: "2.0", method: "notifications/initialized" });
  await proxy.handleMessage({ jsonrpc: "2.0", method: "notifications/cancelled",
    params: { requestId: 2 } });
  assert.equal(out.length, before);
});

test("requests are forwarded: JSON response, headers, no Origin", async () => {
  const seen = [];
  const mock = await startMock(async (req, res) => {
    const raw = await readBody(req);
    const body = JSON.parse(raw || "{}");
    seen.push({ method: req.method, url: req.url, headers: req.headers, body });
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: { tools: [{ name: "bus_brief" }] } }));
  });
  const dir = tmpDir("zcode-proxy-json-");
  const file = writeConfig(dir, `http://127.0.0.1:${mock.port}`, TOKEN);
  const out = [];
  const proxy = new McpProxy({ cloudConfigFile: file, send: (o) => out.push(o) });
  await proxy.handleMessage({ jsonrpc: "2.0", id: 3, method: "tools/list", params: {} });
  assert.equal(seen.length, 1);
  assert.equal(seen[0].method, "POST");
  assert.equal(seen[0].url, "/mcp");
  assert.equal(seen[0].headers.authorization, `Bearer ${TOKEN}`);
  assert.equal(seen[0].headers.origin, undefined);
  assert.equal(seen[0].headers["transfer-encoding"], undefined);
  assert.ok(Number(seen[0].headers["content-length"]) > 0);
  assert.ok(String(seen[0].headers.accept).includes("text/event-stream"));
  assert.deepEqual(seen[0].body, { jsonrpc: "2.0", id: 3, method: "tools/list", params: {} });
  assert.deepEqual(out, [{ jsonrpc: "2.0", id: 3, result: { tools: [{ name: "bus_brief" }] } }]);
});

test("SSE response with leading progress notification is parsed", async () => {
  const mock = await startMock(async (req, res) => {
    const body = JSON.parse((await readBody(req)) || "{}");
    res.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8" });
    res.write('event: message\ndata: {"jsonrpc":"2.0","method":"notifications/progress",'
      + '"params":{"progress":50}}\n\n');
    res.end(`event: message\ndata: ${JSON.stringify({
      jsonrpc: "2.0", id: body.id,
      result: { content: [{ type: "text", text: "SSE-OK" }], isError: false },
    })}\n\n`);
  });
  const dir = tmpDir("zcode-proxy-sse-");
  const file = writeConfig(dir, `http://127.0.0.1:${mock.port}`, TOKEN);
  const out = [];
  const proxy = new McpProxy({ cloudConfigFile: file, send: (o) => out.push(o) });
  await proxy.handleMessage({ jsonrpc: "2.0", id: 5, method: "tools/call",
    params: { name: "bus_brief", arguments: { agent: "s@ns" } } });
  assert.equal(out.length, 1);
  assert.equal(out[0].result.content[0].text, "SSE-OK");
  assert.equal(out[0].result.isError, false);
});

test("token is recursively redacted on success and HTTP error paths", async () => {
  let mode = "error";
  const mock = await startMock(async (req, res) => {
    const body = JSON.parse((await readBody(req)) || "{}");
    if (mode === "error") {
      res.writeHead(403, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: `denied token ${TOKEN}`,
        detail: { nested: `bearer ${TOKEN}` } }));
      return;
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id,
      result: { echo: `leak ${TOKEN}`, content: [{ type: "text", text: `x ${TOKEN}` }] } }));
  });
  const dir = tmpDir("zcode-proxy-redact-");
  const file = writeConfig(dir, `http://127.0.0.1:${mock.port}`, TOKEN);
  const out = [];
  const proxy = new McpProxy({ cloudConfigFile: file, send: (o) => out.push(o) });
  await proxy.handleMessage({ jsonrpc: "2.0", id: 1, method: "tools/list", params: {} });
  const errText = JSON.stringify(out[0]);
  assert.equal(errText.includes(TOKEN), false);
  assert.ok(errText.includes("[REDACTED]"));
  assert.equal(out[0].error.message, "cloud_http_403");
  mode = "ok";
  await proxy.handleMessage({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} });
  const okText = JSON.stringify(out[1]);
  assert.equal(okText.includes(TOKEN), false);
  assert.ok(okText.includes("[REDACTED]"));
  assert.equal(redactDeep({ a: `z${TOKEN}z` }, [TOKEN]).a, "z[REDACTED]z");
});

test("config is re-read per request: token rotation without restart", async () => {
  const hits = [];
  const make = (label, expected) => startMock(async (req, res) => {
    const body = JSON.parse((await readBody(req)) || "{}");
    hits.push({ label, auth: req.headers.authorization, expected });
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: { from: label } }));
  });
  const m1 = await make("one", TOKEN);
  const m2 = await make("two", TOKEN2);
  const dir = tmpDir("zcode-proxy-rotate-");
  const file = writeConfig(dir, `http://127.0.0.1:${m1.port}`, TOKEN);
  const out = [];
  const proxy = new McpProxy({ cloudConfigFile: file, send: (o) => out.push(o) });
  await proxy.handleMessage({ jsonrpc: "2.0", id: 1, method: "tools/list", params: {} });
  assert.equal(out[0].result.from, "one");
  assert.equal(hits[0].auth, `Bearer ${TOKEN}`);
  writeConfig(dir, `http://127.0.0.1:${m2.port}`, TOKEN2);
  await proxy.handleMessage({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} });
  assert.equal(out[1].result.from, "two");
  assert.equal(hits.length, 2);
  assert.equal(hits[1].auth, `Bearer ${TOKEN2}`);
});

test("missing/invalid config returns cloud_not_configured, never crashes", async () => {
  const dir = tmpDir("zcode-proxy-missing-");
  const out = [];
  const proxy = new McpProxy({
    cloudConfigFile: path.join(dir, "none.json"), send: (o) => out.push(o),
  });
  await proxy.handleMessage({ jsonrpc: "2.0", id: 8, method: "tools/call",
    params: { name: "bus_brief", arguments: { agent: "s@ns" } } });
  assert.equal(out.length, 1);
  assert.equal(out[0].error.message, "cloud_not_configured");
  assert.equal(out[0].id, 8);
  const bad = path.join(dir, "bad.json");
  fs.writeFileSync(bad, JSON.stringify({ url: "http://127.0.0.1:1", token: "short" }));
  const out2 = [];
  const proxy2 = new McpProxy({ cloudConfigFile: bad, send: (o) => out2.push(o) });
  await proxy2.handleMessage({ jsonrpc: "2.0", id: 9, method: "tools/list", params: {} });
  assert.equal(out2[0].error.message, "cloud_not_configured");
  assert.equal(out2[0].error.data.reason, "bad_token");
});

test("upstream unreachable -> cloud_unreachable", async () => {
  const dir = tmpDir("zcode-proxy-down-");
  // 找一个空闲后立即关闭的端口，避免依赖外部网络。
  const dead = await startMock((req, res) => res.end(""));
  const port = dead.port;
  await new Promise((resolve) => dead.server.close(resolve));
  const file = writeConfig(dir, `http://127.0.0.1:${port}`, TOKEN);
  const out = [];
  const proxy = new McpProxy({ cloudConfigFile: file, timeoutMs: 1500, send: (o) => out.push(o) });
  await proxy.handleMessage({ jsonrpc: "2.0", id: 10, method: "tools/list", params: {} });
  assert.equal(out[0].error.message, "cloud_unreachable");
  assert.equal(JSON.stringify(out[0]).includes(TOKEN), false);
});

test("stdio proxy preserves UTF-8 split across chunks", async () => {
  const received = [];
  const mock = await startMock(async (req, res) => {
    const body = JSON.parse((await readBody(req)) || "{}");
    received.push(body);
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id,
      result: { echo: body.params?.arguments?.body } }));
  });
  const dir = tmpDir("zcode-proxy-stdin-");
  const file = writeConfig(dir, `http://127.0.0.1:${mock.port}`, TOKEN);
  const proxy = new McpProxy({ cloudConfigFile: file });
  const input = new PassThrough();
  const output = new PassThrough();
  const chunks = [];
  output.on("data", (c) => chunks.push(c));
  const closed = attachStdioProxy(proxy, { input, output });
  const line = `${JSON.stringify({ jsonrpc: "2.0", id: 11, method: "tools/call",
    params: { name: "bus_send", arguments: { agent: "s@ns", body: "中文-🙂-尾" } } })}\n`;
  const buf = Buffer.from(line, "utf8");
  const cut = buf.indexOf(Buffer.from("中", "utf8")) + 1; // 切在多字节字符中间
  input.write(buf.subarray(0, cut));
  input.write(buf.subarray(cut));
  input.end();
  await closed;
  const started = performance.now();
  let text = "";
  for (;;) {
    text = Buffer.concat(chunks).toString("utf8");
    if (text.includes("\n")) break;
    if (performance.now() - started > 3000) {
      throw new Error(`stdio proxy output timeout after 3000ms; bytes=${text.length}`);
    }
    await new Promise((r) => setTimeout(r, 10));
  }
  const out = JSON.parse(text.trim().split("\n")[0]);
  assert.equal(out.result.echo, "中文-🙂-尾");
  assert.equal(received[0].params.arguments.body, "中文-🙂-尾");
});

test("parseArgs supports --cloud-config and --timeout-ms", () => {
  assert.deepEqual(parseArgs(["--cloud-config", "a.json", "--timeout-ms", "1200"]),
    { cloudConfigFile: "a.json", timeoutMs: 1200 });
  assert.deepEqual(parseArgs(["--cloud-config=b.json"]), { cloudConfigFile: "b.json" });
  assert.deepEqual(parseArgs([]), {});
});

test("subprocess stdio smoke: initialize responds and process exits on EOF", async () => {
  const dir = tmpDir("zcode-proxy-sub-");
  const cfg = path.join(dir, "none.json");
  const child = spawn(process.execPath, [
    path.join(PLUGIN_DIR, "bin", "mcp-proxy.mjs"), "--cloud-config", cfg,
  ], { stdio: ["pipe", "pipe", "pipe"] });
  const out = [];
  child.stdout.on("data", (c) => out.push(c));
  child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize",
    params: { protocolVersion: "2025-03-26" } })}\n`);
  child.stdin.end();
  const code = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("subprocess timeout")), 5000);
    child.on("exit", (c) => { clearTimeout(timer); resolve(c); });
    child.on("error", reject);
  });
  assert.equal(code, 0);
  const lines = Buffer.concat(out).toString("utf8").trim().split("\n");
  assert.equal(lines.length, 1);
  const msg = JSON.parse(lines[0]);
  assert.equal(msg.result.protocolVersion, "2025-03-26");
  assert.equal(msg.result.serverInfo.name, "mqtt-agent-zcode");
});

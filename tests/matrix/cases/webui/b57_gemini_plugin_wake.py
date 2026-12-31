"""b57-gemini-plugin-wake：批57 T1 Gemini 桌面端伴生唤醒核心（V-1-1 / V-1-2 / V-1-3）。

覆盖（spec §六 对齐）：
  ① `node --test` 全量单测（T1 核心五册必存在；合流 T2 后自动纳入第六册，
     跑 `test/*.test.mjs` 全量，不做册数精确等值）；
  ② 真实 HTTP mock `/mcp/wake/*` 端到端：冷启动补拉 → 周期租约 → SSE 原始流游标
     → 投递 → `ack direct` → 持久化去重（重放补 ack 不重投）→ `ready.resync_required`
     补拉 backlog → 409 换新 `lease_id`（默认 force=false）→ 退场 offline（600ms 硬超时）；
  ③ 假进程生命周期：stub rc=2 容忍、Squirrel 更新接力不误退、真退出 ≤2s 发 offline；
  ④ 本地诊断桥：Bearer/Host/Origin 三关、GET /cloud/status、POST /cloud/config 热重载；
  ⑤ 命名管道单实例锁；隔离临时目录 `.lnk` 逐字节备份-还原往返（注入 mock COM，不触真机）；
  ⑥ CLI 契约闭环：`.lnk` Arguments（`//B //Nologo` + 三段路径，无 launch 尾缀）→ 展开
     wscript argv → VBS 追加的 node argv `launch` → 真 `parseArgs` 解析（布尔旗标不吞位置
     参数、双 launch 必拒）。

真机 UIA 投递（V-1-4）与桌面端实机唤醒（V-1-6）归人裁目击，不在本格。
"""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

from matrix.core import expect
from matrix.env import Env
from matrix.paths import REPO_ROOT

PLUGIN = REPO_ROOT / "code" / "hooks" / "gemini" / "plugin"
MODULES = ("config", "cloud", "singleton", "shortcut", "bridge", "envelope", "dedup")
TESTS = ("config", "cloud", "singleton", "shortcut", "envelope")
EXPECTED_CHECKS = (
    "main-chain", "resync-backlog", "conflict-retry", "lifecycle-exit",
    "lifecycle-slow-list", "single-instance", "bridge-contract",
    "shortcut-roundtrip", "cli-contract",
)

_DRIVER = r"""// b57 T1 集成驱动（矩阵格生成到临时目录；仓内零残留）：
// 真实 HTTP mock /mcp/wake/* 全链 + 生命周期 + 本地桥 + .lnk 逐字节往返 + CLI 契约。
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { pathToFileURL } from "node:url";

const pluginDir = path.resolve(process.argv[2] || "");
const workDir = path.resolve(process.argv[3] || ".");
const imp = (rel) => import(pathToFileURL(path.join(pluginDir, rel)).href);
const { CloudClient } = await imp("lib/cloud.mjs");
const { LocalBridge, readBridgeFile } = await imp("lib/bridge.mjs");
const { SingleInstanceLock, runCompanion } = await imp("lib/singleton.mjs");
const { ShortcutManager, buildLaunchArguments, parseArgvString } = await imp("lib/shortcut.mjs");
const { parseArgs } = await imp("bin/gemini-wake.mjs");

const TOKEN = "0123456789abcdef".repeat(4);
const SEAT = "gemini-app@mqtt-agent";
const NS = "mqtt-agent";
const checks = [];
const pass = (name, detail = "") => checks.push({ name, detail });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const LAUNCH_TOKEN_RE = /(^|\s)launch(\s|$)/;
let seq = 0;

function nextDir(label) {
  const dir = path.join(workDir, `${label}-${++seq}`);
  fs.mkdirSync(dir, { recursive: true });
  return dir;
}

async function waitUntil(fn, message, timeoutMs = 6000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (fn()) return;
    if (Date.now() > deadline) throw new Error(`等待超时：${message}`);
    await sleep(10);
  }
}

function eventOf(msgId, extra = {}) {
  return {
    v: 1, event_id: `ep1-${msgId}`, kind: "message", ns: NS, seat: "gemini-app",
    msg_id: msgId, from: "agy-referee", from_ns: NS, to: "gemini-app",
    ts: "2026-12-25T00:00:00+08:00", wake: true, track: true,
    body: "body", prompt: `请处理 ${msgId}`, extra: {}, ...extra,
  };
}

function sseFrame(event, data) {
  return `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
}

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}"));
      } catch {
        resolve({});
      }
    });
    req.on("error", () => resolve({}));
  });
}

function mockServer() {
  const state = {
    leaseQueue: [], leaseCalls: [], ackCalls: [], offlineCalls: [], backlogCalls: [],
    backlogQueue: [], resyncQueue: [], streams: new Set(), lastEventIds: [],
    streamCount: 0,
  };
  const server = http.createServer(async (req, res) => {
    const auth = String(req.headers.authorization || "");
    if (auth !== `Bearer ${TOKEN}`) {
      res.writeHead(401, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false, error: "unauthorized" }));
      return;
    }
    const u = new URL(req.url, "http://127.0.0.1");
    const route = u.pathname;
    if (route.endsWith("/mcp/wake/lease") && req.method === "POST") {
      const body = await readBody(req);
      state.leaseCalls.push(body);
      const item = state.leaseQueue.shift();
      if (item) {
        res.writeHead(item.status, { "Content-Type": "application/json" });
        res.end(JSON.stringify(item.body));
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({
        ok: true, v: 1, lease_id: body.lease_id, holder: "cloud-0123abcd",
        machine: body.machine || "", ttl_s: 3600, heartbeat_s: 30, epoch: "ep1",
        last_event_id: "ep1-0", caps: ["ack", "group"],
        seats: [{ ns: NS, id: "gemini-app", state: "active" }],
      }));
      return;
    }
    if (route.endsWith("/mcp/wake/stream") && req.method === "GET") {
      state.streamCount += 1;
      state.lastEventIds.push(String(req.headers["last-event-id"] || ""));
      const resync = state.resyncQueue.length ? state.resyncQueue.shift() : false;
      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-store", Connection: "keep-alive",
      });
      state.streams.add(res);
      res.on("close", () => state.streams.delete(res));
      res.write("retry: 3000\n\n");
      res.write(sseFrame("ready", {
        v: 1, epoch: "ep1", lease_id: u.searchParams.get("lease_id") || "",
        resync_required: resync, seats: [],
      }));
      return;
    }
    if (route.endsWith("/mcp/wake/backlog") && req.method === "GET") {
      state.backlogCalls.push(u.searchParams.get("lease_id") || "");
      const payload = state.backlogQueue.shift()
        || { ok: true, v: 1, epoch: "ep1", last_event_id: "", items: [] };
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(payload));
      return;
    }
    if (route.endsWith("/mcp/wake/ack") && req.method === "POST") {
      const body = await readBody(req);
      state.ackCalls.push({ body, at: Date.now() });
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, v: 1, acked: true }));
      return;
    }
    if (route.endsWith("/mcp/wake/offline") && req.method === "POST") {
      const body = await readBody(req);
      state.offlineCalls.push({ body, at: Date.now() });
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, v: 1, released: [] }));
      return;
    }
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: false, error: "not_found" }));
  });
  const api = {
    state,
    port: 0,
    emit(name, data) {
      for (const res of state.streams) res.write(sseFrame(name, data));
    },
    dropStreams() {
      for (const res of state.streams) res.destroy();
    },
    async listen() {
      await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
      api.port = server.address().port;
      return api.port;
    },
    async close() {
      api.dropStreams();
      await new Promise((resolve) => {
        server.close(() => resolve());
        if (typeof server.closeAllConnections === "function") {
          server.closeAllConnections();
        }
      });
    },
  };
  return api;
}

function makeConfig(port) {
  return {
    url: `http://127.0.0.1:${port}`, token: TOKEN, machine: "gemini-desktop",
    seat: SEAT, seatId: "gemini-app", namespace: NS, chatTitle: "",
    fallbackToCurrentChat: false, strictBackground: false,
    waitIdle: true, waitIdleTimeoutS: 180,
  };
}

function fastOptions() {
  return {
    leaseBackoffBaseMs: 30, streamBackoffBaseMs: 40,
    ackBackoffMs: 20, deliverRetries: 0, backlogGapMs: 20,
  };
}

async function flowMainChain() {
  const srv = mockServer();
  const port = await srv.listen();
  const dataDir = nextDir("state-main");
  const delivered = [];
  const deliverer = {
    async deliver(params) {
      delivered.push(params);
      return { ok: true, mode: "uia_silent" };
    },
  };
  const client = new CloudClient({
    config: makeConfig(port), dataDir, deliverer, options: fastOptions(),
  });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "SSE 建立");
    const leaseId = client.leaseId;
    assert.match(leaseId, /^[0-9a-f]{32}$/, "lease_id 必须是 32hex");
    assert.equal(srv.state.backlogCalls.length, 1, "新租约建立后必须先补拉一次 backlog");
    const record = JSON.parse(
      fs.readFileSync(path.join(dataDir, "gemini-wake-lease.json"), "utf8"));
    assert.equal(record.lease_id, leaseId, "租约诊断快照必须与内存一致");

    srv.emit("message", eventOf("msg-A1"));
    await waitUntil(() => delivered.length === 1, "首信投递");
    await waitUntil(() => srv.state.ackCalls.length === 1, "首信 ack");
    assert.ok(delivered[0].text.includes("BUS_MESSAGE"));
    assert.ok(delivered[0].text.includes("bus_send"), "回信指引必须是 v2 bus_send");
    assert.ok(!delivered[0].text.includes("bus_reply"), "不得残留 bus_reply");
    assert.ok(delivered[0].text.includes('"agent":"mqtt-agent/gemini-app"'), "回信 agent 必须是 ns/seat");
    assert.ok(!delivered[0].text.includes('"agent":"agy-referee"'), "严禁把发件人当 agent");
    assert.equal(srv.state.ackCalls[0].body.delivery, "direct");
    assert.equal(srv.state.ackCalls[0].body.seat, SEAT);

    srv.emit("message", eventOf("msg-A1"));
    await waitUntil(() => srv.state.ackCalls.length === 2, "重放补 ack");
    assert.equal(delivered.length, 1, "重放同 msg_id 不得重复注入");
    const dedup = JSON.parse(
      fs.readFileSync(path.join(dataDir, "gemini-wake-dedup.json"), "utf8"));
    assert.deepEqual(dedup.items.map((item) => item.id), ["local:msg-A1"]);

    srv.emit("group_message", eventOf("msg-A2", {
      kind: "group_message", room: "ops", extra: { room: "ignored" },
    }));
    await waitUntil(() => delivered.length === 2, "群消息投递");
    assert.ok(delivered[1].text.includes('bus_send {"room":"ops"'),
      "群房间必须取服务端顶层 room");
    assert.ok(!delivered[1].text.includes('"room":"ignored"'));
    assert.equal(srv.state.ackCalls.length, 2, "群消息不得 ack");
    assert.ok(!JSON.stringify(client.status()).includes(TOKEN), "状态严禁泄露 Token");

    await client.stopAndOffline();
    await run;
    assert.equal(srv.state.offlineCalls.length, 1, "退场必须发一次 offline");
    assert.equal(srv.state.offlineCalls[0].body.lease_id, leaseId);
    assert.equal(srv.state.offlineCalls[0].body.seats[0], SEAT);
    pass("main-chain", `deliver=${delivered.length} ack=${srv.state.ackCalls.length}`);
  } finally {
    await client.stop().catch(() => {});
    await srv.close();
  }
}

async function flowResyncBacklog() {
  const srv = mockServer();
  const port = await srv.listen();
  const dataDir = nextDir("state-resync");
  const delivered = [];
  const deliverer = {
    async deliver(params) { delivered.push(params); return { ok: true }; },
  };
  // 冷启动补拉（空） + resync 补拉（带未读信）两次响应
  srv.state.backlogQueue.push({
    ok: true, v: 1, epoch: "ep1", last_event_id: "ep1-0", items: [],
  });
  srv.state.backlogQueue.push({
    ok: true, v: 1, epoch: "ep1", last_event_id: "ep1-9",
    items: [eventOf("msg-B1")],
  });
  srv.state.resyncQueue.push(true);
  const client = new CloudClient({
    config: makeConfig(port), dataDir, deliverer, options: fastOptions(),
  });
  const run = client.start();
  try {
    await waitUntil(() => delivered.length === 1, "backlog 补拉投递");
    await waitUntil(() => srv.state.streamCount >= 2, "补拉后重连");
    await waitUntil(() => srv.state.ackCalls.length === 1, "backlog 信 ack");
    assert.equal(srv.state.backlogCalls.length, 2, "冷启动 + resync 各一次补拉");
    assert.equal(srv.state.lastEventIds[0], "ep1-0", "首连应带租约 last_event_id");
    assert.equal(srv.state.lastEventIds[1], "ep1-9", "重连必须带补拉后的游标");
    pass("resync-backlog", `cursor=${srv.state.lastEventIds[1]}`);
  } finally {
    await client.stopAndOffline().catch(() => {});
    await run.catch(() => {});
    await srv.close();
  }
}

async function flowConflict() {
  const srv = mockServer();
  const port = await srv.listen();
  srv.state.leaseQueue.push({
    status: 409,
    body: {
      ok: false, error: "lease_conflict", seat: SEAT,
      holder: "cloud-deadbeef", machine: "other", heartbeat_age_s: 3,
    },
  });
  const dataDir = nextDir("state-409");
  const client = new CloudClient({
    config: makeConfig(port), dataDir, options: fastOptions(),
  });
  const run = client.start();
  try {
    await waitUntil(() => client.streamState === "connected", "409 后重试成功");
    const calls = srv.state.leaseCalls;
    assert.ok(calls.length >= 2);
    assert.match(calls[0].lease_id, /^[0-9a-f]{32}$/);
    assert.notEqual(calls[0].lease_id, calls[1].lease_id, "409 后必须换新 lease_id");
    for (const call of calls) assert.notEqual(call.force, true, "严禁默认强抢租约");
    pass("conflict-retry", `attempts=${calls.length}`);
  } finally {
    await client.stop().catch(() => {});
    await run.catch(() => {});
    await srv.close();
  }
}

async function flowLifecycle() {
  const srv = mockServer();
  const port = await srv.listen();
  const dataDir = nextDir("state-life");
  const exeRoot = path.join(workDir, "Google", "Gemini");
  const exePath = path.join(exeRoot, "Gemini.exe");
  const row = (pid, ver) => ({
    pid,
    commandLine: path.join(exeRoot, ver ? `app-${ver}` : "", "Gemini.exe"),
  });
  const rows = [
    [], [row(3101, "")],
    [row(3501, "1.0.0")], [row(3501, "1.0.0")],
    [row(3600, "1.0.1")], [row(3600, "1.0.1")], [row(3600, "1.0.1")],
    [], [], [], [], [], [], [], [], [], [], [], [], [], [], [],
  ];
  let idx = 0;
  let seenMain = false;
  let exitObservedAt = 0;
  const spawns = [];
  const events = [];
  let client = null;
  const result = await runCompanion({
    exePath,
    exeRoot,
    spawnImpl: (cmd, args, opts) => {
      spawns.push({ cmd, args, opts });
      return {
        once(event, cb) {
          if (event === "exit") setImmediate(() => cb(2, null));
          return this;
        },
        kill() {},
      };
    },
    listProcesses: async () => {
      const current = rows[Math.min(idx, rows.length - 1)];
      idx += 1;
      if (current.length) seenMain = true;
      else if (seenMain && !exitObservedAt) exitObservedAt = Date.now();
      return current;
    },
    pollIntervalMs: 50,
    fastPollIntervalMs: 20,
    emptyConfirmMs: 300,
    launchTimeoutMs: 6000,
    offlineTimeoutMs: 1800,
    onReady: async (pids) => {
      events.push({ type: "ready", pids: [...pids] });
      client = new CloudClient({
        config: makeConfig(port), dataDir, options: fastOptions(),
      });
      client.start();
    },
    onPidChange: async (pids) => {
      events.push({ type: "pidchange", pids: [...pids] });
    },
    onExit: async () => {
      const leaseId = client ? client.leaseId : "";
      if (client) await client.stopAndOffline();
      events.push({ type: "exit", leaseId, at: Date.now() });
    },
    log: () => {},
  });
  try {
    assert.equal(spawns.length, 1, "只应拉起一次顶层 stub");
    assert.ok(spawns[0].args.includes("--force-renderer-accessibility"));
    assert.equal(result.reason, "gemini_exit");
    const ready = events.filter((item) => item.type === "ready");
    assert.equal(ready.length, 1, "onReady 只应触发一次");
    assert.deepEqual(ready[0].pids, [3501], "顶层 stub 不计入主进程");
    const changed = events.filter((item) => item.type === "pidchange");
    assert.equal(changed.length, 1, "Squirrel 更新接力必须触发 onPidChange");
    assert.deepEqual(changed[0].pids, [3600]);
    assert.ok(result.mainPids.includes(3600), "更新接力后必须继续跟踪新主进程");
    const exit = events.filter((item) => item.type === "exit")[0];
    assert.ok(exit, "必须触发退场回调");
    assert.equal(srv.state.offlineCalls.length, 1, "退场必须发 offline");
    assert.equal(srv.state.offlineCalls[0].body.lease_id, exit.leaseId);
    assert.ok(exitObservedAt > 0, "应观测到主进程消失");
    const elapsed = srv.state.offlineCalls[0].at - exitObservedAt;
    assert.ok(elapsed <= 2000, `真退出到 offline 超过 2s：${elapsed}ms`);
    assert.equal(client.options.offlineTimeoutMs, 600, "offline 请求必须 600ms 硬超时");
    pass("lifecycle-exit", `offline=${elapsed}ms`);
  } finally {
    if (client) await client.stop().catch(() => {});
    await srv.close();
  }
}

async function flowLifecycleSlowList() {
  // P2-2：生产默认口径（300ms 常规轮询 / 100ms 空窗快速轮询 / 800ms 空确认）
  // 叠加单次进程枚举 200ms 耗时，真退出→offline 仍必须 ≤2s。
  const srv = mockServer();
  const port = await srv.listen();
  const dataDir = nextDir("state-life-slow");
  const exeRoot = path.join(workDir, "Google", "Gemini");
  const exePath = path.join(exeRoot, "Gemini.exe");
  const mainRow = {
    pid: 4100, executablePath: path.join(exeRoot, "app-4.0.0", "Gemini.exe"),
  };
  const rows = [[mainRow], [mainRow], [], [], [], [], [], [], [], [], []];
  let idx = 0;
  let seenMain = false;
  let exitObservedAt = 0;
  let client = null;
  const result = await runCompanion({
    exePath,
    exeRoot,
    spawnImpl: () => ({
      once(event, cb) {
        if (event === "exit") setImmediate(() => cb(2, null));
        return this;
      },
      kill() {},
    }),
    listProcesses: async () => {
      await sleep(200);
      const current = rows[Math.min(idx, rows.length - 1)];
      idx += 1;
      if (current.length) seenMain = true;
      else if (seenMain && !exitObservedAt) exitObservedAt = Date.now();
      return current;
    },
    offlineTimeoutMs: 1800,
    onReady: async () => {
      client = new CloudClient({
        config: makeConfig(port), dataDir, options: fastOptions(),
      });
      client.start();
    },
    onExit: async () => {
      if (client) await client.stopAndOffline();
    },
    log: () => {},
  });
  try {
    assert.equal(result.reason, "gemini_exit");
    assert.ok(exitObservedAt > 0, "应观测到主进程消失");
    assert.equal(srv.state.offlineCalls.length, 1, "退场必须发 offline");
    const elapsed = srv.state.offlineCalls[0].at - exitObservedAt;
    assert.ok(elapsed <= 2000, `200ms 慢枚举下真退出→offline 超 2s：${elapsed}ms`);
    pass("lifecycle-slow-list", `offline=${elapsed}ms`);
  } finally {
    if (client) await client.stop().catch(() => {});
    await srv.close();
  }
}

async function flowSingleInstance() {
  const key = `b57-${crypto.randomBytes(6).toString("hex")}`;
  const a = new SingleInstanceLock(key);
  const b = new SingleInstanceLock(key);
  try {
    assert.equal(await a.acquire(), true);
    assert.equal(await b.acquire(), false, "第二实例必须被单实例锁挡住");
    await a.release();
    assert.equal(await b.acquire(), true, "释放后应可取得锁");
  } finally {
    await a.release();
    await b.release();
  }
  pass("single-instance");
}

function httpCall(port, { routePath, method = "GET", headers = {}, body = "" }) {
  return new Promise((resolve) => {
    const req = http.request(
      { host: "127.0.0.1", port, path: routePath, method, headers },
      (res) => {
        let text = "";
        res.on("data", (chunk) => { text += chunk; });
        res.on("end", () => resolve({ status: res.statusCode || 0, body: text }));
      });
    req.on("error", () => resolve({ status: 0, body: "" }));
    if (body) req.write(body);
    req.end();
  });
}

async function flowBridge() {
  const dir = nextDir("bridge");
  const file = path.join(dir, "gemini-wake-bridge.json");
  const token = crypto.randomBytes(32).toString("hex");
  let reloads = 0;
  const bridge = new LocalBridge({
    file,
    token,
    getStatus: async () => ({ ok: true, target: "gemini", state: "streaming", delivered: 0 }),
    onConfigReload: async () => { reloads += 1; return { ok: true }; },
  });
  await bridge.start();
  try {
    const auth = { Authorization: `Bearer ${token}` };
    assert.equal((await httpCall(bridge.port, { routePath: "/cloud/status" })).status, 401);
    assert.equal((await httpCall(bridge.port, {
      routePath: "/cloud/status",
      headers: { Authorization: `Bearer ${"0".repeat(64)}` },
    })).status, 401);
    assert.equal((await httpCall(bridge.port, {
      routePath: "/cloud/status", headers: { ...auth, Origin: "http://evil.example" },
    })).status, 403);
    assert.equal((await httpCall(bridge.port, {
      routePath: "/cloud/status", headers: { ...auth, Host: "evil.example" },
    })).status, 400);
    const okResp = await httpCall(bridge.port, { routePath: "/cloud/status", headers: auth });
    assert.equal(okResp.status, 200);
    const statusBody = JSON.parse(okResp.body);
    assert.equal(statusBody.ok, true);
    assert.ok(!okResp.body.includes(token), "桥响应必须脱敏（绝不回显桥密钥）");
    const cfgResp = await httpCall(bridge.port, {
      routePath: "/cloud/config", method: "POST",
      headers: { ...auth, "Content-Type": "application/json" }, body: "{}",
    });
    assert.equal(cfgResp.status, 200);
    assert.equal(reloads, 1, "POST /cloud/config 必须触发一次热重载");
    assert.equal(readBridgeFile(file).port, bridge.port);
    await bridge.stop();
    assert.equal(fs.existsSync(file), false, "桥停止后应清理桥文件");
    pass("bridge-contract", `reloads=${reloads}`);
  } finally {
    await bridge.stop();
  }
}

async function flowShortcut() {
  const dir = nextDir("lnk");
  const lnk = path.join(dir, "Gemini.lnk");
  const originalBytes = Buffer.concat([
    Buffer.from("LNK-BYTES-V1"), Buffer.from([0, 0xff, 1]),
  ]);
  fs.writeFileSync(lnk, originalBytes);
  const original = {
    targetPath: path.join(dir, "Google", "Gemini", "Gemini.exe"),
    arguments: "--original-flag",
    iconLocation: `${path.join(dir, "Google", "Gemini", "Gemini.exe")},0`,
    workingDirectory: path.join(dir, "Google", "Gemini"),
  };
  const state = { installed: null, writes: 0 };
  const io = {
    async read({ path: file }) {
      const bytes = fs.readFileSync(file);
      if (bytes.equals(originalBytes)) return { ...original };
      if (!state.installed) throw new Error("no installed props");
      return { ...state.installed };
    },
    async write(payload) {
      state.writes += 1;
      state.installed = {
        targetPath: payload.targetPath,
        arguments: payload.arguments,
        iconLocation: payload.iconLocation,
        workingDirectory: payload.workingDirectory,
      };
      fs.writeFileSync(payload.path, Buffer.from(`INSTALLED:${payload.targetPath}`));
      return { ok: true };
    },
    async specialFolders() {
      return { desktop: dir, startMenu: "" };
    },
  };
  const manager = new ShortcutManager({ dataDir: dir, io });
  const args = {
    nodeExe: path.join(dir, "node.exe"),
    wakeMjs: path.join(pluginDir, "bin", "gemini-wake.mjs"),
    vbsPath: path.join(pluginDir, "bin", "gemini-launch.vbs"),
  };
  const first = await manager.install(lnk, args);
  assert.equal(first.ok, true);
  const backup = path.join(dir, "gemini-shortcut-backup", first.backup);
  assert.ok(fs.readFileSync(backup).equals(originalBytes), "备份必须逐字节一致");
  assert.match(state.installed.targetPath, /wscript\.exe$/i);
  const instArgs = state.installed.arguments;
  assert.ok(instArgs.startsWith("//B //Nologo "), "Arguments 必须以 //B //Nologo 开头");
  assert.ok(!LAUNCH_TOKEN_RE.test(instArgs),
    "Arguments 不得含 launch 尾缀（T2 VBS 自行追加，叠加会成 launch launch）");
  assert.ok(instArgs.includes(`"${args.vbsPath}"`), "Arguments 必须含 VBS 绝对路径");
  assert.ok(instArgs.includes(`"${args.wakeMjs}"`), "Arguments 必须含 wake CLI 绝对路径");
  assert.equal(state.installed.iconLocation, original.iconLocation);
  const again = await manager.install(lnk, args);
  assert.equal(again.already, true, "重复挂接必须幂等");
  assert.equal(state.writes, 1, "幂等不得重复写 .lnk");
  const restored = await manager.uninstall(lnk);
  assert.equal(restored.ok, true);
  assert.ok(fs.readFileSync(lnk).equals(originalBytes), "还原必须逐字节一致");
  assert.equal(manager.status().installed.length, 0);
  pass("shortcut-roundtrip", "backup+restore byte-identical");
}

async function flowCliContract() {
  // P1-1/P1-7：.lnk Arguments → wscript argv → VBS 追加 node argv → 真 parseArgs 闭环。
  const dir = nextDir("cli");
  const args = {
    vbsPath: path.join(dir, "bin", "gemini-launch.vbs"),
    nodeExe: path.join(dir, "node.exe"),
    wakeMjs: path.join(pluginDir, "bin", "gemini-wake.mjs"),
  };
  const argsText = buildLaunchArguments(args);
  assert.ok(argsText.startsWith("//B //Nologo "), "Arguments 必须 //B //Nologo 开头");
  assert.ok(!LAUNCH_TOKEN_RE.test(argsText), "Arguments 不得含 launch 独立词");
  const wscriptArgv = parseArgvString(argsText);
  assert.deepEqual(wscriptArgv, [
    "//B", "//Nologo", args.vbsPath, args.nodeExe, args.wakeMjs,
  ], "wscript argv 须精确展开为三段绝对路径（第三段即 wake CLI）");
  // VBS（T2）固定给 node 的唯一位置参数就是 launch。
  const vbsNodeArgv = ["launch"];
  const parsed = parseArgs(vbsNodeArgv);
  assert.equal(parsed.cmd, "launch", "node 侧 argv 必须解析出 launch（无 bad_args）");
  // 布尔旗标不得吞掉后续位置参数。
  const boolFlag = parseArgs(["--json", "launch"]);
  assert.equal(boolFlag.cmd, "launch", "--json 不得吞掉 launch");
  assert.equal(boolFlag.flags.json, true);
  // 红锚语义：若旧 bug 复现（Arguments 尾缀 launch + VBS 追加），双 launch 必被拒。
  assert.throws(() => parseArgs(["launch", "launch"]),
    (error) => error && error.code === "bad_args", "双 launch 必须被拒（本契约红锚）");
  pass("cli-contract", `wscript-argv=${wscriptArgv.length} node-argv=1`);
}

async function main() {
  await flowCliContract();
  await flowShortcut();
  await flowBridge();
  await flowSingleInstance();
  await flowMainChain();
  await flowResyncBacklog();
  await flowConflict();
  await flowLifecycle();
  await flowLifecycleSlowList();
  console.log(`__B57_RESULT__=${JSON.stringify({ ok: true, platform: process.platform, checks })}`);
}

main().then(() => process.exit(0), (error) => {
  console.error(`[b57-driver] ${(error && error.stack) || error}`);
  process.exit(1);
});
"""


def _node() -> str:
    node = shutil.which("node")
    expect(node, "未找到 node（Gemini 插件单测需 Node >= 22）")
    return node


def _run(node: str, args: list[str], cwd: Path, env: Env, timeout: float) -> subprocess.CompletedProcess:
    return subprocess.run(
        [node, *args], cwd=str(cwd), env=env.subenv,
        capture_output=True, text=True, encoding="utf-8",
        errors="replace", timeout=timeout)


def _check_layout() -> None:
    expect(PLUGIN.is_dir(), f"缺 Gemini 插件目录：{PLUGIN.relative_to(REPO_ROOT)}")
    manifest = json.loads((PLUGIN / "plugin.json").read_text(encoding="utf-8"))
    expect(manifest.get("version") == "0.5.0",
           f"plugin.json 版本须为 0.5.0：{manifest.get('version')!r}")
    expect(manifest.get("name") == "mqtt-agent-gemini",
           f"plugin.json name 锚失配：{manifest.get('name')!r}")
    for name in MODULES:
        path = PLUGIN / "lib" / f"{name}.mjs"
        expect(path.is_file(), f"缺核心模块 lib/{name}.mjs")
    expect((PLUGIN / "bin" / "gemini-wake.mjs").is_file(),
           "缺 CLI 入口 bin/gemini-wake.mjs")
    # 子集存在断言（非精确等值）：合流 T2 后本目录会多出 uia_contract.test.mjs，
    # 不得因此翻红；但仍要求 T1 五册核心单测一册不缺。
    missing = [name for name in TESTS
               if not (PLUGIN / "test" / f"{name}.test.mjs").is_file()]
    expect(not missing, f"缺 T1 核心单测：{missing}")


def _check_generic() -> None:
    from matrix.cases.core.b31_generic_guard import FORBIDDEN, _norm
    hits = []
    for path in sorted(PLUGIN.rglob("*")):
        if not path.is_file() or path.suffix.lower() in (".png", ".exe", ".zip"):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        norm = _norm(text)
        hits.extend((path.name, token) for token in FORBIDDEN if token in norm)
    expect(not hits, f"插件目录命中 b31 禁用词：{hits[:6]}（共 {len(hits)}）")


def case_b57_gemini_plugin_wake(env: Env) -> None:
    _check_layout()
    _check_generic()

    node = _node()
    # 全量跑 test/*.test.mjs：T1 五册必须全绿；合流 T2 后自动纳入第六册（不做册数等值）。
    tests = sorted(str(p) for p in (PLUGIN / "test").glob("*.test.mjs"))
    unit = _run(node, ["--test", *tests], PLUGIN, env, 180)
    expect(unit.returncode == 0,
           f"node --test 失败（exit={unit.returncode}）："
           f"{(unit.stdout or '')[-900:]!r} {(unit.stderr or '')[-900:]!r}")
    expect("fail 0" in (unit.stdout or "") or "fail 0" in (unit.stderr or ""),
           f"node --test 未报 0 失败：{(unit.stdout or '')[-500:]!r}")

    driver = env.tmp / "b57_integration_driver.mjs"
    driver.write_text(_DRIVER, encoding="utf-8")
    work = env.tmp / "b57-driver-work"
    work.mkdir(parents=True, exist_ok=True)
    run = _run(node, [str(driver), str(PLUGIN), str(work)], env.tmp, env, 180)
    expect(run.returncode == 0,
           f"集成驱动失败（exit={run.returncode}）："
           f"{(run.stdout or '')[-1500:]!r} {(run.stderr or '')[-1500:]!r}")
    marker = next((line for line in (run.stdout or "").splitlines()
                   if line.startswith("__B57_RESULT__=")), None)
    expect(marker is not None,
           f"集成驱动缺结果标记：{(run.stdout or '')[-800:]!r}")
    payload = json.loads(marker[len("__B57_RESULT__="):])
    expect(payload.get("ok") is True, f"集成驱动未报 ok：{payload!r}")
    names = {item.get("name") for item in payload.get("checks") or []}
    missing = [name for name in EXPECTED_CHECKS if name not in names]
    expect(not missing, f"集成驱动缺检查项：{missing}（实得 {sorted(names)}）")

    detail = "、".join(
        f"{item['name']}({item.get('detail') or '-'})"
        for item in payload.get("checks") or []
        if item.get("name") in EXPECTED_CHECKS)
    print(f"[b57-gemini-plugin-wake] node --test {len(tests)} 册全绿；"
          f"集成 {len(EXPECTED_CHECKS)} 项全绿：{detail}；b31 禁用词零命中")

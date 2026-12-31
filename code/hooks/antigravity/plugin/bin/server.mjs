#!/usr/bin/env node
// mqtt-agent Antigravity 单插件入口（批47 T1 / 契约 A）：
//   正面：Stdio MCP JSON-RPC 代理（透传云端 /mcp 4 工具）
//   背面：云端 /mcp/wake/* 租约 + SSE + IdleGate + agentapi 投递
//   本地：127.0.0.1 回环桥（/cloud/*）供 hooks 与 agentc wake agy-sync 调用
// stdout 只用于 MCP JSON-RPC；诊断只走 stderr（仅 ANTIGRAVITY_WAKE_DEBUG=1）。

import path from "node:path";
import { createBridge } from "../lib/bridge.mjs";
import { CloudClient } from "../lib/cloud_sse.mjs";
import { coldWaitMsFor } from "../lib/lease_guard.mjs";
import {
  BRIDGE_FILE, CLOUD_CONFIG_FILE, CLOUD_DEFAULTS, resolveStateDir,
} from "../lib/config.mjs";
import { McpProxy, attachStdioProxy } from "../lib/mcp_proxy.mjs";

const debug = process.env.ANTIGRAVITY_WAKE_DEBUG === "1";
const log = (line) => { if (debug) { try { process.stderr.write(`[agy-wake] ${line}\n`); } catch { /* ignore */ } } };

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i += 1) {
    const key = argv[i];
    const next = argv[i + 1];
    if (key === "--cloud-config" && next) { out.cloudConfigFile = next; i += 1; }
    else if (key === "--bridge-file" && next) { out.bridgeFile = next; i += 1; }
    else if (key === "--data-dir" && next) { out.dataDir = next; i += 1; }
    else if (key === "--options" && next) { out.optionsJson = next; i += 1; }
  }
  return out;
}

function parseOptions(raw) {
  if (!raw) return {};
  try {
    const value = JSON.parse(raw);
    return value && typeof value === "object" && !Array.isArray(value) ? value : {};
  } catch {
    return {};
  }
}

const args = parseArgs(process.argv.slice(2));
const stateDir = resolveStateDir({ dataDir: args.dataDir });
const cloudConfigFile = args.cloudConfigFile
  ? path.resolve(args.cloudConfigFile) : path.join(stateDir, CLOUD_CONFIG_FILE);
const bridgeFile = args.bridgeFile
  ? path.resolve(args.bridgeFile) : path.join(stateDir, BRIDGE_FILE);
const options = {
  ...CLOUD_DEFAULTS,
  ...parseOptions(process.env.ANTIGRAVITY_WAKE_OPTIONS),
  ...parseOptions(args.optionsJson),
};

const client = new CloudClient({
  cloudConfigFile, dataDir: stateDir, options, env: process.env, log,
});
const proxy = new McpProxy({ getConfig: () => client.config, options, bridgeFile });
let bridge = null;
let stopping = false;

async function shutdown(code = 0) {
  if (stopping) return;
  stopping = true;
  const coldWaitMs = coldWaitMsFor(client);
  const offlineTimeoutMs = 400;
  try {
    await Promise.race([
      client.fireOffline({ waitMs: 150, coldWaitMs, offlineTimeoutMs }),
      new Promise((r) => setTimeout(r, coldWaitMs + offlineTimeoutMs + 200)),
    ]);
  } catch { /* ignore */ }
  try { client.close(); } catch { /* ignore */ }
  try { if (bridge) await bridge.close(); } catch { /* ignore */ }
  process.exit(code);
}

process.on("SIGINT", () => { void shutdown(0); });
process.on("SIGTERM", () => { void shutdown(0); });
process.on("uncaughtException", (error) => { log(`uncaught:${error && error.name ? error.name : "error"}`); });
process.on("unhandledRejection", (error) => { log(`unhandled:${error && error.name ? error.name : "error"}`); });
process.stdout.on("error", () => { /* EPIPE：客户端关闭 */ });

async function main() {
  client.start();
  try {
    bridge = await createBridge({ client, bridgeFile, log });
  } catch (error) {
    log(`bridge_start_failed:${error && error.code ? error.code : "error"}`);
    await shutdown(1);
    return;
  }
  log(`bridge_listening pid=${process.pid} port=${bridge.port}`);
  await attachStdioProxy(proxy, {
    input: process.stdin, output: process.stdout,
    onClose: () => { void shutdown(0); },
  });
}

void main();

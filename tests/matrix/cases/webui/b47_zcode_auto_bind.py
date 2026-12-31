"""b47-zcode-auto-bind：批47 T2 ZCode v0.4.1 无感自动切绑 + 启动 forbidden 验活
+ 多席 connect 过滤 + hook fail-open + 批46 P3 字节/URL 回归（V-2-1..V-2-4）。

黑盒口径：Node 子进程载入真实 `code/hooks/zcode/plugin/index.js`（mock ctx.sessions）
与真实 `hooks/post-tool.mjs`，契约 A stub 云端（真实 http.createServer）覆盖
自动切绑异步队列/防误抢/force 拒绝/409 不脏写/stale 不租约/connect 过滤；
另起真 `webui_server`（wake 基座）+ Node 插件 + 真实 PostToolUse hook 实弹闭环。
含 2 组真红变异（受 skip_mutations() 门控）。
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR
from matrix.tiers import skip_mutations

_HARNESS = r'''import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { pathToFileURL } from "node:url";

const [pluginDir, workDir] = process.argv.slice(2);
const checks = [];
const failures = [];
function ck(cond, name) { if (cond) checks.push(name); else failures.push(name); }
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 3000, step = 10) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error("waitFor timeout");
    await wait(step);
  }
}
const token = "c".repeat(64);
const ns = "b47ns";
const seat = (id) => `${id}@${ns}`;
const st = {
  epoch: "e4700001", leaseId: null, leases: [], streams: [], requests: [],
  conflictSeat: null, seq: 0,
};
const server = http.createServer((req, res) => {
  const u = new URL(req.url, "http://127.0.0.1");
  const chunks = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", () => {
    let body = null;
    if (chunks.length) {
      try { body = JSON.parse(Buffer.concat(chunks).toString("utf8")); } catch { body = null; }
    }
    st.requests.push({ method: req.method, path: u.pathname, body });
    const json = (code, obj) => {
      res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify(obj));
    };
    if (req.headers.authorization !== `Bearer ${token}`) {
      json(401, { ok: false, error: "unauthorized" }); return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
      st.leases.push(body || {});
      const seats = Array.isArray(body?.seats) ? body.seats : [];
      if (st.conflictSeat && seats.includes(st.conflictSeat) && body?.force !== true) {
        json(409, { ok: false, error: "lease_conflict", seat: st.conflictSeat,
          holder: "cloud-deadbeef", machine: "other", heartbeat_age_s: 3 }); return;
      }
      const leaseId = body?.lease_id || crypto.randomBytes(16).toString("hex");
      st.leaseId = leaseId;
      json(200, { ok: true, v: 1, lease_id: leaseId,
        holder: `cloud-${leaseId.slice(0, 8)}`, machine: body?.machine || "m1",
        ttl_s: 5, heartbeat_s: 10, epoch: st.epoch, last_event_id: `${st.epoch}-0`,
        seats: seats.map((key) => { const at = key.indexOf("@");
          return { id: key.slice(0, at), ns: key.slice(at + 1), state: "active" }; }),
        warnings: [], caps: ["ack", "group"] });
      return;
    }
    if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
      const leaseId = u.searchParams.get("lease_id");
      if (!st.leaseId || st.leaseId !== leaseId) {
        json(404, { ok: false, error: "unknown_lease" }); return;
      }
      res.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-store", "X-Accel-Buffering": "no" });
      const stream = { res, leaseId };
      st.streams.push(stream);
      res.write(`event: ready\ndata: ${JSON.stringify({ v: 1, epoch: st.epoch,
        lease_id: leaseId, resync_required: false, seats: [] })}\n\n`);
      res.on("close", () => { const i = st.streams.indexOf(stream);
        if (i >= 0) st.streams.splice(i, 1); });
      return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
      json(200, { ok: true, v: 1, acked: true, duplicate: false }); return;
    }
    if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
      json(200, { ok: true, v: 1, epoch: st.epoch,
        last_event_id: `${st.epoch}-${st.seq}`, items: [] }); return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
      json(200, { ok: true, v: 1, released: body?.seats || [] }); return;
    }
    json(404, { ok: false, error: "not_found" });
  });
});
const port = await new Promise((resolve) =>
  server.listen(0, "127.0.0.1", () => resolve(server.address().port)));
const cloudBase = `http://127.0.0.1:${port}`;
function emit(event, data) {
  st.seq += 1;
  const line = `id: ${st.epoch}-${st.seq}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const s of [...st.streams]) { try { s.res.write(line); } catch { /* closed */ } }
}
function closeStreams() {
  for (const s of [...st.streams]) { try { s.res.destroy(); } catch { /* ignore */ } }
  st.streams = [];
}

const sess = { status: new Map(), errors: new Map(), calls: [] };
const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.4.1", path: workDir, dataPath: workDir },
  sessions: {
    async readSession(input) {
      if (sess.errors.has(input.sessionId)) throw sess.errors.get(input.sessionId);
      return { view: "summary", summary: { sessionId: input.sessionId,
        status: sess.status.get(input.sessionId) || "idle" } };
    },
    async sendToSession(input) {
      sess.calls.push({ ...input });
      return { admission: "accepted", delivery: "start_now" };
    },
  },
};
function extError(code, message) {
  const e = new Error(message || code); e.code = code; return e;
}
const home = path.join(workDir, "home");
const bridgeFile = path.join(home, ".mqtt-agent", "zcode-wake-bridge.json");
const cloudFile = path.join(workDir, "cloud.json");
fs.mkdirSync(path.dirname(bridgeFile), { recursive: true });
fs.writeFileSync(cloudFile, JSON.stringify({
  version: 1, url: cloudBase, token, machine: "m1",
  seats: {
    [seat("s-live")]: { sessionId: "sess-live", waitIdle: true, waitIdleTimeoutS: 120 },
    [seat("s-ghost")]: { sessionId: "sess-ghost", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s-busy")]: { sessionId: "sess-busy", waitIdle: false, waitIdleTimeoutS: 300 },
    [seat("s-stale")]: { sessionId: "sess-stale", waitIdle: true, waitIdleTimeoutS: 300 },
    [seat("s-conf")]: { sessionId: "sess-conf", waitIdle: true, waitIdleTimeoutS: 300 },
  },
}, null, 2));
sess.errors.set("sess-ghost", extError("forbidden", "Target is outside the trusted scope"));
sess.errors.set("sess-stale", extError("forbidden", "Target is outside the trusted scope"));
sess.errors.set("sess-conf", extError("forbidden", "Target is outside the trusted scope"));
sess.errors.set("sess-busy", extError("internal", "sessions.readSession failed"));
const plugin = await import(pathToFileURL(path.join(pluginDir, "index.js")).href);
let bridgeInfo = null;
let bridgeBase = "";
async function local(pathname, { method = "GET", headers = {}, body } = {}) {
  const opts = { method, headers: { Authorization: `Bearer ${bridgeInfo.token}`, ...headers } };
  if (body !== undefined) { opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body); }
  const res = await fetch(bridgeBase + pathname, opts);
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* non-JSON */ }
  return { status: res.status, json, text };
}
async function status() { return (await local("/cloud/status")).json; }
function cfgSeats() { return JSON.parse(fs.readFileSync(cloudFile, "utf8")).seats; }
function runHook(payload) {
  return spawnSync(process.execPath, [path.join(pluginDir, "hooks", "post-tool.mjs")], {
    input: JSON.stringify(payload), encoding: "utf8", timeout: 2000,
    env: { ...process.env, USERPROFILE: home, HOME: home },
  });
}

try {
  const pkg = JSON.parse(fs.readFileSync(path.join(pluginDir, "package.json"), "utf8"));
  const manifest = JSON.parse(fs.readFileSync(
    path.join(pluginDir, ".zcode-plugin", "plugin.json"), "utf8"));
  const hooks = JSON.parse(fs.readFileSync(
    path.join(pluginDir, "hooks", "hooks.json"), "utf8"));
  ck(pkg.version === "0.9.0" && manifest.version === "0.9.0" && !pkg.dependencies,
    "B47-ZAB-version-no-deps");
  ck(JSON.stringify(Object.keys(manifest.extension).sort()) ===
    JSON.stringify(["activationEvents", "engines", "grants", "main", "protocols"]),
    "B47-ZAB-extension-schema-clean");
  ck(JSON.stringify(Object.keys(hooks)) === JSON.stringify(["hooks"]) &&
    hooks.hooks.PostToolUse[0].matcher ===
      "^mcp__.*__bus_(?:brief|send|query)$" &&
    hooks.hooks.PostToolUse[0].hooks[0].type === "process" &&
    hooks.hooks.PostToolUse[0].hooks[0].command === "node" &&
    hooks.hooks.PostToolUse[0].hooks[0].args[0] ===
      "${ZCODE_PLUGIN_ROOT}/hooks/post-tool.mjs" &&
    hooks.hooks.PostToolUse[0].hooks[0].timeoutMs === 400,
    "B47-ZAB-hooks-json-contract");

  await plugin.activate(ctx, { bridgeFile, cloudConfigFile: cloudFile,
    cloudOptions: { pollIntervalMs: 10, idleSettleMs: 10, postPushCooldownMs: 5,
      queuedCooldownMs: 10, waitIdleTimeoutMs: 100, errorCooldownMs: 10,
      reconnectBaseMs: 10, reconnectMaxMs: 40, reconnectJitter: 0,
      sseIdleTimeoutMs: 500, requestTimeoutMs: 500, heartbeatFallbackMs: 10000,
      probeTimeoutMs: 200, verifyRetries: 2, verifyRetryMs: 5 } });
  bridgeInfo = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
  bridgeBase = `http://127.0.0.1:${bridgeInfo.port}`;
  ck(bridgeInfo.target === "zcode" && bridgeInfo.pid === process.pid,
    "B47-ZAB-bridge-target-pid");

  await waitFor(async () => (await status()).connected === true);
  const s0 = await status();
  ck(s0.seats[seat("s-ghost")].leaseState === "stale" &&
    s0.seats[seat("s-ghost")].staleReason === "session_not_found",
    "B47-ZAB-startup-forbidden-stale");
  ck(s0.seats[seat("s-busy")].leaseState === "active",
    "B47-ZAB-startup-internal-not-stale");
  ck(s0.seats[seat("s-stale")].leaseState === "stale",
    "B47-ZAB-startup-persistent-stale");
  ck(!st.leases[0].seats.includes(seat("s-ghost")) &&
    !st.leases[0].seats.includes(seat("s-stale")) &&
    st.leases[0].seats.includes(seat("s-busy")),
    "B47-ZAB-startup-lease-excludes-stale");
  ck(JSON.stringify(s0).indexOf(token) < 0 &&
    JSON.stringify(s0).indexOf(bridgeInfo.token) < 0 &&
    JSON.stringify(cfgSeats()).indexOf(token) < 0,
    "B47-ZAB-token-redaction");
  ck(Boolean(cfgSeats()[seat("s-ghost")]), "B47-ZAB-stale-no-delete");

  const beforeLease = st.leases.length;
  const force = await local("/cloud/bind", { method: "POST", body: {
    auto: true, seat: seat("s-live"), sessionId: "sess-force", force: true } });
  ck(force.status === 400 && force.json.error === "auto_force_forbidden",
    "B47-ZAB-auto-force-forbidden");
  const skip = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "unknown-seat", sessionId: "sess-x" } });
  ck(skip.status === 200 && skip.json.skipped === true,
    "B47-ZAB-bare-unknown-skipped");
  const unchanged = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-live", sessionId: "sess-live" } });
  ck(unchanged.status === 200 && unchanged.json.unchanged === true &&
    st.leases.length === beforeLease, "B47-ZAB-unchanged-zero-cloud");

  sess.status.set("sess-live", "running");
  const busy = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-live", sessionId: "sess-steal" } });
  await wait(80);
  ck(busy.status === 202 && cfgSeats()[seat("s-live")].sessionId === "sess-live" &&
    st.leases.length === beforeLease, "B47-ZAB-busy-not-stolen");
  sess.status.set("sess-live", "idle");
  sess.errors.set("sess-live", extError("internal", "sessions.readSession failed"));
  await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-live", sessionId: "sess-steal2" } });
  await wait(80);
  ck(cfgSeats()[seat("s-live")].sessionId === "sess-live", "B47-ZAB-internal-not-stolen");
  sess.errors.delete("sess-live");

  const localSwitch = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-live", sessionId: "sess-new",
    tool: "mcp__mqtt-agent__bus_brief" } });
  await waitFor(() => cfgSeats()[seat("s-live")].sessionId === "sess-new");
  ck(localSwitch.status === 202 && localSwitch.json.queued === true &&
    cfgSeats()[seat("s-live")].waitIdle === true &&
    cfgSeats()[seat("s-live")].waitIdleTimeoutS === 120 &&
    st.leases.length === beforeLease, "B47-ZAB-idle-local-switch-zero-cloud");

  const hook = runHook({ session_id: "sess-hook",
    tool_name: "mcp__mqtt-agent__bus_brief", tool_input: { agent: "s-live" },
    tool_response: { content: [{ type: "text", text: "x".repeat(2000) }] } });
  await waitFor(() => cfgSeats()[seat("s-live")].sessionId === "sess-hook");
  ck(hook.status === 0 && hook.stdout === "" && cfgSeats()[seat("s-live")].sessionId === "sess-hook",
    "B47-ZAB-hook-auto-bind-fail-open");
  const beforeCfg = JSON.stringify(cfgSeats());
  const doctor = runHook({ session_id: "sess-doc",
    tool_name: "mcp__mqtt-agent__bus_doctor", tool_input: { agent: "s-live" } });
  const noAgent = runHook({ session_id: "sess-doc",
    tool_name: "mcp__mqtt-agent__bus_send", tool_input: {} });
  await wait(60);
  ck(doctor.status === 0 && doctor.stdout === "" && noAgent.status === 0 &&
    noAgent.stdout === "" && JSON.stringify(cfgSeats()) === beforeCfg,
    "B47-ZAB-hook-whitelist-excludes-doctor");

  const beforeGhostLease = st.leases.length;
  const ghostBind = await local("/cloud/bind", { method: "POST", body: {
    auto: true, agent: "s-ghost", sessionId: "sess-ghost-new" } });
  await waitFor(() => cfgSeats()[seat("s-ghost")].sessionId === "sess-ghost-new");
  await waitFor(() => st.leases.length > beforeGhostLease);
  const ghostLease = st.leases[st.leases.length - 1];
  ck(ghostBind.status === 202 && ghostLease.seats.includes(seat("s-ghost")) &&
    ghostLease.seats.includes(seat("s-live")) &&
    ghostLease.seats.includes(seat("s-busy")) &&
    (!("force" in ghostLease) || ghostLease.force === false),
    "B47-ZAB-missing-old-full-lease-no-force");

  const conflictSeat = seat("s-conf");
  st.conflictSeat = conflictSeat;
  const conflict = await local("/cloud/bind", { method: "POST", body: {
    auto: true, seat: conflictSeat, sessionId: "sess-conf-new" } });
  await waitFor(async () => (await status()).seats[conflictSeat].leaseState === "conflict");
  ck(conflict.status === 202 && cfgSeats()[conflictSeat].sessionId === "sess-conf",
    "B47-ZAB-conflict-no-dirty-write");
  st.conflictSeat = null;
  const recover = await local("/cloud/bind", { method: "POST", body: {
    auto: true, seat: conflictSeat, sessionId: "sess-conf-new" } });
  await waitFor(() => cfgSeats()[conflictSeat].sessionId === "sess-conf-new");
  await waitFor(async () => (await status()).seats[conflictSeat].leaseState === "active");
  ck(recover.status === 202, "B47-ZAB-conflict-recovery");

  emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: seat("s-busy") });
  await waitFor(async () => (await status()).seats[seat("s-busy")].leaseState === "conflict");
  const beforeReconnect = st.leases.length;
  closeStreams();
  await waitFor(() => st.leases.length > beforeReconnect, 3000);
  const reconnectLease = st.leases[st.leases.length - 1];
  ck(!reconnectLease.seats.includes(seat("s-busy")) &&
    !reconnectLease.seats.includes(seat("s-stale")) &&
    reconnectLease.seats.includes(seat("s-live")),
    "B47-ZAB-connect-filters-conflict-stale");
  await waitFor(async () => (await status()).connected === true);

  await plugin.deactivate();
  ck(!fs.existsSync(bridgeFile), "B47-ZAB-deactivate-clean");
} catch (err) {
  failures.push(`exception:${err && err.message ? err.message : err}`);
  try { await plugin.deactivate(); } catch { /* ignore */ }
} finally {
  try { closeStreams(); server.close(); } catch { /* ignore */ }
  const ok = failures.length === 0;
  process.stdout.write(`__B47_AUTO_BIND_RESULT__=${JSON.stringify({ ok, checks, failures })}\n`);
  process.exit(ok ? 0 : 1);
}
'''

_REAL_HOST = r'''import fs from "node:fs";
import { pathToFileURL } from "node:url";

const [pluginDir, bridgeFile, cloudFile, sendLog, stopFile] = process.argv.slice(2);
const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.4.1", path: pluginDir, dataPath: pluginDir },
  sessions: {
    async readSession(input) {
      if (input.sessionId === "sess-ghost") {
        const err = new Error("Target is outside the trusted scope");
        err.code = "forbidden";
        throw err;
      }
      return { view: "summary", summary: { sessionId: input.sessionId, status: "idle" } };
    },
    async sendToSession(input) {
      fs.appendFileSync(sendLog, `${JSON.stringify(input)}\n`);
      return { admission: "accepted", delivery: "start_now" };
    },
  },
};
const plugin = await import(pathToFileURL(`${pluginDir}/index.js`).href);
try {
  await plugin.activate(ctx, {
    bridgeFile, cloudConfigFile: cloudFile,
    cloudOptions: { pollIntervalMs: 30, idleSettleMs: 50, postPushCooldownMs: 30,
      queuedCooldownMs: 60, waitIdleTimeoutMs: 400, errorCooldownMs: 100,
      reconnectBaseMs: 100, reconnectMaxMs: 1000, reconnectJitter: 0,
      sseIdleTimeoutMs: 5000, requestTimeoutMs: 2000, heartbeatFallbackMs: 1000,
      probeTimeoutMs: 500, verifyRetries: 2, verifyRetryMs: 50 },
  });
} catch (err) {
  process.stdout.write(`HOST_ACTIVATE_FAILED ${err && err.stack || err}\n`);
  process.exit(1);
}
const timer = setInterval(async () => {
  if (!fs.existsSync(stopFile)) return;
  clearInterval(timer);
  try { await plugin.deactivate(); } catch { /* ignore */ }
  await new Promise((r) => setTimeout(r, 250));
  process.exit(0);
}, 50);
process.on("SIGTERM", async () => {
  clearInterval(timer);
  try { await plugin.deactivate(); } catch { /* ignore */ }
  await new Promise((r) => setTimeout(r, 250));
  process.exit(0);
});
'''

_REQUIRED = (
    "B47-ZAB-version-no-deps",
    "B47-ZAB-extension-schema-clean",
    "B47-ZAB-hooks-json-contract",
    "B47-ZAB-bridge-target-pid",
    "B47-ZAB-startup-forbidden-stale",
    "B47-ZAB-startup-internal-not-stale",
    "B47-ZAB-startup-persistent-stale",
    "B47-ZAB-startup-lease-excludes-stale",
    "B47-ZAB-token-redaction",
    "B47-ZAB-stale-no-delete",
    "B47-ZAB-auto-force-forbidden",
    "B47-ZAB-bare-unknown-skipped",
    "B47-ZAB-unchanged-zero-cloud",
    "B47-ZAB-busy-not-stolen",
    "B47-ZAB-internal-not-stolen",
    "B47-ZAB-idle-local-switch-zero-cloud",
    "B47-ZAB-hook-auto-bind-fail-open",
    "B47-ZAB-hook-whitelist-excludes-doctor",
    "B47-ZAB-missing-old-full-lease-no-force",
    "B47-ZAB-conflict-no-dirty-write",
    "B47-ZAB-conflict-recovery",
    "B47-ZAB-connect-filters-conflict-stale",
    "B47-ZAB-deactivate-clean",
)

_MUTATIONS = (
    ("M1-auto-force-guard", Path("index.js"),
     'if (body.force === true) {\n        sendJson(res, 400, { ok: false, error: "auto_force_forbidden" });',
     'if (false) {\n        sendJson(res, 400, { ok: false, error: "auto_force_forbidden" });'),
    ("M2-connect-stale-filter", Path("lib/cloud_sse.js"),
     "return seatKeys(this.config).filter((key) => !this.staleReasons.has(key)\n      && this.seatsState.get(key) !== \"conflict\");",
     "return seatKeys(this.config).filter((key) => true\n      && this.seatsState.get(key) !== \"conflict\");"),
)


def _run_harness(env: Env, node: str, plugin_dir: Path, tag: str):
    harness = env.tmp / "b47_auto_bind_harness.mjs"
    harness.write_text(_HARNESS, encoding="utf-8")
    work = env.tmp / f"b47-auto-bind-{tag}"
    if work.exists():
        shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(
        [node, str(harness), str(plugin_dir), str(work)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(APP_DIR), env=env.subenv)
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B47_AUTO_BIND_RESULT__="):
            try:
                result = json.loads(line.split("=", 1)[1])
            except ValueError:
                result = None
            break
    return r, result


def _mutated_plugin(env: Env, tag: str, rel: Path, old: str, new: str) -> Path:
    src = APP_DIR / "hooks" / "zcode" / "plugin"
    dst = env.tmp / f"b47-mut-{tag}"
    if dst.exists():
        shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(src, dst)
    target = dst / rel
    text = target.read_text(encoding="utf-8")
    expect(old in text, f"{tag} 变异锚点缺失：{old!r}")
    target.write_text(text.replace(old, new, 1), encoding="utf-8")
    chk = subprocess.run([shutil.which("node"), "--check", str(target)],
                         capture_output=True, text=True, encoding="utf-8",
                         errors="replace", timeout=30)
    expect(chk.returncode == 0, f"{tag} 变异副本语法非法：{chk.stderr[-400:]}")
    return dst


def _http_json(base: str, headers: dict, method: str, pathname: str, body=None, timeout=8.0):
    data = None
    hdrs = dict(headers)
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(base + pathname, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read().decode("utf-8", "replace")
            return resp.status, (json.loads(text) if text else None), text
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", "replace")
        try:
            js = json.loads(text)
        except ValueError:
            js = None
        return exc.code, js, text


def _run_real_webui(env: Env, node: str) -> None:
    from matrix.core import _card, _status
    from matrix.env import SeedMqtt
    from matrix.ports import _free_port
    from matrix.webui_support import _seed_mqtt_agent_ns, _spawn_webui_port

    ns = "mqtt-agent"
    if getattr(env, "broker", None) is None:
        env.start_broker()
    _seed_mqtt_agent_ns(env)
    for aid in ("b47s1", "b47s2", "b47peer"):
        rc, out, err = env.register(aid, ns=ns)
        expect(rc == 0, f"real register {aid} 失败：{out}{err}")
    for aid in ("b47s1", "b47s2", "b47peer"):
        env.seed(ns, aid, _card(aid, [], ns=ns), _status("online"))
    port = _free_port()
    data_dir = env.tmp / "b47-real-webui-data"
    extra = ["--wake-heartbeat", "1", "--wake-ttl", "8", "--wake-ping", "1"]
    p, port, data_dir = _spawn_webui_port(
        env, port=port, data_dir=data_dir, extra_args=extra, auth_mode="on")
    try:
        r = subprocess.run(
            [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data_dir),
             "--mcp-token", "issue", "--machine", "b47host"],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            cwd=str(APP_DIR), env=env.subenv, timeout=30)
        m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout or "", re.M)
        expect(m is not None, f"real mcp-token issue 未打印明文：{r.stdout}{r.stderr}")
        token = m.group(1)
        work = env.tmp / "b47-real-host"
        home = work / "home"
        (home / ".mqtt-agent").mkdir(parents=True, exist_ok=True)
        host_js = env.tmp / "b47_plugin_host.mjs"
        host_js.write_text(_REAL_HOST, encoding="utf-8")
        bridge_file = home / ".mqtt-agent" / "zcode-wake-bridge.json"
        cloud_file = work / "cloud.json"
        send_log = work / "sends.jsonl"
        stop_file = work / "stop.flag"
        cloud_file.write_text(json.dumps({
            "version": 1, "url": f"http://127.0.0.1:{port}", "token": token,
            "machine": "b47host",
            "seats": {
                "b47s1@mqtt-agent": {"sessionId": "sess-live", "waitIdle": True,
                                      "waitIdleTimeoutS": 120},
                "b47s2@mqtt-agent": {"sessionId": "sess-ghost", "waitIdle": True,
                                      "waitIdleTimeoutS": 300},
            },
        }), encoding="utf-8")
        host_log = open(work / "host.log", "wb")
        env.pending_files.append(host_log)
        plugin_dir = APP_DIR / "hooks" / "zcode" / "plugin"
        host = subprocess.Popen(
            [node, str(host_js), str(plugin_dir), str(bridge_file),
             str(cloud_file), str(send_log), str(stop_file)],
            stdout=host_log, stderr=subprocess.STDOUT, cwd=str(APP_DIR), env=env.subenv)
        env.procs.append(host)
        try:
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and not bridge_file.is_file():
                time.sleep(0.05)
            expect(bridge_file.is_file(), "real plugin host 未写桥文件："
                   + (work / "host.log").read_text(encoding="utf-8", errors="replace")[-500:])
            info = json.loads(bridge_file.read_text(encoding="utf-8"))
            base = f"http://127.0.0.1:{info['port']}"
            auth = {"Authorization": f"Bearer {info['token']}"}
            deadline = time.monotonic() + 15.0
            status = None
            while time.monotonic() < deadline:
                st, status, _ = _http_json(base, auth, "GET", "/cloud/status")
                seats = (status or {}).get("seats") or {}
                if st == 200 and status and status.get("connected") and \
                        seats.get("b47s1@mqtt-agent", {}).get("leaseState") == "active" and \
                        seats.get("b47s2@mqtt-agent", {}).get("leaseState") == "stale":
                    break
                time.sleep(0.1)
            expect(status and status.get("connected") is True, f"real plugin 未连上云端：{status}")
            expect(status["seats"]["b47s2@mqtt-agent"].get("staleReason") == "session_not_found",
                   f"real startup ghost 未标 stale：{status}")
            force = _http_json(base, auth, "POST", "/cloud/bind", {
                "auto": True, "seat": "b47s1@mqtt-agent", "sessionId": "sess-force",
                "force": True})
            expect(force[0] == 400 and (force[1] or {}).get("error") == "auto_force_forbidden",
                   f"real auto force 未拒：{force}")
            hook_env = dict(env.subenv)
            hook_env["USERPROFILE"] = str(home)
            hook_env["HOME"] = str(home)
            hook_in = json.dumps({"session_id": "sess-hook-new",
                "tool_name": "mcp__mqtt-agent__bus_brief",
                "tool_input": {"agent": "b47s1"}})
            hr = subprocess.run([node, str(plugin_dir / "hooks" / "post-tool.mjs")],
                input=hook_in, capture_output=True, text=True, encoding="utf-8",
                errors="replace", timeout=10, cwd=str(APP_DIR), env=hook_env)
            expect(hr.returncode == 0 and (hr.stdout or "") == "",
                   f"real hook fail-open 错：rc={hr.returncode} out={hr.stdout!r} err={hr.stderr!r}")
            deadline = time.monotonic() + 10.0
            updated = False
            while time.monotonic() < deadline:
                cfg = json.loads(cloud_file.read_text(encoding="utf-8"))
                if cfg["seats"]["b47s1@mqtt-agent"]["sessionId"] == "sess-hook-new":
                    updated = True
                    break
                time.sleep(0.05)
            expect(updated, "real hook 后配置未切到新 sessionId")
            sub = SeedMqtt("127.0.0.1", env.port, f"b47-sub-{uuid.uuid4().hex[:6]}")
            try:
                mid = uuid.uuid4().hex
                marker = f"B47_AUTO_{uuid.uuid4().hex[:8]}"
                payload = {"id": mid, "ts": "2026-12-19T19:00:00+08:00",
                           "from": "b47peer", "from_ns": ns, "to": "b47s1",
                           "body": marker, "reply_to": None, "track": True}
                pub = SeedMqtt("127.0.0.1", env.port, f"b47-pub-{uuid.uuid4().hex[:6]}")
                try:
                    pub.publish(f"v2/local/{ns}/tasks/b47s1/inbox", json.dumps(payload).encode("utf-8"))
                finally:
                    pub.close()
                deadline = time.monotonic() + 8.0
                delivered = False
                while time.monotonic() < deadline:
                    if send_log.is_file():
                        text = send_log.read_text(encoding="utf-8", errors="replace")
                        if marker in text and "sess-hook-new" in text:
                            delivered = True
                            break
                    time.sleep(0.05)
                expect(delivered, "real 自动切绑后私信未投递到新会话")
            finally:
                sub.close()
            stop_file.write_text("1", encoding="utf-8")
            try:
                host.wait(timeout=8)
            except subprocess.TimeoutExpired:
                host.kill()
            expect(not bridge_file.is_file(), "real deactivate 未清理桥文件")
        finally:
            if host.poll() is None:
                stop_file.write_text("1", encoding="utf-8")
                try:
                    host.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    host.kill()
    finally:
        if p.poll() is None:
            p.terminate()


def case_b47_zcode_auto_bind(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b47-zcode-auto-bind 需 Node >= 22")
    plugin_dir = APP_DIR / "hooks" / "zcode" / "plugin"
    r, result = _run_harness(env, node, plugin_dir, "base")
    expect(result is not None,
           f"b47 auto-bind e2e 未输出结果（exit={r.returncode}）：stdout尾="
           f"{(r.stdout or '')[-600:]!r} stderr尾={(r.stderr or '')[-600:]!r}")
    expect(r.returncode == 0 and result.get("ok") is True,
           f"b47 auto-bind e2e 失败：failures={result.get('failures')} "
           f"checks={len(result.get('checks') or [])}")
    checks = set(result.get("checks") or [])
    missing = [name for name in _REQUIRED if name not in checks]
    expect(not missing, f"b47 auto-bind e2e 缺断言：{missing}")

    _run_real_webui(env, node)

    if skip_mutations():
        return
    for tag, rel, old, new in _MUTATIONS:
        mut_dir = _mutated_plugin(env, tag, rel, old, new)
        mr, mresult = _run_harness(env, node, mut_dir, tag)
        red = (mr.returncode != 0) or (mresult is not None and mresult.get("ok") is False)
        expect(red, f"{tag} 变异未翻红（假绿）：rc={mr.returncode} "
                    f"result={mresult and mresult.get('failures')}")

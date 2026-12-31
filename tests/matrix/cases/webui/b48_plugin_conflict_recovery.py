"""b48-plugin-conflict-recovery：批48 T3 双端插件 conflict 60s 自愈 + 持久 lease_id
（D-4=B / V-3-1..V-3-2）+ 批47 P3 真实回归。

黑盒口径：
- Node stub 契约 A 云端 + 真实 ZCode `lib/cloud_sse.js` / Antigravity
  `lib/cloud_sse.mjs`（含 persist/replaced/probe/applyLease/stale/auto-bind 断言），
  覆盖 4 条真红变异：探针误带 force:true、探针漏带活跃席（服务端剪席）、
  applyLease 复活 stale、坏 lease_id 提前写盘；
- 真 `webui_server`（/mcp/wake/*）+ 真 ZCode/Antigravity 插件进程：
  ZCode 崩溃后同机快速重启复用持久 lease_id 秒级续租；Antigravity 遇外部
  lease 409 conflict 后不自愈，外部释放后探针 0 force 自动恢复且僵持期不抢活租。
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

from matrix.core import _card, _status, expect
from matrix.env import Env
from matrix.paths import APP_DIR
from matrix.ports import _free_port
from matrix.tiers import skip_mutations
from matrix.webui_support import _seed_mqtt_agent_ns, _spawn_webui_port

_HARNESS = r'''import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { pathToFileURL } from "node:url";

const [zcodeDir, agyDir, workDir] = process.argv.slice(2);
const checks = [];
const failures = [];
function ck(cond, name) { if (cond) checks.push(name); else failures.push(name); }
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 4000, step = 10) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error("waitFor timeout");
    await wait(step);
  }
}
const token = "e".repeat(64);
const ns = "b48ns";
const zs = (id) => `${id}@${ns}`;
const as = (id) => `${id}@${ns}`;
const st = {
  epoch: "e48000aa", leases: [], streams: [], heldSeats: new Set(),
  leaseSeats: new Map(), pruned: [], malformedLease: false, seq: 0,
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
    const json = (code, obj) => {
      if (res.writableEnded) return;
      res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify(obj));
    };
    if (req.headers.authorization !== `Bearer ${token}`) {
      json(401, { ok: false, error: "unauthorized" }); return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
      const copy = body ? { ...body } : {};
      st.leases.push(copy);
      if (st.malformedLease) {
        json(200, { ok: true, v: 1, lease_id: "short", seats: [] }); return;
      }
      const seats = Array.isArray(copy.seats) ? copy.seats : [];
      const conflict = copy.force !== true && seats.find((k) => st.heldSeats.has(k));
      if (conflict) {
        json(409, { ok: false, error: "lease_conflict", seat: conflict,
          holder: "cloud-deadbeef", machine: "other", heartbeat_age_s: 3 }); return;
      }
      const leaseId = copy.lease_id || crypto.randomBytes(16).toString("hex");
      if (copy.lease_id && st.leaseSeats.has(copy.lease_id)) {
        const prev = st.leaseSeats.get(copy.lease_id);
        const dropped = prev.filter((k) => !seats.includes(k));
        if (dropped.length) st.pruned.push({ leaseId: copy.lease_id, dropped });
      }
      st.leaseSeats.set(leaseId, [...seats]);
      json(200, { ok: true, v: 1, lease_id: leaseId, holder: `cloud-${leaseId.slice(0, 8)}`,
        machine: copy.machine || "m", ttl_s: 5, heartbeat_s: 5, epoch: st.epoch,
        last_event_id: `${st.epoch}-0`,
        seats: seats.map((k) => { const at = k.indexOf("@");
          return { id: k.slice(0, at), ns: k.slice(at + 1), state: "active" }; }),
        warnings: [], caps: ["ack", "group"] });
      return;
    }
    if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
      const leaseId = u.searchParams.get("lease_id");
      if (!st.leaseSeats.has(leaseId)) { json(404, { ok: false, error: "unknown_lease" }); return; }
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
    if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
      json(200, { ok: true, v: 1, epoch: st.epoch,
        last_event_id: `${st.epoch}-${st.seq}`, items: [] }); return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
      json(200, { ok: true, v: 1, acked: true, duplicate: false }); return;
    }
    if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
      json(200, { ok: true, v: 1, released: body?.seats || [] }); return;
    }
    json(404, { ok: false, error: "not_found" });
  });
});
const port = await new Promise((r) =>
  server.listen(0, "127.0.0.1", () => r(server.address().port)));
const cloudBase = `http://127.0.0.1:${port}`;
function emit(event, data) {
  st.seq += 1;
  const line = `id: ${st.epoch}-${st.seq}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const s of [...st.streams]) { try { s.res.write(line); } catch { /* closed */ } }
}
const OPTIONS = { reconnectBaseMs: 5, reconnectMaxMs: 20, reconnectJitter: 0,
  sseIdleTimeoutMs: 400, requestTimeoutMs: 1000, heartbeatFallbackMs: 10000,
  conflictProbeIntervalMs: 40, verifyRetries: 0, pollIntervalMs: 5, idleSettleMs: 5,
  postPushCooldownMs: 5, queuedCooldownMs: 5, waitIdleTimeoutMs: 100,
  errorCooldownMs: 5, oversizeCleanupIntervalMs: 0 };
function writeCfg(file, seats) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, JSON.stringify({
    version: 1, url: cloudBase, token, machine: "m", seats,
  }, null, 2));
}
const ZCloud = (await import(pathToFileURL(path.join(zcodeDir, "lib", "cloud_sse.js")).href)).CloudClient;
const ACloud = (await import(pathToFileURL(path.join(agyDir, "lib", "cloud_sse.mjs")).href)).CloudClient;
const fakeAgentapi = {
  buildSpawnEnv: (c, baseEnv = {}) => ({ ...baseEnv }),
  resolveBaseArgv: () => ["agentapi"],
  cleanupOversizeFiles: () => 0,
  sendMessage: async () => ({ ok: true, mode: "direct" }),
  getConversationMetadata: async () => ({ state: "ok", detail: "" }),
};
const zSeats = (obj) => Object.fromEntries(Object.keys(obj).map((k) =>
  [k, { sessionId: obj[k], waitIdle: true, waitIdleTimeoutS: 300 }]));
const aSeats = (obj) => Object.fromEntries(Object.keys(obj).map((k) =>
  [k, { conversationId: obj[k], waitIdle: true, waitIdleTimeoutS: 300 }]));

try {
  // ---- ZCode ----
  const zDir = path.join(workDir, "z");
  const zCfg = path.join(zDir, "cloud.json");
  const zLeaseFile = path.join(zDir, "zcode-wake-lease.json");
  writeCfg(zCfg, zSeats({ [zs("z1")]: "zs1", [zs("z2")]: "zs2", [zs("z3")]: "zs3" }));
  const zc = new ZCloud({ ctx: {}, bridgeToken: "bridge-token-12345678",
    cloudConfigFile: zCfg, options: OPTIONS,
    probe: async () => ({ state: "idle" }), deliver: async () => ({ ok: true, mode: "direct" }),
    log: () => {} });
  zc.start();
  await waitFor(() => zc.state === "connected");
  await waitFor(() => [zs("z1"), zs("z2"), zs("z3")]
    .every((k) => zc.seatsState.get(k) === "active"));
  ck(fs.existsSync(zLeaseFile) && JSON.parse(fs.readFileSync(zLeaseFile, "utf8")).lease_id
    === zc.lease.leaseId, "Z48-lease-file");
  st.heldSeats = new Set([zs("z2")]);
  emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: zs("z2") });
  await waitFor(() => zc.seatsState.get(zs("z2")) === "conflict");
  let before = st.leases.length;
  await waitFor(() => st.leases.length > before);
  let probe = st.leases[st.leases.length - 1];
  ck(!("force" in probe) && probe.force !== true, "Z48-probe-no-force");
  ck([...probe.seats].sort().join(",")
    === [zs("z1"), zs("z2"), zs("z3")].sort().join(","), "Z48-probe-active-seats");
  st.heldSeats = new Set();
  before = st.leases.length;
  await waitFor(() => st.leases.length > before
    && zc.seatsState.get(zs("z2")) === "active", 3000);
  ck(st.pruned.length === 0, "Z48-probe-no-prune");
  ck(st.leases.every((b) => !("force" in b) && b.force !== true), "Z48-no-force-any");
  zc.staleReasons.set(zs("z3"), "session_not_found");
  zc.seatsState.set(zs("z3"), "stale");
  zc.applyLease({ status: 200, json: { ok: true, lease_id: zc.lease.leaseId,
    seats: [zs("z1"), zs("z2"), zs("z3")] } }, "probe");
  ck(zc.seatsState.get(zs("z3")) === "stale", "Z48-stale-guard");
  zc.close();

  // ZCode 坏 lease_id 不提前写盘
  const zbad = path.join(workDir, "zbad", "cloud.json");
  writeCfg(zbad, zSeats({ [zs("znew")]: "old" }));
  const zb = new ZCloud({ ctx: {}, bridgeToken: "bridge-token-12345678",
    cloudConfigFile: zbad, options: OPTIONS, probe: async () => ({ state: "missing" }),
    deliver: async () => ({ ok: true, mode: "direct" }), log: () => {} });
  zb.useConfig(JSON.parse(fs.readFileSync(zbad, "utf8")));
  st.malformedLease = true;
  await zb.enqueueAutoBind({ seatKey: zs("znew"), sessionId: "new",
    configEpoch: zb.configEpoch });
  await wait(80);
  st.malformedLease = false;
  ck(JSON.parse(fs.readFileSync(zbad, "utf8")).seats[zs("znew")].sessionId === "old",
    "Z48-bad-lease-no-dirty");
  zb.close();

  // ZCode 持久 lease_id 复带
  const zp = path.join(workDir, "zp", "cloud.json");
  const zpLease = path.join(path.dirname(zp), "zcode-wake-lease.json");
  writeCfg(zp, zSeats({ [zs("zp1")]: "zs1" }));
  const oldZ = "a".repeat(32);
  fs.writeFileSync(path.join(path.dirname(zp), "zcode-wake-lease.json"), JSON.stringify({
    v: 1, lease_id: oldZ, url: cloudBase,
    token_id: crypto.createHash("sha256").update(token).digest("hex").slice(0, 8),
    pid: 99999999,
  }));
  before = st.leases.length;
  const zpc = new ZCloud({ ctx: {}, bridgeToken: "bridge-token-12345678",
    cloudConfigFile: zp, options: OPTIONS, probe: async () => ({ state: "idle" }),
    deliver: async () => ({ ok: true, mode: "direct" }), log: () => {} });
  zpc.start();
  await waitFor(() => zpc.state === "connected");
  ck(st.leases[before].lease_id === oldZ && fs.existsSync(zpLease), "Z48-persist-reuse");
  zpc.close();

  // ---- Antigravity ----
  const aDir = path.join(workDir, "a");
  const aCfg = path.join(aDir, "cloud.json");
  const aLeaseFile = path.join(aDir, "antigravity-wake-lease.json");
  writeCfg(aCfg, aSeats({ [as("a1")]: "ac1", [as("a2")]: "ac2", [as("a3")]: "ac3" }));
  const ac = new ACloud({ cloudConfigFile: aCfg, dataDir: aDir, env: {},
    agentapi: fakeAgentapi, options: OPTIONS, log: () => {} });
  ac.start();
  await waitFor(() => ac.state === "connected");
  await waitFor(() => [as("a1"), as("a2"), as("a3")]
    .every((k) => ac.seatsState.get(k) === "active"));
  ck(fs.existsSync(aLeaseFile) && JSON.parse(fs.readFileSync(aLeaseFile, "utf8")).lease_id
    === ac.lease.leaseId, "A48-lease-file");
  st.heldSeats = new Set([as("a2")]);
  emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: as("a2") });
  await waitFor(() => ac.seatsState.get(as("a2")) === "conflict");
  before = st.leases.length;
  const prunedBefore = st.pruned.length;
  await waitFor(() => st.leases.length > before);
  probe = st.leases[st.leases.length - 1];
  ck(!("force" in probe) && probe.force !== true, "A48-probe-no-force");
  ck([...probe.seats].sort().join(",")
    === [as("a1"), as("a2"), as("a3")].sort().join(","), "A48-probe-active-seats");
  st.heldSeats = new Set();
  before = st.leases.length;
  await waitFor(() => st.leases.length > before
    && ac.seatsState.get(as("a2")) === "active", 3000);
  ck(st.pruned.length === prunedBefore, "A48-probe-no-prune");
  ac.markStale(as("a3"), "session_not_found");
  ac.applyLease({ status: 200, json: { ok: true, lease_id: ac.lease.leaseId,
    seats: [as("a1"), as("a2"), as("a3")] } }, "probe");
  ck(ac.seatsState.get(as("a3")) === "stale", "A48-stale-guard");
  ac.close();

  // Antigravity 坏 lease_id 不提前写盘
  const abad = path.join(workDir, "abad", "cloud.json");
  writeCfg(abad, aSeats({ [as("anew")]: "old" }));
  const ab = new ACloud({ cloudConfigFile: abad, dataDir: path.dirname(abad), env: {},
    agentapi: fakeAgentapi, options: OPTIONS, log: () => {} });
  ab.useConfig(JSON.parse(fs.readFileSync(abad, "utf8")));
  st.malformedLease = true;
  await ab.runAutoBind({ seatKey: as("anew"), conversationId: "new",
    configEpoch: ab.configEpoch });
  await wait(60);
  st.malformedLease = false;
  ck(JSON.parse(fs.readFileSync(abad, "utf8")).seats[as("anew")].conversationId === "old",
    "A48-bad-lease-no-dirty");
  ab.close();

  // Antigravity 持久 lease_id 复带
  const ap = path.join(workDir, "ap", "cloud.json");
  const apLease = path.join(path.dirname(ap), "antigravity-wake-lease.json");
  writeCfg(ap, aSeats({ [as("ap1")]: "ac1" }));
  const oldA = "b".repeat(32);
  fs.writeFileSync(apLease, JSON.stringify({
    v: 1, lease_id: oldA, url: cloudBase,
    token_id: crypto.createHash("sha256").update(token).digest("hex").slice(0, 8),
    pid: 99999999,
  }));
  before = st.leases.length;
  const apc = new ACloud({ cloudConfigFile: ap, dataDir: path.dirname(ap), env: {},
    agentapi: fakeAgentapi, options: OPTIONS, log: () => {} });
  apc.start();
  await waitFor(() => apc.state === "connected");
  ck(st.leases[before].lease_id === oldA && fs.existsSync(apLease), "A48-persist-reuse");
  apc.close();
} catch (error) {
  failures.push(`harness_exception:${error && error.message ? error.message : error}`);
} finally {
  for (const s of st.streams) { try { s.res.destroy(); } catch { /* ignore */ } }
  await new Promise((r) => server.close(() => r()));
}
const ok = failures.length === 0;
process.stdout.write(`__B48_PLUGIN_RESULT__=${JSON.stringify({ ok, checks, failures })}\n`);
process.exit(ok ? 0 : 1);
'''

_MUTATIONS = (
    ("M1-probe-force", "zcode", Path("lib/conflict_probe.js"),
     'const res = await client.leaseRequest({ seats, force: false });',
     'const res = await client.leaseRequest({ seats, force: true });'),
    ("M2-probe-drop-active", "antigravity", Path("lib/conflict_probe.mjs"),
     '  const seats = new Set(Object.keys(client.config.seats || {}).filter((key) =>\n'
     '    !client.staleReasons.has(key)\n'
     '    && !["conflict", "stale"].includes(client.seatsState.get(key))));',
     '  const seats = new Set();'),
    ("M3-stale-revive", "antigravity", Path("lib/cloud_sse.mjs"),
     '      if (listed.includes(key) && !this.staleReasons.has(key)) {',
     '      if (listed.includes(key)) {'),
    ("M4-bad-lease-dirty-write", "zcode", Path("lib/cloud_sse.js"),
     '    if (!this.applyLease(result, "bind", seats)) {\n'
     '      this.logLine(`auto_bind_lease_invalid seat=${seatKey}`);\n'
     '      return;\n'
     '    }',
     '    writeCloudConfigAtomic(this.configFile, proposed);\n'
     '    if (!this.applyLease(result, "bind", seats)) {\n'
     '      this.logLine(`auto_bind_lease_invalid seat=${seatKey}`);\n'
     '      return;\n'
     '    }'),
)

_REQUIRED = (
    "Z48-lease-file", "Z48-probe-no-force", "Z48-probe-active-seats",
    "Z48-probe-no-prune", "Z48-no-force-any", "Z48-stale-guard",
    "Z48-bad-lease-no-dirty", "Z48-persist-reuse",
    "A48-lease-file", "A48-probe-no-force", "A48-probe-active-seats",
    "A48-probe-no-prune", "A48-stale-guard", "A48-bad-lease-no-dirty",
    "A48-persist-reuse",
)

_ZCODE_HOST = r'''import fs from "node:fs";
import { pathToFileURL } from "node:url";
const [pluginDir, bridgeFile, cloudFile] = process.argv.slice(2);
const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.4.1", path: pluginDir, dataPath: pluginDir },
  sessions: {
    async readSession(input) {
      return { view: "summary", summary: { sessionId: input.sessionId, status: "idle" } };
    },
    async sendToSession() { return { admission: "accepted", delivery: "start_now" }; },
  },
};
const plugin = await import(pathToFileURL(`${pluginDir}/index.js`).href);
await plugin.activate(ctx, { bridgeFile, cloudConfigFile: cloudFile, cloudOptions: {
  conflictProbeIntervalMs: 150, reconnectBaseMs: 30, reconnectMaxMs: 150,
  reconnectJitter: 0, requestTimeoutMs: 1500, sseIdleTimeoutMs: 4000,
  heartbeatFallbackMs: 1000, pollIntervalMs: 30, idleSettleMs: 40,
  postPushCooldownMs: 30, queuedCooldownMs: 60, waitIdleTimeoutMs: 300,
  errorCooldownMs: 50, probeTimeoutMs: 300, verifyRetries: 1, verifyRetryMs: 10,
} });
setInterval(() => {}, 1000);
'''


def _run_harness(env: Env, node: str, zcode_dir: Path, agy_dir: Path, tag: str):
    harness = env.tmp / "b48_plugin_harness.mjs"
    harness.write_text(_HARNESS, encoding="utf-8")
    work = env.tmp / f"b48-h-{tag}"
    if work.exists():
        shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(
        [node, str(harness), str(zcode_dir), str(agy_dir), str(work)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(APP_DIR), env=env.subenv)
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B48_PLUGIN_RESULT__="):
            try:
                result = json.loads(line.split("=", 1)[1])
            except ValueError:
                result = None
            break
    return r, result


def _mutated_plugin(env: Env, tag: str, kind: str, rel: Path, old: str, new: str) -> Path:
    rel_dir = Path("hooks") / kind / "plugin"
    src = APP_DIR / rel_dir
    dst = env.tmp / f"b48-mut-{tag}"
    if dst.exists():
        shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(src, dst)
    target = dst / rel
    text = target.read_text(encoding="utf-8")
    expect(old in text, f"{tag} 变异锚点缺失：{old[:80]!r}")
    target.write_text(text.replace(old, new, 1), encoding="utf-8")
    chk = subprocess.run([shutil.which("node"), "--check", str(target)],
                         capture_output=True, text=True, encoding="utf-8",
                         errors="replace", timeout=30)
    expect(chk.returncode == 0, f"{tag} 变异副本语法非法：{chk.stderr[-300:]}")
    return dst


def _http(port, method, path, body=None, token=None, timeout=10.0):
    import http.client
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = {}
    if raw is not None:
        hdrs["Content-Type"] = "application/json"
        hdrs["Content-Length"] = str(len(raw))
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    try:
        conn.request(method, path, body=raw, headers=hdrs)
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
    finally:
        conn.close()
    text = data.decode("utf-8", "replace")
    try:
        obj = json.loads(text) if text else None
    except ValueError:
        obj = None
    return status, obj, text


def _wait(fn, timeout=12.0, step=0.1, label="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            v = fn()
        except Exception:  # noqa: BLE001
            v = None
        if v:
            return v
        time.sleep(step)
    raise AssertionError(f"wait timeout: {label}")


def _issue_token(env, data, machine):
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data),
         "--mcp-token", "issue", "--machine", machine],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(APP_DIR), env=env.subenv, timeout=30)
    m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout or "", re.M)
    expect(r.returncode == 0 and m is not None, f"mcp-token issue 失败：{r.stdout}{r.stderr}")
    return m.group(1)


def _stop(p):
    if p is None:
        return
    try:
        p.kill()
    except OSError:
        pass
    try:
        p.wait(timeout=8)
    except (OSError, subprocess.TimeoutExpired):
        pass


def _boss_status(port, btoken):
    st, obj, _ = _http(port, "GET", "/cloud/status", token=btoken)
    return obj if st == 200 and isinstance(obj, dict) else None


def _run_real(env: Env, node: str) -> None:
    if getattr(env, "broker", None) is None:
        env.start_broker()
    _seed_mqtt_agent_ns(env)
    ns = "mqtt-agent"
    for aid in ("b48z1", "b48a1"):
        rc, out, err = env.register(aid, ns=ns)
        expect(rc == 0, f"register {aid} 失败：{out}{err}")
        env.seed(ns, aid, _card(aid, [], ns=ns), _status("online"))
    port = _free_port()
    data_dir = env.tmp / "b48-real-data"
    p, port, data_dir = _spawn_webui_port(
        env, port=port, data_dir=data_dir,
        extra_args=["--wake-heartbeat", "1", "--wake-ttl", "8", "--wake-ping", "1"],
        auth_mode="on")
    zproc = aproc = None
    try:
        tok_z = _issue_token(env, data_dir, "b48host")
        tok_a = _issue_token(env, data_dir, "b48agy")
        tok_ext = _issue_token(env, data_dir, "b48ext")

        # ---- ZCode：崩溃后快速重启复用持久 lease_id（TTL 内 0 冲突秒级续租） ----
        zwork = env.tmp / "b48-real-z"
        zhome = zwork / "home"
        (zhome / ".mqtt-agent").mkdir(parents=True, exist_ok=True)
        zcloud = zhome / ".mqtt-agent" / "zcode-wake-cloud.json"
        zbridge = zhome / ".mqtt-agent" / "zcode-wake-bridge.json"
        zlease = zhome / ".mqtt-agent" / "zcode-wake-lease.json"
        seat_z = "b48z1@mqtt-agent"
        zcloud.write_text(json.dumps({
            "version": 1, "url": f"http://127.0.0.1:{port}", "token": tok_z,
            "machine": "b48host",
            "seats": {seat_z: {"sessionId": "sess-z1", "waitIdle": True,
                               "waitIdleTimeoutS": 300}},
        }), encoding="utf-8")
        zhost = env.tmp / "b48_zcode_host.mjs"
        zhost.write_text(_ZCODE_HOST, encoding="utf-8")
        plugin_z = APP_DIR / "hooks" / "zcode" / "plugin"
        envp = dict(env.subenv)
        envp["PATH"] = os.path.dirname(node) + os.pathsep + envp.get("PATH", "")

        def spawn_z():
            return subprocess.Popen(
                [node, str(zhost), str(plugin_z), str(zbridge), str(zcloud)],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL, cwd=str(APP_DIR), env=envp)

        zproc = spawn_z()
        _wait(lambda: zbridge.is_file()
              and json.loads(zbridge.read_text(encoding="utf-8")).get("pid") == zproc.pid,
              10, label="zcode bridge")
        bz = json.loads(zbridge.read_text(encoding="utf-8"))

        def z_ready():
            s = _boss_status(bz["port"], bz["token"])
            return s if (s and s.get("connected") is True
                         and (s.get("seats") or {}).get(seat_z, {}).get("leaseState")
                         == "active") else None

        s1 = _wait(z_ready, 12, label="zcode host1 connected")
        lease1 = json.loads(zlease.read_text(encoding="utf-8"))
        expect(re.fullmatch(r"[0-9a-f]{32}", lease1.get("lease_id") or "")
               and lease1.get("url") == f"http://127.0.0.1:{port}"
               and lease1.get("pid") == zproc.pid, f"zcode 持久 lease 文件不符：{lease1}")
        expect(s1.get("lease_id") == lease1["lease_id"], "status lease_id 与文件不一致")
        _stop(zproc)  # 硬杀模拟崩溃：不发 offline，旧租约仍在云端
        zproc = None
        t0 = time.monotonic()
        zproc = spawn_z()
        _wait(lambda: zbridge.is_file()
              and json.loads(zbridge.read_text(encoding="utf-8")).get("pid") == zproc.pid,
              10, label="zcode bridge2")
        bz = json.loads(zbridge.read_text(encoding="utf-8"))
        _wait(z_ready, 8, label="zcode host2 reconnect")
        elapsed = time.monotonic() - t0
        lease2 = json.loads(zlease.read_text(encoding="utf-8"))
        s2 = z_ready()
        expect(lease2.get("lease_id") == lease1["lease_id"]
               and s2 and s2.get("lease_id") == lease1["lease_id"] and elapsed < 7.0,
               f"ZCode 快速重启未复用同 lease_id/超时：elapsed={elapsed:.2f} "
               f"old={lease1.get('lease_id')} new={lease2.get('lease_id')} st={s2}")
        _stop(zproc)
        zproc = None

        # ---- Antigravity：外部租约占席 409 → 僵持不自愈/不抢活租 → 释放后 0 force 自愈 ----
        awork = env.tmp / "b48-real-a"
        astate = awork / "state"
        (astate / ".mqtt-agent").mkdir(parents=True, exist_ok=True)
        acloud = astate / ".mqtt-agent" / "antigravity-wake-cloud.json"
        abridge = astate / ".mqtt-agent" / "antigravity-wake-bridge.json"
        ale_lease = astate / ".mqtt-agent" / "antigravity-wake-lease.json"
        seat_a = "b48a1@mqtt-agent"
        acloud.write_text(json.dumps({
            "version": 1, "url": f"http://127.0.0.1:{port}", "token": tok_a,
            "machine": "b48agy",
            "seats": {seat_a: {"conversationId": "conv-a1", "waitIdle": True,
                               "waitIdleTimeoutS": 300}},
        }), encoding="utf-8")
        st_lease, ext_obj, ext_txt = _http(port, "POST", "/mcp/wake/lease", {
            "v": 1, "seats": [seat_a], "caps": ["ack", "group"], "machine": "ext"},
            token=tok_ext)
        expect(st_lease == 200 and ext_obj and ext_obj.get("ok") is True,
               f"外部占席 lease 失败：{st_lease} {ext_txt[:200]}")
        ext_lease_id = ext_obj["lease_id"]
        aopts = {"conflictProbeIntervalMs": 150, "reconnectBaseMs": 30,
                 "reconnectMaxMs": 150, "reconnectJitter": 0,
                 "requestTimeoutMs": 1500, "sseIdleTimeoutMs": 4000,
                 "heartbeatFallbackMs": 1000, "oversizeCleanupIntervalMs": 0}
        envp_a = dict(env.subenv)
        envp_a["PATH"] = os.path.dirname(node) + os.pathsep + envp_a.get("PATH", "")
        for key in ("ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN",
                    "ANTIGRAVITY_AGENTAPI_EXE", "ANTIGRAVITY_WAKE_HOME",
                    "ANTIGRAVITY_WAKE_BRIDGE_FILE"):
            envp_a.pop(key, None)
        envp_a["ANTIGRAVITY_WAKE_OPTIONS"] = json.dumps(aopts)
        plugin_a = APP_DIR / "hooks" / "antigravity" / "plugin"
        aproc = subprocess.Popen(
            [node, str(plugin_a / "bin" / "server.mjs"),
             "--cloud-config", str(acloud), "--bridge-file", str(abridge),
             "--data-dir", str(astate / ".mqtt-agent")],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, cwd=str(plugin_a), env=envp_a)
        _wait(lambda: abridge.is_file(), 10, label="agy bridge")
        ba = json.loads(abridge.read_text(encoding="utf-8"))

        def a_conflict():
            s = _boss_status(ba["port"], ba["token"])
            return s if (s and (s.get("seats") or {}).get(seat_a, {}).get("leaseState")
                         == "conflict") else None

        _wait(a_conflict, 10, label="agy conflict")
        time.sleep(0.55)  # >2 个探针周期仍被外部租约占席：证明探针未带 force 抢活租
        expect(a_conflict() is not None, "Antigravity 探针以 force 抢踢了外部活租约")
        st_off, _, off_txt = _http(port, "POST", "/mcp/wake/offline",
                                   {"v": 1, "lease_id": ext_lease_id}, token=tok_ext)
        expect(st_off == 200, f"释放外部 lease 失败：{st_off} {off_txt[:160]}")

        def a_recovered():
            s = _boss_status(ba["port"], ba["token"])
            return s if (s and s.get("connected") is True
                         and (s.get("seats") or {}).get(seat_a, {}).get("leaseState")
                         == "active") else None

        srec = _wait(a_recovered, 8, label="agy probe recovery")
        ale = json.loads(ale_lease.read_text(encoding="utf-8"))
        expect(ale.get("lease_id") == srec.get("lease_id")
               and re.fullmatch(r"[0-9a-f]{32}", ale.get("lease_id") or ""),
               f"Antigravity 持久 lease 文件不符：{ale} vs {srec.get('lease_id')}")
        expect(not (zhome / ".mqtt-agent" / "antigravity-wake-lease.json").exists()
               and not (astate / ".mqtt-agent" / "zcode-wake-lease.json").exists(),
               "双端持久 lease 文件必须物理隔离")
        _stop(aproc)
        aproc = None
    finally:
        _stop(zproc)
        _stop(aproc)
        if p.poll() is None:
            p.terminate()


def case_b48_plugin_conflict_recovery(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b48-plugin-conflict-recovery 需 Node >= 22")
    plugin_z = APP_DIR / "hooks" / "zcode" / "plugin"
    plugin_a = APP_DIR / "hooks" / "antigravity" / "plugin"
    r, result = _run_harness(env, node, plugin_z, plugin_a, "base")
    expect(result is not None,
           f"b48 插件 harness 未输出结果（exit={r.returncode}）：stdout尾="
           f"{(r.stdout or '')[-600:]!r} stderr尾={(r.stderr or '')[-600:]!r}")
    expect(r.returncode == 0 and result.get("ok") is True,
           f"b48 插件 harness 失败：failures={result.get('failures')} "
           f"checks={len(result.get('checks') or [])}")
    checks = set(result.get("checks") or [])
    missing = [name for name in _REQUIRED if name not in checks]
    expect(not missing, f"b48 harness 缺断言：{missing}")

    _run_real(env, node)

    if skip_mutations():
        return
    for tag, kind, rel, old, new in _MUTATIONS:
        mut_z, mut_a = plugin_z, plugin_a
        mut_dir = _mutated_plugin(env, tag, kind, rel, old, new)
        if kind == "zcode":
            mut_z = mut_dir
        else:
            mut_a = mut_dir
        mr, mresult = _run_harness(env, node, mut_z, mut_a, tag)
        red = (mr.returncode != 0) or (mresult is not None and mresult.get("ok") is False)
        expect(red, f"{tag} 变异未翻红（假绿）：rc={mr.returncode} "
                    f"result={mresult and mresult.get('failures')}")

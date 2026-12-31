"""b51 T2（V-2-2）ZCode 插件 10 轮在途 lease + deactivate 竞态/404 lease_offline 换新自愈矩阵辅助（不注册为 case）。"""
from __future__ import annotations

import json
import shutil
import subprocess

from matrix.core import expect
from matrix.paths import APP_DIR

_RACE_HARNESS = r'''import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const [pluginDir, tmpRoot] = process.argv.slice(2);
const checks = [];
const failures = [];
function ck(cond, name) { if (cond) checks.push(name); else failures.push(name); }
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 3000, step = 10, label = "wait") {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`waitFor timeout:${label}`);
    await wait(step);
  }
}
const TOKEN = "d".repeat(64);
const NS = "b51ns";
const seat = (id) => `${id}@${NS}`;

function mkCloud() {
  const st = {
    epoch: "e5100001", leases: [], live: new Set(), streams: [], tombstones: new Set(),
    offlines: [], leaseReqs: 0, leaseDelayMs: 0, heartbeatS: 10,
  };
  const server = http.createServer((req, res) => {
    const u = new URL(req.url, "http://127.0.0.1");
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", async () => {
      let body = null;
      if (chunks.length) { try { body = JSON.parse(Buffer.concat(chunks).toString("utf8")); } catch { body = null; } }
      const json = (code, obj) => {
        if (res.writableEnded) return;
        res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify(obj));
      };
      if (req.headers.authorization !== `Bearer ${TOKEN}`) {
        json(401, { ok: false, error: "unauthorized" }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
        st.leaseReqs += 1; st.leases.push(body || {});
        if (st.leaseDelayMs > 0) await wait(st.leaseDelayMs);
        const copy = body || {};
        if (copy.lease_id && st.tombstones.has(copy.lease_id)) {
          json(404, { ok: false, error: "lease_offline" }); return;
        }
        const leaseId = copy.lease_id || crypto.randomBytes(16).toString("hex");
        st.live.add(leaseId);
        const seats = Array.isArray(copy.seats) ? copy.seats : [];
        json(200, { ok: true, v: 1, lease_id: leaseId, holder: `cloud-${leaseId.slice(0, 8)}`,
          machine: copy.machine || "m1", ttl_s: 5, heartbeat_s: st.heartbeatS, epoch: st.epoch,
          last_event_id: `${st.epoch}-0`,
          seats: seats.map((key) => {
            const at = key.indexOf("@");
            return { id: key.slice(0, at), ns: key.slice(at + 1), state: "active" };
          }), warnings: [], caps: ["ack", "group"] });
        return;
      }
      if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
        const leaseId = u.searchParams.get("lease_id");
        if (!st.live.has(leaseId)) { json(404, { ok: false, error: "unknown_lease" }); return; }
        res.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8",
          "Cache-Control": "no-store", "X-Accel-Buffering": "no" });
        const stream = { res, leaseId };
        st.streams.push(stream);
        res.write(`event: ready\ndata: ${JSON.stringify({ v: 1, epoch: st.epoch,
          lease_id: leaseId, resync_required: false, seats: [] })}\n\n`);
        req.on("close", () => {
          const i = st.streams.indexOf(stream);
          if (i >= 0) st.streams.splice(i, 1);
        });
        return;
      }
      if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
        json(200, { ok: true, v: 1, epoch: st.epoch,
          last_event_id: `${st.epoch}-0`, items: [] }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
        json(200, { ok: true, v: 1, acked: true, duplicate: false }); return;
      }
      if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
        st.offlines.push(body || {});
        const lid = body && body.lease_id;
        if (lid) { st.live.delete(lid); st.tombstones.add(lid); }
        json(200, { ok: true, v: 1, released: [] }); return;
      }
      json(404, { ok: false, error: "not_found" });
    });
  });
  return {
    st,
    listen: () => new Promise((r) => server.listen(0, "127.0.0.1", () => r(server.address().port))),
    close: () => new Promise((r) => {
      for (const s of st.streams) { try { s.res.destroy(); } catch { /* ignore */ } }
      try { server.closeAllConnections(); } catch { /* ignore */ }
      server.close(() => r());
    }),
  };
}

function writeCfg(file, base, seatKey) {
  fs.writeFileSync(file, JSON.stringify({
    version: 1, url: base, token: TOKEN, machine: "m1",
    seats: { [seatKey]: { sessionId: "sess1", waitIdle: true, waitIdleTimeoutS: 300 } },
  }));
}

const cloud = mkCloud();
const port = await cloud.listen();
const base = `http://127.0.0.1:${port}`;
const work = fs.mkdtempSync(path.join(tmpRoot || os.tmpdir(), "b51-zcode-race-"));
const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.6.6", path: work, dataPath: work },
  sessions: {
    async readSession() { return { view: "summary", summary: { status: "idle" } }; },
    async sendToSession() { return { admission: "accepted", delivery: "start_now" }; },
  },
};
const FAST = {
  pollIntervalMs: 5, idleSettleMs: 5, postPushCooldownMs: 5, queuedCooldownMs: 5,
  waitIdleTimeoutMs: 100, errorCooldownMs: 5, reconnectBaseMs: 10, reconnectMaxMs: 40,
  reconnectJitter: 0, sseIdleTimeoutMs: 2000, requestTimeoutMs: 1000, heartbeatFallbackMs: 10000,
};
try {
  const plugin = await import(pathToFileURL(path.join(pluginDir, "index.js")).href);
  // 1) 10 轮在途 lease + deactivate：前 8 轮 60ms（wait 内回包），后 2 轮 220ms（wait 超时→迟到 200 补发 offline）
  for (let i = 0; i < 10; i += 1) {
    cloud.st.leaseDelayMs = i < 8 ? 60 : 220;
    const round = path.join(work, `r${i}`);
    fs.mkdirSync(round);
    const cloudFile = path.join(round, "cloud.json");
    const bridgeFile = path.join(round, "bridge.json");
    writeCfg(cloudFile, base, seat("s1"));
    const before = cloud.st.leaseReqs;
    const offBefore = cloud.st.offlines.length;
    await plugin.activate(ctx, { bridgeFile, cloudConfigFile: cloudFile, cloudOptions: FAST });
    await waitFor(() => cloud.st.leaseReqs > before, 2000, 5, `lease-req-${i}`);
    const t0 = Date.now();
    await plugin.deactivate();
    ck(Date.now() - t0 < 600, `B51-ZCODE-race-deactivate-bounded-${i}`);
    await waitFor(() => cloud.st.live.size === 0 && cloud.st.offlines.length > offBefore,
      i < 8 ? 1200 : 1600, 10, `live-zero-${i}`);
    ck(cloud.st.live.size === 0 && cloud.st.offlines.length > offBefore,
      `B51-ZCODE-race-zero-live-${i}`);
  }
  ck(cloud.st.offlines.length >= 10, "B51-ZCODE-race-offline-count");
  cloud.st.leaseDelayMs = 0;
  // 2) 404 lease_offline：持久旧 id 被墓碑 → 清旧换新 ID 自愈
  const heal = path.join(work, "heal");
  fs.mkdirSync(heal);
  const healCfg = path.join(heal, "cloud.json");
  const healLease = path.join(heal, "zcode-wake-lease.json");
  writeCfg(healCfg, base, seat("s1"));
  const oldId = "a".repeat(32);
  cloud.st.tombstones.add(oldId);
  const leaseBefore = cloud.st.leases.length;
  const liveBefore = cloud.st.live.size;
  fs.writeFileSync(healLease, JSON.stringify({
    v: 1, lease_id: oldId, url: base,
    token_id: crypto.createHash("sha256").update(TOKEN).digest("hex").slice(0, 8),
    pid: 99999999,
  }));
  await plugin.activate(ctx, { bridgeFile: path.join(heal, "bridge.json"),
    cloudConfigFile: healCfg, cloudOptions: FAST });
  await waitFor(() => cloud.st.leases.length >= leaseBefore + 2
    && cloud.st.live.size > liveBefore, 2000, 10, "lease_offline-heal");
  const tried = cloud.st.leases.slice(leaseBefore);
  ck(tried[0].lease_id === oldId, "B51-ZCODE-lease_offline-first-carries-old");
  ck(!("lease_id" in tried[1]), "B51-ZCODE-lease_offline-retry-drops-old");
  const healed = await waitFor(() => {
    try {
      const j = JSON.parse(fs.readFileSync(healLease, "utf8"));
      return j.lease_id && j.lease_id !== oldId ? j : null;
    } catch { return null; }
  }, 2000, 10, "lease_offline-persisted");
  ck(healed.lease_id !== oldId && cloud.st.live.has(healed.lease_id), "B51-ZCODE-lease_offline-new-id-persisted");
  await plugin.deactivate();
  await waitFor(() => cloud.st.live.size === 0, 1200, 10, "heal-cleanup");
} catch (err) {
  failures.push(`exception:${err && err.message ? err.message : err}`);
} finally {
  await cloud.close();
  try { fs.rmSync(work, { recursive: true, force: true }); } catch { /* ignore */ }
}
const ok = failures.length === 0 && checks.length > 0;
process.stdout.write(`__B51_T2_ZCODE_RACE_RESULT__=${JSON.stringify({ ok, checks, failures })}\n`);
process.exit(ok ? 0 : 1);
'''

RACE_MUTATIONS = (
    ("M3-no-late-offline", "lib/lease_guard.js",
     "void fireOffline(client, lid, 500);",
     "/* mutated: no late offline */"),
    ("M4-no-lease-offline-clear", "lib/lease_guard.js",
     "if (offline) client.dropReusableLease(client.lease?.leaseId || client.reusableLeaseId || undefined);",
     "if (false) client.dropReusableLease(client.lease?.leaseId || client.reusableLeaseId || undefined);"),
)


def _run(env, node, plugin_dir):
    harness = env.tmp / "b51_t2_zcode_race.mjs"
    harness.write_text(_RACE_HARNESS, encoding="utf-8")
    r = subprocess.run(
        [node, str(harness), str(plugin_dir), str(env.tmp)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(APP_DIR), env=env.subenv)
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B51_T2_ZCODE_RACE_RESULT__="):
            try:
                result = json.loads(line.split("=", 1)[1])
            except ValueError:
                result = None
            break
    return r, result


def run_zcode_race(env, node, plugin_dir, skip_mut=False):
    r, result = _run(env, node, plugin_dir)
    expect(result is not None,
           f"b51 竞态 harness 未输出结果(rc={r.returncode})：{(r.stdout or '')[-400:]}{(r.stderr or '')[-400:]}")
    expect(r.returncode == 0 and result.get("ok") is True,
           f"b51 V-2-2 竞态/自愈基线失败：failures={result.get('failures')} checks={len(result.get('checks') or [])}")
    if skip_mut:
        return
    for tag, rel, old, new in RACE_MUTATIONS:
        dst = env.tmp / f"b51-race-mut-{tag}"
        if dst.exists():
            shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(plugin_dir, dst, ignore=shutil.ignore_patterns("__pycache__"))
        tgt = dst / rel
        text = tgt.read_text(encoding="utf-8")
        expect(old in text, f"{tag} 变异锚点缺失")
        tgt.write_text(text.replace(old, new, 1), encoding="utf-8")
        mr, mres = _run(env, node, dst)
        red = mr.returncode != 0 or (mres is not None and mres.get("ok") is False)
        expect(red, f"{tag} 变异未翻红（假绿）：rc={mr.returncode} result={mres}")

"""b46_zcode_plugin_cloud 的 Node 黑盒驱动 harness（批60 T3 拆出控 ≤700L）。"""

HARNESS = r'''import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { pathToFileURL } from "node:url";

const [pluginDir, workDir] = process.argv.slice(2);
const checks = [];
const failures = [];
function ck(cond, name) {
  if (cond) checks.push(name); else failures.push(name);
}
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

const token = "a".repeat(64);
const ns = "b46ns";
const seat = (id) => `${id}@${ns}`;
const st = {
  epoch: "e0000001", lease: null, streams: [], acks: [], offlines: [],
  backlogCalls: [], backlogItems: [], requests: [], auth401: false,
  conflictSeat: null, seq: 0, resyncNext: false, heartbeatS: 10,
};
function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}")));
  });
}
const server = http.createServer(async (req, res) => {
  const u = new URL(req.url, "http://127.0.0.1");
  st.requests.push({ method: req.method, path: u.pathname });
  const json = (code, obj) => {
    res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    res.end(JSON.stringify(obj));
  };
  if (st.auth401 || req.headers.authorization !== `Bearer ${token}`) {
    json(401, { ok: false, error: "unauthorized" }); return;
  }
  if (req.method === "POST" && u.pathname === "/mcp/wake/lease") {
    const body = await readBody(req);
    const seats = Array.isArray(body.seats) ? body.seats : [];
    if (st.conflictSeat && seats.includes(st.conflictSeat) && body.force !== true) {
      json(409, { ok: false, error: "lease_conflict", seat: st.conflictSeat,
        holder: "cloud-deadbeef", machine: "other", heartbeat_age_s: 3,
        hint: "force=true to take over" });
      return;
    }
    const leaseId = body.lease_id || crypto.randomBytes(16).toString("hex");
    st.lease = { leaseId, holder: `cloud-${leaseId.slice(0, 8)}`, epoch: st.epoch,
      seats: seats.map((key) => { const at = key.indexOf("@");
        return { ns: key.slice(at + 1), id: key.slice(0, at) }; }) };
    json(200, { ok: true, v: 1, lease_id: leaseId, holder: st.lease.holder,
      machine: body.machine || "test-machine", ttl_s: 5, heartbeat_s: st.heartbeatS,
      epoch: st.epoch, last_event_id: `${st.epoch}-0`,
      seats: st.lease.seats.map((s) => ({ ...s, state: "active" })),
      warnings: [], caps: ["ack", "group"] });
    return;
  }
  if (req.method === "GET" && u.pathname === "/mcp/wake/stream") {
    const leaseId = u.searchParams.get("lease_id");
    if (!st.lease || st.lease.leaseId !== leaseId) {
      json(404, { ok: false, error: "unknown_lease" }); return;
    }
    res.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-store", "X-Accel-Buffering": "no" });
    const stream = { res, leaseId, lastEventId: req.headers["last-event-id"] || null };
    st.streams.push(stream);
    res.write("retry: 3000\n\n");
    const resync = Boolean(st.resyncNext); st.resyncNext = false;
    res.write(`event: ready\ndata: ${JSON.stringify({ v: 1, epoch: st.epoch,
      lease_id: leaseId, resync_required: resync, seats: st.lease.seats })}\n\n`);
    req.on("close", () => { const i = st.streams.indexOf(stream);
      if (i >= 0) st.streams.splice(i, 1); });
    return;
  }
  if (req.method === "POST" && u.pathname === "/mcp/wake/ack") {
    const body = await readBody(req); st.acks.push(body);
    json(200, body.kind === "group_message"
      ? { ok: true, v: 1, acked: false, reason: "group_no_ack" }
      : { ok: true, v: 1, acked: true, duplicate: false });
    return;
  }
  if (req.method === "GET" && u.pathname === "/mcp/wake/backlog") {
    st.backlogCalls.push(Object.fromEntries(u.searchParams.entries()));
    json(200, { ok: true, v: 1, epoch: st.epoch,
      last_event_id: `${st.epoch}-${st.seq}`, items: st.backlogItems });
    return;
  }
  if (req.method === "POST" && u.pathname === "/mcp/wake/offline") {
    const body = await readBody(req); st.offlines.push(body);
    json(200, { ok: true, v: 1, released: body.seats || [] });
    return;
  }
  json(404, { ok: false, error: "not_found" });
});
const port = await new Promise((resolve) =>
  server.listen(0, "127.0.0.1", () => resolve(server.address().port)));
const cloudBase = `http://127.0.0.1:${port}`;

function emit(event, data, id) {
  st.seq += 1;
  const line = `id: ${id || `${st.epoch}-${st.seq}`}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const s of [...st.streams]) { try { s.res.write(line); } catch { /* closed */ } }
}
function closeStreams() {
  for (const s of [...st.streams]) { try { s.res.destroy(); } catch { /* ignore */ } }
  st.streams = [];
}
function restartGateway() {
  st.epoch = crypto.randomBytes(4).toString("hex");
  st.seq = 0; st.resyncNext = true; closeStreams();
}
function mkMsg(id, body, extra = {}) {
  const mid = crypto.randomBytes(16).toString("hex");
  return { v: 1, kind: "message", ns, seat: id, msg_id: mid, from: "peer",
    from_ns: ns, to: id, ts: "2026-12-19T16:00:00+08:00", reply_to: null,
    wake: true, track: true, body: `[16:00] peer (私聊) #${mid.slice(0, 8)}\n${body}`,
    prompt: `[16:00] peer (私聊) #${mid.slice(0, 8)}\n${body}`,
    sender_kind: "agent", extra: {}, ...extra };
}
function mkGroup(id, body) {
  const mid = crypto.randomBytes(16).toString("hex");
  return { v: 1, kind: "group_message", ns, seat: id, room: "dev", msg_id: mid,
    seq: 1, from: "peer", from_ns: ns, ts: "2026-12-19T16:00:00+08:00",
    mentions: [id], mention_all: false, wake: true,
    body: `[16:00] peer (群聊:dev) #${mid.slice(0, 8)}\n${body}`,
    prompt: `[16:00] peer (群聊:dev) #${mid.slice(0, 8)}\n${body}`,
    sender_kind: "agent", extra: {} };
}

const sess = { status: new Map(), calls: [], behavior: new Map() };
const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.4.1", path: workDir, dataPath: workDir },
  sessions: {
    async readSession(input) {
      return { view: "summary", summary: { sessionId: input.sessionId,
        status: sess.status.get(input.sessionId) || "idle" } };
    },
    async sendToSession(input) {
      sess.calls.push({ ...input });
      const custom = sess.behavior.get(input.sessionId);
      if (custom) return custom(input);
      return { admission: "accepted", delivery: "start_now" };
    },
  },
};
const bridgeFile = path.join(workDir, "bridge.json");
const cloudFile = path.join(workDir, "cloud.json");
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
  try { json = JSON.parse(text); } catch { /* 非 JSON */ }
  return { status: res.status, json, text };
}
function extError(code, message) {
  const e = new Error(message || code); e.code = code; return e;
}

try {
  await plugin.activate(ctx, { bridgeFile, cloudConfigFile: cloudFile,
    cloudOptions: { pollIntervalMs: 20, idleSettleMs: 30, postPushCooldownMs: 20,
      queuedCooldownMs: 40, waitIdleTimeoutMs: 250, errorCooldownMs: 30,
      reconnectBaseMs: 20, reconnectMaxMs: 80, reconnectJitter: 0,
      sseIdleTimeoutMs: 800, requestTimeoutMs: 1000, heartbeatFallbackMs: 10000 } });
  bridgeInfo = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
  bridgeBase = `http://127.0.0.1:${bridgeInfo.port}`;

  const s0 = await local("/cloud/status");
  ck(s0.status === 200 && s0.json.configured === false && s0.json.state === "disabled",
    "B46-ZP-degraded-local-bridge");
  ck(st.requests.length === 0, "B46-ZP-no-network-without-config");
  ck(!s0.text.includes(bridgeInfo.token), "B46-ZP-status-redact-bridge-token");

  const noauth = await fetch(`${bridgeBase}/cloud/status`);
  ck(noauth.status === 401, "B46-ZP-local-auth-required");
  const evil = await local("/cloud/status", { headers: { Origin: "http://evil.example" } });
  ck(evil.status === 403, "B46-ZP-local-origin-403");

  const cfg = await local("/cloud/config", { method: "POST",
    body: { url: cloudBase, token, machine: "test-machine" } });
  ck(cfg.status === 200 && cfg.json.token_id &&
    !cfg.text.includes(token) && !cfg.text.includes(bridgeInfo.token),
    "B46-ZP-config-redacted");
  for (const [id, sessId] of [["s1", "sess1"], ["s2", "sess2"]]) {
    const b = await local("/cloud/bind", { method: "POST",
      body: { seat: seat(id), sessionId: sessId } });
    ck(b.status === 200 && b.json.seat === seat(id), `B46-ZP-bind-${id}`);
  }
  await waitFor(async () => {
    const s = await local("/cloud/status");
    return s.json.connected && s.json.seats[seat("s1")].leaseState === "active"
      && s.json.seats[seat("s2")].leaseState === "active";
  });
  ck(st.streams.length >= 1, "B46-ZP-lease-stream-connected");

  const m1 = mkMsg("s1", "hello-private");
  emit("message", m1);
  await waitFor(() => sess.calls.some((c) => c.sessionId === "sess1"));
  ck(sess.calls.find((c) => c.sessionId === "sess1").prompt === m1.prompt,
    "B46-ZP-private-prompt-delivered");
  await waitFor(() => st.acks.some((a) => a.msg_id === m1.msg_id));
  ck(st.acks.find((a) => a.msg_id === m1.msg_id).kind === "message",
    "B46-ZP-private-ack-kind");

  const g1 = mkGroup("s2", "hello-group");
  emit("group_message", g1);
  await waitFor(() => sess.calls.some((c) => c.sessionId === "sess2"));
  await waitFor(() => st.acks.some((a) => a.msg_id === g1.msg_id));
  ck(st.acks.find((a) => a.msg_id === g1.msg_id).kind === "group_message",
    "B46-ZP-group-mention-delivered");

  const before = sess.calls.length;
  emit("message", mkMsg("s9", "unbound-seat"));
  await wait(60);
  ck(sess.calls.length === before, "B46-ZP-unbound-seat-isolated");

  await wait(30);
  sess.status.set("sess1", "running");
  const beforeBusy = sess.calls.length;
  const b1 = mkMsg("s1", "merge-one");
  const b2 = mkMsg("s1", "merge-two");
  emit("message", b1); emit("message", b2);
  await waitFor(async () => (await local("/cloud/status")).json.seats[seat("s1")].pendingCount === 2);
  ck(sess.calls.length === beforeBusy, "B46-ZP-busy-no-dispatch");
  sess.status.set("sess1", "idle");
  await waitFor(() => sess.calls.length === beforeBusy + 1);
  const merged = sess.calls[sess.calls.length - 1];
  ck(merged.prompt.includes("merge-one") && merged.prompt.includes("merge-two")
    && merged.prompt.includes("\n\n---\n\n"), "B46-ZP-busy-merge-single-batch");
  await waitFor(() => st.acks.filter((a) => [b1.msg_id, b2.msg_id]
    .includes(a.msg_id)).length === 2);
  ck(st.acks.filter((a) => [b1.msg_id, b2.msg_id].includes(a.msg_id)).length === 2,
    "B46-ZP-merge-acks");

  await wait(30);
  const fA = mkMsg("s1", "will-forbid");
  const fB = mkMsg("s2", "still-delivers");
  sess.behavior.set("sess1", () => { throw extError("forbidden", "outside scope"); });
  emit("message", fA); emit("message", fB);
  await waitFor(() => sess.calls.some((c) => c.prompt === fB.prompt));
  await waitFor(() => st.acks.some((a) => a.msg_id === fB.msg_id));
  ck(!st.acks.some((a) => a.msg_id === fA.msg_id), "B46-ZP-forbidden-no-ack");
  ck(sess.calls.some((c) => c.sessionId === "sess2" && c.prompt === fB.prompt),
    "B46-ZP-forbidden-isolates-other-seat");
  sess.behavior.delete("sess1");
  await waitFor(() => st.acks.some((a) => a.msg_id === fA.msg_id), 2000);
  ck(st.acks.some((a) => a.msg_id === fA.msg_id), "B46-ZP-forbidden-requeue-retry");

  await wait(30);
  closeStreams();
  await waitFor(() => st.streams.length >= 1);
  const dup = mkMsg("s1", "dup-probe");
  emit("message", dup);
  await waitFor(() => sess.calls.filter((c) => c.prompt === dup.prompt).length === 1);
  const lastId = `${st.epoch}-${st.seq}`;
  closeStreams();
  await waitFor(() => st.streams.length >= 1
    && st.streams[st.streams.length - 1].lastEventId === lastId);
  ck(st.streams[st.streams.length - 1].lastEventId === lastId,
    "B46-ZP-reconnect-last-event-id");
  emit("message", { ...dup });
  const fresh = mkMsg("s2", "after-reconnect");
  emit("message", fresh);
  await waitFor(() => sess.calls.some((c) => c.prompt === fresh.prompt));
  ck(sess.calls.filter((c) => c.prompt === dup.prompt).length === 1,
    "B46-ZP-duplicate-msg-deduped");

  await wait(30);
  const already = mkMsg("s1", "backlog-already");
  emit("message", already);
  await waitFor(() => sess.calls.some((c) => c.prompt === already.prompt));
  const backlogNew = mkMsg("s2", "backlog-new");
  st.backlogItems = [{ ...already }, backlogNew];
  restartGateway();
  await waitFor(() => st.backlogCalls.length >= 1, 3000);
  await waitFor(() => sess.calls.some((c) => c.prompt === backlogNew.prompt), 3000);
  ck(sess.calls.filter((c) => c.prompt === already.prompt).length === 1,
    "B46-ZP-backlog-dedupe");
  ck(sess.calls.filter((c) => c.prompt === backlogNew.prompt).length === 1,
    "B46-ZP-backlog-refill");

  await wait(30);
  emit("lease_lost", { v: 1, reason: "holder_overwritten", seat: seat("s1") });
  await waitFor(async () => (await local("/cloud/status")).json.seats[seat("s1")].leaseState === "conflict");
  emit("message", mkMsg("s1", "blocked-conflict"));
  const okOther = mkMsg("s2", "other-ok");
  emit("message", okOther);
  await waitFor(() => sess.calls.some((c) => c.prompt === okOther.prompt));
  ck(!sess.calls.some((c) => c.prompt.includes("blocked-conflict")),
    "B46-ZP-lease-lost-single-seat");
  const rebind = await local("/cloud/bind", { method: "POST",
    body: { seat: seat("s1"), sessionId: "sess1", force: true } });
  ck(rebind.status === 200, "B46-ZP-rebind-force");

  st.conflictSeat = seat("s3");
  const conflict = await local("/cloud/bind", { method: "POST",
    body: { seat: seat("s3"), sessionId: "sess3" } });
  ck(conflict.status === 409 && conflict.json.error === "lease_conflict",
    "B46-ZP-bind-409-passthrough");
  ck(!fs.readFileSync(cloudFile, "utf8").includes(seat("s3")),
    "B46-ZP-bind-409-no-dirty-write");
  st.conflictSeat = null;
  const forced = await local("/cloud/bind", { method: "POST",
    body: { seat: seat("s3"), sessionId: "sess3", force: true } });
  ck(forced.status === 200, "B46-ZP-bind-force");

  const unbind = await local("/cloud/unbind", { method: "POST", body: { seat: seat("s3") } });
  ck(unbind.status === 200 && st.offlines.some((o) => (o.seats || []).includes(seat("s3"))),
    "B46-ZP-unbind-offline");

  const statusText = (await local("/cloud/status")).text;
  ck(!statusText.includes(token) && !statusText.includes(bridgeInfo.token),
    "B46-ZP-status-dual-token-redacted");
  const statusJson = (await local("/cloud/status")).json;
  ck(Boolean(statusJson.stream && statusJson.stream.state && statusJson.diag
    && statusJson.seats[seat("s1")]
    && statusJson.seats[seat("s1")].inflight === false
    && "last_deliver_error" in statusJson.seats[seat("s1")]
    && statusJson.seats[seat("s1")].deliverFailStreak === 0),
    "B46-ZP-status-keepalive-fields");

  const offBefore = st.offlines.length;
  await plugin.deactivate();
  ck(!fs.existsSync(bridgeFile), "B46-ZP-deactivate-cleans-bridge");
  await waitFor(() => st.offlines.length > offBefore, 1000);
  ck(st.offlines.length > offBefore, "B46-ZP-deactivate-offline");
  ck(st.streams.length === 0, "B46-ZP-deactivate-aborts-stream");
} catch (err) {
  failures.push(`exception:${err && err.message ? err.message : err}`);
  try { await plugin.deactivate(); } catch { /* ignore */ }
} finally {
  try { closeStreams(); server.close(); } catch { /* ignore */ }
  const ok = failures.length === 0;
  process.stdout.write(`__B46_PLUGIN_CLOUD_RESULT__=${JSON.stringify({ ok, checks, failures })}\n`);
  process.exit(ok ? 0 : 1);
}
'''

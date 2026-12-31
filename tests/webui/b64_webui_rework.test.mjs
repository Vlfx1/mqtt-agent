// 批64 T2 返工回归测试：动态本地实例 / SSE 房间与实例过滤 / 房间+实例 SWR 与预取 / legacy ns / pending 复合键
// 复用共享轻量 DOM 桩（dom_harness），零浏览器依赖；全部用例留在本文件。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { JS_DIR, createFakeDom, resetSingletons, sleep, waitFor } from "./dom_harness.mjs";
const JS = JS_DIR;
const dom = createFakeDom();
after(() => dom.restore());
const cacheUrl = pathToFileURL(path.join(JS, "cache.js")).href;
const apiUrl = pathToFileURL(path.join(JS, "api.js")).href;
const streamUrl = pathToFileURL(path.join(JS, "pages/space_stream.js")).href;
const runtimeUrl = pathToFileURL(path.join(JS, "runtime.js")).href;
const appFileUrl = pathToFileURL(path.join(JS, "app.js")).href;
let mods = null;
async function loadModules() {
  if (!mods) {
    mods = {
      cacheMod: await import(cacheUrl), apiMod: await import(apiUrl),
      streamMod: await import(streamUrl), runtimeMod: await import(runtimeUrl),
    };
  }
  return mods;
}
let appSeq = 0;
async function bootApp({ handler, hash = "#/overview" } = {}) {
  const fresh = createFakeDom();
  if (handler) fresh.setFetchHandler(handler);
  await resetSingletons();
  const rt = await import(runtimeUrl);
  const initialRoute = rt.state.route;
  fresh.location._hash = hash;
  fresh.location._autoHash = true;
  appSeq += 1;
  await import(`${appFileUrl}?b64rework=${appSeq}`);
  await waitFor(() => rt.state.route !== initialRoute, `app boot render (${hash})`, 2000);
  return fresh;
}
async function gotoHash(app, hash) {
  const { state } = await import(runtimeUrl);
  const prev = state.route;
  const changed = app.window.location.hash !== hash;
  app.window.location.hash = hash;
  if (!changed) app.window.dispatchEvent({ type: "hashchange" });
  await Promise.resolve();
  await waitFor(() => state.route !== prev, `route ${hash}`, 1500);
  return state.route;
}

// ---------------- 1) P2-2 legacy 1.x route ns compatibility ----------------
test("legacy routes accept 1.x namespace shapes; #/i keeps strict v2 validation", async () => {
  const app = await bootApp();
  const { state } = await loadModules().then((m) => m.runtimeMod);
  await gotoHash(app, "#/space/Org%2FTeam");
  assert.equal(state.route.page, "space");
  assert.equal(state.route.ns, "Org/Team");
  await gotoHash(app, "#/space/123/abc");
  assert.equal(state.route.page, "space");
  assert.equal(state.route.ns, "123/abc");
  await gotoHash(app, "#/routes/Org%2FTeam");
  assert.equal(state.route.page, "routes");
  assert.equal(state.route.ns, "Org/Team");
  await gotoHash(app, "#/space/%E4%B8%AD%E6%96%87/abc");
  assert.equal(state.route.page, "space");
  assert.equal(state.route.ns, "中文/abc");
  for (const bad of ["#/space/a+b", "#/space/a/../b", "#/space/a%20b", "#/routes/a%23b"]) {
    await gotoHash(app, "#/overview");
    await gotoHash(app, bad);
    assert.ok(!(state.route.page === "space" && state.route.ns)
      && !(state.route.page === "routes" && state.route.ns),
      `legacy 非法 ns 必须拒绝（${bad}）：${JSON.stringify(state.route)}`);
  }
  await gotoHash(app, "#/i/inst-local/space?ns=123%2Fabc");
  assert.ok(!(state.route.page === "space" && state.route.ns),
    `#/i 必须继续走严格 v2 ns（拒首段纯数字）：${JSON.stringify(state.route)}`);
  await gotoHash(app, "#/i/inst-local/space?ns=org%2Fproj");
  assert.equal(state.route.page, "space");
  assert.equal(state.route.ns, "org/proj");
});

// ---------------- 2) P1-3 dynamic localInstanceId after delayed probe ----------------
test("delayed federation status updates mounted localInstanceId and clears local origin badge", async () => {
  let resolveStatus;
  const statusPromise = new Promise((resolve) => { resolveStatus = resolve; });
  const app = await bootApp({
    hash: "#/space/demo",
    handler: (url) => {
      if (url.includes("api/v2/federation/status")) return statusPromise;
      if (url.includes("/api/ns/demo/group/messages")) {
        return dom.okResponse(200, {
          messages: [{
            msg_id: "g-delayed-1", seq: 1, origin_instance: "inst-delayed",
            room: "default", from: "alice", from_ns: "demo",
            body: "delayed-local-body", ts: "2026-01-01T00:00:01Z",
            received_at: "2026-01-01T00:00:01Z",
          }],
          has_more: false, next_cursor: null, next_before: 1,
        });
      }
      if (url.includes("/api/ns/demo/messages")) {
        return dom.okResponse(200, { messages: [], has_more: false, next_before: null });
      }
      if (url.includes("/api/ns/demo/seats")) {
        return dom.okResponse(200, { seats: [], archived: [] });
      }
      if (url.includes("api/overview")) {
        return dom.okResponse(200, { ok: true, mqtt: "connected", events: [] });
      }
      if (url.includes("api/namespaces")) return dom.okResponse(200, { namespaces: [] });
      if (url.includes("api/health")) {
        return dom.okResponse(200, { ok: true, mqtt: "connected", auth: { enabled: true } });
      }
      return dom.okResponse(200, { ok: true });
    },
  });
  const { state } = await loadModules().then((m) => m.runtimeMod);
  await waitFor(() => app.document.querySelectorAll(".group-msg").length === 1
    && app.document.querySelector(".group-msg").textContent.includes("delayed-local-body"),
  "delayed local message row", 1500);
  assert.equal(state.localInstanceId, "local", "probe still pending: initial local remains local");
  assert.equal(app.document.querySelectorAll(".group-badge--origin").length, 1,
    "before delayed probe, row origin differs from provisional local and shows badge");
  resolveStatus(dom.okResponse(200, {
    ok: true, local_instance_id: "inst-delayed", enabled: false,
    mode: "single", peers: [], bridge: null,
  }));
  await waitFor(() => state.localInstanceId === "inst-delayed", "delayed local id applied", 1500);
  await waitFor(() => app.document.querySelectorAll(".group-badge--origin").length === 0,
    "late local_instance_id must hide local origin badge (even when enabled=false)", 1500);
  assert.equal(app.document.querySelectorAll(".group-msg").length, 1, "row stays mounted");
  assert.equal(app.document.querySelectorAll(".group-badge--origin").length, 0,
    "late local_instance_id must hide local origin badge (even when enabled=false)");
  assert.equal(app.document.getElementById("instance-switcher").hidden, true,
    "single-instance switcher remains hidden");
});

// ---------------- 3) P1-4 SSE room + view instance filtering + pending ----------------
test("SSE group/message filter by room and message origin_instance (never gateway instance_id)", async () => {
  dom.activate();
  await resetSingletons();
  const { mountStream } = await loadModules().then((m) => m.streamMod);
  const host = dom.document.createElement("div");
  const stream = mountStream(host, {
    ns: "demo-sse", room: "ops", instanceId: "inst-remote",
    localInstanceId: "inst-local", autoLoad: false,
  });
  const rows = () => host.querySelectorAll(".group-msg");
  const t = (s) => `2026-01-01T00:00:0${s}Z`;
  const group = (id, extra = {}) => ({
    ns: "demo-sse", room: "ops", instance_id: "inst-local",
    origin_instance: "inst-remote",
    msg: { msg_id: id, origin_instance: "inst-remote", room: "ops",
      from: "alice", to: "human-user", body: id, via: "inbox", direction: "inbox",
      received_at: t(1), ...extra },
  });
  stream.onSseGroupMessage({ ...group("wrong-room"), room: "default",
    msg: { ...group("wrong-room").msg, room: "default" } });
  stream.onSseGroupMessage(group("wrong-origin", { origin_instance: "inst-local" }));
  stream.onSseGroupMessage(group("right-origin-raw-room", { origin_instance: undefined }));
  // message origin missing falls back localInstanceId => does not match explicit remote view
  stream.onSseGroupMessage({ ...group("missing-origin"), origin_instance: undefined,
    msg: { ...group("missing-origin").msg, origin_instance: undefined } });
  assert.equal(rows().length, 1, `only remote origin in room ops allowed: ${rows().map((r) => r.textContent)}`);
  stream.onSseMessage({ ns: "demo-sse", origin_instance: "inst-local",
    instance_id: "inst-remote",
    msg: { msg_id: "dm-wrong-origin", origin_instance: "inst-local", from: "a",
      to: "human-user", body: "dm-wrong", via: "inbox", direction: "inbox",
      received_at: t(2) } });
  stream.onSseMessage({ ns: "demo-sse", origin_instance: "inst-remote",
    instance_id: "inst-local",
    msg: { msg_id: "dm-right", origin_instance: "inst-remote", from: "a",
      to: "human-user", body: "dm-right-body", via: "inbox", direction: "inbox",
      received_at: t(3) } });
  stream.onSseMessage({ ns: "demo-sse", instance_id: "inst-remote",
    msg: { msg_id: "dm-missing-origin", from: "a", to: "human-user",
      body: "dm-missing-body", via: "inbox", direction: "inbox", received_at: t(4) } });
  assert.equal(rows().length, 2, `one group + one remote DM allowed: ${rows().map((r) => r.textContent)}`);
  assert.ok(host.textContent.includes("dm-right-body"), "remote DM view receives remote DM");
  assert.ok(!host.textContent.includes("dm-wrong") && !host.textContent.includes("dm-missing-body"),
    "local/missing-origin DM must not leak into explicit remote view");
  stream.onSsePending({ ns: "demo-sse", origin_instance: "inst-remote",
    msg_id: "right-origin-raw-room", state: "delivered" });
  const row = rows().find((r) => r.textContent.includes("right-origin-raw-room"));
  assert.ok(row && row.textContent.includes("已送达"), "pending updates composite remote row");
  stream.destroy();
});

// ---------------- 4) P2-1 msgCompositeKey/insertLocal + pending local composite ----------------
test("composite key falls back localInstanceId; insertLocal and SSE dedupe; pending updates local row", async () => {
  dom.activate();
  await resetSingletons();
  const { mountStream } = await loadModules().then((m) => m.streamMod);
  const imMod = await import(pathToFileURL(path.join(JS, "pages/im_stream.js")).href);
  assert.equal(imMod.msgCompositeKey({ msg_id: "m1" }, "inst-local"), "inst-local:m1");
  assert.equal(imMod.msgCompositeKey({ msg_id: "m1", origin_instance: "inst-a" }, "inst-local"),
    "inst-a:m1");
  const host = dom.document.createElement("div");
  const stream = mountStream(host, {
    ns: "demo-local", localInstanceId: "inst-local", autoLoad: false,
  });
  stream.insertLocal({ msg_id: "loc1", from: "webui-gateway", to: "bob",
    body: "optimistic", via: "send", direction: "send",
    received_at: "2026-01-01T00:00:01Z" });
  stream.onSseMessage({ ns: "demo-local", origin_instance: "inst-local",
    msg: { msg_id: "loc1", origin_instance: "inst-local", from: "webui-gateway",
      to: "bob", body: "optimistic", via: "send", direction: "send",
      received_at: "2026-01-01T00:00:01Z" } });
  assert.equal(host.querySelectorAll(".group-msg").length, 1,
    "insertLocal row must dedupe with SSE row via composite local key");
  stream.onSseMessage({ ns: "demo-local",
    msg: { msg_id: "loc2", from: "alice", to: "human-user", body: "no-origin",
      via: "inbox", direction: "inbox", received_at: "2026-01-01T00:00:02Z" } });
  stream.onSsePending({ ns: "demo-local", msg_id: "loc2", state: "delivered" });
  const localRow = host.querySelectorAll(".group-msg")
    .find((r) => r.textContent.includes("no-origin"));
  assert.ok(localRow && localRow.textContent.includes("已送达"),
    "pending with missing origin falls back localInstanceId and updates composite row");
  stream.destroy();
});

// ---------------- 5) P1-5 cache/prefetch room + instance dimensions ----------------
test("prefetch default room does not leak into ops room; deep-link prefetch carries room+instance", async () => {
  dom.activate();
  await resetSingletons();
  const { CACHE_KEYS, swrCache } = await loadModules().then((m) => m.cacheMod);
  const { mountStream } = await loadModules().then((m) => m.streamMod);
  const { state } = await loadModules().then((m) => m.runtimeMod);
  const prefetchMod = await import(pathToFileURL(path.join(JS, "prefetch.js")).href);
  state.localInstanceId = "inst-local";
  dom.window.location._hash = "#/overview";
  dom.window.location._autoHash = false;
  const calls = [];
  dom.setFetchHandler((url) => {
    calls.push(url);
    if (url.includes("/api/ns/demo/group/messages")) {
      const u = new URL(url, "http://localhost");
      const room = u.searchParams.get("room") || "default";
      const origin = u.searchParams.get("origin_instance") || "inst-local";
      return dom.okResponse(200, {
        messages: [{ msg_id: `${room}-${origin}`, seq: 1, origin_instance: origin,
          room, from: "alice", body: `${room}-${origin}-body`,
          received_at: "2026-01-01T00:00:01Z" }],
        has_more: false, next_cursor: null, next_before: 1,
      });
    }
    if (url.includes("/api/ns/demo/messages")) {
      return dom.okResponse(200, { messages: [], has_more: false, next_before: null });
    }
    if (url.includes("/api/ns/demo/seats")) {
      return dom.okResponse(200, { seats: [], archived: [] });
    }
    return dom.okResponse(200, { ok: true });
  });
  prefetchMod.setAuthReady(true);
  prefetchMod.cancelAll();
  assert.equal(prefetchMod.prefetchNow("#/space/demo"), true, "legacy space prefetch starts");
  await waitFor(() => swrCache.peek(CACHE_KEYS.spaceMessages("demo", "default", "@all")) !== null,
    "default room prefetched cache", 1500);
  assert.ok(calls.some((u) => u.includes("/group/messages") && u.includes("room=default")),
    `legacy prefetch must request room=default: ${calls}`);
  swrCache.clear();
  calls.length = 0;
  prefetchMod.cancelAll();
  dom.window.location._hash = "#/overview";
  assert.equal(prefetchMod.prefetchNow("#/i/inst-remote/group?ns=demo&room=ops"), true,
    "deep-link group prefetch starts");
  await waitFor(() => swrCache.peek(CACHE_KEYS.spaceMessages("demo", "ops", "inst-remote")) !== null,
    "deep-link prefetched cache", 1500);
  assert.ok(calls.some((u) => u.includes("/group/messages")
    && u.includes("room=ops") && u.includes("origin_instance=inst-remote")),
  `deep-link prefetch must carry room+instance: ${calls}`);
  const host = dom.document.createElement("div");
  const stream = mountStream(host, {
    ns: "demo", room: "ops", instanceId: "inst-remote",
    localInstanceId: "inst-local", autoLoad: true,
  });
  await waitFor(() => host.textContent.includes("ops-inst-remote-body"), "prefetched ops row", 1500);
  assert.ok(!host.textContent.includes("default-inst-local-body"),
    "default room prefetch must not leak into ops room view");
  stream.destroy();
  // mount ops room with local view => must issue room=ops fetch, not show default cache
  swrCache.clear();
  calls.length = 0;
  prefetchMod.cancelAll();
  dom.window.location._hash = "#/overview";
  assert.equal(prefetchMod.prefetchNow("#/space/demo"), true);
  await waitFor(() => swrCache.peek(CACHE_KEYS.spaceMessages("demo", "default", "@all")) !== null,
    "default prefetch again", 1500);
  calls.length = 0;
  const host2 = dom.document.createElement("div");
  const stream2 = mountStream(host2, {
    ns: "demo", room: "ops", localInstanceId: "inst-local", autoLoad: true,
  });
  await waitFor(() => host2.textContent.includes("ops-inst-local-body"), "ops room fetch/render", 1500);
  assert.ok(calls.some((u) => u.includes("/group/messages") && u.includes("room=ops")),
    `ops room must fetch room=ops despite default prefetch: ${calls}`);
  assert.ok(!host2.textContent.includes("default-inst-local-body"),
    "ops room must not render default-room prefetched message");
  stream2.destroy();
  prefetchMod.setAuthReady(false);
});

// ---------------- 5b) P1 unfiltered prefetch @all key vs explicit local view ----------------
test("unfiltered prefetch uses @all key and explicit local view refetches without remote leak", async () => {
  dom.activate();
  await resetSingletons();
  const { CACHE_KEYS, swrCache } = await loadModules().then((m) => m.cacheMod);
  const { mountStream } = await loadModules().then((m) => m.streamMod);
  const { state } = await loadModules().then((m) => m.runtimeMod);
  const prefetchMod = await import(pathToFileURL(path.join(JS, "prefetch.js")).href);
  state.localInstanceId = "inst-local";
  dom.window.location._hash = "#/overview";
  dom.window.location._autoHash = false;
  const calls = [];
  dom.setFetchHandler((url) => {
    calls.push(String(url));
    if (url.includes("/api/ns/demo/group/messages")) {
      const origin = new URL(url, "http://localhost").searchParams.get("origin_instance");
      const rows = [
        { msg_id: "g-local-1", seq: 1, origin_instance: "inst-local", room: "default",
          from: "alice", from_ns: "demo", body: "local-body", ts: "2026-01-01T00:00:01Z",
          received_at: "2026-01-01T00:00:01Z" },
        { msg_id: "g-remote-1", seq: 2, origin_instance: "inst-b", room: "default",
          from: "bob", from_ns: "demo", body: "remote-body", ts: "2026-01-01T00:00:02Z",
          received_at: "2026-01-01T00:00:02Z" },
      ].filter((m) => !origin || m.origin_instance === origin);
      return dom.okResponse(200, { messages: rows, has_more: false, next_cursor: null, next_before: 2 });
    }
    if (url.includes("/api/ns/demo/messages")) {
      return dom.okResponse(200, { messages: [], has_more: false, next_before: null });
    }
    if (url.includes("/api/ns/demo/seats")) {
      return dom.okResponse(200, { seats: [], archived: [] });
    }
    return dom.okResponse(200, { ok: true });
  });
  prefetchMod.setAuthReady(true);
  prefetchMod.cancelAll();
  assert.equal(prefetchMod.prefetchNow("#/space/demo"), true, "unfiltered prefetch starts");
  await waitFor(() => swrCache.peek(CACHE_KEYS.spaceMessages("demo", "default", "@all")) !== null,
    "unfiltered @all prefetch cache", 1500);
  assert.ok(calls.some((u) => u.includes("/group/messages") && !u.includes("origin_instance=")),
    `unfiltered prefetch must omit origin_instance: ${calls}`);
  calls.length = 0;
  const host = dom.document.createElement("div");
  const stream = mountStream(host, {
    ns: "demo", room: "default", instanceId: "inst-local",
    localInstanceId: "inst-local", autoLoad: true,
  });
  await waitFor(() => host.textContent.includes("local-body"), "filtered local row", 1500);
  assert.ok(calls.some((u) => u.includes("/group/messages")
    && u.includes("origin_instance=inst-local")),
  `filtered view must request origin_instance=inst-local: ${calls}`);
  assert.ok(!host.textContent.includes("remote-body"),
    "filtered view must not render inst-b row from mixed prefetch");
  stream.destroy();
  calls.length = 0;
  const hostAll = dom.document.createElement("div");
  const streamAll = mountStream(hostAll, {
    ns: "demo", room: "default", localInstanceId: "inst-local", autoLoad: true,
  });
  await waitFor(() => hostAll.textContent.includes("local-body")
    && hostAll.textContent.includes("remote-body"), "unfiltered prefetched rows", 1500);
  await sleep(30); // >=20ms observation window: catch delayed duplicate /group/messages
  assert.equal(calls.filter((u) => u.includes("/group/messages")).length, 0,
    `unfiltered #/space/demo must reuse @all prefetch: ${calls}`);
  streamAll.destroy();
  prefetchMod.setAuthReady(false);
});

// ---------------- 6) P2-3 afterWrite fixed-prefix invalidation across instances ----------------
test("space/seat writes invalidate fixed prefixes across all rooms/instances", async () => {
  dom.activate();
  await resetSingletons();
  const { swrCache } = await loadModules().then((m) => m.cacheMod);
  const { api } = await loadModules().then((m) => m.apiMod);
  const seed = (k) => swrCache.commit(swrCache.begin(k), { marker: k });
  const msgA = "space:messages:1:inst-a:demo:default";
  const msgB = "space:messages:0:inst-b:demo:ops";
  const seatA = "space:seats:1:inst-a:demo";
  const seatB = "space:seats:0:inst-b:demo";
  const keepKey = "dashboard:1d:hour";
  for (const k of [msgA, msgB, seatA, seatB, "overview", keepKey]) seed(k);
  dom.setFetchHandler(() => dom.okResponse(200, { ok: true }));
  await api.editSeat("demo", "s1", { desc: "x" });
  assert.equal(swrCache.peek(seatA), null, "seat write must invalidate seat prefix inst-a");
  assert.equal(swrCache.peek(seatB), null, "seat write must invalidate seat prefix inst-b");
  assert.ok(swrCache.peek(msgA) !== null && swrCache.peek(msgB) !== null,
    "seat write must leave message caches intact");
  await api.createSpace("demo");
  assert.equal(swrCache.peek(msgA), null, "space write must invalidate message prefix inst-a");
  assert.equal(swrCache.peek(msgB), null, "space write must invalidate message prefix inst-b");
  assert.ok(swrCache.peek(keepKey) !== null, "unrelated cache survives space write");
});

// ---------------- 7) P2-4 only 404/enabled=false is silent; 501 is not ----------------
test("federation status 501 does not permanently mark single-instance probe", async () => {
  let attempts = 0;
  const app = await bootApp({
    handler: (url) => {
      if (url.includes("api/v2/federation/status")) {
        attempts += 1;
        return dom.okResponse(501, { error: "not_implemented" });
      }
      if (url.includes("api/overview")) {
        return dom.okResponse(200, { ok: true, mqtt: "connected", events: [] });
      }
      if (url.includes("api/namespaces")) return dom.okResponse(200, { namespaces: [] });
      if (url.includes("api/health")) {
        return dom.okResponse(200, { ok: true, mqtt: "connected", auth: { enabled: true } });
      }
      return dom.okResponse(200, { ok: true });
    },
  });
  const { state } = await loadModules().then((m) => m.runtimeMod);
  await waitFor(() => attempts >= 1 && state.federationProbing === false, "first 501 probe settled", 1500);
  const first = attempts;
  await gotoHash(app, "#/dashboard");
  await waitFor(() => attempts > first, "HTTP 501 must stay retryable after navigation", 1500);
  assert.ok(attempts > first,
    `HTTP 501 must stay retryable (not silent 404/single lock): attempts ${first}->${attempts}`);
});

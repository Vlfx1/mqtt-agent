// 批64 T2 独立前端测试：WebUI 多实例契约（深链 / 复合去重 / SWR 维度 / 游标 / 降级 / XSS）
// 零浏览器依赖：node:test + assert + fs + 动态 import 实际前端 JS，配共享轻量 DOM 桩（dom_harness）。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { pathToFileURL } from "node:url";
import {
  CSS_DIR, JS_DIR, REPO_ROOT, WEBUI_DIR, GROUP_CSS_SHA256,
  containsValueDeep, createFakeDom, cssText, jsText, listJsFiles, readText,
  resetSingletons, stripJsComments, waitFor, webuiText,
} from "./dom_harness.mjs";
const CSS = CSS_DIR;
const JS = JS_DIR;
const WEBUI = WEBUI_DIR;
const ROOT = REPO_ROOT;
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
  await import(`${appFileUrl}?b64case=${appSeq}`);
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
// ---------------- 1) index.html / federation.css / group.css 硬锚 ----------------
test("index.html: federation.css linked; tokens.css first; group.css line unchanged", () => {
  const html = webuiText("index.html");
  const links = [...html.matchAll(/<link[^>]+rel="stylesheet"[^>]+href="css\/([^"?]+\.css)"/g)].map((m) => m[1]);
  assert.ok(links.length > 0, "index.html has stylesheet links");
  assert.equal(links[0], "tokens.css", "tokens.css must remain first stylesheet");
  assert.ok(links.includes("federation.css"), "federation.css must be linked in index.html");
  assert.ok(links.includes("group.css"), "group.css must remain linked");
  assert.ok(html.includes('  <link rel="stylesheet" href="css/group.css">\n'),
    "group.css link line must be byte-identical to baseline");
  assert.ok(html.indexOf("css/group.css") < html.indexOf("css/markdown.css"),
    "markdown.css must stay after group.css");
  const diskCss = fs.readdirSync(CSS).filter((f) => f.endsWith(".css")).sort();
  assert.deepEqual([...links].sort(), diskCss, "index.html must link exactly all css files (b28)");
  const groupHash = crypto.createHash("sha256").update(fs.readFileSync(path.join(CSS, "group.css"))).digest("hex");
  assert.equal(groupHash, GROUP_CSS_SHA256, "code/webui/css/group.css must remain untouched (0 diff)");
});
test("federation.css exists, <=300 lines, no @import", () => {
  const p = path.join(CSS, "federation.css");
  assert.ok(fs.existsSync(p), "code/webui/css/federation.css must exist");
  const src = cssText("federation.css");
  assert.ok(src.trim().length > 0, "federation.css must not be empty");
  assert.ok(src.split("\n").length <= 300, `federation.css exceeds 300 lines: ${src.split("\n").length}`);
  assert.ok(!/@import\b/.test(src), "federation.css must not use @import (b28)");
});
// ---------------- 2) 既有静态硬锚（part3/part4/b60/b48/stream-filter） ----------------
test("existing static anchors remain intact (part3/part4/b60/b48/stream-filter)", () => {
  const stream = jsText("pages/space_stream.js");
  const im = jsText("pages/im_stream.js");
  const dm = jsText("pages/space_dm.js");
  const composer = jsText("pages/space_composer.js");
  const sse = jsText("sse.js");
  const api = jsText("api.js");
  // part3:41-45
  assert.match(stream, /sortKey\(a\)\s*-\s*sortKey\(b\)/, "part3: ascending sort comparator required");
  assert.doesNotMatch(stream, /sortKey\(b\)\s*-\s*sortKey\(a\)/, "part3: descending comparator forbidden");
  assert.ok(stream.includes("^ack:[0-9a-f]{8,}$"), "part3: isReceipt ack:<8+hex> regex required");
  assert.ok(stream.includes("m.via === 'result'") && stream.includes("m.via === 'sync-result'"),
    "part3: isReceipt via=result/sync-result required");
  assert.ok(!stream.includes("newHeight"), "part3: no newHeight scroll compensation");
  assert.ok(/stickToBottom|scroll\.scrollHeight/.test(stream), "part3: bottom-stick anchor required");
  assert.ok(!stream.includes("scrollToTop") && !stream.includes("scrollToBottom"),
    "part3: old scrollToTop/scrollToBottom must stay absent");
  // part4:312-314
  for (const [name, src] of [["im_stream.js", im], ["space_stream.js", stream], ["space_dm.js", dm], ["space_composer.js", composer]]) {
    assert.ok(!src.includes(".innerHTML"), `${name}: .innerHTML forbidden`);
    assert.ok(!src.includes("html:"), `${name}: el(html:) forbidden`);
  }
  for (const [name, src] of [["im_stream.js", im], ["space_stream.js", stream], ["space_composer.js", composer]]) {
    assert.ok(src.includes("textContent") || src.includes("createTextNode"), `${name}: safe DOM rendering anchor required`);
  }
  // b60:170-181
  assert.ok(sse.includes("new EventSource"), "sse.js must own the only EventSource");
  assert.ok(!stream.includes("new EventSource"), "space_stream.js must not create EventSource");
  assert.ok(sse.includes("getOverview") && sse.includes("status === 401"), "sse.js 401 probe required");
  assert.ok(api.includes("raw.ok !== undefined"), "api.js getHealth raw.ok !== undefined anchor");
  assert.ok(api.includes("resp.status === 401") && api.includes("mqtt-admin-unauthorized"), "api.js 401 broadcast anchor");
  // b48 _UI_MUTS exact patch anchors
  assert.equal(stream.split("    render();\n    stickToBottom();").length - 1, 2,
    "b48 _UI_MUTS: expected exactly 2 'render(); stickToBottom();' anchors");
  assert.ok(stream.includes("    if (filter === key) return;"), "b48 _UI_MUTS: filter same-key early return anchor");
  assert.ok(stream.includes("    if (next === seatFilter) return;"), "b48 _UI_MUTS: seatFilter same-value early return anchor");
  // .stream-filter[data-filter] DOM hard anchor
  assert.ok(stream.includes("stream-filter") && stream.includes("filter"), "space_stream.js must keep .stream-filter buttons");
  assert.ok(stream.includes("dataset: { filter: key }") || stream.includes("dataset.filter"),
    ".stream-filter[data-filter] dataset anchor required");
  // b28: CSS balanced braces / no @import across css dir
  for (const f of fs.readdirSync(CSS).filter((x) => x.endsWith(".css"))) {
    const src = cssText(f);
    assert.ok(!/@import\b/.test(src), `${f}: @import forbidden`);
    let depth = 0;
    for (const ch of stripJsComments(src)) {
      if (ch === "{") depth += 1;
      else if (ch === "}") depth -= 1;
      assert.ok(depth >= 0, `${f}: unbalanced closing brace`);
    }
    assert.equal(depth, 0, `${f}: unbalanced braces`);
  }
});
// ---------------- 3) T2 静态契约标记（防实现缺失/回退） ----------------
test("T2 static contract markers: deep link, composite keys, cursor, federation, cache dimensions", () => {
  const all = listJsFiles().map((p) => readText(p));
  const joined = all.join("\n");
  const stream = jsText("pages/space_stream.js");
  const app = jsText("app.js");
  const cache = jsText("cache.js");
  const api = jsText("api.js");
  const im = jsText("pages/im_stream.js");
  assert.ok(app.includes("function parseHash()") && app.includes("if (head === 'i')")
    && app.includes("INSTANCE_ID_RE.test(instance)") && app.includes("page: 'space', ns, instance, room, query: params"), "app.js/router must implement #/i/<instance_id>/... deep link routing");
  assert.ok(app.includes("new URLSearchParams(query)") && app.includes("params.getAll(key)")
    && app.includes("decodeURIComponent(raw)"), "app.js deep link parser must parse/validate query keys");
  assert.ok(stream.includes("origin_instance"), "space_stream.js must use origin_instance for composite keys");
  assert.ok(/next_cursor/.test(stream) && /next_before/.test(stream), "space_stream.js must handle next_cursor and next_before");
  assert.ok(/\bcursor\b/.test(stream), "space_stream.js must request cursor first");
  assert.ok(im.includes("const origin = String(row.origin_instance || '')")
    && im.includes("if (origin && origin !== String(localInstanceId || 'local'))"),
    "remote badge must compare origin_instance against localInstanceId");
  assert.ok(joined.includes("api/v2/federation/status"), "frontend must call GET /api/v2/federation/status");
  assert.ok(jsText("pages/space.js").includes("localInstanceId") && jsText("pages/space.js").includes("instanceId"),
    "space.js must wire route instance/localInstanceId into mountStream");
  const sp = cache.match(/spaceMessages\s*:\s*\([^)]*\)\s*=>\s*`([^`]+)`/);
  assert.ok(sp, "cache.js CACHE_KEYS.spaceMessages must remain a template-literal key function");
  const template = sp[1];
  assert.ok(template.startsWith("space:messages:"), `spaceMessages key must start with fixed prefix: ${template}`);
  assert.ok(/auth[_A-Za-z]*Epoch|auth_epoch|authEpoch/.test(cache), "cache.js must dimension keys by auth_epoch");
  assert.ok(/instance[_A-Za-z]*Id|instance_id|instanceId/.test(cache), "cache.js must dimension keys by instance_id");
  assert.ok(template.indexOf("space:messages:") < template.search(/auth|instance/i),
    "resource prefix must precede auth/instance dimensions");
  assert.ok(api.includes("CACHE_KEYS.spaceMessagesPrefix")
    && cache.includes("spaceMessagesPrefix: 'space:messages:'"),
    "api.js afterWrite must invalidate fixed space:messages resource prefix");
});
// ---------------- 4) 深链行为（实际执行 app.js + runtime.state） ----------------
test("deep links: #/i/<id>/space & /group, legacy #/..., validation and duplicate query rejection", async () => {
  const app = await bootApp(); const { state } = await loadModules().then((m) => m.runtimeMod);
  await gotoHash(app, "#/i/inst-local/space?ns=org%2Fproj");
  assert.equal(state.route.page, "space", `deep link space page: ${JSON.stringify(state.route)}`);
  assert.equal(state.route.ns, "org/proj", "ns must be decoded exactly once");
  assert.ok(containsValueDeep(state.route, "inst-local"), "route must retain instance id");
  await gotoHash(app, "#/i/inst-local/group?ns=org%2Fproj&room=lobby");
  assert.equal(state.route.page, "space", `group deep link should route to space: ${JSON.stringify(state.route)}`);
  assert.equal(state.route.ns, "org/proj", "group ns decoded once");
  assert.ok(containsValueDeep(state.route, "inst-local"), "group route retains instance");
  assert.ok(containsValueDeep(state.route, "lobby"), "group route retains room");
  await gotoHash(app, "#/space/demo"); assert.equal(state.route.page, "space"); assert.equal(state.route.ns, "demo");
  await gotoHash(app, "#/space/org%2Fproj"); assert.equal(state.route.ns, "org/proj");
  await gotoHash(app, "#/routes/demo"); assert.equal(state.route.page, "routes"); assert.equal(state.route.ns, "demo");
  await gotoHash(app, "#/overview"); assert.equal(state.route.page, "overview");
  await gotoHash(app, "#/logs"); assert.equal(state.route.page, "tasklog");
  for (const bad of ["#/i/x/space?ns=demo", "#/i/INST/space?ns=demo", "#/i/inst_a/space?ns=demo",
    "#/i/inst.a/space?ns=demo", "#/i/-bad/space?ns=demo", "#/i/inst-local/space"]) {
    await gotoHash(app, "#/overview"); await gotoHash(app, bad);
    const r = state.route;
    assert.ok(!(r.page === "space" && r.ns === "demo"), `invalid deep link must not route valid session (${bad}): ${JSON.stringify(r)}`);
    assert.ok(!containsValueDeep(r, "inst_a") && !containsValueDeep(r, "INST"), `invalid instance id must not be retained (${bad}): ${JSON.stringify(r)}`);
  }
  for (const bad of ["#/i/inst-local/space?ns=demo&ns=other", "#/i/inst-local/space?ns=demo&ns=demo",
    "#/i/inst-local/group?ns=demo&room=a&room=b", "#/i/inst-local/space?ns=UPPER",
    "#/i/inst-local/space?ns=org%252Fproj", "#/i/inst-local/space?ns=bad%2F",
    "#/i/inst-local/space?ns=demo&instance=a&instance=b"]) {
    await gotoHash(app, "#/overview"); await gotoHash(app, bad);
    const r = state.route;
    assert.ok(!(r.page === "space" && r.ns), `duplicate/invalid query must be rejected (${bad}): ${JSON.stringify(r)}`);
  }
  await gotoHash(app, "#/i/inst-local/space?ns=demo&utm=1"); assert.equal(state.route.page, "space"); assert.equal(state.route.ns, "demo");
});
// ---------------- 5) cache / SWR / auth_epoch ----------------
test("cache.js: single-arg spaceMessages compatibility + fixed-prefix invalidation via afterWrite", async () => {
  dom.activate();
  const { CACHE_KEYS, swrCache } = await loadModules().then((m) => m.cacheMod);
  const { api } = await loadModules().then((m) => m.apiMod);
  const k1 = CACHE_KEYS.spaceMessages("demo");
  assert.equal(typeof k1, "string"); assert.ok(k1.startsWith("space:messages:"), `key prefix: ${k1}`);
  assert.ok(k1.includes("demo"), `key must include ns: ${k1}`);
  assert.equal(k1, CACHE_KEYS.spaceMessages("demo"), "single-arg call stable within same auth/instance context");
  assert.ok(CACHE_KEYS.spaceMessages("org/proj").includes("org%2Fproj"), "ns must be URI-encoded in key");
  swrCache.clear();
  const dimKeys = ["space:messages:0:inst-a:demo", "space:messages:1:inst-b:demo", "space:messages:demo"];
  for (const k of dimKeys) swrCache.commit(swrCache.begin(k), { marker: k });
  swrCache.commit(swrCache.begin("manage:mcp"), { marker: "keep" });
  swrCache.commit(swrCache.begin("space:seats:0:inst-a:demo"), { marker: "seats" });
  swrCache.commit(swrCache.begin("overview"), { marker: "ov" });
  dom.setFetchHandler(() => dom.okResponse(200, { ok: true }));
  await api.sendMessage({ ns: "demo", to: "x", body: "hi" });
  for (const k of dimKeys) assert.equal(swrCache.peek(k), null, `afterWrite must invalidate fixed prefix key: ${k}`);
  assert.equal(swrCache.peek("overview"), null, "afterWrite must invalidate overview");
  assert.ok(swrCache.peek("manage:mcp") !== null, "afterWrite must keep unrelated keys");
  assert.ok(swrCache.peek("space:seats:0:inst-a:demo") !== null, "space send must not wipe seats cache");
});
test("cache.js: auth_epoch increments and clears cache on login/logout/401", async () => {
  const app = await bootApp(); app.activate();
  const { CACHE_KEYS, swrCache } = await loadModules().then((m) => m.cacheMod);
  const { api } = await loadModules().then((m) => m.apiMod);
  const k0 = CACHE_KEYS.spaceMessages("demo");
  swrCache.commit(swrCache.begin(k0), { marker: "old" });
  app.setFetchHandler(() => app.okResponse(200, { ok: true }));
  await api.adminLogin("tok");
  const k1 = CACHE_KEYS.spaceMessages("demo");
  assert.equal(swrCache.stats().size, 0, "login must clear old cache");
  assert.notEqual(k1, k0, "login must advance auth_epoch in cache key");
  swrCache.commit(swrCache.begin(k1), { marker: "session1" });
  await api.adminLogout();
  const k2 = CACHE_KEYS.spaceMessages("demo");
  assert.equal(swrCache.stats().size, 0, "logout must clear cache");
  assert.notEqual(k2, k1, "logout must advance auth_epoch in cache key");
  swrCache.commit(swrCache.begin(k2), { marker: "session2" });
  app.setFetchHandler((url) => {
    if (url.includes("api/overview")) return app.okResponse(401, { error: "unauthorized" });
    return app.okResponse(200, { ok: true });
  });
  let unauthorized = false;
  app.window.addEventListener("mqtt-admin-unauthorized", () => { unauthorized = true; });
  await assert.rejects(() => api.getOverview());
  const k3 = CACHE_KEYS.spaceMessages("demo");
  assert.equal(swrCache.stats().size, 0, "401 must clear cache");
  assert.notEqual(k3, k2, "401 must advance auth_epoch in cache key");
  assert.ok(unauthorized, "401 must broadcast mqtt-admin-unauthorized login flow");
});
// ---------------- 6) 群分页游标 + groupHasMore 门控 ----------------
test("group pagination: cursor preferred over before, next_before fallback, groupHasMore gating", async () => {
  dom.activate();
  const { mountStream } = await loadModules().then((m) => m.streamMod);
  const { swrCache } = await loadModules().then((m) => m.cacheMod);
  swrCache.clear();
  const groupCalls = [];
  dom.setFetchHandler((url) => {
    if (url.includes("/group/messages")) {
      groupCalls.push(url);
      if (url.includes("cursor=")) {
        return dom.okResponse(200, {
          messages: [{ msg_id: "g2", seq: 2, origin_instance: "inst-a", room: "default", from: "a", body: "g2", received_at: "2026-01-01T00:00:02Z" }],
          has_more: true, next_before: 5,
        });
      }
      if (url.includes("before=5")) return dom.okResponse(200, { messages: [], has_more: true, next_cursor: null, next_before: null });
      return dom.okResponse(200, {
        messages: [{ msg_id: "g1", seq: 1, origin_instance: "inst-a", room: "default", from: "a", body: "g1", received_at: "2026-01-01T00:00:01Z" }],
        has_more: true, next_cursor: "g1:1", next_before: 1,
      });
    }
    if (url.includes("/messages")) return dom.okResponse(200, { messages: [], has_more: false, next_before: null });
    return dom.okResponse(200, { ok: true });
  });
  const host = dom.document.createElement("div");
  const stream = mountStream(host, { ns: "demo-pager", autoLoad: true, instanceId: "inst-remote" });
  assert.deepEqual(host.querySelectorAll(".stream-filter").map((b) => b.dataset.filter), ["all", "group", "dm"], ".stream-filter[data-filter] anchor");
  await waitFor(() => groupCalls.length >= 1, "initial group load", 1500);
  assert.ok(groupCalls[0].includes("origin_instance=inst-remote"), `instance view must filter archive by origin_instance: ${groupCalls[0]}`);
  await waitFor(() => host.querySelectorAll(".group-msg").length === 1
    && host.querySelector(".group-panel__more") && host.querySelector(".group-panel__more").hidden === false,
  "first page rendered with load-more", 1500);
  const more = host.querySelector(".group-panel__more");
  assert.ok(more, ".group-panel__more wrapper required");
  assert.equal(more.hidden, false, "has_more + next_cursor must show load-more");
  const btn = host.querySelector(".group-panel__more .btn") || host.querySelector(".group-panel__more button");
  assert.ok(btn, "load-more button required");
  btn.click();
  await waitFor(() => groupCalls.length >= 2, "second group load", 1500);
  assert.ok(groupCalls[1].includes("cursor=g1%3A1"), `second page must send cursor: ${groupCalls[1]}`);
  await waitFor(() => host.querySelectorAll(".group-msg").length === 2, "second page rendered", 1500);
  assert.equal(more.hidden, false, "has_more + next_before must keep load-more visible");
  btn.click();
  await waitFor(() => groupCalls.length >= 3, "third group load", 1500);
  assert.ok(groupCalls[2].includes("before=5"), `fallback must send before: ${groupCalls[2]}`);
  await waitFor(() => more.hidden === true, "load-more hidden when has_more lacks cursor/next_before", 1500);
  assert.equal(more.hidden, true, "has_more without cursor/next_before must hide load-more");
  stream.destroy();
  // has_more=true 但无 cursor/next_before：即使有旧 seq 行也不得显示加载更早
  swrCache.clear();
  dom.setFetchHandler((url) => {
    if (url.includes("/group/messages")) {
      return dom.okResponse(200, {
        messages: [{ msg_id: "g9", seq: 9, origin_instance: "inst-a", room: "default", from: "a", body: "g9", received_at: "2026-01-01T00:00:01Z" }],
        has_more: true, next_cursor: null, next_before: null,
      });
    }
    if (url.includes("/messages")) return dom.okResponse(200, { messages: [], has_more: false, next_before: null });
    return dom.okResponse(200, { ok: true });
  });
  const host2 = dom.document.createElement("div");
  const stream2 = mountStream(host2, { ns: "demo-pager2", autoLoad: true });
  await waitFor(() => host2.querySelectorAll(".group-msg").length === 1, "g9 row rendered", 1500);
  const more2 = host2.querySelector(".group-panel__more");
  assert.ok(more2, ".group-panel__more wrapper required (2)");
  assert.equal(more2.hidden, true, "groupHasMore must require next_cursor ?? next_before");
  stream2.destroy();
});
// ---------------- 7) 复合键去重 / pending / DOM data-msg-id / XSS / 远端徽标 ----------------
test("composite (origin_instance, msg_id) dedupe across stream/merge/pending and DOM data-msg-id", async () => {
  dom.activate();
  const { mountStream } = await loadModules().then((m) => m.streamMod);
  const { swrCache } = await loadModules().then((m) => m.cacheMod);
  swrCache.clear();
  dom.setFetchHandler(() => dom.okResponse(200, { messages: [], has_more: false, next_before: null }));
  const host = dom.document.createElement("div");
  const stream = mountStream(host, { ns: "demo-dedupe", autoLoad: false, localInstanceId: "inst-local" });
  const t = (s) => `2026-01-01T00:00:0${s}Z`;
  stream.onSseGroupMessage({ ns: "demo-dedupe", room: "default", instance_id: "inst-local", origin_instance: "inst-a",
    msg: { msg_id: "m1", origin_instance: "inst-a", room: "default", from: "alice", body: "group-a", received_at: t(1) } });
  stream.onSseGroupMessage({ ns: "demo-dedupe", room: "default", instance_id: "inst-local", origin_instance: "inst-b",
    msg: { msg_id: "m1", origin_instance: "inst-b", room: "default", from: "bob", body: "group-b", received_at: t(2) } });
  stream.onSseMessage({ ns: "demo-dedupe", instance_id: "inst-local", origin_instance: "inst-a",
    msg: { msg_id: "m2", origin_instance: "inst-a", from: "alice", to: "human-user", body: "dm-a", via: "inbox", direction: "inbox", received_at: t(3) } });
  stream.onSseMessage({ ns: "demo-dedupe", instance_id: "inst-local", origin_instance: "inst-b",
    msg: { msg_id: "m2", origin_instance: "inst-b", from: "bob", to: "human-user", body: "dm-b", via: "inbox", direction: "inbox", received_at: t(4) } });
  const dedupeRows = () => host.querySelectorAll(".group-msg");
  assert.equal(dedupeRows().length, 4, `same msg_id from different origins must not swallow each other: ${dedupeRows().map((r) => r.dataset.msgId)}`);
  const text = host.textContent;
  assert.ok(text.includes("group-a") && text.includes("group-b"), "both group rows rendered");
  assert.ok(text.includes("dm-a") && text.includes("dm-b"), "both dm rows rendered");
  assert.ok(!text.includes("undefined"), "must never render undefined");
  const ids = dedupeRows().map((r) => String(r.dataset.msgId || ""));
  assert.equal(new Set(ids).size, 4, `DOM data-msg-id must be unique per (origin,msg): ${ids}`);
  for (const id of ids) assert.ok(id.includes("inst-a") || id.includes("inst-b"), `data-msg-id must include origin_instance: ${id}`);
  const groupAId = ids.find((id) => id.includes("inst-a") && id.includes("m1"));
  const groupBId = ids.find((id) => id.includes("inst-b") && id.includes("m1"));
  assert.ok(groupAId && groupBId && groupAId !== groupBId, "group data-msg-id composite keys differ");
  stream.onSseGroupMessage({ ns: "demo-dedupe", room: "default", instance_id: "inst-local", origin_instance: "inst-a",
    msg: { msg_id: "m1", origin_instance: "inst-a", room: "default", from: "alice", body: "group-a-dup", received_at: t(1) } });
  assert.equal(dedupeRows().length, 4, "duplicate (origin_instance,msg_id) must be deduped");
  stream.onSsePending({ ns: "demo-dedupe", instance_id: "inst-local", origin_instance: "inst-a", msg_id: "m1", state: "delivered" });
  const rowA = dedupeRows().find((r) => String(r.dataset.msgId).includes("inst-a") && String(r.dataset.msgId).includes("m1"));
  const rowB = dedupeRows().find((r) => String(r.dataset.msgId).includes("inst-b") && String(r.dataset.msgId).includes("m1"));
  assert.ok(rowA && rowB, "both composite rows exist for pending check");
  assert.ok(rowA.textContent.includes("已送达"), `pending must update matching origin row: ${rowA.textContent}`);
  assert.ok(!rowB.textContent.includes("已送达"), `pending must not leak to other origin row: ${rowB.textContent}`);
  stream.destroy();
});
test("XSS safety & remote-only origin badge: textContent/el only, no undefined/local badge spam", async () => {
  dom.activate();
  const { mountStream } = await loadModules().then((m) => m.streamMod);
  const { swrCache } = await loadModules().then((m) => m.cacheMod);
  swrCache.clear();
  dom.setFetchHandler(() => dom.okResponse(200, { messages: [], has_more: false, next_before: null }));
  for (const p of listJsFiles()) {
    const code = stripJsComments(readText(p));
    const rel = path.relative(ROOT, p);
    assert.ok(!/\.(innerHTML|outerHTML)\s*=/.test(code), `${rel}: innerHTML/outerHTML assignment forbidden`);
    assert.ok(!/insertAdjacentHTML\s*\(/.test(code), `${rel}: insertAdjacentHTML forbidden`);
    assert.ok(!/document\.write\s*\(/.test(code), `${rel}: document.write forbidden`);
  }
  dom.resetCreatedTags();
  const host = dom.document.createElement("div");
  const stream = mountStream(host, { ns: "demo-xss", autoLoad: false, localInstanceId: "inst-local" });
  const payload = '"><img src=x onerror="window.__xss=1"><script>window.__xss=2</script>';
  const originPayload = "inst-remote" + payload;
  stream.onSseGroupMessage({ ns: "demo-xss", room: "default", instance_id: "inst-local", origin_instance: originPayload,
    msg: { msg_id: "x1", origin_instance: originPayload, room: "default", room_key: payload,
      from: payload, seat: payload, body: payload, received_at: "2026-01-01T00:00:01Z" } });
  stream.onSseGroupMessage({ ns: "demo-xss", room: "default", instance_id: "inst-local",
    msg: { msg_id: "x2", from: "local-seat", body: "local-body", received_at: "2026-01-01T00:00:02Z" } });
  assert.ok(!dom.createdTags.includes("script") && !dom.createdTags.includes("img"), "no script/img element may be created from remote fields");
  const text = host.textContent;
  assert.ok(text.includes(payload), "malicious remote text must render literally via textContent");
  assert.ok(!text.includes("undefined"), "must never render undefined");
  const xssRows = host.querySelectorAll(".group-msg");
  assert.equal(xssRows.length, 2);
  const remoteRow = xssRows.find((r) => r.textContent.includes("inst-remote") || r.textContent.includes(payload));
  const localRow = xssRows.find((r) => r.textContent.includes("local-body"));
  assert.ok(remoteRow && localRow, "remote and local rows both rendered");
  assert.ok(!localRow.textContent.includes("inst-remote"), `local row must not show remote origin badge: ${localRow.textContent}`);
  assert.ok(remoteRow.textContent.includes("inst-remote"), `remote row must render origin badge: ${remoteRow.textContent}`);
  stream.destroy();
});
// ---------------- 8) 联邦状态探测降级（404 / enabled=false / 401 / 5xx） ----------------
test("federation status probe: single/404 hides switcher; 401 follows login; 5xx not permanent", async () => {
  const { state } = await loadModules().then((m) => m.runtimeMod);
  const base = (url, statusHandler) => {
    if (url.includes("api/v2/federation/status")) return statusHandler(url);
    if (url.includes("api/overview")) return dom.okResponse(200, { ok: true, mqtt: "connected", events: [] });
    if (url.includes("api/namespaces")) return dom.okResponse(200, { namespaces: [] });
    if (url.includes("api/health")) return dom.okResponse(200, { ok: true, mqtt: "connected", auth: { enabled: true } });
    return dom.okResponse(200, { ok: true });
  };
  const app404 = await bootApp({ handler: (url) => base(url, () => dom.okResponse(404, { error: "not_found" })) });
  await waitFor(() => state.federationProbed === true
    && app404.fetchCalls.some((c) => c.url.includes("api/v2/federation/status")),
  "404 status probe settled", 1500);
  const calls404 = app404.fetchCalls.filter((c) => c.url.includes("api/v2/federation/status"));
  assert.equal(calls404.length, 1, `404 status probe must not loop: ${calls404.length}`);
  assert.ok(!app404.document.body.textContent.includes("404"), "404 must not surface error banner");
  assert.equal(app404.document.getElementById("instance-switcher").hidden, true, "404 must hide instance switcher");
  const appSingle = await bootApp({ handler: (url) => base(url, () => dom.okResponse(200, {
    ok: true, local_instance_id: "inst-local", enabled: false, mode: "single", peers: [], bridge: null,
  })) });
  await waitFor(() => state.federationProbed === true
    && appSingle.fetchCalls.some((c) => c.url.includes("api/v2/federation/status")),
  "single status probe settled", 1500);
  assert.equal(appSingle.fetchCalls.filter((c) => c.url.includes("api/v2/federation/status")).length, 1);
  assert.equal(appSingle.document.getElementById("instance-switcher").hidden, true, "enabled=false must hide instance switcher");
  const app401 = await bootApp({ handler: (url) => base(url, () => dom.okResponse(401, { error: "unauthorized" })) });
  await waitFor(() => {
    const modalText = app401.document.getElementById("modal-root").textContent;
    return modalText.includes("凭据") || modalText.includes("管理密码");
  }, "401 on status probe must trigger login flow", 1500);
  const modalText = app401.document.getElementById("modal-root").textContent;
  assert.ok(modalText.includes("凭据") || modalText.includes("管理密码"),
    `401 on status probe must trigger login flow, modal=${JSON.stringify(modalText)}`);
  let attempts = 0;
  const app5xx = await bootApp({
    handler: (url) => base(url, () => {
      attempts += 1;
      if (attempts === 1) return dom.okResponse(500, { error: "boom" });
      if (attempts === 2) throw new Error("network down");
      return dom.okResponse(200, {
        ok: true, local_instance_id: "inst-local", enabled: true, mode: "federated",
        peers: [{ instance_id: "inst-peer", online: true, transport: "bridge", error: null }],
        bridge: { configured: true, running: true },
      });
    }),
  });
  await waitFor(() => attempts >= 1 && state.federationProbing === false, "first 5xx probe settled", 1500);
  await gotoHash(app5xx, "#/settings");
  await waitFor(() => attempts >= 2, "navigation re-probes after 5xx", 1500);
  await waitFor(() => state.federationProbing === false, "second probe settled", 1500);
  assert.ok(attempts >= 2, `5xx must not permanently lock single-instance; navigation re-probes: ${attempts}`);
  assert.equal(app5xx.document.getElementById("instance-switcher").hidden, true, "still-degraded 5xx must not show bogus peers");
  await gotoHash(app5xx, "#/dashboard");
  await waitFor(() => attempts >= 3 && state.route.page === "dashboard", "network failure re-probes and routes", 1500);
  assert.ok(attempts >= 3, `network failure must not permanently lock single-instance: ${attempts}`);
  await waitFor(() => app5xx.document.getElementById("instance-switcher").hidden === false,
    "recovered federation shows switcher", 1500);
  assert.equal(state.route.page, "dashboard", "navigation must still work after 5xx/network status probe");
  assert.equal(app5xx.document.getElementById("instance-switcher").hidden, false, "recovered federation must show switcher");
});

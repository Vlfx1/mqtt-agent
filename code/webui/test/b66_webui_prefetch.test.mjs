// 批 66 T1 WebUI 单测：预取抢占（AbortController + 代次门）、local 键失效与显式远端键保留。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import {
  createFakeDom, flushAsync, moduleUrl, resetSingletons, waitFor, withGlobals,
} from "../../../tests/webui/dom_harness.mjs";

const dom = createFakeDom();
after(() => dom.restore());
const cacheMod = await import(moduleUrl("cache.js"));
const prefetchMod = await import(moduleUrl("prefetch.js"));
const runtimeMod = await import(moduleUrl("runtime.js"));
const { swrCache, CACHE_KEYS, setCacheInstanceId } = cacheMod;
const { state } = runtimeMod;

function okResponse(body) {
  return {
    ok: true,
    status: 200,
    headers: { get: () => null },
    text: async () => JSON.stringify(body),
  };
}

test("setCacheInstanceId invalidates old local keys but keeps explicit remote keys", async () => {
  await resetSingletons();
  const seed = (k) => swrCache.commit(swrCache.begin(k), { marker: k });
  const localMsg = "space:messages:0:local:demo:default";
  const localSeats = "space:seats:0:local:demo";
  const remoteMsg = "space:messages:0:inst-remote:demo:default";
  const keep = "overview";
  for (const k of [localMsg, localSeats, remoteMsg, keep]) seed(k);
  setCacheInstanceId("local");
  setCacheInstanceId("inst-local");
  assert.equal(swrCache.peek(localMsg), null, "old local messages key must be invalidated");
  assert.equal(swrCache.peek(localSeats), null, "old local seats key must be invalidated");
  assert.ok(swrCache.peek(remoteMsg) !== null, "explicit remote instance key must survive");
  assert.ok(swrCache.peek(keep) !== null, "unrelated cache must survive");
  setCacheInstanceId("local");
});

test("prefetchNow preempts in-flight slow target and immediately starts new target", async () => {
  await resetSingletons();
  state.localInstanceId = "inst-local";
  const calls = [];
  const aborted = [];
  const mockFetch = (url, opts = {}) => {
    const u = String(url);
    calls.push(u);
    const signal = opts.signal;
    if (u.includes("/group/messages") && u.includes("room=slow")) {
      return new Promise((_resolve, reject) => {
        if (signal) {
          signal.addEventListener("abort", () => {
            aborted.push(u);
            const err = new Error("aborted");
            err.name = "AbortError";
            reject(err);
          }, { once: true });
        }
      });
    }
    if (u.includes("/group/messages") && u.includes("room=fast")) {
      return Promise.resolve(okResponse({
        messages: [{ msg_id: "fast-1", seq: 1, origin_instance: "inst-a",
          room: "fast", from: "bob", body: "fast-body",
          received_at: "2026-01-01T00:00:02Z" }],
        has_more: false, next_cursor: null, next_before: 1,
      }));
    }
    if (u.includes("/messages")) {
      return Promise.resolve(okResponse({ messages: [], has_more: false, next_before: null }));
    }
    if (u.includes("/seats")) {
      return Promise.resolve(okResponse({ seats: [], archived: [] }));
    }
    return Promise.resolve(okResponse({ ok: true }));
  };
  try {
    await withGlobals({ fetch: mockFetch, window: dom.window, localStorage: dom.localStorage }, async () => {
      dom.window.location._hash = "#/overview";
      dom.window.location._autoHash = false;
      prefetchMod.setAuthReady(true);
      prefetchMod.cancelAll();
      assert.equal(prefetchMod.prefetchNow("#/i/inst-a/group?ns=demo&room=slow"), true);
      await waitFor(() => calls.some((u) => u.includes("room=slow")), "slow request start", 1000);
      assert.equal(prefetchMod.prefetchNow("#/i/inst-a/group?ns=demo&room=fast"), true,
        "new target must preempt active prefetch instead of being dropped");
      await waitFor(() => swrCache.peek(CACHE_KEYS.spaceMessages("demo", "fast", "inst-a")) !== null,
        "fast prefetched cache", 1500);
      await waitFor(() => aborted.length > 0, "old in-flight aborted", 500);
      await flushAsync();
      assert.equal(swrCache.peek(CACHE_KEYS.spaceMessages("demo", "slow", "inst-a")), null,
        "aborted/stale target must not commit cache");
      assert.ok(calls.some((u) => u.includes("room=fast")), "fast request must be issued");
    });
  } finally {
    prefetchMod.setAuthReady(false);
  }
});

test("prefetch preemption must not abort shared page consumer on same key", async () => {
  await resetSingletons();
  state.localInstanceId = "inst-local";
  const calls = [];
  let aborted = 0;
  let slowResolve = null;
  const mockFetch = (url, opts = {}) => {
    const u = String(url);
    calls.push(u);
    const signal = opts.signal;
    if (u.includes("/group/messages") && u.includes("room=pageslow")) {
      return new Promise((resolve, reject) => {
        slowResolve = () => resolve(okResponse({
          messages: [{ msg_id: "pageslow-1", seq: 1, origin_instance: "inst-a",
            room: "pageslow", from: "alice", body: "pageslow-body",
            received_at: "2026-01-01T00:00:01Z" }],
          has_more: false, next_cursor: null, next_before: 1,
        }));
        if (signal) {
          signal.addEventListener("abort", () => {
            aborted += 1;
            const err = new Error("aborted");
            err.name = "AbortError";
            reject(err);
          }, { once: true });
        }
      });
    }
    if (u.includes("/group/messages") && u.includes("room=pagefast")) {
      return Promise.resolve(okResponse({
        messages: [{ msg_id: "pagefast-1", seq: 1, origin_instance: "inst-a",
          room: "pagefast", from: "bob", body: "pagefast-body",
          received_at: "2026-01-01T00:00:02Z" }],
        has_more: false, next_cursor: null, next_before: 1,
      }));
    }
    if (u.includes("/messages")) {
      return Promise.resolve(okResponse({ messages: [], has_more: false, next_before: null }));
    }
    if (u.includes("/seats")) {
      return Promise.resolve(okResponse({ seats: [], archived: [] }));
    }
    return Promise.resolve(okResponse({ ok: true }));
  };
  try {
    await withGlobals({ fetch: mockFetch, window: dom.window, localStorage: dom.localStorage }, async () => {
      dom.window.location._hash = "#/overview";
      dom.window.location._autoHash = false;
      prefetchMod.setAuthReady(true);
      prefetchMod.cancelAll();
      assert.equal(prefetchMod.prefetchNow("#/i/inst-a/group?ns=demo&room=pageslow"), true);
      await waitFor(() => calls.some((u) => u.includes("room=pageslow")), "slow request start", 1000);
      const pageKey = CACHE_KEYS.spaceMessages("demo", "pageslow", "inst-a");
      const pagePromise = swrCache.runDedup(pageKey, async () => ({ fallback: true }));
      assert.equal(prefetchMod.prefetchNow("#/i/inst-a/group?ns=demo&room=pagefast"), true,
        "new prefetch target should still start");
      await waitFor(() => swrCache.peek(CACHE_KEYS.spaceMessages("demo", "pagefast", "inst-a")) !== null,
        "fast prefetched cache", 1500);
      await waitFor(() => typeof slowResolve === "function", "pageslow deferred ready", 1000);
      slowResolve();
      const pageRes = await pagePromise;
      assert.equal(pageRes.committed, true, "shared page consumer must still commit");
      assert.equal(aborted, 0, "shared page consumer fetch must not be aborted");
      assert.equal(pageRes.value.groupData.messages[0].msg_id, "pageslow-1");
    });
  } finally {
    prefetchMod.setAuthReady(false);
  }
});

test("prefetchSpace still issues seats/group/dm when localInstanceId is local", async () => {
  await resetSingletons();
  state.localInstanceId = "local";
  const calls = [];
  const mockFetch = (url) => {
    const u = String(url);
    calls.push(u);
    if (u.includes("/api/ns/demo/seats")) {
      return Promise.resolve(okResponse({ seats: [], archived: [] }));
    }
    if (u.includes("/api/ns/demo/group/messages")) {
      return Promise.resolve(okResponse({
        messages: [], has_more: false, next_cursor: null, next_before: null,
      }));
    }
    if (u.includes("/api/ns/demo/messages")) {
      return Promise.resolve(okResponse({ messages: [], has_more: false, next_before: null }));
    }
    return Promise.resolve(okResponse({ ok: true }));
  };
  try {
    await withGlobals({ fetch: mockFetch, window: dom.window, localStorage: dom.localStorage }, async () => {
      dom.window.location._hash = "#/overview";
      dom.window.location._autoHash = false;
      prefetchMod.setAuthReady(true);
      prefetchMod.cancelAll();
      assert.equal(prefetchMod.prefetchNow("#/space/demo"), true);
      await waitFor(() => calls.some((u) => u.includes("/api/ns/demo/seats"))
        && calls.some((u) => u.includes("/api/ns/demo/group/messages"))
        && calls.some((u) => u.includes("/api/ns/demo/messages")), "seats/group/dm prefetch requests", 1500);
      assert.ok(calls.some((u) => u.includes("/api/ns/demo/seats")
        && u.includes("include_archived=1")), `seats prefetch must keep include_archived=1: ${calls}`);
      assert.ok(calls.some((u) => u.includes("/api/ns/demo/group/messages")
        && u.includes("room=default")), `group prefetch must carry room=default: ${calls}`);
      assert.ok(calls.some((u) => u.includes("/api/ns/demo/messages")
        && !u.includes("/group/")), `dm prefetch must hit messages endpoint: ${calls}`);
    });
  } finally {
    prefetchMod.setAuthReady(false);
  }
});

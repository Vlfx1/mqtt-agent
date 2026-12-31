// 批 66 T1：Space 首屏席位栏在 federation 异步回填 local_instance_id 后必须重拉不空白。
import test from "node:test";
import assert from "node:assert/strict";
import {
  createFakeDom, moduleUrl, resetSingletons, waitFor, withGlobals,
} from "../../../tests/webui/dom_harness.mjs";

test("space: federation async backfill triggers seat reload on new seatKey", async () => {
  const dom = createFakeDom();
  try {
    await resetSingletons();
    dom.window.location._hash = "#/space/demo";
    dom.window.location._autoHash = false;
    const { swrCache, setCacheInstanceId } = await import(moduleUrl("cache.js"));
    const { state } = await import(moduleUrl("runtime.js"));
    const spaceMod = await import(moduleUrl("pages/space.js"));
    let seatCalls = 0;
    const ok = (body) => ({
      ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(body),
    });
    const mockFetch = (url) => {
      const u = String(url);
      if (u.includes("/api/ns/demo/seats")) {
        seatCalls += 1;
        if (seatCalls === 1) return new Promise(() => {});
        return Promise.resolve(ok({
          seats: [{ id: "seat-new", kind: "ai", liveness: "fresh", state: "online",
            worktree: "master", machine: "m" }],
          archived: [],
        }));
      }
      if (u.includes("/api/ns/demo/messages") || u.includes("/api/ns/demo/group/messages")) {
        return Promise.resolve(ok({ messages: [], has_more: false, next_before: null, next_cursor: null }));
      }
      if (u.includes("/api/ns/demo/read")) return Promise.resolve(ok({ marked: 0 }));
      return Promise.resolve(ok({ ok: true }));
    };
    await withGlobals({ fetch: mockFetch }, async () => {
      swrCache.clear();
      setCacheInstanceId("local");
      state.localInstanceId = "local";
      state.route = { page: "space", ns: "demo", instance: null, room: null };
      state.page = null;
      const ctx = {
        state,
        markDataFresh() {},
        refreshNamespaces() { return Promise.resolve(); },
        navigate() {},
        setTitle() {},
      };
      const container = dom.document.createElement("div");
      dom.document.body.appendChild(container);
      let page;
      try {
        page = spaceMod.mount(container, ctx, "demo");
        await waitFor(() => seatCalls === 1, "initial local seats request", 1000);
        state.localInstanceId = "inst-local";
        setCacheInstanceId("inst-local");
        page.onFederationStatus();
        await waitFor(() => seatCalls >= 2, "reload seats after federation backfill", 1000);
        await waitFor(() => container.querySelector('[data-seat-id="seat-new"]') !== null,
          "seat-new rendered", 1500);
      } finally {
        if (page && typeof page.destroy === "function") page.destroy();
        swrCache.clear();
      }
    });
  } finally {
    await resetSingletons();
    dom.restore();
  }
});

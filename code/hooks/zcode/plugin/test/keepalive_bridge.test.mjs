// zcode-mqtt-wake 本地桥路由退役单测（批65 T1：旧写路由物理删除，管理端点保留）。
import test, { after } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { activate, deactivate } from "../index.js";
import { tmpDir, cleanupTmpDirs } from "./keepalive_helpers.mjs";
after(cleanupTmpDirs);

test("V-1-2 旧本地桥 /send /create /session 恒 404，/health 与 /cloud/status 保留", async () => {
  const dir = tmpDir("zcode-bridge-retire-");
  const bridgeFile = path.join(dir, "bridge.json");
  const ctx = {
    extension: { id: "zcode-mqtt-wake", version: "0.9.0", path: dir, dataPath: dir },
    sessions: {
      sendToSession: () => new Promise(() => {}),
      createSession: () => new Promise(() => {}),
    },
  };
  await activate(ctx, { bridgeFile });
  try {
    const info = JSON.parse(fs.readFileSync(bridgeFile, "utf8"));
    const base = `http://127.0.0.1:${info.port}`;
    const headers = { Authorization: `Bearer ${info.token}`,
      "Content-Type": "application/json" };
    const health = await fetch(`${base}/health`, { headers });
    assert.equal(health.status, 200);
    const status = await fetch(`${base}/cloud/status`, { headers });
    assert.equal(status.status, 200);
    for (const [method, pathname, body] of [
      ["POST", "/send", { sessionId: "sess-1", prompt: "hello" }],
      ["POST", "/create", { prompt: "hello" }],
      ["GET", "/session/sess-1", undefined],
      ["POST", "/session/sess-1/message", { prompt: "hello" }],
      ["POST", "/wake", { request_id: "x" }],
      ["GET", "/status", undefined],
    ]) {
      const res = await fetch(`${base}${pathname}`, { method, headers,
        body: body === undefined ? undefined : JSON.stringify(body) });
      const json = await res.json();
      assert.equal(res.status, 404, `${method} ${pathname} 必须 404：${JSON.stringify(json)}`);
    }
  } finally {
    await deactivate();
  }
});

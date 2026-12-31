// 批54 R-1a：ZCode wake_health 通用 scheme + protocol-relative URL 脱敏对称单测。
import test from "node:test";
import assert from "node:assert/strict";

import { WakeDiag, redactDiagText, scrubDeliverError } from "../lib/wake_health.js";

const TOKEN = "SECRET-TOKEN-123456";
const HEX64 = "a".repeat(64);

test("R-1a ZCode: redactDiagText covers generic scheme and protocol-relative URLs", () => {
  for (const url of ["ws://u:p@h/x", "wss://h/s?t=1", "mqtts://host:8883/a", "//cdn.example/a"]) {
    assert.equal(redactDiagText(url), "[REDACTED_URL]", url);
  }
  assert.equal(redactDiagText("pre ws://u:p@h/x mid //cdn.example/a post"),
    "pre [REDACTED_URL] mid [REDACTED_URL] post");
  assert.equal(redactDiagText(`x ${TOKEN} ${HEX64} ws://h/x`, [TOKEN]),
    "x [REDACTED] [REDACTED] [REDACTED_URL]");
  assert.equal(redactDiagText("a//b"), "a//b");
  assert.equal(redactDiagText("not-accepted:rejected/none/none"),
    "not-accepted:rejected/none/none");
});

test("R-1a ZCode: scrubDeliverError shares URL rules and keeps error codes", () => {
  for (const url of ["ws://u:p@h/x", "wss://h/s?t=1", "mqtts://host:8883/a", "//cdn.example/a"]) {
    assert.equal(scrubDeliverError(url), "redacted_url", url);
  }
  assert.equal(scrubDeliverError("a//b"), "a//b");
  assert.equal(scrubDeliverError("not-accepted:rejected/none/none"),
    "not-accepted:rejected/none/none");
});

test("R-1a ZCode: WakeDiag clips after URL redaction", () => {
  const diag = new WakeDiag({ redact: (text) => redactDiagText(text, [TOKEN]) });
  const ev = diag.push({ type: "probe", code: `ws://h/${"x".repeat(200)}` });
  assert.equal(ev.code.startsWith("[REDACTED_URL]"), true);
  assert.ok(ev.code.length <= 120);
  const log = diag.pushLogLine(`send_failed seat=s1 code=//cdn.example/${"y".repeat(200)}`);
  assert.ok(log.code.length <= 120);
  assert.equal(log.code.includes("cdn.example"), false);
});

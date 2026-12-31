// 批 64 T1：将权威 wake_core.mjs 同步到 AGY/Gemini 插件副本（手动执行；禁改版本号）。
// 用法：node code/hooks/zcode/plugin/scripts/sync_wake_core.mjs
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const source = path.resolve(here, "..", "lib", "wake_core.mjs");
const targets = [
  path.resolve(here, "..", "..", "..", "antigravity", "plugin", "lib", "wake_core.mjs"),
  path.resolve(here, "..", "..", "..", "gemini", "plugin", "lib", "wake_core.mjs"),
];

function normalized(text) {
  return text.replace(/\r\n/g, "\n");
}
function sha(text) {
  return crypto.createHash("sha256").update(text, "utf8").digest("hex");
}

const raw = normalized(fs.readFileSync(source, "utf8"));
const digest = sha(raw);
for (const target of targets) {
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, raw, { encoding: "utf8" });
  const got = sha(normalized(fs.readFileSync(target, "utf8")));
  if (got !== digest) throw new Error(`wake_core sync hash mismatch: ${target}`);
  console.log(`${path.relative(process.cwd(), target)} ${got}`);
}
console.log(`authoritative ${digest}`);

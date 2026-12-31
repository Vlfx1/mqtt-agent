// ZCode PostToolUse fail-open hook（批47 T2 / 契约 B）：只投递自动切绑，不等待结果。
// 零三方依赖、零 stdout、全路径 try/catch 恒 exit 0；HTTP ≤150ms，总兜底 ≤320ms。
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

const WHITELIST = /__bus_(?:brief|send|query)$/;
const hardTimer = setTimeout(() => process.exit(0), 320);

function done() {
  clearTimeout(hardTimer);
  process.exit(0);
}

function bridgeFile() {
  const home = process.env.USERPROFILE || process.env.HOME || os.homedir();
  return path.join(home, ".mqtt-agent", "zcode-wake-bridge.json");
}

function postBind(payload) {
  let info;
  try {
    info = JSON.parse(fs.readFileSync(bridgeFile(), "utf8"));
  } catch {
    done();
    return;
  }
  const port = info && info.port;
  const token = info && info.token;
  if (!Number.isInteger(port) || port < 1 || port > 65535
      || typeof token !== "string" || !token) {
    done();
    return;
  }
  const body = Buffer.from(JSON.stringify(payload), "utf8");
  let req;
  try {
    req = http.request({
      host: "127.0.0.1", port, path: "/cloud/bind", method: "POST", agent: false,
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": "application/json",
        "Content-Length": String(body.length),
      },
      timeout: 150,
    }, (res) => {
      res.resume();
      res.on("end", done);
      res.on("error", done);
    });
  } catch {
    done();
    return;
  }
  req.on("timeout", () => { try { req.destroy(); } catch { /* ignore */ } done(); });
  req.on("error", done);
  try {
    req.end(body);
  } catch {
    done();
  }
}

function handle(raw) {
  let input;
  try {
    input = JSON.parse(raw);
  } catch {
    done();
    return;
  }
  const sessionId = input && typeof input.session_id === "string"
    ? input.session_id.trim() : "";
  const toolName = input && typeof input.tool_name === "string"
    ? input.tool_name.trim() : "";
  let toolInput = input && input.tool_input;
  if (typeof toolInput === "string") {
    try { toolInput = JSON.parse(toolInput); } catch { toolInput = null; }
  }
  const agent = toolInput && typeof toolInput.agent === "string"
    ? toolInput.agent.trim() : "";
  if (!sessionId || !toolName || !agent || !WHITELIST.test(toolName)) {
    done();
    return;
  }
  postBind({ auto: true, sessionId, agent, tool: toolName });
}

let raw = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk) => {
  if (raw.length < 4 * 1024 * 1024) raw += chunk;
});
process.stdin.on("end", () => {
  try { handle(raw); } catch { done(); }
});
process.stdin.on("error", done);

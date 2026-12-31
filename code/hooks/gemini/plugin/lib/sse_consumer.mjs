// mqtt-agent Gemini 桌面端伴生插件 —— SSE 原始流消费（批59 T3 最小 parity）。
// 负责连接后 idle 超时、数据活动回调和帧分发；流结束/超时统一 resolve 结果。
import { SseParser } from "./envelope.mjs";

export function consumeSse({
  res, idleMs = 45000, onFrame, onActivity = () => {}, log = () => {},
}) {
  const parser = new SseParser();
  const limit = Number(idleMs);
  return new Promise((resolve) => {
    let done = false;
    let idleTimer = null;
    let resync = false;
    const finish = (value) => {
      if (done) return;
      done = true;
      if (idleTimer) clearTimeout(idleTimer);
      try { res.destroy(); } catch { /* ignore */ }
      resolve(value);
    };
    const touchIdle = () => {
      if (!(Number.isFinite(limit) && limit > 0)) return;
      if (idleTimer) clearTimeout(idleTimer);
      idleTimer = setTimeout(() => {
        log("stream_idle_timeout", `${Math.round(limit)}ms`);
        finish("reconnect");
      }, Math.max(100, limit));
      if (typeof idleTimer.unref === "function") idleTimer.unref();
    };
    const feed = (frames) => {
      for (const frame of frames) {
        if (!frame) continue;
        if (onFrame(frame, { finish })) resync = true;
      }
      if (resync) finish("backlog");
    };
    const onData = (chunk) => {
      onActivity();
      touchIdle();
      try {
        feed(parser.push(chunk));
      } catch { /* 畸形帧不炸连接 */ }
    };
    touchIdle();
    res.on("data", onData);
    res.on("end", () => {
      try { feed(parser.end()); } catch { /* ignore */ }
      finish("reconnect");
    });
    res.on("error", () => finish("reconnect"));
    res.on("close", () => finish("reconnect"));
  }).catch(() => "reconnect");
}

// mqtt-agent Antigravity 插件 —— 云端 /backlog 分页拉取（批59 T3 / keyset 分页兼容）。
// 缺 has_more/next_cursor 视同 has_more=false；全部页成功后才返回首页锁定的 high_water。
import { requestJson } from "./config.mjs";

export async function fetchBacklogPages({
  client, urlFor, timeoutMs, onPage, isLive,
}) {
  let nextCursor = "";
  let highWater = "";
  let pages = 0;
  const seenCursors = new Set();
  for (;;) {
    const res = await requestJson(urlFor(nextCursor), {
      headers: client.headers(), timeoutMs,
    });
    if (!isLive()) return { stale: true };
    if (res.status !== 200 || !res.json || res.json.ok !== true) {
      return { status: res.status || 0, error: res.error || `http_${res.status || 0}` };
    }
    const j = res.json;
    if (pages === 0) {
      highWater = typeof j.high_water_event_id === "string" && j.high_water_event_id
        ? j.high_water_event_id
        : (typeof j.last_event_id === "string" && j.last_event_id ? j.last_event_id : "");
    }
    await onPage(j, pages);
    pages += 1;
    if (j.has_more !== true) break;
    const nxt = j.next_cursor;
    if (typeof nxt !== "string" || !nxt || nxt === nextCursor || seenCursors.has(nxt)) {
      return { status: 200, error: "backlog_bad_cursor" };
    }
    seenCursors.add(nxt);
    nextCursor = nxt;
  }
  return { ok: true, highWater, pages };
}

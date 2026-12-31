// mqtt-agent Gemini 桌面端伴生插件 —— /backlog 分页补拉（批59 T3 / 批59 T2 keyset 分页契约）。
// 缺 has_more/next_cursor 视同 has_more=false；首页锁定 high_water_event_id（兼容旧
// last_event_id）；仅当全部页都成功处理后才返回最终游标，中途失败绝不推进。
import { endpoint } from "./config.mjs";

export const BACKLOG_LIMIT = 50;

function textField(value) {
  return typeof value === "string" && value ? value : "";
}

/**
 * 顺序拉取 /backlog 全部分页并逐条处理。
 * onItem(item) 返回 false 表示该条未成功送达（停止翻页且不返回游标）。
 * 返回 { ok, status, cursor, epoch, pages, items, error }。
 */
export async function walkBacklog({
  http, baseUrl, leaseId, token, timeoutMs, signal, onItem,
  log = () => {}, sleep = async () => {}, gapMs = 100, limit = BACKLOG_LIMIT,
}) {
  let nextCursor = "";
  let highWater = "";
  let epoch = "";
  let pages = 0;
  let total = 0;
  const seenCursors = new Set();
  for (;;) {
    let url = endpoint(baseUrl,
      `/mcp/wake/backlog?lease_id=${encodeURIComponent(leaseId)}`
      + `&limit=${Math.max(1, Math.min(200, Number(limit) || BACKLOG_LIMIT))}`);
    if (nextCursor) url += `&cursor=${encodeURIComponent(nextCursor)}`;
    let resp;
    try {
      resp = await http.requestJson(url, {
        token, timeoutMs, signal,
      });
    } catch (error) {
      log("backlog_net_error", (error && error.code) || "io");
      return { ok: false, status: 0, cursor: "", epoch, pages, items: total, error: "net" };
    }
    const status = Number(resp && resp.status) || 0;
    const data = (resp && resp.body) || {};
    if (status !== 200 || data.ok !== true) {
      log("backlog_error", `${status}`);
      return { ok: false, status, cursor: "", epoch, pages, items: total, error: "http" };
    }
    if (pages === 0) {
      highWater = textField(data.high_water_event_id) || textField(data.last_event_id);
      epoch = textField(data.epoch);
    } else if (!epoch && textField(data.epoch)) {
      epoch = textField(data.epoch);
    }
    const items = Array.isArray(data.items) ? data.items : [];
    for (const item of items) {
      let ok = false;
      try {
        ok = (await onItem(item)) !== false;
      } catch (error) {
        log("backlog_item_error", (error && error.code) || "exception");
        ok = false;
      }
      if (!ok) {
        return { ok: false, status, cursor: "", epoch, pages, items: total, error: "deliver" };
      }
      total += 1;
    }
    pages += 1;
    const hasMore = data.has_more === true;
    if (!hasMore) break;
    const next = textField(data.next_cursor);
    if (!next || next === nextCursor || seenCursors.has(next)) {
      log("backlog_pagination_invalid", `page=${pages}`);
      return { ok: false, status, cursor: "", epoch, pages, items: total, error: "cursor" };
    }
    seenCursors.add(next);
    nextCursor = next;
    await sleep(Math.max(1, Number(gapMs) || 1));
  }
  return { ok: true, status: 200, cursor: highWater, epoch, pages, items: total, error: "" };
}

export function clearBacklogRetry(client) {
  if (client.backlogRetryTimer) {
    clearTimeout(client.backlogRetryTimer);
    client.backlogRetryTimer = null;
  }
  client.backlogRetryAttempts = 0;
  client._backlogAgain = false;
}

export function scheduleBacklogRetry(client) {
  if (client.stopped || !client.leaseId || client.backlogRetryTimer) return;
  const rawBase = client.options.backlogRetryMs ?? client.options.recoveryRetryMs ?? 5000;
  const rawMax = client.options.backlogRetryMaxMs ?? client.options.recoveryRetryMaxMs ?? 60000;
  const base = Math.max(1, Number(rawBase) || 5000);
  const max = Math.max(base, Number(rawMax) || 60000);
  const attempt = Math.min(Number(client.backlogRetryAttempts) || 0, 6);
  const delay = Math.min(max, Math.round(base * (2 ** attempt)));
  client.backlogRetryAttempts = attempt + 1;
  client.log("backlog_retry_scheduled", `attempt=${attempt + 1} in=${delay}ms`);
  client.backlogRetryTimer = setTimeout(() => {
    client.backlogRetryTimer = null;
    if (client.stopped || !client.leaseId) return;
    void client._syncBacklog();
  }, delay);
  if (typeof client.backlogRetryTimer.unref === "function") client.backlogRetryTimer.unref();
}

async function doSyncBacklog(client) {
  if (!client.leaseId || client.stopped) return false;
  const gen = client.generation;
  const leaseId = client.leaseId;
  const result = await walkBacklog({
    http: client.http,
    baseUrl: client.config.url,
    leaseId,
    token: client.config.token,
    timeoutMs: client.options.requestTimeoutMs,
    signal: client.stopCtl.signal,
    gapMs: client.options.backlogGapMs,
    log: (event, detail) => client.log(event, detail),
    sleep: (ms) => client._sleep(ms),
    onItem: (item) => {
      if (client.stopped || client.generation !== gen || client.leaseId !== leaseId) {
        return false;
      }
      return client._enqueue(() => client._handleEvent(item));
    },
  });
  if (client.stopped || client.generation !== gen || client.leaseId !== leaseId) {
    return false;
  }
  if (!result.ok) {
    if (result.status === 404) client.leaseId = "";
    // 单条投递失败（含 window_unavailable/chat_not_found）或 HTTP/cursor 失败：
    // 记失败状态并排受控 backlog 重试，待全页补齐后再推进游标，不搁置后续未读。
    if (result.status !== 404 && result.status !== 401 && result.status !== 403) {
      if (result.error === "deliver") {
        client.lastError = "backlog:deliver";
        client.log("backlog_deliver_retry", `status=${result.status} pages=${result.pages}`);
      }
      scheduleBacklogRetry(client);
    }
    return false;
  }
  clearBacklogRetry(client);
  if (result.epoch) client.epoch = result.epoch;
  if (result.cursor) client.cursor = result.cursor;
  client.log("backlog_synced", `items=${result.items} pages=${result.pages}`);
  await client._sleep(client.options.backlogGapMs);
  return true;
}

export function syncCloudBacklog(client) {
  if (client._backlogPromise) {
    client._backlogAgain = true;
    return client._backlogPromise;
  }
  const p = doSyncBacklog(client).catch((error) => {
    client.log("backlog_task_error", (error && error.code) || "exception");
    return false;
  }).finally(() => {
    if (client._backlogPromise === p) client._backlogPromise = null;
    if (client._backlogAgain && !client.stopped && client.leaseId) {
      client._backlogAgain = false;
      scheduleBacklogRetry(client);
    }
  });
  client._backlogPromise = p;
  return p;
}

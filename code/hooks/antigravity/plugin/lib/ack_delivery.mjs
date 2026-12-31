// Antigravity 插件 —— 投递/ack 台账（批59 T3 / 批64 T1 复合键）：已投递复合键与 ack 失败回退。
// 统一以 (origin_instance, msg_id) 复合键记账；缺 origin 由宿主本地 instance_id 兜底，
// 绝不退化为裸 msg_id。ack 失败释放 SeatGate.seen，使服务端重投可重新进入并只补 ack。
import { dedupKey } from "./wake_core.mjs";

export function dedupKeyOf(item, localInstanceId = "local") {
  if (!item || typeof item !== "object") return "";
  if (typeof item._dedup_key === "string" && item._dedup_key) return item._dedup_key;
  const key = dedupKey(item.origin_instance, item.msg_id || item.id,
    localInstanceId || "local");
  return key.valid ? key.key : "";
}

export function keyResolver(client, keyOf) {
  if (typeof keyOf === "function") return keyOf;
  return (item) => (client && typeof client.dedupKeyFor === "function"
    ? client.dedupKeyFor(item) : dedupKeyOf(item));
}

export function createDeliveredLedger(cap = 1024) {
  const items = new Map();
  return {
    has(id) { return items.has(String(id || "")); },
    remember(id) {
      const key = String(id || "");
      if (!key) return;
      items.set(key, 1);
      while (items.size > cap) items.delete(items.keys().next().value);
    },
    forget(id) { items.delete(String(id || "")); },
    size() { return items.size; },
  };
}

export function splitDelivered(ledger, batch, keyOf) {
  const resolve = keyResolver(null, keyOf);
  const fresh = [];
  const dupes = [];
  for (const item of batch) {
    const key = resolve(item);
    if (key && ledger.has(key)) dupes.push(item);
    else fresh.push(item);
  }
  return { fresh, dupes };
}

export async function ackBatch(client, seatKey, items, delivery, gate, keyOf) {
  if (!Array.isArray(items) || items.length === 0) return { failed: [] };
  const resolve = keyResolver(client, keyOf);
  const outcomes = await Promise.all(items.map(async (item) => {
    let ok = false;
    try {
      const ackResult = await client.ack(seatKey, item, delivery);
      ok = ackResult !== false;
    } catch {
      ok = false;
    }
    return { item, ok };
  }));
  const failed = outcomes.filter((o) => !o.ok).map((o) => o.item);
  if (failed.length && gate && typeof gate.releaseSeen === "function") {
    const keys = new Set(failed.map((item) => resolve(item)).filter(Boolean));
    if (keys.size) gate.releaseSeen(keys);
  }
  return { failed };
}

export async function ackDuplicates(client, seatKey, dupes, gate, ledger, keyOf) {
  if (!Array.isArray(dupes) || dupes.length === 0) return;
  const resolve = keyResolver(client, keyOf);
  const res = await ackBatch(client, seatKey, dupes, "direct", gate, resolve);
  const failed = new Set(res.failed.map((item) => resolve(item)).filter(Boolean));
  for (const item of dupes) {
    const key = resolve(item);
    if (key && !failed.has(key)) ledger.forget(key);
  }
}

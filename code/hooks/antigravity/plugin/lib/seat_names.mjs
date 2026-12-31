// 批68 T2：不可变 seat key 的缓存名 / lease 四元组 / cursorless renamed 纯函数。
// 从 cloud_sse.mjs 拆出以守 800L 行预算；不改变路由 key、不触碰 SeatGate/配置 epoch。
import { validCachedName } from "./config.mjs";

export function seatKeyParts(key) {
  const at = typeof key === "string" ? key.indexOf("@") : -1;
  if (at <= 0 || at === key.length - 1) return null;
  return { id: key.slice(0, at), ns: key.slice(at + 1) };
}

export function parseLeaseSeatItems(raw) {
  if (!Array.isArray(raw)) return [];
  const out = [];
  for (const item of raw) {
    if (typeof item === "string" && item) {
      out.push({ key: item, id: "", ns: "", space_name: "", seat_name: "", state: "" });
      continue;
    }
    if (!item || typeof item !== "object" || Array.isArray(item)) continue;
    const id = typeof item.id === "string" ? item.id : "";
    const ns = typeof item.ns === "string" ? item.ns : "";
    if (!id || !ns) continue;
    out.push({
      key: `${id}@${ns}`, id, ns,
      space_name: validCachedName(item.space_name),
      seat_name: validCachedName(item.seat_name),
      state: typeof item.state === "string" ? item.state : "",
    });
  }
  return out;
}

export function applySeatNameUpdates(config, items) {
  let changed = false;
  for (const it of items || []) {
    const entry = config?.seats?.[it.key];
    if (!entry) continue;
    if (it.space_name && entry.space_name !== it.space_name) {
      entry.space_name = it.space_name;
      changed = true;
    }
    if (it.seat_name && entry.seat_name !== it.seat_name) {
      entry.seat_name = it.seat_name;
      changed = true;
    }
  }
  return changed;
}

export function updateNamesFromFrame(config, ev) {
  if (!ev || typeof ev !== "object" || Array.isArray(ev)) return false;
  const ns = typeof ev.ns === "string" ? ev.ns : "";
  const seat = typeof ev.seat === "string" ? ev.seat : "";
  const spaceName = validCachedName(ev.space_name);
  const seatName = validCachedName(ev.seat_name);
  if (!ns || !seat || (!spaceName && !seatName)) return false;
  const entry = config?.seats?.[`${seat}@${ns}`];
  if (!entry) return false;
  let changed = false;
  if (spaceName && entry.space_name !== spaceName) { entry.space_name = spaceName; changed = true; }
  if (seatName && entry.seat_name !== seatName) { entry.seat_name = seatName; changed = true; }
  return changed;
}

export function applyRenamedToConfig(config, ev) {
  if (!ev || typeof ev !== "object" || Array.isArray(ev)) return false;
  if (Object.prototype.hasOwnProperty.call(ev, "event_id")
      || Object.prototype.hasOwnProperty.call(ev, "kind")) return false;
  const spaceId = typeof ev.space_id === "string" ? ev.space_id : "";
  const spaceName = validCachedName(ev.space_name);
  if (!spaceId || !spaceName) return false;
  const hasSeatId = Object.prototype.hasOwnProperty.call(ev, "seat_id");
  const hasSeatName = Object.prototype.hasOwnProperty.call(ev, "seat_name");
  if (hasSeatId !== hasSeatName) return false;
  const seatId = hasSeatId && typeof ev.seat_id === "string" ? ev.seat_id : "";
  const seatName = hasSeatName ? validCachedName(ev.seat_name) : "";
  if (hasSeatId && (!seatId || !seatName)) return false;
  let changed = false;
  for (const [key, entry] of Object.entries(config?.seats || {})) {
    const parts = seatKeyParts(key);
    if (!parts || parts.ns !== spaceId) continue;
    if (hasSeatId && parts.id !== seatId) continue;
    if (entry.space_name !== spaceName) { entry.space_name = spaceName; changed = true; }
    if (hasSeatId && entry.seat_name !== seatName) { entry.seat_name = seatName; changed = true; }
  }
  return changed;
}

export function resolveLeaseSeat(config, lease, requestedKey, beforeKeys) {
  const items = lease?.seatInfo || [];
  if (!items.length) return null;
  if (config?.seats?.[requestedKey]) {
    return items.find((it) => it.key === requestedKey) || null;
  }
  const reqParts = seatKeyParts(requestedKey);
  const matches = [];
  for (const it of items) {
    if (it.key === requestedKey) { matches.push(it); continue; }
    if (reqParts && it.id === reqParts.id && it.ns === reqParts.ns) { matches.push(it); continue; }
    if (reqParts && it.seat_name && it.space_name
        && it.seat_name.toLowerCase() === reqParts.id.toLowerCase()
        && it.space_name.toLowerCase() === reqParts.ns.toLowerCase()) {
      matches.push(it);
    }
  }
  if (matches.length === 1) return matches[0];
  if (matches.length > 1) return null;
  if (beforeKeys) {
    const fresh = items.filter((it) => !beforeKeys.has(it.key));
    if (fresh.length === 1) return fresh[0];
  }
  return null;
}

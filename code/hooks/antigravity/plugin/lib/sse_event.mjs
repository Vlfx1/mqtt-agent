// mqtt-agent Antigravity 插件 —— SSE 帧安全解析（批59 T3）：JSON 解析/字段校验成功后才允许推进游标。
export function parseSseEvent(block) {
  const event = block.event || "message";
  let data = null;
  if (block.data) {
    try { data = JSON.parse(block.data); } catch { return null; }
    if (!data || typeof data !== "object" || Array.isArray(data)) return null;
  }
  if (event === "message" || event === "group_message") {
    if (!data || typeof data !== "object" || Array.isArray(data)) return null;
    if (typeof data.ns !== "string" || !data.ns
        || typeof data.seat !== "string" || !data.seat
        || typeof data.msg_id !== "string" || !data.msg_id) return null;
  }
  const candidate = (typeof block.id === "string" && block.id)
    || (data && typeof data.event_id === "string" ? data.event_id : "");
  return { event, data, candidate };
}

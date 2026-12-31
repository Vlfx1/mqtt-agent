// pages/space_threads.js —— Space 纯函数（批35 D-3=B：线程树/徽标/排序死函数物理删除）
//
// 批 33 统一 IM 单流后，旧邮件线程树（buildThreads/pendingBadge/linkText/
// sortMessages/ackTargetId/resolveParentId/RESULT_VIA）已无活跃视图调用；
// 批 35 按 D-3=B 物理删除，仅保留仍在用的两个纯函数：
//   · fromLabel    —— 发信方显示口径（compose.js 引用原文行复用）
//   · normalizeSeat —— 席位行归一（space.js / space_render.js 复用）
// 单流侧的收件人显示口径由 im_stream.senderLabel / space_stream 各自实现。

export function fromLabel(msg, viewNs) {
  // 批68：优先展示后端翻译的最新 sender_name；无则回退旧 from/from_ns 口径。
  const named = String(msg?.sender_name || msg?.from_name || msg?.name || '').trim();
  if (named) return named;
  const from = String(msg.from || '');
  if (!from) return '—';
  // 批13 R-1：发信方显示口径=跨 ns `id@ns`、同 ns 裸 `id`（无空格），与机端/
  // 人端无关。发件方 ns 取信封 from_ns 优先；批9 之前历史行无 from_ns ⇒
  // 回退 msg.ns（当时的真实身份），不改写历史事实。
  const senderNs = msg.from_ns || msg.ns || '';
  return senderNs && viewNs && senderNs !== viewNs ? `${from}@${senderNs}` : from;
}

export function normalizeSeat(seat) {
  const s = { ...seat };
  if (!s.kind) s.kind = 'ai';
  if (!s.liveness) {
    if (s.status === 'online') s.liveness = 'fresh';
    else if (s.status === 'offline') s.liveness = 'offline';
    else s.liveness = 'unknown';
  }
  return s;
}

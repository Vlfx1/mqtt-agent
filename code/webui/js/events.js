// js/events.js —— 事件摘要共享层（v0.3.8 A-1）
// 收编三件：KIND_CLASS（事件类别徽标）/ detailText（原文兜底）/
// summarizeEvent（按 kind 生成语义化摘要）。
//
// 为什么独立成文件而不进 ui.js：
//   ui.js 是**纯基建**（el / fmt* / livenessMeta / kindMeta / openModal…），
//   被 api.js / app.js / sidebar.js / settings.js / routes.js 全量共用；
//   summarizeEvent 带**事件语义**（send/receive/ack…），塞进基建层会让
//   基建反向依赖业务。故此文件只被 tasklog.js 与 overview.js 消费。
//
// ⚠️ KIND_CLASS 曾是 tasklog.js 与 overview.js 各存一份，两份**逐项相同、
//    唯独 overview 缺 pending_timeout** ⇒ 同一种事件在两页显示不同徽标色
//    （概览落 badge--ghost 灰、任务日志落 badge--warn 橙）。
//    本文件是**唯一真源**——改这里，两页同时生效。
//
// 注：ui.js 的 kindMeta/kindBadge 是**席位类别**（ai/human/gateway），
//     与这里的**事件 kind** 是两套东西，不可混用。

export const KIND_CLASS = {
  send: 'badge--accent',
  receive: 'badge--ok',
  ack: 'badge--ok',
  pending_timeout: 'badge--warn',
  reconcile: 'badge--neutral',
  online: 'badge--ok',
  offline: 'badge--ghost',
};

/** 原始 detail 的文本化——JSON 对象走 stringify，其余原样 */
export function detailText(detail) {
  if (detail === null || detail === undefined) return '—';
  if (typeof detail === 'string') return detail;
  try { return JSON.stringify(detail); } catch { return String(detail); }
}

/** 按 kind 生成语义化摘要（原始 JSON 由调用方保留在 title 里供排查） */
export function summarizeEvent(kind, detail) {
  let d = detail;
  if (typeof d === 'string') {
    const s = d.trim();
    if ((s.startsWith('{') && s.endsWith('}')) || (s.startsWith('[') && s.endsWith(']'))) {
      try { d = JSON.parse(s); } catch { return d; }
    } else {
      return d;
    }
  }
  if (!d || typeof d !== 'object') return detailText(detail);
  const short = (v) => String(v || '').slice(0, 8);
  switch (kind) {
    case 'send':
      // R1：与 receive 对齐补发件人；历史行无 from 时回落 '—'，不硬编码 human-user
      return `${d.from || '—'} → ${d.to || '—'}${d.msg_id ? ` · ${short(d.msg_id)}` : ''}`;
    case 'receive':
      return `${d.from || '—'} → ${d.to || '—'}${d.msg_id ? ` · ${short(d.msg_id)}` : ''}`;
    case 'ack': {
      const ids = Array.isArray(d.ids) ? d.ids : [];
      return `回执 ${d.state || '—'}${ids.length ? ` · ${ids.map(short).join(', ')}` : ''}`;
    }
    case 'pending_timeout':
      return `回执超时 · → ${d.recipient || '—'}${d.msg_id ? ` · ${short(d.msg_id)}` : ''}`;
    case 'online':
      return `${d.id || d.agent || '—'} 上线`;
    case 'offline':
      return `${d.id || d.agent || '—'} 下线`;
    case 'reconcile':
      return d.summary || d.note || detailText(d);
    case 'space_rename':
    case 'seat_rename': {
      const label = KIND_LABEL[kind];
      const from = d.old_name ? `${d.old_name} → ` : '';
      const to = d.new_name || d.name || '';
      return to ? `${label} · ${from}${to}` : label;
    }
    case 'admin':
      // 批14 R-5（T3）：admin 审计事件二次分派（action → result）。
      // 写口双源：webui_auth._audit_admin（面板）+ webui_server._cli_audit（CLI 路）。
      return adminSummary(d);
    default: {
      // 批14 R-5（T3）：detail 带 action ⇒ 仍走 admin 词表分派（防御未来
      // 带 action 的新 kind）；否则 manage kind 走 KIND_LABEL 中文模板；
      // 未知 kind 回落 kind 名。字段缺失一律 '—'/kind 名，**绝不回落 JSON**
      // （原文仍由调用方保留在 title / detailText，既有行为不动）。
      if (d.action) return adminSummary(d);
      const label = KIND_LABEL[kind] || kind;
      return `${label}${d.result ? ` · ${d.result}` : ''}`;
    }
  }
}

/** 批14 R-5（T3）/ 批42 R-2 / 批47 R-3：manage kind 中文动作模板 */
export const KIND_LABEL = {
  space_create: '创建 Space',
  seat_create: '新建席位',
  seat_edit: '编辑席位',
  space_revive: '复活 Space',
  space_hide: '隐藏 Space',
  space_purge: '清理 Space',
  space_rename: '重命名 Space',
  seat_rename: '重命名席位',
  card_delete: '删除席位卡',
  seat_archived: '席位软归档',
  seat_archive: '席位归档',
  seat_restore: '席位复位',
  seat_archive_delete: '删除归档席位',
};

/** 批14 R-5（T3）：admin 事件语义化——按 d.action 分派、按 d.result 二次分派。
 *
 * 词表 7 类（全库调用点实测，webui_api.py/webui_auth.py/webui_server.py）：
 *   login / logout / token_rotate / update_retention_set（×3 分支）
 *   / container_update（×5 result 变体，含 to_ver/from_ver/action_name/image）
 *   / auth_mode_change（双写口：面板 remote=IP；CLI remote="cli" + from/to/source）
 *   / auth_denied（reason）。
 * 人裁样例：container_update/rebuild/ok 必须呈现 action_name 与 from_ver→to_ver。
 */
export function adminSummary(d) {
  const result = d.result || '—';
  switch (d.action) {
    case 'login':
      // 批14 修复令 P2-c（task 互审/主裁采纳）：审计语义=从哪登录——remote
      // 段照显（CLI 路 remote="cli" 原样）；与 auth_mode_change 的 from/to 对齐
      return `登录 · from ${d.remote || '—'} · ${result}`;
    case 'logout':
      return `登出 · from ${d.remote || '—'} · ${result}`;
    case 'token_rotate': {
      const via = d.via ? `（${d.via}）` : '';
      const newTok = d.new_token_id ? ` · 新 ${String(d.new_token_id).slice(0, 8)}` : '';
      return `token 轮换${via} · from ${d.remote || '—'}${newTok} · ${result}`;
    }
    case 'update_retention_set': {
      const keep = (d.keep_n !== undefined && d.keep_n !== null) ? ` keep_n=${d.keep_n}` : '';
      return `更新保留策略${keep} · ${result}`;
    }
    case 'container_update': {
      const name = d.action_name ? ` ${d.action_name}` : '';
      const ver = (d.from_ver || d.to_ver) ? ` ${d.from_ver || '—'}→${d.to_ver || '—'}` : '';
      const img = d.image ? ` image=${d.image}` : '';
      return `容器更新${name}${ver}${img} · ${result}`;
    }
    case 'auth_mode_change': {
      const src = d.source ? ` · ${d.source}` : '';
      return `鉴权模式变更 ${d.from || '—'}→${d.to || '—'} · ${result}${src}`;
    }
    case 'auth_denied':
      return `鉴权拒绝 · ${d.reason || result}`;
    default:
      // 未知 action：语义化兜底（action + result），不回落 JSON
      return `${d.action || '—'} · ${result}`;
  }
}

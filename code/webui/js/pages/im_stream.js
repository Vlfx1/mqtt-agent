// pages/im_stream.js —— Space 页统一 IM 消息流内核（批33 T4 / D-4=A）
//
// 职责：把「消息行渲染 + 固定底栏发信 + 单行短消息量测」三块从群聊/私信两侧
// 抽成**唯一实现**，供 space_stream.js（统一单流）与 space_composer.js（唯一底栏）共用。
//
// 命名约定（**刻意保留**，勿改名）：
//   `.group-*` 类名自批28 起就是本仓 IM 流的通用命名空间，`b28_webui_ui_probe.cjs`
//   的 `.group-msg`（≥40 条）、`.group-composer`、`.group-panel`，`part4.py` 的
//   `.group-panel`，`b13` 的 dom 键名全是硬锚。改名 = 全量重写探针 + 变异红锚
//   CSS 字面量，风险远大于收益 ⇒ 语义上「group」在此意为「通用 IM」，历史命名保留。
//
// 安全：全 textContent / createTextNode，零 HTML 字符串注入（b26 T3 静态锚 + b28 零注入锚）。

import { el, toast } from '../ui.js';
import { renderMarkdown } from '../markdown.js';

export const DEFAULT_ROOM = 'default';
export const GROUP_GAP_MS = 5 * 60 * 1000;   // 连续同人 5 分钟内归组
export const MAX_INPUT_H = 132;

/** 全路径消息复合键 `(origin_instance, msg_id)`；缺失 origin 时用本机实例回填。 */
export function msgCompositeKey(row, localInstanceId = 'local') {
  const mid = String(row?.msg_id || row?.id || '');
  if (!mid) return '';
  const origin = String(row?.origin_instance || localInstanceId || '');
  return origin ? `${origin}:${mid}` : mid;
}

// 与协议同源的 @ 提取（仅用于前端高亮；不参与唤醒判定——信封 mentions 为唯一真源）。
const MENTION_RE = /@([\u3400-\u9fffA-Za-z0-9][\u3400-\u9fffA-Za-z0-9._-]{0,63})/g;

export function isMentionStart(body, at) {
  if (at <= 0) return true;
  const prev = body[at - 1];
  return !/[A-Za-z0-9\u3400-\u9fff._%+-]/.test(prev);
}

export function isMentionEnd(body, end) {
  if (end >= body.length) return true;
  return !/[A-Za-z0-9\u3400-\u9fff._-]/.test(body[end]);
}

/** 纯文本 + @ 提及高亮（沿用既有口径；供 markdown 行内文本段复用）。 */
function appendMentions(container, text) {
  const raw = String(text || '');
  let cursor = 0;
  for (const m of raw.matchAll(MENTION_RE)) {
    const at = m.index;
    const end = at + m[0].length;
    if (!isMentionStart(raw, at) || !isMentionEnd(raw, end)) continue;
    if (at > cursor) {
      container.appendChild(document.createTextNode(raw.slice(cursor, at)));
    }
    const token = m[1].toLowerCase();
    container.appendChild(el('span', {
      class: token === 'all' ? 'group-mention group-mention--all' : 'group-mention',
      text: m[0],
    }));
    cursor = end;
  }
  if (cursor < raw.length) {
    container.appendChild(document.createTextNode(raw.slice(cursor)));
  }
}

/**
 * 安全渲染正文（批36 R-1）：Markdown-lite 块级渲染 + 纯文本降级兜底。
 * `dataset.mdBlock` 由 renderMarkdown 在存在块级构造或 ≥2 段时置 '1'。
 */
export function renderBody(container, body) {
  const text = String(body || '');
  delete container.dataset.mdBlock;
  container.classList.remove('md-body');
  while (container.firstChild) container.removeChild(container.firstChild);
  try {
    renderMarkdown(container, text, {
      onCopyCode: async (codeText) => {
        const ok = await copyText(codeText);
        toast(ok ? '已复制代码' : '复制失败（浏览器拒绝）', { kind: ok ? 'info' : 'error' });
      },
      renderMention: appendMentions,
    });
    container.classList.add('md-body');
  } catch {
    while (container.firstChild) container.removeChild(container.firstChild);
    appendMentions(container, text);
  }
}

export function parseRowTime(row) {
  const t = new Date(row?.ts || row?.received_at || '');
  return Number.isNaN(t.getTime()) ? null : t;
}

export function fmtGroupTime(row) {
  const t = parseRowTime(row);
  if (!t) return '';
  const pad = (n) => String(n).padStart(2, '0');
  return `${pad(t.getHours())}:${pad(t.getMinutes())}`;
}

export function dayKeyOf(row) {
  const t = parseRowTime(row);
  if (!t) return '';
  const pad = (n) => String(n).padStart(2, '0');
  return `${t.getFullYear()}-${pad(t.getMonth() + 1)}-${pad(t.getDate())}`;
}

export function dayLabel(key) {
  if (!key) return '';
  const [y, m, d] = key.split('-').map(Number);
  const dt = new Date(y, m - 1, d);
  const now = new Date();
  const sameDay = dt.toDateString() === now.toDateString();
  if (sameDay) return '今天';
  const yest = new Date(now.getTime() - 86400000);
  if (dt.toDateString() === yest.toDateString()) return '昨天';
  return `${y}-${String(m).padStart(2, '0')}-${String(d).padStart(2, '0')}`;
}

/** 跨 ns `id@ns`、同 ns 裸 `id`；批68 优先展示后端最新 sender_name（无则旧口径）。 */
export function senderLabel(row, viewNs) {
  const named = String(row?.sender_name || row?.from_name || row?.name || '').trim();
  if (named) return named;
  const from = String(row?.from || '—');
  const fromNs = String(row?.from_ns || row?.ns || '');
  if (fromNs && viewNs && fromNs !== viewNs) return `${from}@${fromNs}`;
  return from;
}

/** 批68：收件人显示口径——优先后端最新 to_name，旧字段兜底。 */
export function recipientLabel(row) {
  const named = String(row?.to_name || row?.recipient_name || '').trim();
  if (named) return named;
  return String(row?.to ?? '—');
}

export function isSelf(row) {
  // 面板群发由服务端硬编码 webui-gateway@public；CLI 侧本人为 human-user。
  const from = String(row?.from || '');
  return from === 'human-user' || from === 'webui-gateway';
}

export function hasMention(row) {
  if (row?.mention_all) return true;
  return Array.isArray(row?.mentions) && row.mentions.length > 0;
}

export function avatarIndex(id) {
  let h = 0;
  for (const ch of String(id || '')) h = (h * 31 + ch.codePointAt(0)) % 1000003;
  return h % 8;
}

export function avatarInitial(id) {
  const s = String(id || '?').trim();
  return s ? Array.from(s)[0] : '?';
}

export async function copyText(text) {
  try {
    if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch { /* 无剪贴板权限时走下方回退 */ }
  try {
    const ta = el('textarea', { style: { position: 'fixed', opacity: '0' } });
    ta.value = text;
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand('copy');
    ta.remove();
    return ok;
  } catch {
    return false;
  }
}

/**
 * 渲染一条 IM 消息行（群聊与私聊共用同一套现代 IM 头像行）。
 * @param {object} row  消息行（统一流按时间排序）
 * @param {{ns:string, headRow:boolean, self:boolean, mention:boolean,
 *          channel:'group'|'dm', onReply:Function}} o
 */
export function createMessageRow(row, { ns, headRow = true, self = false,
                                        mention = false, channel = 'group',
                                        onReply = null,
                                        localInstanceId = 'local' } = {}) {
  const isDm = channel === 'dm';
  // 兼容 b28 旧探针的裸 msg_id 锚点：无 origin 且 local 仍为默认值时不改写 DOM 属性；
  // 内部 rowKey/去重仍一律走 msgCompositeKey 的 localInstanceId 回填。
  const domComposite = Boolean(row.origin_instance)
    || (localInstanceId && String(localInstanceId) !== 'local');
  const domId = domComposite
    ? msgCompositeKey(row, localInstanceId)
    : String(row.msg_id || row.id || '');
  const article = el('article', {
    class: `group-msg${self ? ' group-msg--self' : ''}`
      + `${mention ? ' group-msg--mention' : ''}`
      + `${isDm ? ' group-msg--dm' : ' group-msg--group'}`,
    dataset: { msgId: domId, channel },
  });
  const avatarWrap = el('div', { class: 'group-msg__avatar-wrap' });
  const avatarSeed = row.sender_name || row.from_name || row.name || row.from;
  if (headRow) {
    avatarWrap.appendChild(el('div', {
      class: `group-avatar group-avatar--${avatarIndex(avatarSeed)}`,
      text: avatarInitial(avatarSeed),
      attrs: { title: senderLabel(row, ns) },
    }));
  }
  article.appendChild(avatarWrap);

  const content = el('div', { class: 'group-msg__content' });
  if (headRow) {
    // 头行：群聊 `from [你] 19:42 群聊`；私聊 `from → to [你] 19:42 私聊`
    const headChildren = [el('span', { class: 'group-msg__from', text: senderLabel(row, ns) })];
    if (isDm && (row.to || row.to_name)) {
      headChildren.push(el('span', { class: 'group-msg__to', text: `→ ${recipientLabel(row)}` }));
    }
    if (self) headChildren.push(el('span', { class: 'group-msg__you', text: '你' }));
    headChildren.push(el('span', { class: 'group-msg__time', text: fmtGroupTime(row) }));
    headChildren.push(el('span', {
      class: `group-msg__channel group-msg__channel--${isDm ? 'dm' : 'group'}`,
      text: isDm ? '私聊' : '群聊',
    }));
    const headLine = el('div', { class: 'group-msg__head' }, ...headChildren);

    const badges = el('span', { class: 'group-msg__badges' });
    if (row.mention_all) {
      badges.appendChild(el('span', { class: 'group-badge group-badge--all', text: '@all' }));
    }
    const origin = String(row.origin_instance || '');
    if (origin && origin !== String(localInstanceId || 'local')) {
      badges.appendChild(el('span', {
        class: 'group-badge group-badge--origin', text: origin,
      }));
    }
    // v1.0.1：私聊静默 / 免回 / 回执态轻量徽标（wake×track 的可见痕迹）
    if (row.wake === false) {
      badges.appendChild(el('span', { class: 'group-badge group-badge--quiet', text: '静默' }));
    }
    if (row.track === false || row.no_reply === true) {
      badges.appendChild(el('span', { class: 'group-badge group-badge--quiet', text: '免回' }));
    }
    const st = String(row._state || '');
    if (st === 'sent') {
      badges.appendChild(el('span', { class: 'group-badge', text: '已发送' }));
    } else if (st === 'delivered') {
      badges.appendChild(el('span', { class: 'group-badge', text: '已送达' }));
    } else if (st === 'replied') {
      badges.appendChild(el('span', { class: 'group-badge group-badge--ok', text: '已回复' }));
    } else if (st === 'timeout') {
      badges.appendChild(el('span', { class: 'group-badge group-badge--warn', text: '超时未回执' }));
    } else if (st === 'sending') {
      badges.appendChild(el('span', { class: 'group-badge', text: '发送中' }));
    }
    if (badges.childNodes.length) headLine.appendChild(badges);
    content.appendChild(headLine);
  }

  const body = el('div', { class: 'group-msg__body' });
  renderBody(body, row.body);
  const bodyText = String(row.body || '');
  const long = bodyText.length > 600 || bodyText.split('\n').length > 12;
  if (long) {
    body.classList.add('is-collapsed');
    const toggle = el('button', { class: 'group-msg__expand', type: 'button', text: '展开全文' });
    toggle.addEventListener('click', () => {
      const collapsed = body.classList.toggle('is-collapsed');
      toggle.textContent = collapsed ? '展开全文' : '收起';
    });
    content.appendChild(body);
    content.appendChild(toggle);
  } else {
    content.appendChild(body);
  }

  const actions = el('div', { class: 'group-msg__actions' });
  actions.appendChild(el('span', {
    class: 'group-msg__id mono',
    text: `#${String(row.msg_id || '').slice(0, 8)}`,
  }));
  actions.appendChild(el('button', {
    class: 'group-msg__action', type: 'button', text: '复制',
    onClick: async () => {
      const ok = await copyText(bodyText);
      toast(ok ? '已复制正文' : '复制失败（浏览器拒绝）', { kind: ok ? 'info' : 'error' });
    },
  }));
  if (typeof onReply === 'function') {
    actions.appendChild(el('button', {
      class: 'group-msg__action', type: 'button', text: '引用',
      onClick: () => onReply(row),
    }));
  }
  content.appendChild(actions);
  article.appendChild(content);
  return article;
}

export function createDateNode(key) {
  return el('div', { class: 'group-date' }, el('span', { text: dayLabel(key) }));
}

/**
 * 单行短消息的垂直居中判定（V-2-2）。
 *
 * 为什么必须运行时量测：CSS 感知不到折行。纯 CSS 只有两条路——
 *   ① 对 .group-msg 全体 align-items:center ⇒ 长消息头像沉到行中部（违反 V-2-2 后半句）；
 *   ② 用固定 padding-top/负 margin 做像素配平 ⇒ 依赖字体度量与断点，
 *      390px 下 28px 头像会把 avatarTop-rowTop 顶到 >6px，换字体即漂。
 * 故：正文无换行 **且** 实测高度 ≤ 1.5 行高（未折行）⇒ 打 .group-msg--short 居中。
 * 只对**有头像**的行打标（续行 headRow=false 无 .group-avatar，无需处理）。
 *
 * 批33 T4（S2 P2-1）：ResizeObserver 回调改 rAF 合并，同帧多次 resize 只量一次。
 */
export function createShortRowMeasurer(listEl, scrollEl) {
  let rafId = 0;

  function measure() {
    // 批66 R-1：先批量读布局（getComputedStyle/rect），再统一写 class，减少强制回流。
    const marks = [];
    for (const node of listEl.querySelectorAll('.group-msg')) {
      const body = node.querySelector('.group-msg__body');
      if (!body || !node.querySelector('.group-avatar')) continue;
      if (body.dataset.mdBlock === '1') {
        marks.push([node, false]);                   // 块级 Markdown=顶对齐
        continue;
      }
      if (body.classList.contains('is-collapsed')) {
        marks.push([node, false]);                   // 折叠态=长文，必顶对齐
        continue;
      }
      const lh = parseFloat(getComputedStyle(body).lineHeight) || 0;
      const single = !String(body.textContent || '').includes('\n')
        && lh > 0 && body.getBoundingClientRect().height <= lh * 1.5;
      marks.push([node, single]);
    }
    for (const [node, single] of marks) node.classList.toggle('group-msg--short', single);
  }

  function schedule() {
    if (rafId) return;                       // 同帧已有排程：合并
    const raf = typeof requestAnimationFrame === 'function'
      ? requestAnimationFrame
      : (fn) => setTimeout(fn, 16);
    rafId = raf(() => { rafId = 0; measure(); });
  }

  // 宽度变化（窗口缩放 / 移动端抽屉展开）与面板 hidden→可见都会改变折行结果，
  // 用**单个**观察器盯滚动容器（不逐行挂观察器，避免 N 个 RO 的性能与泄漏风险）。
  const observer = typeof ResizeObserver === 'function'
    ? new ResizeObserver(() => schedule())
    : null;
  if (observer) observer.observe(scrollEl);

  return {
    measure,
    schedule,
    disconnect() {
      if (rafId) {
        const cancel = typeof cancelAnimationFrame === 'function'
          ? cancelAnimationFrame : clearTimeout;
        cancel(rafId);
        rafId = 0;
      }
      if (observer) observer.disconnect();
    },
  };
}

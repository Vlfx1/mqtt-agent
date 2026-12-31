// ui.js —— 纯 DOM 工具：建元素 / 时间 / 状态徽标 / 弹层 / toast
// 约定：所有用户可见文本一律走 textContent，禁止 innerHTML（V9）。

/** 创建元素。props 支持 class/text/attrs/dataset/on/style 与常见属性。 */
export function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props || {})) {
    if (value === undefined || value === null || value === false) continue;
    if (key === 'class' || key === 'className') {
      node.className = value;
    } else if (key === 'text') {
      node.textContent = String(value);
    } else if (key === 'dataset') {
      Object.assign(node.dataset, value);
    } else if (key === 'style' && typeof value === 'object') {
      Object.assign(node.style, value);
    } else if (key === 'attrs' && typeof value === 'object') {
      for (const [a, v] of Object.entries(value)) {
        if (v !== undefined && v !== null && v !== false) node.setAttribute(a, String(v));
      }
    } else if (key.startsWith('on') && typeof value === 'function') {
      node.addEventListener(key.slice(2).toLowerCase(), value);
    } else if (key === 'html') {
      throw new Error('禁止 innerHTML（V9）：请用 text/children');
    } else if (key in node && typeof node[key] !== 'function' && key !== 'list' && key !== 'form') {
      node[key] = value;
    } else if (value === true) {
      node.setAttribute(key, '');
    } else {
      node.setAttribute(key, String(value));
    }
  }
  appendChildren(node, children);
  return node;
}

function appendChildren(node, children) {
  for (const child of children) {
    if (child === null || child === undefined || child === false) continue;
    if (Array.isArray(child)) {
      appendChildren(node, child);
    } else if (child instanceof Node) {
      node.appendChild(child);
    } else {
      node.appendChild(document.createTextNode(String(child)));
    }
  }
}

export function clear(node) {
  while (node.firstChild) node.removeChild(node.firstChild);
}

export function frag(...children) {
  const f = document.createDocumentFragment();
  appendChildren(f, children);
  return f;
}

// ---------- 时间 ----------

export function toDate(iso) {
  if (!iso) return null;
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? null : d;
}

export function fmtTime(iso) {
  const d = toDate(iso);
  if (!d) return '—';
  return d.toLocaleTimeString('zh-CN', { hour12: false });
}

export function fmtDateTime(iso) {
  const d = toDate(iso);
  if (!d) return '—';
  const pad = (n) => String(n).padStart(2, '0');
  return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

export function fmtRelative(iso) {
  const d = toDate(iso);
  if (!d) return '—';
  const diff = Date.now() - d.getTime();
  if (diff < 0) return '刚刚';
  const s = Math.floor(diff / 1000);
  if (s < 10) return '刚刚';
  if (s < 60) return `${s} 秒前`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} 分钟前`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h} 小时前`;
  const days = Math.floor(h / 24);
  if (days < 30) return `${days} 天前`;
  return fmtDateTime(iso);
}

export function fmtAge(seconds) {
  if (seconds === null || seconds === undefined || Number.isNaN(Number(seconds))) return '—';
  const s = Math.max(0, Math.floor(Number(seconds)));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h`;
  return `${Math.floor(h / 24)}d`;
}

// ---------- 状态 / 身份 ----------

const LIVENESS = {
  fresh: { label: '在线', icon: '●', cls: 'status--fresh' },
  stale: { label: '心跳滞后', icon: '◐', cls: 'status--stale' },
  legacy: { label: '旧版心跳', icon: '○', cls: 'status--legacy' },
  offline: { label: '离线', icon: '·', cls: 'status--offline' },
  unknown: { label: '未知', icon: '?', cls: 'status--unknown' },
};

export function livenessMeta(liveness) {
  return LIVENESS[liveness] || LIVENESS.unknown;
}

const KIND = {
  ai: { label: '席位', cls: 'badge--ghost' },
  human: { label: '人类', cls: 'badge--accent' },
  gateway: { label: '系统', cls: 'badge--neutral' },
};

export function kindMeta(kind) {
  return KIND[kind] || { label: kind || '席位', cls: 'badge--ghost' };
}

export function livenessRank(liveness) {
  return { fresh: 0, stale: 1, legacy: 2, unknown: 3, offline: 4 }[liveness] ?? 3;
}

export function statusNode(liveness) {
  const meta = livenessMeta(liveness);
  return el('span', { class: `status ${meta.cls}`, attrs: { title: meta.label } },
    el('span', { class: 'status__icon', attrs: { 'aria-hidden': 'true' }, text: meta.icon }),
    el('span', { text: meta.label }),
  );
}

export function kindBadge(kind) {
  const meta = kindMeta(kind);
  return el('span', { class: `badge ${meta.cls}`, text: meta.label });
}

// ---------- 文本 ----------

export function firstLine(text, max = 80) {
  const line = String(text || '').split(/\r?\n/).find((l) => l.trim()) || '';
  const trimmed = line.trim();
  if (trimmed.length <= max) return trimmed;
  return trimmed.slice(0, max - 1) + '…';
}

export function truncate(text, max = 200) {
  const s = String(text || '');
  return s.length <= max ? s : s.slice(0, max) + '…';
}

export function formatCount(n) {
  const v = Number(n);
  if (!Number.isFinite(v)) return '—';
  return v.toLocaleString('zh-CN');
}

// ---------- 剪贴板 ----------

export async function copyText(text) {
  const value = String(text ?? '');
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(value);
      return true;
    }
  } catch {
    // 回退
  }
  try {
    const ta = document.createElement('textarea');
    ta.value = value;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.top = '-1000px';
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand('copy');
    document.body.removeChild(ta);
    return ok;
  } catch {
    return false;
  }
}

// ---------- toast ----------

export function toast(message, { kind = 'info', timeout = 3200 } = {}) {
  const root = document.getElementById('toast-root');
  if (!root) return;
  const node = el('div', { class: `toast${kind === 'error' ? ' toast--error' : ''}`, text: message });
  root.appendChild(node);
  window.setTimeout(() => {
    node.remove();
  }, timeout);
}

// ---------- 弹层 ----------

let activeModal = null;

/**
 * 打开弹层。
 * @param {{title:string, body:Node|Node[], footer?:Node|Node[], wide?:boolean, onClose?:Function}} opts
 * @returns {{close:Function, root:HTMLElement, body:HTMLElement, footer:HTMLElement}}
 */
export function openModal({ title, body, footer, wide = false, onClose } = {}) {
  const root = document.getElementById('modal-root');
  if (!root) throw new Error('缺少 #modal-root');
  if (activeModal) activeModal.close();

  const prevFocus = document.activeElement;
  const modal = el('div', {
    class: `modal${wide ? ' modal--wide' : ''}`,
    attrs: { role: 'dialog', 'aria-modal': 'true', 'aria-label': title || '对话框' },
  });
  const head = el('div', { class: 'modal__head' },
    el('h2', { class: 'modal__title', text: title || '' }),
    el('button', {
      class: 'modal__close',
      type: 'button',
      attrs: { 'aria-label': '关闭' },
      text: '✕',
      onClick: () => close(),
    }),
  );
  const bodyEl = el('div', { class: 'modal__body' });
  appendChildren(bodyEl, Array.isArray(body) ? body : [body]);
  const footEl = el('div', { class: 'modal__foot' });
  appendChildren(footEl, Array.isArray(footer) ? footer : (footer ? [footer] : []));

  modal.appendChild(head);
  modal.appendChild(bodyEl);
  if (footEl.childNodes.length) modal.appendChild(footEl);

  clear(root);
  root.appendChild(modal);
  root.hidden = false;
  root.onclick = (ev) => {
    if (ev.target === root) close();
  };

  const onKey = (ev) => {
    if (ev.key === 'Escape') {
      ev.preventDefault();
      close();
    } else if (ev.key === 'Tab') {
      trapTab(ev, modal);
    }
  };
  document.addEventListener('keydown', onKey, true);

  const close = () => {
    const stillOpen = typeof root.contains === 'function'
      ? root.contains(modal) : modal.parent === root;
    if (!stillOpen) return;
    document.removeEventListener('keydown', onKey, true);
    root.onclick = null;
    clear(root);
    root.hidden = true;
    activeModal = null;
    if (prevFocus && typeof prevFocus.focus === 'function') prevFocus.focus();
    if (typeof onClose === 'function') onClose();
  };

  activeModal = { close };
  const first = modal.querySelector('input, textarea, select, button:not(.modal__close)');
  window.setTimeout(() => {
    if (first && typeof first.focus === 'function') first.focus();
  }, 0);

  return { close, root, body: bodyEl, footer: footEl };
}

function trapTab(ev, container) {
  const focusables = Array.from(container.querySelectorAll(
    'a[href], button:not([disabled]), input:not([disabled]), textarea:not([disabled]), select:not([disabled]), [tabindex]:not([tabindex="-1"])',
  )).filter((n) => n.offsetParent !== null);
  if (!focusables.length) return;
  const first = focusables[0];
  const last = focusables[focusables.length - 1];
  if (ev.shiftKey && document.activeElement === first) {
    ev.preventDefault();
    last.focus();
  } else if (!ev.shiftKey && document.activeElement === last) {
    ev.preventDefault();
    first.focus();
  }
}

// ---------- 空态 ----------

export function emptyState({ icon = '○', title = '暂无数据', hint = '' } = {}) {
  return el('div', { class: 'empty' },
    el('div', { class: 'empty__icon', attrs: { 'aria-hidden': 'true' }, text: icon }),
    el('div', { class: 'empty__title', text: title }),
    hint ? el('div', { class: 'empty__hint', text: hint }) : null,
  );
}

// ---------- 其它 ----------

export function debounce(fn, ms = 150) {
  let timer = null;
  return (...args) => {
    if (timer) clearTimeout(timer);
    timer = setTimeout(() => fn(...args), ms);
  };
}

export function errorMessage(err) {
  if (!err) return '未知错误';
  if (err.name === 'ApiError') {
    // 错误码语义按主裁裁定（16abe608）：400 参数 / 403 CSRF / 404 ns 不在池 / 409 无 card
    if (err.status === 400) return err.message || '参数缺漏或非法';
    // v0.4.0 A-6a / v0.5.0 S-C：401 = 未注入凭据（全局会弹注入框，这里是兜底文案）
    if (err.status === 401) return '需要管理凭据（管理密码 / admin token）——请注入后重试';
    if (err.status === 403) return '请求被拒绝（来源/CSRF 校验失败）';
    if (err.status === 404) return '目标 Space 不在 HumanUser 池中（未知 ns）';
    if (err.status === 409) return '收件人无 card / 不可达（可能从未上线或 card 已过期）';
    if (err.status === 0) return '连不上 gateway（网络错误）';
    // #13：5xx 不再把服务端原文直接抛给用户；保留详情便于排查
    if (err.status >= 500) {
      return `服务暂不可用（HTTP ${err.status}），请稍后重试${err.message ? `；详情：${err.message}` : ''}`;
    }
    return err.message || `HTTP ${err.status}`;
  }
  return err.message || String(err);
}

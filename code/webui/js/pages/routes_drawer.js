// pages/routes_drawer.js —— 批53 T1 路由星图右侧抽屉（席位详情 / 正文懒加载）
// 安全红线：零 innerHTML/outerHTML/insertAdjacentHTML；所有文本走 el/textContent/renderMarkdown。
// 独立 .route-drawer 类名，不使用 .card（避免撞 b43-redesign 的 .card 背景色断言）。
import { api } from '../api.js';
import { el, clear } from '../ui.js';
import { renderMarkdown } from '../markdown.js';
function fmtHeartbeat(sec) {
  if (sec === null || sec === undefined || !Number.isFinite(Number(sec))) return '—';
  const s = Math.max(0, Number(sec));
  if (s < 60) return `${s}s 前`;
  if (s < 3600) return `${Math.round(s / 60)}m 前`;
  return `${Math.round(s / 3600)}h 前`;
}
function fmtRel(iso) {
  const t = Date.parse(iso || '');
  if (!Number.isFinite(t)) return '—';
  const sec = Math.max(0, Math.floor((Date.now() - t) / 1000));
  if (sec < 60) return '刚刚';
  if (sec < 3600) return `${Math.floor(sec / 60)} 分钟前`;
  if (sec < 86400) return `${Math.floor(sec / 3600)} 小时前`;
  return `${Math.floor(sec / 86400)} 天前`;
}
function shortId(id) {
  const s = String(id || '');
  return s.length > 10 ? `${s.slice(0, 8)}…` : s;
}
function kindLabel(kind) {
  return kind === 'human' ? '人类' : kind === 'gateway' ? '系统' : 'AI';
}
function section(title, ...children) {
  const box = el('section', { class: 'route-drawer__section' });
  if (title) box.appendChild(el('div', { class: 'route-drawer__section-title', text: title }));
  for (const child of children) if (child) box.appendChild(child);
  return box;
}
/**
 * @param {object} opts
 * @param {HTMLElement} opts.container 抽屉宿主（.route-card）
 * @param {() => string|null} opts.getNs 当前 Space
 * @param {(id:string)=>string} opts.colorFor 席位色
 * @param {(id:string)=>object|null} opts.getPlanetDetail 席位详情数据
 * @param {(payload:object)=>void} opts.onJump
 * @param {(dir:string)=>void} opts.onFilter
 * @param {()=>void} [opts.onClose]
 */
export function createRoutesDrawer(opts = {}) {
  const { container, getNs, colorFor, getPlanetDetail, onJump, onFilter, onClose } = opts;
  let destroyed = false;
  let mode = null;               // null | 'planet' | 'message'
  let planetId = null;
  let returnPlanetId = null;
  let msgId = null;
  let filterDir = 'all';
  let requestSeq = 0;
  let abort = null;
  const backBtn = el('button', {
    class: 'route-drawer__back', type: 'button', text: '← 返回席位', hidden: true,
  });
  const badge = el('span', { class: 'route-drawer__badge', attrs: { 'aria-hidden': 'true' } });
  const title = el('span', { class: 'route-drawer__title', text: '详情' });
  const closeBtn = el('button', {
    class: 'route-drawer__close', type: 'button', text: '✕', attrs: { 'aria-label': '关闭详情抽屉' },
  });
  const head = el('div', { class: 'route-drawer__head' },
    el('div', { class: 'route-drawer__head-main' }, backBtn, badge, title), closeBtn);
  const body = el('div', { class: 'route-drawer__body' });
  const footMeta = el('span', { class: 'route-drawer__meta' });
  const jumpBtn = el('button', { class: 'route-drawer__jump', type: 'button', text: '前往 Space ↗' });
  const foot = el('div', { class: 'route-drawer__foot' }, footMeta, jumpBtn);
  const root = el('aside', {
    class: 'route-drawer is-closed', attrs: { role: 'dialog', 'aria-label': '席位与信件详情', 'aria-hidden': 'true' },
  }, head, body, foot);
  container.appendChild(root);
  function setOpen(open) {
    root.classList.toggle('is-closed', !open);
    root.setAttribute('aria-hidden', open ? 'false' : 'true');
  }
  function syncHeader({ titleText, color, backVisible, metaText, jumpText }) {
    title.textContent = String(titleText || '详情');
    badge.style.background = color || 'var(--accent)';
    backBtn.hidden = !backVisible;
    footMeta.textContent = String(metaText || '');
    jumpBtn.textContent = String(jumpText || '前往 Space ↗');
  }
  function cancelRequest() {
    requestSeq += 1;
    if (abort) { try { abort.abort(); } catch { /* ignore */ } abort = null; }
  }
  function close() {
    if (destroyed) return;
    cancelRequest();
    mode = null; planetId = null; returnPlanetId = null; msgId = null;
    setOpen(false);
    if (typeof onClose === 'function') onClose();
  }
  function openPlanet(id, { keepFilter = false } = {}) {
    if (destroyed || !id) return;
    cancelRequest();
    mode = 'planet';
    planetId = String(id);
    returnPlanetId = null;
    msgId = null;
    if (!keepFilter) {
      filterDir = 'all';
      if (typeof onFilter === 'function') onFilter('all');
    }
    renderPlanet();
    setOpen(true);
  }
  function openMessage(dot, { returnPlanetId: backTo = null } = {}) {
    if (destroyed || !dot || !dot.id) return;
    cancelRequest();
    mode = 'message';
    msgId = String(dot.id);
    planetId = backTo ? String(backTo) : null;
    returnPlanetId = backTo ? String(backTo) : null;
    loadMessage(dot);
    setOpen(true);
  }
  function renderPlanet() {
    const detail = typeof getPlanetDetail === 'function' ? getPlanetDetail(planetId) : null;
    if (!detail || !detail.planet) { close(); return; }
    const p = detail.planet;
    const color = colorFor ? colorFor(p.id) : 'var(--accent)';
    const online = p.online === true || p.status === 'online';
    const shown = p.name || p.id;
    const label = p.residual ? `${shown}（历史）` : shown;
    syncHeader({
      titleText: label,
      color,
      backVisible: false,
      metaText: `类型：${kindLabel(p.kind)}`,
      jumpText: `前往 Space 筛选 ${shown} ↗`,
    });
    clear(body);
    const statusPill = el('span', {
      class: `route-pill ${online ? 'route-pill--online' : 'route-pill--offline'}`,
      text: online ? `● 在线 ${p.liveness || 'fresh'}` : '○ 离线',
    });
    const headRow = el('div', { class: 'route-drawer__row' }, statusPill);
    if (detail.isCenter) headRow.appendChild(el('span', { class: 'route-pill route-pill--accent', text: '当前流量重心' }));
    headRow.appendChild(el('span', { class: 'route-drawer__muted mono', text: `心跳 ${fmtHeartbeat(p.heartbeatAge)}` }));
    const desc = p.description || p.card?.description || '暂无席位简介';
    const nodeParts = [p.node_name || p.machine, p.instance_id, p.connection_mode].filter(Boolean);
    const kvChildren = [];
    if (nodeParts.length) {
      kvChildren.push(el('span', {}, '节点：', el('span', { class: 'mono', text: nodeParts.join(' · ') })));
    }
    if (p.worktree) {
      kvChildren.push(el('span', {}, '分支：', el('span', { class: 'mono', text: p.worktree })));
    }
    body.appendChild(section('', el('div', { class: 'route-drawer__panel' },
      headRow,
      el('div', { class: 'route-drawer__desc', text: desc }),
      el('div', { class: 'route-stat-grid' },
        el('div', { class: 'route-stat', dataset: { routeStat: 'total' } },
          el('div', { class: 'route-stat__label', text: `${detail.windowDays}d 总量` }),
          el('div', { class: 'route-stat__value', text: String(detail.stats.total) })),
        el('div', { class: 'route-stat', dataset: { routeStat: 'received' } },
          el('div', { class: 'route-stat__label', text: '收信' }),
          el('div', { class: 'route-stat__value route-stat__value--accent', text: String(detail.stats.received) })),
        el('div', { class: 'route-stat', dataset: { routeStat: 'sent' } },
          el('div', { class: 'route-stat__label', text: '发信' }),
          el('div', { class: 'route-stat__value', text: String(detail.stats.sent) })),
      ),
      el('div', { class: 'route-drawer__cap', text: `光点展示 ${detail.shown} / 真实 ${detail.real} 封${detail.truncated ? '（已按近期优先封顶）' : ''}` }),
      kvChildren.length ? el('div', { class: 'route-drawer__kv' }, ...kvChildren) : null)));
    const peerWrap = el('div', { class: 'route-peers' });
    if (!detail.peers.length) peerWrap.appendChild(el('div', { class: 'route-drawer__muted', text: '暂无往来记录' }));
    const maxPeer = Math.max(1, detail.peers[0]?.count || 1);
    for (const peer of detail.peers) {
      const bar = el('div', { class: 'route-peer__bar' });
      bar.style.width = `${Math.max(8, Math.round((peer.count / maxPeer) * 100))}%`;
      bar.style.background = colorFor ? colorFor(peer.id) : 'var(--accent)';
      peerWrap.appendChild(el('div', { class: 'route-peer' },
        el('div', { class: 'route-peer__meta' },
          el('span', { class: 'mono', text: peer.name || peer.id }),
          el('span', { class: 'mono', text: `${peer.count} 封` })),
        el('div', { class: 'route-peer__track' }, bar)));
    }
    body.appendChild(section(`主要往来席位（${detail.windowDays}d）`, peerWrap));
    const filters = el('div', { class: 'route-drawer__filters', attrs: { role: 'group', 'aria-label': '往来方向筛选' } });
    for (const [key, labelText] of [['all', '全部'], ['in', '仅收'], ['out', '仅发']]) {
      const btn = el('button', {
        class: `route-drawer__filter${filterDir === key ? ' is-active' : ''}`,
        type: 'button', text: labelText, dataset: { routeDir: key },
        attrs: { 'aria-pressed': String(filterDir === key) },
      });
      btn.addEventListener('click', () => {
        if (filterDir === key) return;
        filterDir = key;
        if (typeof onFilter === 'function') onFilter(key);
        renderPlanet();
      });
      filters.appendChild(btn);
    }
    const recentWrap = el('div', { class: 'route-recent' });
    const recent = detail.recent.filter((m) => {
      if (filterDir === 'in') return m.to === p.id;
      if (filterDir === 'out') return m.from === p.id;
      return true;
    });
    if (!recent.length) recentWrap.appendChild(el('div', { class: 'route-drawer__muted', text: '暂无往来信件' }));
    for (const m of recent) {
      const dirTag = m.to === p.id ? '收' : '发';
      const peer = m.to === p.id ? (m.from_name || m.from) : (m.to_name || m.to);
      const row = el('button', {
        class: 'route-msg-row', type: 'button', dataset: { routeMsgId: String(m.id) },
      },
      el('div', { class: 'route-msg-row__meta' },
        el('span', { class: 'route-msg-row__tag', text: dirTag }),
        el('span', { class: 'mono route-msg-row__peer', text: `${peer} · #${shortId(m.id)}` }),
        el('span', { text: m.isLive ? '刚刚' : fmtRel(m.receivedAt || m.ts) })),
      el('div', { class: 'route-msg-row__preview', text: m.preview || '（无预览）' }));
      row.addEventListener('click', () => openMessage(m, { returnPlanetId: p.id }));
      recentWrap.appendChild(row);
    }
    body.appendChild(section('最近往来信件（点击展开正文）', filters, recentWrap));
  }
  function renderMessageLoading(dot) {
    clear(body);
    const box = el('div', { class: 'route-drawer__panel', dataset: { routeMessageState: 'loading' } });
    box.appendChild(el('div', { class: 'route-drawer__row' },
      el('span', { class: 'route-drawer__muted', text: `正在按 #${shortId(dot.id)} 懒加载正文…` }),
      el('span', { class: 'route-drawer__muted mono', text: 'GET /messages/' + shortId(dot.id) })));
    for (const w of ['75%', '100%', '86%']) {
      const line = el('div', { class: 'route-skeleton' });
      line.style.width = w;
      box.appendChild(line);
    }
    body.appendChild(box);
  }
  function renderMessageError(dot, err) {
    clear(body);
    const notFound = err && err.status === 404;
    const box = el('div', { class: 'route-drawer__panel', dataset: { routeMessageState: 'error' } });
    box.appendChild(el('div', { class: 'route-drawer__desc', text: notFound
      ? '消息不存在，或不属于当前 Space（404）。'
      : `读取正文失败：${err && err.message ? err.message : err}` }));
    const retry = el('button', { class: 'route-drawer__retry btn btn--sm', type: 'button', text: '重试' });
    retry.addEventListener('click', () => loadMessage(dot));
    box.appendChild(retry);
    body.appendChild(box);
  }
  function renderMessage(dot, msg) {
    clear(body);
    const from = msg.sender_name || msg.from_name || msg.from || dot.from_name || dot.from || '—';
    const to = msg.to_name || msg.recipient_name || msg.to || dot.to_name || dot.to || '—';
    const meta = el('div', { class: 'route-drawer__panel' },
      el('div', { class: 'route-drawer__row' },
        el('span', { class: 'route-pill route-pill--accent', text: '点对点私信' }),
        el('span', { class: 'route-drawer__muted mono', text: fmtRel(msg.received_at || dot.receivedAt || msg.ts) })),
      el('div', { class: 'route-drawer__kv' },
        el('span', {}, '发送席：', el('span', { class: 'mono', text: from })),
        el('span', {}, '接收席：', el('span', { class: 'mono', text: to })),
        el('span', {}, 'via：', el('span', { class: 'mono', text: msg.via || dot.via || '—' })),
        el('span', {}, 'msg_id：', el('span', { class: 'mono', text: shortId(msg.msg_id || dot.id) }))));
    body.appendChild(meta);
    const md = el('div', { class: 'route-md', dataset: { routeMessageBody: '1' } });
    const text = String(msg.body ?? '');
    if (text) {
      try { renderMarkdown(md, text); } catch { md.textContent = text; }
    } else {
      md.textContent = '（空正文）';
    }
    body.appendChild(section('完整正文', md));
  }
  async function loadMessage(dot) {
    if (destroyed || !dot || !dot.id) return;
    const ns = typeof getNs === 'function' ? getNs() : null;
    if (!ns) return;
    cancelRequest();
    const seq = requestSeq;
    const ac = new AbortController();
    abort = ac;
    syncHeader({
      titleText: `${dot.from_name || dot.from || '—'} → ${dot.to_name || dot.to || '—'}`,
      color: colorFor ? colorFor(dot.from) : 'var(--accent)',
      backVisible: Boolean(returnPlanetId),
      metaText: `msg_id: #${shortId(dot.id)}`,
      jumpText: '前往会话流 ↗',
    });
    renderMessageLoading(dot);
    try {
      const msg = await api.getMessage(ns, dot.id, ac.signal);
      if (destroyed || seq !== requestSeq || ac.signal.aborted) return;
      if (!msg || typeof msg !== 'object') throw new Error('空响应');
      renderMessage(dot, msg);
    } catch (err) {
      if (destroyed || seq !== requestSeq || ac.signal.aborted || err?.name === 'AbortError') return;
      renderMessageError(dot, err);
    }
  }
  backBtn.addEventListener('click', () => {
    if (mode === 'message' && returnPlanetId) openPlanet(returnPlanetId, { keepFilter: true });
    else close();
  });
  closeBtn.addEventListener('click', close);
  jumpBtn.addEventListener('click', () => {
    if (typeof onJump !== 'function') return;
    if (mode === 'planet') onJump({ type: 'planet', planetId, ns: getNs && getNs() });
    else onJump({ type: 'message', msgId, ns: getNs && getNs() });
  });
  return {
    openPlanet,
    openMessage,
    close,
    refreshPlanet() {
      if (mode === 'planet' && planetId && !root.classList.contains('is-closed')) renderPlanet();
    },
    handleEscape() {
      if (root.classList.contains('is-closed')) return false;
      if (mode === 'message' && returnPlanetId) openPlanet(returnPlanetId, { keepFilter: true });
      else close();
      return true;
    },
    isOpen() { return !root.classList.contains('is-closed'); },
    getMode() { return mode; },
    destroy() {
      destroyed = true;
      cancelRequest();
      try { root.remove(); } catch { /* ignore */ }
    },
  };
}

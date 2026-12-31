// sidebar.js —— 左侧三大块 + Space 动态列表（pin / 折叠 / `/` 搜索）
// 数据：/api/namespaces；pin 与折叠状态存 localStorage（单用户，不做同步）。
// 批51 T1：pointerdown 即时按压态 + 预取；hover 仅 mouse 100ms 防抖；原生 onClick 仍松开切页。

import { el, clear, formatCount, fmtTime } from './ui.js';
import { prefetchNow, scheduleHoverPrefetch, cancelHoverPrefetch } from './prefetch.js';

const LS_PINS = 'webui.pins';
const LS_SPACE_COLLAPSED = 'webui.space.collapsed';
const LS_SPACE_EXPANDED = 'webui.space.expanded';

function readJson(key, fallback) {
  try {
    const raw = localStorage.getItem(key);
    if (!raw) return fallback;
    const val = JSON.parse(raw);
    return val ?? fallback;
  } catch {
    return fallback;
  }
}

function writeJson(key, value) {
  try { localStorage.setItem(key, JSON.stringify(value)); } catch { /* 存储被禁：忽略 */ }
}

export class Sidebar {
  /**
   * @param {{nav:HTMLElement, search:HTMLInputElement, onNavigate:(hash:string)=>void}} opts
   */
  constructor({ nav, search, onNavigate }) {
    this.nav = nav;
    this.search = search;
    this.onNavigate = onNavigate;

    this.namespaces = [];
    this.updatedAt = null;
    this.active = { page: 'overview', ns: null };
    this.pinned = new Set(readJson(LS_PINS, []));
    this.spaceCollapsed = readJson(LS_SPACE_COLLAPSED, false) === true;
    this.spaceExpanded = readJson(LS_SPACE_EXPANDED, false) === true;
    this.filter = '';

    this.search.addEventListener('input', () => {
      this.filter = this.search.value.trim().toLowerCase();
      this.render();
    });
    this.search.addEventListener('keydown', (ev) => {
      if (ev.key === 'Escape') {
        this.search.value = '';
        this.filter = '';
        this.search.blur();
        this.render();
      }
    });
    this._onWindowEnd = () => {
      this._clearPressing();
      cancelHoverPrefetch();
    };
    window.addEventListener('pointerup', this._onWindowEnd, true);
    window.addEventListener('pointercancel', this._onWindowEnd, true);
    window.addEventListener('blur', this._onWindowEnd);
    document.addEventListener('visibilitychange', () => {
      if (document.visibilityState !== 'visible') {
        this._clearPressing();
        cancelHoverPrefetch();
      }
    });
  }

  setNamespaces(list) {
    this.namespaces = Array.isArray(list) ? list : [];
    this.updatedAt = new Date();
    this.render();
  }

  setActive(route) {
    this.active = route || { page: 'overview', ns: null };
    this.render();
  }

  focusSearch() {
    this.search.focus();
    this.search.select();
  }

  _clearPressing() {
    if (!this.nav) return;
    for (const node of this.nav.querySelectorAll('.nav-item.is-pressing')) {
      node.classList.remove('is-pressing');
    }
  }

  _navHandlers(hash) {
    return {
      onClick: () => this.onNavigate(hash),
      onPointerDown: (ev) => {
        cancelHoverPrefetch();
        if (ev.button !== 0 || ev.ctrlKey || ev.metaKey || ev.shiftKey || ev.altKey) return;
        if (ev.currentTarget) ev.currentTarget.classList.add('is-pressing');
        prefetchNow(hash);
      },
      onPointerEnter: (ev) => {
        if (ev.pointerType !== 'mouse') return;
        scheduleHoverPrefetch(hash);
      },
      onPointerLeave: (ev) => {
        if (ev.currentTarget) ev.currentTarget.classList.remove('is-pressing');
        cancelHoverPrefetch();
      },
      onPointerUp: (ev) => {
        if (ev.currentTarget) ev.currentTarget.classList.remove('is-pressing');
        cancelHoverPrefetch();
      },
      onPointerCancel: (ev) => {
        if (ev.currentTarget) ev.currentTarget.classList.remove('is-pressing');
        cancelHoverPrefetch();
      },
      onBlur: (ev) => {
        if (ev.currentTarget) ev.currentTarget.classList.remove('is-pressing');
        cancelHoverPrefetch();
      },
    };
  }

  render() {
    cancelHoverPrefetch();
    this._clearPressing();
    clear(this.nav);

    this.nav.appendChild(this._block('常规', [
      this._pageItem('概览', '#/overview', this.active.page === 'overview'),
      this._pageItem('路由', '#/routes', this.active.page === 'routes'),
      this._pageItem('数据看板', '#/dashboard', this.active.page === 'dashboard'),
      this._pageItem('任务日志', '#/logs', this.active.page === 'tasklog'),
    ], null, false));

    this.nav.appendChild(this._spaceBlock());

    this.nav.appendChild(this._block('系统', [
      this._pageItem('管理', '#/manage', this.active.page === 'manage'),
      // v0.5.0 批5 S-D：运维区（容器更新检查+手动更新）
      this._pageItem('运维', '#/update', this.active.page === 'update'),
      this._pageItem('设置', '#/settings', this.active.page === 'settings'),
    ], null, false));
  }

  _block(label, items, extraHead, collapsible) {
    const block = el('div', { class: 'nav-block' });
    if (collapsible) {
      const chevron = el('span', { class: 'nav-block__chevron', attrs: { 'aria-hidden': 'true' }, text: this.spaceCollapsed ? '▸' : '▾' });
      block.appendChild(el('button', {
        class: 'nav-block__head',
        type: 'button',
        attrs: { 'aria-expanded': String(!this.spaceCollapsed) },
        onClick: () => {
          this.spaceCollapsed = !this.spaceCollapsed;
          writeJson(LS_SPACE_COLLAPSED, this.spaceCollapsed);
          this.render();
        },
      }, chevron, el('span', { text: label }), extraHead || null));
      if (!this.spaceCollapsed) {
        for (const item of items) block.appendChild(item);
      }
    } else {
      block.appendChild(el('div', { class: 'nav-block__head', attrs: { role: 'heading', 'aria-level': '2' } },
        el('span', { class: 'nav-block__chevron', text: ' ' }),
        el('span', { text: label }),
      ));
      for (const item of items) block.appendChild(item);
    }
    return block;
  }

  _pageItem(label, hash, active) {
    return el('button', {
      class: `nav-item${active ? ' is-active' : ''}`,
      type: 'button',
      attrs: { 'aria-current': active ? 'page' : 'false' },
      ...this._navHandlers(hash),
    }, el('span', { class: 'nav-item__label', text: label }));
  }

  _spaceKey(n) {
    return String((n && (n.space_id || n.ns)) || '');
  }

  _spaceLabel(n) {
    return String((n && (n.name || n.ns || n.space_id)) || '');
  }

  _pinAliases(n) {
    const out = new Set();
    for (const v of [this._spaceKey(n), n && n.ns, n && n.space_id, n && n.name]) {
      if (v === undefined || v === null) continue;
      const s = String(v);
      if (s) { out.add(s); out.add(s.toLowerCase()); }
    }
    return Array.from(out);
  }

  _isPinned(n) {
    return this._pinAliases(n).some((a) => this.pinned.has(a));
  }

  _spaceBlock() {
    const all = this.namespaces.slice();
    const filtered = this.filter
      ? all.filter((n) => {
        const label = this._spaceLabel(n).toLowerCase();
        const key = this._spaceKey(n).toLowerCase();
        return label.includes(this.filter) || key.includes(this.filter);
      })
      : all;

    // 排序：pin 优先，其次按展示名（不区分大小写）
    filtered.sort((a, b) => {
      const pa = this._isPinned(a) ? 0 : 1;
      const pb = this._isPinned(b) ? 0 : 1;
      if (pa !== pb) return pa - pb;
      const na = this._spaceLabel(a).toLowerCase();
      const nb = this._spaceLabel(b).toLowerCase();
      const byName = na.localeCompare(nb);
      if (byName !== 0) return byName;
      return this._spaceKey(a).localeCompare(this._spaceKey(b));
    });

    const total = filtered.length;
    const limit = 8;
    const needCollapse = !this.filter && total > limit && !this.spaceExpanded;
    const visible = needCollapse ? filtered.slice(0, limit) : filtered;

    const items = visible.map((n) => this._nsItem(n));

    if (needCollapse) {
      items.push(el('button', {
        class: 'nav-more',
        type: 'button',
        text: `显示全部（${total}）`,
        onClick: () => {
          this.spaceExpanded = true;
          writeJson(LS_SPACE_EXPANDED, true);
          this.render();
        },
      }));
    } else if (!this.filter && this.spaceExpanded && total > limit) {
      items.push(el('button', {
        class: 'nav-more',
        type: 'button',
        text: '收起',
        onClick: () => {
          this.spaceExpanded = false;
          writeJson(LS_SPACE_EXPANDED, false);
          this.render();
        },
      }));
    }

    if (!all.length) {
      items.push(el('div', { class: 'nav-more', text: '暂无 Space' }));
    } else if (!filtered.length) {
      items.push(el('div', { class: 'nav-more', text: '没有匹配的 Space' }));
    }

    return this._block('Space', items, null, true);
  }

  _nsItem(ns) {
    const key = this._spaceKey(ns);
    const name = this._spaceLabel(ns);
    const active = this.active.page === 'space'
      && (this.active.ns === key || this.active.ns === String(ns.ns || ''));
    const pinned = this._isPinned(ns);

    const label = el('span', { class: 'nav-item__label', attrs: { title: name }, text: name });

    const badges = [];
    // 批14 R-6（人裁轮4「席位通用处理」）：徽标读单一通用口径
    // seats_online/seats_total（全部 card 席位同权，residual 墓碑除外）；
    // 批10 并行 all 双轨退役，无席位类型区分文案。
    const online = Number(ns.seats_online);
    const total = Number(ns.seats_total);
    if (Number.isFinite(online) && Number.isFinite(total) && total > 0) {
      // #9：附更新时刻（#16 席位类型口径释义按人裁轮4 移除）
      const updated = this.updatedAt ? fmtTime(this.updatedAt) : '—';
      badges.push(el('span', {
        class: `badge ${online > 0 ? 'badge--ok' : 'badge--ghost'}`,
        attrs: { title: `在线 ${online}/${total} · 更新于 ${updated}` },
        text: `${online}/${total}`,
      }));
    }
    const unread = Number(ns.unread);
    if (Number.isFinite(unread) && unread > 0) {
      badges.push(el('span', { class: 'badge badge--accent', attrs: { title: `未读 ${unread}` }, text: formatCount(unread) }));
    }

    const pin = el('button', {
      class: `nav-item__pin${pinned ? ' is-pinned' : ''}`,
      type: 'button',
      attrs: { 'aria-label': pinned ? `取消固定 ${name}` : `固定 ${name}`, title: pinned ? '取消固定' : '固定到顶部' },
      text: pinned ? '★' : '☆',
      onClick: (ev) => {
        ev.stopPropagation();
        const aliases = this._pinAliases(ns);
        if (pinned) {
          for (const a of aliases) this.pinned.delete(a);
        } else {
          this.pinned.add(key);
        }
        writeJson(LS_PINS, Array.from(this.pinned));
        this.render();
      },
    });

    // 外层用 div 包住两个并列 button：button 不能嵌套 button（HTML 无效、点击会串）
    return el('div', { class: 'nav-row' },
      el('button', {
        class: `nav-item${active ? ' is-active' : ''}`,
        type: 'button',
        attrs: { 'aria-current': active ? 'page' : 'false', title: name },
        ...this._navHandlers(`#/space/${encodeURIComponent(key)}`),
      }, label, ...badges),
      pin,
    );
  }
}

export default Sidebar;

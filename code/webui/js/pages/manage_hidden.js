// pages/manage_hidden.js —— 批40 R-2c：已隐藏空间折叠区（#/manage 空间列表卡底）。
//
// 数据来源：manage.js 调 api.getNamespaces({ includeHidden: true }) 后 setNames()。
// 侧栏/概览不传 include_hidden，隐藏空间不会出现在活跃列表。
// 恢复=墓碑复活（POST /api/spaces）；彻底删除复用 manage.js 的 openPurge
//（purge-preview + 逐字确认）。安全：全 textContent，行/按钮带稳定 data-*。

import { api } from '../api.js';
import { el, clear, toast } from '../ui.js';

export function mountHiddenSpaces({ openPurge, onChanged, explain } = {}) {
  let names = [];
  let open = false;
  let busy = false;
  const wrap = el('div', { class: 'manage-hidden', hidden: true });
  const failText = (e) => (typeof explain === 'function' ? explain(e, '恢复') : '恢复失败');

  async function restore(name) {
    if (busy) return;
    busy = true; render();
    try {
      const data = await api.createSpace(name);
      const revived = Boolean(data && data.revived);
      toast(revived ? `已恢复空间 ${name}` : `已创建空间 ${name}`);
      open = false;
      if (typeof onChanged === 'function') await onChanged();
    } catch (e) {
      toast(failText(e), { kind: 'error' });
    } finally {
      busy = false; render();
    }
  }

  function render() {
    clear(wrap);
    if (!names.length) { wrap.hidden = true; return; }
    wrap.hidden = false;
    const toggle = el('button', {
      class: 'btn btn--sm manage-hidden__toggle', type: 'button',
      attrs: { 'aria-expanded': String(open), 'data-action': 'toggle-hidden' },
      text: `已隐藏空间 (${names.length})`,
      onClick: () => { open = !open; render(); },
    });
    wrap.appendChild(el('div', { class: 'manage-hidden__head' }, toggle));
    if (!open) return;
    const list = el('div', { class: 'manage-hidden__list' });
    for (const name of names) {
      list.appendChild(el('div', { class: 'manage-row', dataset: { hiddenNs: name } },
        el('span', { class: 'manage-row__name mono', attrs: { title: name }, text: name }),
        el('span', { class: 'manage-row__spacer' }),
        el('button', {
          class: 'btn btn--sm', type: 'button', text: '恢复',
          attrs: {
            'data-action': 'restore-hidden', 'data-ns': name,
            ...(busy ? { disabled: 'disabled' } : {}),
          },
          onClick: () => restore(name),
        }),
        el('button', {
          class: 'btn btn--sm btn--danger', type: 'button', text: '彻底删除…',
          attrs: {
            'data-action': 'purge-hidden', 'data-ns': name,
            ...(busy ? { disabled: 'disabled' } : {}),
          },
          onClick: () => { if (typeof openPurge === 'function') openPurge(name); },
        })));
    }
    wrap.appendChild(el('p', {
      class: 'hint',
      text: '隐藏空间不在侧栏展示；「恢复」可墓碑复活全部数据，「彻底删除」不可逆且需逐字确认。',
    }));
    wrap.appendChild(list);
  }

  render();
  return {
    el: wrap,
    setNames(list) {
      names = Array.isArray(list) ? list.map(String).filter(Boolean) : [];
      render();
    },
    destroy() { names = []; clear(wrap); },
  };
}

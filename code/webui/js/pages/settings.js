// pages/settings.js —— 系统设置：外观主题三态（#8）+ 运行信息（其余留待未来）

import { api } from '../api.js';
import { el } from '../ui.js';

const THEME_KEY = 'webui.theme';
const THEMES = [
  ['system', '跟随系统'],
  ['light', '浅色'],
  ['dark', '深色'],
];

function readTheme() {
  try {
    const v = localStorage.getItem(THEME_KEY);
    return v === 'light' || v === 'dark' ? v : 'system';
  } catch {
    return 'system';
  }
}

function applyTheme(mode) {
  const root = document.documentElement;
  if (mode === 'light' || mode === 'dark') root.dataset.theme = mode;
  else root.removeAttribute('data-theme');
}

function saveTheme(mode) {
  try { localStorage.setItem(THEME_KEY, mode); } catch { /* 存储被禁：本次会话仍生效 */ }
}

function themeLabel(mode) {
  return (THEMES.find(([v]) => v === mode) || THEMES[0])[1];
}

export function mount(container, ctx) {
  let destroyed = false;
  let theme = readTheme();
  applyTheme(theme);

  const root = el('div', { class: 'page-inner' });
  container.appendChild(root);

  const render = (health) => {
    if (destroyed) return;
    root.replaceChildren();
    root.appendChild(el('div', { class: 'page-head' },
      el('span', { class: 'hint', text: '外观与运行信息' }),
    ));

    const options = el('div', { class: 'theme-options', attrs: { role: 'group', 'aria-label': '主题' } },
      ...THEMES.map(([value, label]) => el('button', {
        class: `btn btn--sm${theme === value ? ' btn--primary' : ''}`,
        type: 'button',
        text: label,
        attrs: { 'aria-pressed': String(theme === value) },
        onClick: () => {
          theme = value;
          applyTheme(theme);
          saveTheme(theme);
          render(health);
        },
      })),
    );

    root.appendChild(el('div', { class: 'card' },
      el('div', { class: 'card__body' },
        el('div', { class: 'section__title', text: '外观' }),
        el('p', { class: 'hint', text: '主题立即生效并记住选择。「跟随系统」随操作系统的明暗设置自动切换。' }),
        options,
        el('p', { class: 'hint', text: `当前：${themeLabel(theme)}` }),
      ),
    ));

    root.appendChild(el('div', { class: 'card' },
      el('div', { class: 'card__body' },
        el('div', { class: 'section__title', text: '运行信息' }),
        el('dl', { class: 'kv' },
          el('dt', { text: '面板基路径' }),
          el('dd', { class: 'mono', text: api.basePath() }),
          el('dt', { text: 'gateway' }),
          el('dd', { class: 'mono', text: health?.mqtt ? `MQTT ${health.mqtt}` : '未知' }),
          el('dt', { text: '主题' }),
          el('dd', { text: themeLabel(theme) }),
          el('dt', { text: '数据口径' }),
          el('dd', { text: '归档库只读，不改动席位已读标志' }),
        ),
        el('p', { class: 'hint', text: '其余系统设置后续提供。' }),
      ),
    ));
  };

  render(null);
  api.getHealth().then((h) => render(h)).catch(() => render(null));

  return {
    destroy() {
      destroyed = true;
    },
    refresh() {
      api.getHealth().then((h) => render(h)).catch(() => {});
    },
  };
}

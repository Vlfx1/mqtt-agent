// pages/dashboard.js —— 数据看板（v0.2.1 R4；v0.3.8 A-3 按 Space 分色）
// 契约：GET /api/metrics?window=1d|7d|30d&granularity=hour|day →
// {window,window_echo,granularity,buckets:[{t,messages}],
//  buckets_by_ns:[{t,ns,messages}],by_ns,by_seat,online_rate}
// 窗口 1d/7d/30d；粒度小时/天（30d+hour 由后端 400，前端直接禁用）；
// 趋势图柱状/曲线双形态（柱=按 ns 堆叠 / 曲线=每 ns 一条，8 色循环+图例）；
// 图表/SVG 纯渲染辅助见 dashboard_charts.js。零构建链。

import { api } from '../api.js';
import { CACHE_KEYS, swrCache } from '../cache.js';
import { el, clear, emptyState, errorMessage, fmtTime, formatCount } from '../ui.js';
import {
  buildNsPalette,
  validFlatRows,
  deriveChartBuckets,
  barChart,
  lineChart,
  hBars,
  nsLegend,
  rateBars,
} from './dashboard_charts.js';

const WINDOWS = [
  { key: '1d', label: '1d', text: '1 天' },
  { key: '7d', label: '7d', text: '7 天' },
  { key: '30d', label: '30d', text: '30 天' },
];

const GRANULARITIES = [
  { key: 'hour', label: '小时' },
  { key: 'day', label: '天' },
];

// B8 R-1：30d 下 hour 禁用的原因文案（tooltip 用；平时不显示禁用原因）。
const HOUR_DISABLED_TITLE = '30d 窗口不支持小时粒度（分桶上限 7d，后端会 400），请改用天粒度';

function windowMeta(key) {
  return WINDOWS.find((w) => w.key === key) || WINDOWS[0];
}

function granMeta(key) {
  return GRANULARITIES.find((g) => g.key === key) || GRANULARITIES[0];
}

function segmented(options, current, onChange, { disabled = [], titles = {} } = {}) {
  const wrap = el('div', { class: 'segmented', attrs: { role: 'group' } });
  for (const opt of options) {
    const isActive = opt.key === current;
    const isDisabled = disabled.includes(opt.key);
    wrap.appendChild(el('button', {
      class: `segmented__btn${isActive ? ' is-active' : ''}`,
      type: 'button',
      text: opt.label,
      disabled: isDisabled,
      attrs: {
        'aria-pressed': String(isActive),
        // B8 R-1：禁用时补原因文案（titles 覆盖；其余沿 opt.text/label）。
        title: titles[opt.key] || opt.text || opt.label,
      },
      onClick: () => {
        if (isDisabled || isActive) return;
        onChange(opt.key);
      },
    }));
  }
  return wrap;
}

export function mount(container, ctx) {
  let destroyed = false;
  let metrics = null;
  let overview = null;
  let refreshTimer = null;
  let updatedAt = null;
  let windowKey = '1d';
  let granularity = 'hour';
  let chartType = 'bar';
  let loadSeq = 0;
  // B8 R-1：窗口切换导致非法组合回落时的单行提示；只在回落发生的那次渲染显示。
  let granHint = '';

  const root = el('div', { class: 'page-inner' });
  container.appendChild(root);

  const scheduleRefresh = () => {
    if (refreshTimer || destroyed) return;
    refreshTimer = window.setTimeout(() => {
      refreshTimer = null;
      load(true);
    }, 5000);
  };

  const setWindow = (key) => {
    if (windowKey === key) return;
    windowKey = key;
    // B8 R-1：切窗口只校验不重置——目标组合合法就保持用户已选粒度。
    // 唯一非法组合 30d+hour（后端 :2097 400）：回落天粒度并给单行提示；
    // 其余窗口（含 1d+day、7d+hour）一律不动 granularity。
    granHint = '';
    if (key === '30d' && granularity === 'hour') {
      granularity = 'day';
      granHint = '30d 窗口不支持小时粒度，已自动切换为天粒度';
    }
    load(false);
  };

  const setGranularity = (key) => {
    if (granularity === key) return;
    if (windowKey === '30d' && key === 'hour') return;
    granularity = key;
    load(false);
  };

  const setChart = (key) => {
    if (chartType === key) return;
    chartType = key;
    render();
  };

  const render = () => {
    if (destroyed) return;
    clear(root);
    const effectiveGran = metrics?.granularity || granularity;
    const windowLabel = windowMeta(windowKey).label;
    const granLabel = granMeta(effectiveGran).label;
    root.appendChild(el('div', { class: 'page-head' },
      el('span', {
        class: 'hint',
        text: `窗口 ${windowLabel} · 粒度 ${granLabel} · 当前在线率取窗口末端${updatedAt ? ` · 更新于 ${fmtTime(updatedAt)}` : ''}`,
      }),
    ));

    const controls = el('div', { class: 'dashboard-controls' },
      el('div', { class: 'dashboard-controls__group' },
        el('span', { class: 'dashboard-controls__label', text: '窗口' }),
        segmented(WINDOWS, windowKey, setWindow),
      ),
      el('div', { class: 'dashboard-controls__group' },
        el('span', { class: 'dashboard-controls__label', text: '粒度' }),
        segmented(GRANULARITIES, effectiveGran, setGranularity, {
          disabled: windowKey === '30d' ? ['hour'] : [],
          titles: windowKey === '30d' ? { hour: HOUR_DISABLED_TITLE } : {},
        }),
      ),
      el('div', { class: 'dashboard-controls__group' },
        el('span', { class: 'dashboard-controls__label', text: '趋势图' }),
        segmented([{ key: 'bar', label: '柱状' }, { key: 'line', label: '曲线' }], chartType, setChart),
      ),
    );
    root.appendChild(controls);
    // B8 R-1：非法组合回落提示（单行，仅回落那次渲染出现；下次操作即清）。
    if (granHint) {
      root.appendChild(el('div', {
        class: 'hint',
        attrs: { 'data-role': 'gran-fallback-hint' },
        text: granHint,
      }));
    }

    const total = metrics
      ? Object.values(metrics.by_ns || {}).reduce((a, b) => a + (Number(b) || 0), 0)
      : null;

    const grid = el('div', { class: 'stat-grid' });
    const stat = (label, value, meta) => el('div', { class: 'card stat' },
      el('div', { class: 'stat__label', text: label }),
      el('div', { class: 'stat__value stat__value--sm', text: value }),
      meta ? el('div', { class: 'stat__meta', text: meta }) : null,
    );
    // v0.3.8 A-4：去掉四处解释小字（meta 第三参不传 ⇒ stat() 的
    // `meta ? … : null` 直接不渲染该行）。
    // 「指标端点未就绪」的提示**不丢**——它由下面的 emptyState（:352-357）
    // 承载（端点没就绪时本页直接走那个分支，信息面更大）。
    grid.appendChild(stat(`${windowMeta(windowKey).label} 消息总量`,
      total === null ? '—' : formatCount(total)));
    grid.appendChild(stat('待回执', formatCount(overview?.pending ?? '—')));
    grid.appendChild(stat('未读', formatCount(overview?.unread ?? '—')));
    grid.appendChild(stat('席位在线',
      `${formatCount(overview?.seats?.online ?? '—')} / ${formatCount(overview?.seats?.total ?? '—')}`));
    root.appendChild(grid);

    if (!metrics) {
      root.appendChild(el('div', { class: 'section' },
        emptyState({
          icon: '◌',
          title: '指标端点未就绪',
          hint: 'gateway 尚未提供 /api/metrics；概览统计仍可用。接口就绪后本页自动恢复。',
        }),
      ));
      return;
    }

    const buckets = Array.isArray(metrics.buckets) ? metrics.buckets : [];
    const bucketsByNs = validFlatRows(metrics.buckets_by_ns);
    const chartBuckets = deriveChartBuckets(buckets, bucketsByNs);
    // 色板名集 = 趋势平表 ns ∪ by_ns 键（两处同源同色；按 ns 名稳定排序分配）
    const palette = buildNsPalette([
      ...bucketsByNs.map((r) => r.ns),
      ...Object.keys(metrics.by_ns || {}),
    ]);
    const multiNs = bucketsByNs.length > 0;
    const chartTitle = `${windowMeta(windowKey).label} 消息量（每${granMeta(effectiveGran).label}）`;
    root.appendChild(el('section', { class: 'section' },
      el('h3', { class: 'section__title', text: chartTitle }),
      chartBuckets.length
        ? (chartType === 'line'
          ? lineChart(chartBuckets, effectiveGran, { bucketsByNs, palette })
          : barChart(chartBuckets, effectiveGran, { bucketsByNs, palette }))
        : emptyState({ title: '暂无消息', hint: `${windowMeta(windowKey).label} 内没有归档消息` }),
      multiNs && palette.names.length ? nsLegend(palette) : null,
    ));

    const byNs = Object.entries(metrics.by_ns || {})
      .map(([label, value]) => ({ label, value }))
      .sort((a, b) => b.value - a.value);
    root.appendChild(el('section', { class: 'section' },
      el('h3', { class: 'section__title', text: '按 Space' }),
      hBars(byNs, { colorFor: (e) => palette.colorOf(e.label) }),
    ));

    const bySeat = Object.entries(metrics.by_seat || {})
      .map(([key, value]) => {
        // 批14 R-4（D-7）：恒 `${id}@${ns}` 无空格、不设裸 id 分支。
        // 末段切分（lastIndexOf）：key 由后端拼为 `ns || '/' || from_id`
        // （webui_archive.msg_count_since）；agent id 不含 `/`，ns 可含 `/`
        // （如 org/proj/seat-1 ⇒ ns=org/proj、id=seat-1）。
        const i = key.lastIndexOf('/');
        const ns = key.slice(0, i);
        const id = key.slice(i + 1);
        return { label: `${id}@${ns}`, value };
      })
      .sort((a, b) => b.value - a.value)
      .slice(0, 12);
    root.appendChild(el('section', { class: 'section' },
      el('h3', { class: 'section__title', text: '按席位（Top 12）' }),
      hBars(bySeat),
    ));

    root.appendChild(el('section', { class: 'section' },
      el('h3', { class: 'section__title', text: '在线率（按 Space）' }),
      el('div', { class: 'hint', text: '当前在线率（窗口末端，60s 采样）' }),
      rateBars(metrics.online_rate || {}),
    ));
  };

  const load = async (silent = false) => {
    const win = windowKey;
    const gran = granularity;
    const key = CACHE_KEYS.dashboard(win, gran);
    let quiet = silent;
    if (!quiet) {
      const cached = swrCache.peek(key);
      if (cached) {
        metrics = cached.metrics || null;
        overview = cached.overview || null;
        updatedAt = cached.updatedAt ? new Date(cached.updatedAt) : null;
        render();
        quiet = true;
        if (swrCache.consumePrefetch(key)) return;
      } else {
        clear(root);
        root.appendChild(el('div', { class: 'page-inner' },
          el('div', { class: 'hint', text: '加载中…' }),
        ));
      }
    }
    const seq = ++loadSeq;
    try {
      const res = await swrCache.runDedup(key, async () => {
        const [m, o] = await Promise.all([
          api.getMetrics(win, gran),
          api.getOverview().catch(() => null),
        ]);
        return { metrics: m, overview: o, updatedAt: new Date().toISOString() };
      }, { shouldCommit: () => !destroyed && seq === loadSeq && win === windowKey && gran === granularity });
      if (destroyed || seq !== loadSeq || win !== windowKey || gran !== granularity || !res.committed) return;
      const snap = res.value;
      metrics = snap.metrics || null;
      overview = snap.overview || null;
      updatedAt = snap.updatedAt ? new Date(snap.updatedAt) : null;
      ctx.markDataFresh();
      render();
    } catch (err) {
      if (destroyed || seq !== loadSeq || win !== windowKey || gran !== granularity) return;
      if (quiet) return;
      clear(root);
      root.appendChild(el('div', { class: 'page-head' },
        el('span', { class: 'hint', text: `窗口 ${windowMeta(win).label} · 粒度 ${granMeta(gran).label}` }),
      ));
      root.appendChild(el('div', { class: 'form-error', text: `读取指标失败：${errorMessage(err)}` }));
      root.appendChild(el('div', { class: 'row' },
        el('button', { class: 'btn btn--primary', type: 'button', text: '重试', onClick: () => load(false) }),
      ));
    }
  };

  load();

  return {
    destroy() {
      destroyed = true;
      if (refreshTimer) {
        clearTimeout(refreshTimer);
        refreshTimer = null;
      }
    },
    refresh() {
      load(true);
    },
    onSseMessage() {
      scheduleRefresh();
    },
    onSseSeat() {
      scheduleRefresh();
    },
    onSseLog() {
      scheduleRefresh();
    },
    onSseRead() {
      scheduleRefresh();
    },
  };
}

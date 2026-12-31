// pages/dashboard_charts.js —— 数据看板图表/SVG 纯渲染辅助（自 dashboard.js 拆出）
// 契约：GET /api/metrics?window=1d|7d|30d&granularity=hour|day →
// {window,window_echo,granularity,buckets:[{t,messages}],
//  buckets_by_ns:[{t,ns,messages}],by_ns,by_seat,online_rate}
// 趋势图柱状/曲线双形态（柱=按 ns 堆叠 / 曲线=每 ns 一条，8 色循环+图例）；
// 旧 buckets 字段仍可单独渲染（兼容腿）。零构建链。

import { el, emptyState, fmtDateTime, formatCount } from '../ui.js';

const SVG_NS = 'http://www.w3.org/2000/svg';

function svgEl(tag, attrs = {}, ...children) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (value === undefined || value === null || value === false) continue;
    node.setAttribute(key, String(value));
  }
  for (const child of children) {
    if (child === null || child === undefined || child === false) continue;
    node.appendChild(typeof child === 'string' ? document.createTextNode(child) : child);
  }
  return node;
}

// v0.3.8 A-3：按 Space 分色——固定 8 色循环（ns 数 > 8 时循环取色，不归「其他」）。
// 色板序号按 ns 名**稳定排序**分配（不按数据出现顺序，否则刷新后颜色会跳）；
// 柱/线/by_ns 横条/图例全部消费同一个 palette 对象（同图例源）。
const NS_PALETTE = [
  '#2f6fed', // 蓝
  '#e8590c', // 橙
  '#0ca678', // 绿
  '#9c36b5', // 紫
  '#f08c00', // 琥珀
  '#e03131', // 红
  '#1098ad', // 青
  '#d6336c', // 玫红
];

function buildNsPalette(names) {
  const sorted = Array.from(new Set(
    (Array.isArray(names) ? names : [])
      .filter((n) => n !== undefined && n !== null && n !== '')
      .map((n) => String(n)),
  )).sort();
  const colorByName = new Map();
  sorted.forEach((ns, i) => colorByName.set(ns, NS_PALETTE[i % NS_PALETTE.length]));
  return {
    names: sorted,
    colorOf(ns) {
      return colorByName.get(String(ns)) || 'var(--accent)';
    },
  };
}

/** 只保留契约里有效的平表行（t/ns 必须存在） */
function validFlatRows(rows) {
  return (Array.isArray(rows) ? rows : [])
    .filter((r) => r && r.t !== undefined && r.t !== null && r.ns !== undefined && r.ns !== null && r.ns !== '');
}

/** 平表 → Map<t, Map<ns, messages>>（同一 (t,ns) 重复行求和，防御后端异常） */
function groupFlatRows(rows) {
  const byT = new Map();
  for (const row of validFlatRows(rows)) {
    const t = String(row.t);
    const ns = String(row.ns);
    const v = Number(row.messages) || 0;
    let m = byT.get(t);
    if (!m) {
      m = new Map();
      byT.set(t, m);
    }
    m.set(ns, (m.get(ns) || 0) + v);
  }
  return byT;
}

/**
 * 统一时间桶清单：优先沿用旧 buckets 的顺序（兼容旧后端/旧数据），
 * 平表里多出来的桶按 t 升序补在尾部。每桶总量优先取旧 buckets（总量真源），
 * 旧字段缺失时回退平表求和。
 */
function deriveChartBuckets(buckets, rows) {
  const oldBuckets = Array.isArray(buckets) ? buckets : [];
  const times = [];
  const seen = new Set();
  const oldTotals = new Map();
  for (const b of oldBuckets) {
    if (!b || b.t === undefined || b.t === null) continue;
    const t = String(b.t);
    if (!seen.has(t)) {
      seen.add(t);
      times.push(t);
    }
    oldTotals.set(t, Number(b.messages) || 0);
  }
  const rowTotals = new Map();
  for (const row of validFlatRows(rows)) {
    const t = String(row.t);
    rowTotals.set(t, (rowTotals.get(t) || 0) + (Number(row.messages) || 0));
  }
  for (const t of [...rowTotals.keys()].filter((t) => !seen.has(t)).sort()) {
    times.push(t);
  }
  return times.map((t) => ({
    t,
    messages: oldTotals.has(t) ? oldTotals.get(t) : (rowTotals.get(t) || 0),
  }));
}

function unitText(granularity) {
  return granularity === 'day' ? '条/天' : '条/小时';
}

function bucketText(t, granularity) {
  const d = new Date(t);
  if (Number.isNaN(d.getTime())) return String(t || '—');
  if (granularity === 'day') {
    return `${d.getMonth() + 1}-${String(d.getDate()).padStart(2, '0')}`;
  }
  return fmtDateTime(t);
}

function peakText(buckets, granularity) {
  const max = Math.max(0, ...buckets.map((b) => Number(b.messages) || 0));
  return `峰值 ${formatCount(max)} ${unitText(granularity)}`;
}

// v0.3.8 A-3：柱状图（窗口/粒度动态；单桶仍收窄为 64px）
// 有 buckets_by_ns 时按 ns 分段堆叠（固定色板）；只有旧 buckets 时回退单色总量柱。
function barChart(buckets, granularity, { bucketsByNs = [], palette = null } = {}) {
  const rows = validFlatRows(bucketsByNs);
  const byT = groupFlatRows(rows);
  const stacked = byT.size > 0;
  const pal = (palette && Array.isArray(palette.names) && palette.names.length)
    ? palette
    : buildNsPalette(rows.map((r) => r.ns));
  const width = 1000;
  const height = 190;
  const padX = 16;
  const padY = 22;
  const baseY = height - padY;
  const plotH = height - padY * 2;
  const n = buckets.length;
  const single = n === 1;
  const slot = n ? (width - padX * 2) / n : 0;
  const barW = single ? 64 : Math.max(2, slot - 2);
  const xAt = (i) => (single ? (width - barW) / 2 : padX + i * slot + (slot - barW) / 2);
  // 堆叠总量以旧 buckets 为真源（每桶总高不因分色改变）；旧字段缺失的桶才用求和。
  const totals = buckets.map((b) => {
    const rowMap = byT.get(String(b.t));
    let rowSum = 0;
    if (rowMap) for (const v of rowMap.values()) rowSum += v;
    const oldTotal = Number(b.messages) || 0;
    return oldTotal > 0 ? oldTotal : rowSum;
  });
  const max = Math.max(1, ...totals);
  const chart = el('div', {
    class: 'card chart-card',
    attrs: {
      role: 'img',
      'aria-label': `${windowMetaLabel(granularity)}消息量柱状图${stacked ? '（按 Space 堆叠）' : ''}，${peakText(buckets, granularity)}`,
    },
  });
  const body = el('div', { class: 'card__body' });
  body.appendChild(el('div', { class: 'chart-peak', text: peakText(buckets, granularity) }));
  const svg = svgEl('svg', {
    viewBox: `0 0 ${width} ${height}`,
    class: 'chart-line',
    role: 'img',
    'aria-label': `${windowMetaLabel(granularity)}消息量柱状图${stacked ? '（按 Space 堆叠）' : ''}`,
  });
  const palNameSet = new Set(pal.names);
  buckets.forEach((b, i) => {
    const t = String(b.t);
    const x = xAt(i);
    const total = totals[i];
    const rowMap = byT.get(t);
    const segs = [];
    if (!stacked) {
      // 兼容腿：后端只给旧 buckets ⇒ 维持单色总量柱（不崩、不丢数）
      if (total > 0) segs.push({ ns: null, v: total, color: 'var(--accent)' });
    } else if (rowMap) {
      const rowSum = [...rowMap.values()].reduce((a, v) => a + v, 0);
      const oldTotal = Number(b.messages) || 0;
      // 平表求和 > 旧总量（异常）：按比例缩到旧总量，总高严格不超旧 count。
      const scale = oldTotal > 0 && rowSum > oldTotal ? oldTotal / rowSum : 1;
      for (const ns of pal.names) {
        const v = rowMap.get(ns) || 0;
        if (v > 0) segs.push({ ns, v: v * scale, color: pal.colorOf(ns) });
      }
      for (const [ns, v] of rowMap) {
        if (!palNameSet.has(ns) && v > 0) segs.push({ ns, v: v * scale, color: pal.colorOf(ns) });
      }
      if (oldTotal > rowSum) {
        // 旧总量 > 平表求和（异常/未归属行）：补差保证「不丢数」。
        segs.push({ ns: null, v: oldTotal - rowSum, color: 'var(--text-3)' });
      }
    } else if (total > 0) {
      segs.push({ ns: null, v: total, color: 'var(--text-3)' });
    }
    if (!segs.length) {
      svg.appendChild(svgEl('rect', {
        x, y: baseY - 1, width: barW, height: 1, fill: 'var(--border)',
        style: 'fill:var(--border)', rx: 1, 'data-t': t,
      }));
      return;
    }
    const g = svgEl('g', { 'data-t': t });
    const breakdown = segs
      .map((s) => `${s.ns === null ? '未归属' : s.ns} ${formatCount(s.v)} 条`)
      .join('；');
    g.appendChild(svgEl('title', {},
      `${bucketText(t, granularity)} · 共 ${formatCount(total)} 条：${breakdown}`));
    let acc = 0;
    for (const s of segs) {
      const h = (s.v / max) * plotH;
      const attrs = {
        x,
        y: baseY - acc - h,
        width: barW,
        height: h,
        fill: s.color,
        style: `fill:${s.color}`,
        rx: barW > 4 ? 1 : 0,
        'data-t': t,
        'data-v': String(s.v),
      };
      if (s.ns !== null) attrs['data-ns'] = s.ns;
      g.appendChild(svgEl('rect', attrs));
      acc += h;
    }
    svg.appendChild(g);
  });
  body.appendChild(svg);
  body.appendChild(chartLabels(buckets, granularity));
  chart.appendChild(body);
  return chart;
}

function windowMetaLabel(granularity) {
  return granularity === 'day' ? '按天' : '按小时';
}

function chartLabels(buckets, granularity) {
  const labels = el('div', {
    style: {
      display: 'flex',
      justifyContent: 'space-between',
      marginTop: '6px',
      color: 'var(--text-3)',
      fontSize: 'var(--fs-xs)',
    },
  });
  if (buckets.length) {
    labels.appendChild(el('span', { text: bucketText(buckets[0].t, granularity) }));
    labels.appendChild(el('span', { text: bucketText(buckets[buckets.length - 1].t, granularity) }));
  }
  return labels;
}

function smoothPath(points) {
  if (!points.length) return '';
  if (points.length === 1) return `M ${points[0][0]} ${points[0][1]}`;
  let d = `M ${points[0][0]} ${points[0][1]}`;
  for (let i = 0; i < points.length - 1; i += 1) {
    const p0 = points[i - 1] || points[i];
    const p1 = points[i];
    const p2 = points[i + 1];
    const p3 = points[i + 2] || p2;
    const cp1x = p1[0] + (p2[0] - p0[0]) / 6;
    const cp1y = p1[1] + (p2[1] - p0[1]) / 6;
    const cp2x = p2[0] - (p3[0] - p1[0]) / 6;
    const cp2y = p2[1] - (p3[1] - p1[1]) / 6;
    d += ` C ${cp1x} ${cp1y}, ${cp2x} ${cp2y}, ${p2[0]} ${p2[1]}`;
  }
  return d;
}

// v0.3.8 A-3：曲线图（单桶画点；多桶平滑曲线）
// 有 buckets_by_ns 时每 ns 一条线（同色板，无堆叠）；只有旧 buckets 时回退单线+淡色面积。
function lineChart(buckets, granularity, { bucketsByNs = [], palette = null } = {}) {
  const width = 1000;
  const height = 190;
  const padX = 16;
  const padY = 22;
  const n = buckets.length;
  const xAt = (i) => (n <= 1 ? width / 2 : padX + (i * (width - padX * 2)) / (n - 1));
  const byT = groupFlatRows(bucketsByNs);
  const pal = (palette && Array.isArray(palette.names) && palette.names.length)
    ? palette
    : buildNsPalette(validFlatRows(bucketsByNs).map((r) => r.ns));
  const present = [];
  for (const m of byT.values()) {
    for (const ns of m.keys()) if (!present.includes(ns)) present.push(ns);
  }
  present.sort();
  const seriesNames = pal.names.filter((ns) => present.includes(ns));
  for (const ns of present) if (!seriesNames.includes(ns)) seriesNames.push(ns);
  const multi = seriesNames.length > 0;
  const svg = svgEl('svg', {
    viewBox: `0 0 ${width} ${height}`,
    class: 'chart-line',
    role: 'img',
    'aria-label': `${windowMetaLabel(granularity)}消息量曲线图${multi ? '（按 Space 分色）' : ''}，${peakText(buckets, granularity)}`,
  });
  if (n && multi) {
    const series = seriesNames.map((ns) => buckets.map((b) => {
      const m = byT.get(String(b.t));
      return m ? (m.get(ns) || 0) : 0;
    }));
    let max = 1;
    for (const values of series) for (const v of values) if (v > max) max = v;
    const yAt = (v) => height - padY - ((Number(v) || 0) / max) * (height - padY * 2);
    // 点太多时只画线（90d×多 ns 的节点量控制）；tooltip 由路径 title 承载。
    const showDots = n * seriesNames.length <= 400;
    seriesNames.forEach((ns, si) => {
      const color = pal.colorOf(ns);
      const points = series[si].map((v, i) => [xAt(i), yAt(v)]);
      const path = svgEl('path', {
        d: smoothPath(points),
        class: 'chart-line__path',
        style: `stroke:${color}`,
        'data-ns': ns,
      });
      path.appendChild(svgEl('title', {}, `${ns} · ${windowMetaLabel(granularity)}消息量`));
      svg.appendChild(path);
      if (showDots) {
        points.forEach(([x, y], i) => {
          const dot = svgEl('circle', {
            cx: x,
            cy: y,
            r: 2.5,
            class: 'chart-line__dot',
            style: `fill:${color};stroke:var(--bg-elevated)`,
            'data-ns': ns,
          });
          dot.appendChild(svgEl('title', {},
            `${bucketText(buckets[i].t, granularity)} · ${ns} · ${Number(series[si][i]) || 0} 条`));
          svg.appendChild(dot);
        });
      }
    });
  } else if (n) {
    // 兼容腿：后端只给旧 buckets ⇒ 维持单线+淡色面积（与旧版一致）
    const max = Math.max(1, ...buckets.map((b) => Number(b.messages) || 0));
    const yAt = (v) => height - padY - ((Number(v) || 0) / max) * (height - padY * 2);
    const points = buckets.map((b, i) => [xAt(i), yAt(b.messages)]);
    const curve = smoothPath(points);
    const area = `${curve} L ${points[points.length - 1][0]} ${height - padY} L ${points[0][0]} ${height - padY} Z`;
    svg.appendChild(svgEl('path', { d: area, class: 'chart-line__area' }));
    svg.appendChild(svgEl('path', { d: curve, class: 'chart-line__path' }));
    points.forEach(([x, y], i) => {
      const value = Number(buckets[i].messages) || 0;
      const dot = svgEl('circle', { cx: x, cy: y, r: 3, class: 'chart-line__dot' });
      dot.appendChild(svgEl('title', {}, `${bucketText(buckets[i].t, granularity)} · ${value} 条`));
      svg.appendChild(dot);
    });
  }
  const chart = el('div', { class: 'card chart-card' });
  const body = el('div', { class: 'card__body' });
  body.appendChild(el('div', { class: 'chart-peak', text: peakText(buckets, granularity) }));
  body.appendChild(svg);
  body.appendChild(chartLabels(buckets, granularity));
  chart.appendChild(body);
  return chart;
}

// R4：去灰底——只保留彩柱，不再画 bg-subtle 轨道
// v0.3.8 A-3：传 colorFor 时按同一个 ns 色板着色（by_ns 图与趋势图/图例同源）。
function hBars(entries, { labelKey = 'label', valueKey = 'value', colorFor = null } = {}) {
  const max = Math.max(1, ...entries.map((e) => Number(e[valueKey]) || 0));
  const list = el('div', { class: 'card chart-card' });
  const body = el('div', { class: 'card__body' });
  for (const e of entries) {
    const v = Number(e[valueKey]) || 0;
    const color = colorFor ? colorFor(e) : 'var(--accent)';
    body.appendChild(el('div', { style: { display: 'grid', gridTemplateColumns: '160px 1fr 56px', gap: '8px', alignItems: 'center', padding: '3px 0' } },
      el('span', { style: { overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }, attrs: { title: e[labelKey] }, text: e[labelKey] }),
      el('span', { style: { borderRadius: '4px', height: '10px', overflow: 'hidden' } },
        el('span', {
          style: {
            display: 'block',
            width: `${Math.round((v / max) * 100)}%`,
            height: '100%',
            background: color,
            borderRadius: '4px',
          },
          attrs: colorFor ? { 'data-ns': String(e[labelKey]) } : {},
        }),
      ),
      el('span', { style: { textAlign: 'right', fontVariantNumeric: 'tabular-nums' }, text: formatCount(v) }),
    ));
  }
  if (!entries.length) body.appendChild(emptyState({ title: '暂无数据' }));
  list.appendChild(body);
  return list;
}

// v0.3.8 A-3：图例（ns 名 + 色块），顺序 = 色板顺序（ns 名稳定排序）。
function nsLegend(palette) {
  const box = el('div', {
    class: 'chart-legend',
    style: {
      display: 'flex',
      flexWrap: 'wrap',
      gap: '6px 16px',
      marginTop: '8px',
      color: 'var(--text-2)',
      fontSize: 'var(--fs-xs)',
    },
    attrs: { 'aria-label': '按 Space 分色图例' },
  });
  for (const ns of palette.names) {
    box.appendChild(el('span', {
      style: { display: 'inline-flex', alignItems: 'center', gap: '6px' },
      attrs: { 'data-ns': ns, title: ns },
    },
    el('span', {
      style: {
        width: '10px',
        height: '10px',
        borderRadius: '2px',
        background: palette.colorOf(ns),
        flex: '0 0 auto',
      },
      attrs: { 'aria-hidden': 'true', 'data-ns': ns },
    }),
    el('span', { text: ns })));
  }
  return box;
}

function rateBars(rates) {
  const list = el('div', { class: 'card chart-card' });
  const body = el('div', { class: 'card__body' });
  for (const [ns, rate] of Object.entries(rates || {})) {
    const pct = Math.max(0, Math.min(1, Number(rate) || 0));
    body.appendChild(el('div', { style: { display: 'grid', gridTemplateColumns: '160px 1fr 56px', gap: '8px', alignItems: 'center', padding: '3px 0' } },
      el('span', { style: { overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }, attrs: { title: ns }, text: ns }),
      el('span', { style: { borderRadius: '4px', height: '10px', overflow: 'hidden' } },
        el('span', {
          style: {
            display: 'block',
            width: `${Math.round(pct * 100)}%`,
            height: '100%',
            background: pct >= 0.999 ? 'var(--status-fresh)' : 'var(--status-stale)',
            borderRadius: '4px',
          },
        }),
      ),
      el('span', { style: { textAlign: 'right', fontVariantNumeric: 'tabular-nums' }, text: `${Math.round(pct * 100)}%` }),
    ));
  }
  if (!Object.keys(rates || {}).length) body.appendChild(emptyState({ title: '暂无采样' }));
  list.appendChild(body);
  return list;
}

export {
  SVG_NS,
  svgEl,
  NS_PALETTE,
  buildNsPalette,
  validFlatRows,
  groupFlatRows,
  deriveChartBuckets,
  unitText,
  bucketText,
  peakText,
  barChart,
  windowMetaLabel,
  chartLabels,
  smoothPath,
  lineChart,
  hBars,
  nsLegend,
  rateBars,
};

// markdown.js —— 批36 R-1 极简零依赖 Markdown-lite 渲染器（T1 / D-1=A）
//
// 契约（spec §三 契约①）：唯一入口 renderMarkdown(container, text, { onCopyCode, renderMention })；
// 纯 DOM（el/createTextNode）；优先级 代码 > 链接 > @mention；段内单 \n 保持硬换行；
// 表格严格「表头 + 合法分隔行 + 列数一致」；异常由调用方 try/catch 降级纯文本。
// 性能：扫描线性、行内标记搜索 4K 上界，不使用嵌套量词/回溯正则。

import { el } from './ui.js';

const SAFE_URL_RE = /^https?:\/\//i;
const TRAIL_PUNCT = '.,;:!?)]}。，、；：！？）】》」』';
const MAX_INLINE_SCAN = 4096;

/** 链接白名单：trim + 大小写不敏感；非法协议返回 null。 */
function safeUrl(raw) {
  const u = String(raw == null ? '' : raw).trim();
  return SAFE_URL_RE.test(u) && u.length > 8 ? u : null;
}

/** 唯一渲染入口：把 text 渲染为块级 DOM，追加到 container。 */
export function renderMarkdown(container, text, opts = {}) {
  const src = String(text == null ? '' : text).replace(/\r\n?/g, '\n');
  const o = {
    onCopyCode: typeof opts.onCopyCode === 'function' ? opts.onCopyCode : null,
    renderMention: typeof opts.renderMention === 'function' ? opts.renderMention : null,
  };
  const counts = { blocks: 0, paras: 0 };
  renderBlocks(container, src.split('\n'), o, counts, 0);
  if (counts.blocks > 0 || counts.paras >= 2) container.dataset.mdBlock = '1';
}

// ---------- 块级解析 ----------
function renderBlocks(parent, lines, o, counts, depth) {
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    if (line.trim() === '') { i += 1; continue; }
    const fence = fenceAt(line);
    if (fence) {
      const body = [];
      let j = i + 1;
      while (j < lines.length && !isFenceClose(lines[j], fence.ch, fence.len)) {
        body.push(lines[j]); j += 1;
      }
      parent.appendChild(codeBlock(body.join('\n'), fence.info, o));
      counts.blocks += 1;
      i = j < lines.length ? j + 1 : j;
      continue;
    }
    if (isHr(line)) {
      parent.appendChild(el('hr', { class: 'md-hr' }));
      counts.blocks += 1; i += 1; continue;
    }
    const heading = headingAt(line);
    if (heading) {
      const h = el(`h${heading.level}`, { class: 'md-h' });
      renderInline(h, heading.text, o);
      parent.appendChild(h);
      counts.blocks += 1; i += 1; continue;
    }
    if (/^ {0,3}>/.test(line)) {
      const inner = [];
      let j = i;
      while (j < lines.length && /^ {0,3}>/.test(lines[j])) {
        inner.push(lines[j].replace(/^ {0,3}>\s?/, '')); j += 1;
      }
      const quote = el('blockquote', { class: 'md-quote' });
      if (depth < 2) renderBlocks(quote, inner, o, { blocks: 0, paras: 0 }, depth + 1);
      else {
        const p = el('p', { class: 'md-p' });
        renderInline(p, inner.join(' '), o);
        quote.appendChild(p);
      }
      parent.appendChild(quote);
      counts.blocks += 1; i = j; continue;
    }
    const firstItem = listItemAt(line);
    if (firstItem) {
      const list = parseList(lines, i, o);
      parent.appendChild(list.node);
      counts.blocks += 1; i = list.end; continue;
    }
    const table = tableAt(lines, i);
    if (table) {
      parent.appendChild(renderTable(table, o));
      counts.blocks += 1; i = table.end; continue;
    }
    let j = i;
    while (j < lines.length && lines[j].trim() !== '' && !isBlockStart(lines, j)) j += 1;
    renderParagraph(parent, lines, i, j, o);
    counts.paras += 1; i = j;
  }
}

function isBlockStart(lines, i) {
  const line = lines[i];
  if (fenceAt(line) || isHr(line) || headingAt(line)) return true;
  if (/^ {0,3}>/.test(line)) return true;
  if (listItemAt(line)) return true;
  return Boolean(tableAt(lines, i));
}

function renderParagraph(parent, lines, start, end, o) {
  const p = el('p', { class: 'md-p' });
  renderInline(p, lines[start], o);
  for (let j = start + 1; j < end; j += 1) {
    p.appendChild(el('br'));
    renderInline(p, lines[j], o);
  }
  parent.appendChild(p);
}

function codeBlock(content, info, o) {
  const wrap = el('div', { class: 'md-code' });
  const bar = el('div', { class: 'md-code__bar' });
  const copy = el('button', { class: 'md-code__copy', type: 'button', text: '复制' });
  const code = el('code', { text: content });
  const lang = String(info || '').split(/\s+/)[0] || 'text';
  copy.addEventListener('click', (ev) => {
    ev.preventDefault(); ev.stopPropagation();
    const codeText = code.textContent;
    if (o.onCopyCode) { o.onCopyCode(codeText); return; }
    try {
      if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
        navigator.clipboard.writeText(codeText);
      }
    } catch { /* 无剪贴板权限：静默 */ }
  });
  bar.appendChild(copy);
  bar.appendChild(el('span', { class: 'md-code__lang', text: lang }));
  const pre = el('pre', { class: 'md-code__pre' });
  pre.appendChild(code);
  wrap.appendChild(bar); wrap.appendChild(pre);
  return wrap;
}

// ---------- 围栏 / 分隔线 / 标题 ----------
function fenceAt(line) {
  const m = /^( {0,3})(`{3,}|~{3,})(.*)$/.exec(line);
  if (!m) return null;
  return { ch: m[2][0], len: m[2].length, info: m[3].trim() };
}

function isFenceClose(line, ch, len) {
  const t = line.trim();
  if (t.length < len || t[0] !== ch) return false;
  let n = 0;
  while (n < t.length && t[n] === ch) n += 1;
  return n >= len && t.slice(n).trim() === '';
}

function isHr(line) {
  const t = line.trim();
  if (t.length < 3) return false;
  const ch = t[0];
  if (ch !== '-' && ch !== '*' && ch !== '_') return false;
  let count = 0;
  for (const c of t) {
    if (c === ch) count += 1;
    else if (c !== ' ') return false;
  }
  return count >= 3;
}

function headingAt(line) {
  const m = /^(#{1,4})[ \t]+(.*)$/.exec(line);
  if (!m) return null;
  const text = m[2].trim().replace(/\s+#+\s*$/, '');
  return text ? { level: m[1].length, text } : null;
}

// ---------- 列表（2 层封顶） ----------
function listItemAt(line) {
  const m = /^(\s*)([-*+]|\d+[.)])[ \t]+(.*)$/.exec(line);
  if (!m) return null;
  return { indent: m[1].replace(/\t/g, '  ').length, ordered: /^\d/.test(m[2]), num: m[2], text: m[3] };
}

function parseList(lines, start, o) {
  const first = listItemAt(lines[start]);
  const items = [first];
  let j = start + 1;
  while (j < lines.length) {
    const it = listItemAt(lines[j]);
    if (!it) break;
    if (it.ordered !== first.ordered && it.indent <= first.indent) break;
    items.push(it); j += 1;
  }
  const node = el(first.ordered ? 'ol' : 'ul', { class: 'md-list' });
  const startNum = first.ordered ? parseInt(first.num, 10) : 0;
  if (startNum > 1) node.setAttribute('start', String(startNum));
  let lastLi = null;
  for (const it of items) {
    const level = it.indent >= first.indent + 2 ? 1 : 0;
    if (level === 0 || !lastLi) {
      const li = el('li');
      renderInline(li, it.text, o);
      node.appendChild(li);
      lastLi = li;
      continue;
    }
    let sub = lastLi.__mdSub;
    if (!sub) {
      sub = el(it.ordered ? 'ol' : 'ul', { class: 'md-list' });
      lastLi.appendChild(sub); lastLi.__mdSub = sub;
    }
    const li = el('li');
    renderInline(li, it.text, o);
    sub.appendChild(li);
  }
  return { node, end: j };
}

// ---------- 表格（严格表头 + 合法分隔行 + 列数一致） ----------
function splitCells(line) {
  const out = [];
  let cur = '';
  let i = 0;
  while (i < line.length) {
    const ch = line[i];
    if (ch === '\\' && line[i + 1] === '|') { cur += '|'; i += 2; continue; }
    if (ch === '`') {
      const run = runLength(line, i, '`');
      const close = findRunClose(line, i + run, '`', run, i + MAX_INLINE_SCAN);
      if (close >= 0) { cur += line.slice(i, close + run); i = close + run; continue; }
      cur += line.slice(i, i + run); i += run; continue;
    }
    if (ch === '|') { out.push(cur); cur = ''; i += 1; continue; }
    cur += ch; i += 1;
  }
  out.push(cur);
  if (out.length > 1 && out[0].trim() === '') out.shift();
  if (out.length > 1 && out[out.length - 1].trim() === '') out.pop();
  return out;
}

function isSeparatorRow(line) {
  const cells = splitCells(line);
  if (!cells.length) return false;
  return cells.every((cell) => {
    let t = cell.trim();
    if (t.startsWith(':')) t = t.slice(1);
    if (t.endsWith(':')) t = t.slice(0, -1);
    return t.length >= 3 && /^-+$/.test(t);
  });
}

function tableAt(lines, i) {
  if (i + 1 >= lines.length) return null;
  if (!lines[i].includes('|')) return null;
  const head = splitCells(lines[i]);
  if (head.length < 2) return null;
  if (!isSeparatorRow(lines[i + 1])) return null;
  if (splitCells(lines[i + 1]).length !== head.length) return null;
  let end = i + 2;
  while (end < lines.length) {
    const row = lines[end];
    if (row.trim() === '' || !row.includes('|')) break;
    if (isNonTableBlockStart(lines, end)) break;
    end += 1;
  }
  return { head, rows: lines.slice(i + 2, end), end };
}

function isNonTableBlockStart(lines, i) {
  const line = lines[i];
  return Boolean(fenceAt(line) || isHr(line) || headingAt(line)
    || /^ {0,3}>/.test(line) || listItemAt(line));
}

function renderTable(table, o) {
  const wrap = el('div', { class: 'md-table-wrap' });
  const tbl = el('table', { class: 'md-table' });
  const thead = el('thead');
  const htr = el('tr');
  for (const cell of table.head) {
    const th = el('th');
    renderInline(th, cell.trim(), o);
    htr.appendChild(th);
  }
  thead.appendChild(htr); tbl.appendChild(thead);
  const tbody = el('tbody');
  for (const rowLine of table.rows) {
    const cells = splitCells(rowLine).map((c) => c.trim());
    let norm = cells;
    if (cells.length > table.head.length) {
      norm = cells.slice(0, table.head.length - 1);
      norm.push(cells.slice(table.head.length - 1).join(' | '));
    }
    while (norm.length < table.head.length) norm.push('');
    const tr = el('tr');
    for (const cell of norm) {
      const td = el('td');
      renderInline(td, cell, o);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  tbl.appendChild(tbody); wrap.appendChild(tbl);
  return wrap;
}

// ---------- 行内解析（代码 > 链接 > mention） ----------
function renderInline(root, text, o) {
  const s = String(text == null ? '' : text);
  let buf = '';
  const flush = () => {
    if (!buf) return;
    if (o.renderMention) o.renderMention(root, buf);
    else root.appendChild(document.createTextNode(buf));
    buf = '';
  };
  let i = 0;
  while (i < s.length) {
    const ch = s[i];
    if (ch === '`') {
      const run = runLength(s, i, '`');
      const close = findRunClose(s, i + run, '`', run, i + MAX_INLINE_SCAN);
      if (close >= 0) {
        flush();
        root.appendChild(el('code', { class: 'md-code-inline', text: s.slice(i + run, close) }));
        i = close + run; continue;
      }
      buf += s.slice(i, i + run); i += run; continue;
    }
    if (s.startsWith('**', i)) {
      const close = s.indexOf('**', i + 2);
      if (close > i + 2 && close - i <= MAX_INLINE_SCAN) {
        flush();
        const strong = el('strong');
        renderInline(strong, s.slice(i + 2, close), o);
        root.appendChild(strong); i = close + 2; continue;
      }
    }
    if (s.startsWith('~~', i)) {
      const close = s.indexOf('~~', i + 2);
      if (close > i + 2 && close - i <= MAX_INLINE_SCAN) {
        flush();
        const del = el('del');
        renderInline(del, s.slice(i + 2, close), o);
        root.appendChild(del); i = close + 2; continue;
      }
    }
    if (ch === '*' && s[i + 1] !== '*') {
      const close = s.indexOf('*', i + 1);
      if (close > i + 1 && close - i <= MAX_INLINE_SCAN) {
        flush();
        const em = el('em');
        renderInline(em, s.slice(i + 1, close), o);
        root.appendChild(em); i = close + 1; continue;
      }
    }
    if (ch === '[') {
      const closeBracket = s.indexOf(']', i + 1);
      if (closeBracket > i + 1 && s[closeBracket + 1] === '(') {
        const closeParen = s.indexOf(')', closeBracket + 2);
        if (closeParen > closeBracket + 2) {
          const url = safeUrl(s.slice(closeBracket + 2, closeParen));
          if (url) {
            flush();
            const label = s.slice(i + 1, closeBracket).trim() || url;
            root.appendChild(el('a', {
              class: 'md-link',
              attrs: { href: url, target: '_blank', rel: 'noopener noreferrer' },
              text: label,
            }));
            i = closeParen + 1; continue;
          }
        }
      }
    }
    if ((ch === 'h' || ch === 'H') && /^https?:\/\//i.test(s.slice(i, i + 8))) {
      const taken = takeBareUrl(s, i);
      if (taken) {
        flush();
        root.appendChild(el('a', {
          class: 'md-link',
          attrs: { href: taken.url, target: '_blank', rel: 'noopener noreferrer' },
          text: taken.url,
        }));
        i = taken.end; continue;
      }
    }
    buf += ch; i += 1;
  }
  flush();
}

function takeBareUrl(s, start) {
  let end = start;
  while (end < s.length) {
    const ch = s[end];
    if (ch === ' ' || ch === '\t' || ch === '\n' || ch === '<' || ch === '>'
        || ch === '"' || ch === "'" || ch.charCodeAt(0) > 127) break;
    end += 1;
  }
  end = trimTrailingUrlPunct(s, start, end);
  const url = s.slice(start, end);
  return url.length > 8 ? { url, end } : null;
}

/** 剥尾随标点；`)` 仅剥未配对者（`a_(b)` 的平衡 `)` 保留）。 */
function trimTrailingUrlPunct(s, start, end) {
  let opens = 0;
  let closes = 0;
  for (let i = start; i < end; i += 1) {
    if (s[i] === '(') opens += 1;
    else if (s[i] === ')') closes += 1;
  }
  let cut = end;
  while (cut > start && TRAIL_PUNCT.includes(s[cut - 1])) {
    const ch = s[cut - 1];
    if (ch === ')' && closes <= opens) break;
    if (ch === ')') closes -= 1;
    cut -= 1;
  }
  return cut;
}

// ---------- 扫描工具 ----------
function runLength(s, start, ch) {
  let n = 0;
  while (start + n < s.length && s[start + n] === ch) n += 1;
  return n;
}

function findRunClose(s, from, ch, run, limit) {
  const stop = Math.min(s.length, limit + run);
  let j = from;
  while (j < stop) {
    const k = s.indexOf(ch, j);
    if (k < 0 || k >= stop) return -1;
    const n = runLength(s, k, ch);
    if (n === run) return k;
    j = k + n;
  }
  return -1;
}

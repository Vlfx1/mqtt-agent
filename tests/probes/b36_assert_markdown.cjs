#!/usr/bin/env node
/**
 * b36 断言模块：批36 R-1 WebUI Markdown-lite 渲染（V-1-1 ~ V-1-5）。
 *
 * 挂在 b28_webui_ui_probe.cjs 的 runStream 之后，共享同一页面态。
 * 覆盖：语法/表格严格性/优先级/剪贴板 mock/hover 防重叠/长文折叠/短行居中/
 *       双主题+390px 防溢出/病态输入 <200ms/动态 XSS；末尾自包含变异红锚
 *       （临时拷贝 webui 放行 javascript: → 同一 XSS 判据必翻红）。
 */
'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const {
  add, sleep, waitFor, resolveTree, layoutOf, findBrowser,
  startServer, launchBrowser, stopBrowser, makeCtx, removeDir,
} = require('./b28_cdp_harness.cjs');

const q = JSON.stringify;

const PRELUDE = `
  const mention = (root, text) => {
    const re = /@([A-Za-z0-9][A-Za-z0-9._-]{0,63})/g;
    let cursor = 0;
    for (const m of text.matchAll(re)) {
      const at = m.index; const end = at + m[0].length;
      if (at > 0 && /[A-Za-z0-9._%+-]/.test(text[at - 1])) continue;
      if (end < text.length && /[A-Za-z0-9._-]/.test(text[end])) continue;
      if (at > cursor) root.appendChild(document.createTextNode(text.slice(cursor, at)));
      const span = document.createElement('span');
      span.className = m[1].toLowerCase() === 'all' ? 'group-mention group-mention--all' : 'group-mention';
      span.textContent = m[0];
      root.appendChild(span);
      cursor = end;
    }
    if (cursor < text.length) root.appendChild(document.createTextNode(text.slice(cursor)));
  };
  const render = (md, text) => {
    const d = document.createElement('div');
    md.renderMarkdown(d, text, { renderMention: mention });
    return d;
  };
`;

function groupMsg(server, id, body, from) {
  server.broadcast('group_message', {
    ns: 'demo',
    msg: { msg_id: id, ns: 'demo', room: 'default', from, body, ts: new Date().toISOString() },
  });
}

async function runMarkdown(ctx, assertions, server) {
  const { evalJs, click, setViewport } = ctx;
  await click(`document.querySelector('.stream-filter[data-filter="all"]')`);
  await sleep(300);

  // ── V-1-1 语法全集 ────────────────────────────────────────────────
  const sample = [
    '### 标题',
    '**粗体** *斜体* ~~删除~~ `code`',
    '- 项目一',
    '  - 嵌套',
    '1. 有序一',
    '> 引用行',
    '```js',
    'const x = 1;',
    '```',
    '| A | B |',
    '| --- | --- |',
    '| 1 | 2 |',
    '[显式](https://example.com/b)',
    'https://example.com/a.',
    '@zcode-main',
  ].join('\n');
  const syntax = await evalJs(`(async () => {
    const md = await import('/js/markdown.js');
    ${PRELUDE}
    const d = render(md, ${q(sample)});
    const links = Array.from(d.querySelectorAll('a.md-link')).map((a) => ({
      text: a.textContent, href: a.getAttribute('href'),
      target: a.getAttribute('target'), rel: a.getAttribute('rel'),
    }));
    return {
      h3: !!d.querySelector('h3.md-h'),
      strong: !!d.querySelector('strong'),
      em: !!d.querySelector('em'),
      del: !!d.querySelector('del'),
      inline: d.querySelector('code.md-code-inline') ? d.querySelector('code.md-code-inline').textContent : null,
      ulCount: d.querySelectorAll('ul.md-list').length,
      ol: !!d.querySelector('ol.md-list'),
      quote: !!d.querySelector('blockquote.md-quote'),
      codeBar: !!(d.querySelector('.md-code__bar .md-code__copy') && d.querySelector('.md-code__bar .md-code__lang')),
      codeText: d.querySelector('.md-code__pre code') ? d.querySelector('.md-code__pre code').textContent : null,
      table: !!d.querySelector('.md-table-wrap > table.md-table'),
      cells: Array.from(d.querySelectorAll('.md-table th, .md-table td')).map((x) => x.textContent),
      links,
      mention: d.querySelector('.group-mention') ? d.querySelector('.group-mention').textContent : null,
      mdBlock: d.dataset.mdBlock || null,
    };
  })()`);
  add(assertions, 'V-1-1-syntax',
    syntax.h3 && syntax.strong && syntax.em && syntax.del && syntax.inline === 'code'
    && syntax.ulCount >= 2 && syntax.ol && syntax.quote && syntax.codeBar
    && syntax.codeText === 'const x = 1;' && syntax.table
    && q(syntax.cells) === q(['A', 'B', '1', '2'])
    && syntax.mention === '@zcode-main' && syntax.mdBlock === '1'
    && syntax.links.length === 2
    && syntax.links[0].text === '显式' && syntax.links[0].href === 'https://example.com/b'
    && syntax.links[0].target === '_blank'
    && String(syntax.links[0].rel).includes('noopener')
    && String(syntax.links[0].rel).includes('noreferrer')
    && syntax.links[1].href === 'https://example.com/a',
    `h3/strong/em/del=${syntax.h3}/${syntax.strong}/${syntax.em}/${syntax.del} inline=${syntax.inline} `
    + `ul=${syntax.ulCount} ol=${syntax.ol} quote=${syntax.quote} code=${syntax.codeBar}/${syntax.codeText} `
    + `table=${syntax.table} cells=${q(syntax.cells)} links=${q(syntax.links)} mention=${syntax.mention} mdBlock=${syntax.mdBlock}`);

  // ── V-1-1 表格严格性 ─────────────────────────────────────────────
  const tableCases = [
    'a | b\n1 | 2',
    '| a | b |\n| --- |\n| 1 | 2 |',
    '| a | b |\n| --- | --- |\n| 1 | 2 | 3 |',
    '| a | `b|c` |\n| --- | --- |\n| 1 | 2 |',
  ];
  const tables = await evalJs(`(async () => {
    const md = await import('/js/markdown.js');
    ${PRELUDE}
    return ${q(tableCases)}.map((text) => {
      const d = render(md, text);
      return {
        table: !!d.querySelector('table.md-table'),
        ths: Array.from(d.querySelectorAll('table.md-table th')).map((x) => x.textContent),
        tds: Array.from(d.querySelectorAll('table.md-table tbody tr')).map(
          (tr) => Array.from(tr.querySelectorAll('td')).map((x) => x.textContent)),
      };
    });
  })()`);
  add(assertions, 'V-1-1-table-strict',
    tables[0].table === false && tables[1].table === false
    && tables[2].table === true && tables[2].tds.length === 1
    && tables[2].tds[0].length === 2 && tables[2].tds[0][1] === '2 | 3'
    && tables[3].table === true && tables[3].ths.length === 2 && tables[3].ths[1] === 'b|c',
    `cases=${q(tables)}（无分隔/列数不符不识别；超列合并；代码内管道不切格）`);

  // ── V-1-1 表格行循环：不吞块起始行 + 缺列补空 ─────────────────────
  const tableFlow = [
    '| a | b |\n| --- | --- |\n| 1 | 2 |\n### 标题 | x',
    '| a | b |\n| --- | --- |\n| 1 | 2 |\n- 列表 | x',
    '| a | b |\n| --- | --- |\n| 1 | 2 |\n普通段落无管道',
    '| a | b |\n| --- | --- |\n| 1 |',
  ];
  const flows = await evalJs(`(async () => {
    const md = await import('/js/markdown.js');
    ${PRELUDE}
    return ${q(tableFlow)}.map((text) => {
      const d = render(md, text);
      return {
        table: !!d.querySelector('table.md-table'),
        h3: !!d.querySelector('h3.md-h'),
        li: !!d.querySelector('li'),
        p: !!d.querySelector('p.md-p'),
        tds: Array.from(d.querySelectorAll('table.md-table tbody tr')).map(
          (tr) => Array.from(tr.querySelectorAll('td')).map((x) => x.textContent)),
      };
    });
  })()`);
  add(assertions, 'V-1-1-table-flow',
    flows[0].table && flows[0].h3 && flows[0].tds[0].length === 2
    && flows[1].table && flows[1].li && flows[1].tds[0].length === 2
    && flows[2].table && flows[2].p
    && flows[3].table && flows[3].tds.length === 1
    && flows[3].tds[0].length === 2 && flows[3].tds[0][1] === '',
    `flows=${q(flows)}（表后 h3/li/段落不被吞；缺列 | 1 | 补空到 2 列）`);

  // ── V-1-1 优先级：代码 > 链接 > mention ──────────────────────────
  const priority = '`@all` https://x.test/@all [@all](https://x.test/@all) @all';
  const prio = await evalJs(`(async () => {
    const md = await import('/js/markdown.js');
    ${PRELUDE}
    const d = render(md, ${q(priority)});
    return {
      codeText: d.querySelector('code.md-code-inline') ? d.querySelector('code.md-code-inline').textContent : null,
      codeMentions: d.querySelectorAll('code .group-mention').length,
      linkMentions: d.querySelectorAll('a .group-mention').length,
      links: Array.from(d.querySelectorAll('a.md-link')).map((a) => a.textContent),
      plainMentions: Array.from(d.querySelectorAll('.group-mention')).map((x) => x.textContent),
    };
  })()`);
  add(assertions, 'V-1-1-priority',
    prio.codeText === '@all' && prio.codeMentions === 0 && prio.linkMentions === 0
    && prio.links.length === 2 && prio.plainMentions.length === 1 && prio.plainMentions[0] === '@all',
    `code=${q(prio.codeText)} codeMentions=${prio.codeMentions} linkMentions=${prio.linkMentions} `
    + `links=${q(prio.links)} plainMentions=${q(prio.plainMentions)}`);

  // ── V-1-1 裸链边界：全角标点/中文阻断 + 平衡括号 ─────────────────
  const urlCases = [
    'https://example.com/a。',
    'https://example.com/a）',
    'https://example.com/a)',
    'https://example.com/a_(b)',
    'https://example.com/a_(b))',
  ];
  const urls = await evalJs(`(async () => {
    const md = await import('/js/markdown.js');
    ${PRELUDE}
    return ${q(urlCases)}.map((text) => {
      const d = render(md, text);
      const a = d.querySelector('a.md-link');
      return { href: a ? a.getAttribute('href') : null, text: d.textContent };
    });
  })()`);
  add(assertions, 'V-1-1-url-boundary',
    urls[0].href === 'https://example.com/a' && urls[0].text.includes('。')
    && urls[1].href === 'https://example.com/a' && urls[1].text.includes('）')
    && urls[2].href === 'https://example.com/a'
    && urls[3].href === 'https://example.com/a_(b)'
    && urls[4].href === 'https://example.com/a_(b)',
    `urls=${q(urls)}（全角标点/中文不进 href；未配对尾 ) 剥离，平衡 (b) 保留）`);

  // ── V-1-1 / V-1-3 硬换行与 mdBlock ───────────────────────────────
  const hard = await evalJs(`(async () => {
    const md = await import('/js/markdown.js');
    ${PRELUDE}
    const a = render(md, 'line1\\nline2');
    const b = render(md, '**粗体**');
    const c = render(md, '### 标题');
    const e = render(md, 'a\\n\\nb');
    const f = render(md, 'a\\r\\nb');
    const g = render(md, '3) 第三\\n4) 第四');
    const ol = g.querySelector('ol.md-list');
    return {
      hardP: a.querySelectorAll('p.md-p').length, hardBr: a.querySelectorAll('br').length,
      hardBlock: a.dataset.mdBlock || null,
      inlineP: b.querySelectorAll('p.md-p').length, inlineStrong: !!b.querySelector('strong'),
      inlineBlock: b.dataset.mdBlock || null,
      headingBlock: c.dataset.mdBlock || null,
      twoP: e.querySelectorAll('p.md-p').length, twoBlock: e.dataset.mdBlock || null,
      crlfP: f.querySelectorAll('p.md-p').length, crlfBr: f.querySelectorAll('br').length,
      crlfText: f.textContent,
      orderedStart: ol ? ol.getAttribute('start') : null,
    };
  })()`);
  add(assertions, 'V-1-1-hardbreak-mdblock',
    hard.hardP === 1 && hard.hardBr === 1 && hard.hardBlock === null
    && hard.inlineP === 1 && hard.inlineStrong && hard.inlineBlock === null
    && hard.headingBlock === '1' && hard.twoP === 2 && hard.twoBlock === '1'
    && hard.crlfP === 1 && hard.crlfBr === 1 && hard.crlfText === 'ab'
    && hard.orderedStart === '3',
    `hard=${hard.hardP}/${hard.hardBr}/${hard.hardBlock} inline=${hard.inlineP}/${hard.inlineStrong}/${hard.inlineBlock} `
    + `headingBlock=${hard.headingBlock} two=${hard.twoP}/${hard.twoBlock} `
    + `crlf=${hard.crlfP}/${hard.crlfBr}/${q(hard.crlfText)} orderedStart=${hard.orderedStart}`);

  // ── V-1-5 病态输入 <200ms ────────────────────────────────────────
  const pathological = [
    '**'.repeat(500) + 'abc' + '`'.repeat(500),
    'x'.repeat(100000),
    Array.from({ length: 1000 }, (_, i) => `第${i}行`).join('\n'),
  ];
  const times = await evalJs(`(async () => {
    const md = await import('/js/markdown.js');
    ${PRELUDE}
    const out = [];
    for (const text of ${q(pathological)}) {
      const d = document.createElement('div');
      const t0 = performance.now();
      md.renderMarkdown(d, text, { renderMention: mention });
      out.push(Math.round((performance.now() - t0) * 100) / 100);
    }
    return out;
  })()`);
  add(assertions, 'V-1-5-pathological',
    times.every((t) => typeof t === 'number' && t < 200),
    `times(ms)=${q(times)}（500 标记 + 100KB 单行 + 1000 行，均须 <200ms）`);

  // ── V-1-1/V-1-3 真实 SSE 集成：语法 + 剪贴板 + hover ─────────────
  const integrationBody = [
    '### 集成标题',
    '| 列1 | 列2 |',
    '| --- | --- |',
    '| a | b |',
    '```js',
    'const y = 2;',
    '```',
    '> 引用一行',
    '@zcode-coord',
  ].join('\n');
  const intId = 'b36md01';
  groupMsg(server, intId, integrationBody, 'zcode-main');
  await waitFor(async () => evalJs(`!!document.querySelector('.group-msg[data-msg-id="${intId}"]')`),
    8000, 'Markdown 集成消息');
  const integrated = await evalJs(`(() => {
    const row = document.querySelector('.group-msg[data-msg-id="${intId}"]');
    const body = row.querySelector('.group-msg__body');
    return {
      h3: !!row.querySelector('h3.md-h'),
      table: !!row.querySelector('table.md-table'),
      code: row.querySelector('.md-code__pre code') ? row.querySelector('.md-code__pre code').textContent : null,
      lang: row.querySelector('.md-code__lang') ? row.querySelector('.md-code__lang').textContent : null,
      quote: !!row.querySelector('blockquote.md-quote'),
      mention: row.querySelector('.group-mention') ? row.querySelector('.group-mention').textContent : null,
      mdBlock: body.dataset.mdBlock || null,
      mdBody: body.classList.contains('md-body'),
    };
  })()`);
  add(assertions, 'V-1-1-integration',
    integrated.h3 && integrated.table && integrated.code === 'const y = 2;'
    && integrated.lang === 'js' && integrated.quote && integrated.mention === '@zcode-coord'
    && integrated.mdBlock === '1' && integrated.mdBody,
    `h3=${integrated.h3} table=${integrated.table} code=${q(integrated.code)} lang=${q(integrated.lang)} `
    + `quote=${integrated.quote} mention=${integrated.mention} mdBlock=${integrated.mdBlock}`);

  const blockGap = await evalJs(`(() => {
    const row = document.querySelector('.group-msg[data-msg-id="${intId}"]');
    const table = row.querySelector('.md-table-wrap');
    const code = row.querySelector('.md-code');
    if (!table || !code) return null;
    return Math.round((code.getBoundingClientRect().top - table.getBoundingClientRect().bottom) * 100) / 100;
  })()`);
  add(assertions, 'V-1-4-block-spacing',
    blockGap !== null && blockGap >= 4,
    `表格底边 → 代码块顶边间距=${blockGap}px（契约：>=4px，8px 目标）`);

  await evalJs(`(() => {
    window.__clip = null;
    const mock = { writeText: async (t) => { window.__clip = t; } };
    try { Object.defineProperty(navigator, 'clipboard', { configurable: true, value: mock }); }
    catch { if (navigator.clipboard) navigator.clipboard.writeText = mock.writeText; }
    return true;
  })()`);
  await click(`document.querySelector('.group-msg[data-msg-id="${intId}"] .md-code__copy')`);
  const codeClip = await waitFor(async () => evalJs(`window.__clip`), 4000, '代码块复制');
  add(assertions, 'V-1-3-copy-code',
    codeClip === 'const y = 2;',
    `代码块复制=${q(codeClip)}（必须仅代码原文，不含语言标签/按钮文字）`);

  const clickedMsgCopy = await evalJs(`(() => {
    const row = document.querySelector('.group-msg[data-msg-id="${intId}"]');
    const btn = Array.from(row.querySelectorAll('.group-msg__action'))
      .find((b) => b.textContent.trim() === '复制');
    if (!btn) return false;
    btn.click();
    return true;
  })()`);
  const msgClip = await waitFor(async () => evalJs(`window.__clip`), 4000, '消息级复制');
  add(assertions, 'V-1-3-copy-message',
    clickedMsgCopy && msgClip === integrationBody,
    `消息级复制=${q(msgClip)}（必须保留原始 Markdown 原文）`);

  const geo = await evalJs(`(() => {
    const row = document.querySelector('.group-msg[data-msg-id="${intId}"]');
    const action = row.querySelector('.group-msg__action');
    if (action) action.focus();
    const a = row.querySelector('.group-msg__actions').getBoundingClientRect();
    const c = row.querySelector('.md-code__copy').getBoundingClientRect();
    const l = row.querySelector('.md-code__lang').getBoundingClientRect();
    const ix = Math.max(0, Math.min(a.right, c.right) - Math.max(a.left, c.left));
    const iy = Math.max(0, Math.min(a.bottom, c.bottom) - Math.max(a.top, c.top));
    return {
      aw: a.width, ah: a.height, cw: c.width, ch: c.height,
      overlap: Math.round(ix * iy), copyLeftOfLang: c.left < l.left,
    };
  })()`);
  add(assertions, 'V-1-3-hover-no-overlap',
    geo.aw > 0 && geo.ah > 0 && geo.cw > 0 && geo.ch > 0
    && geo.overlap === 0 && geo.copyLeftOfLang,
    `actions=${geo.aw}x${geo.ah} copy=${geo.cw}x${geo.ch} overlap=${geo.overlap} copyLeftOfLang=${geo.copyLeftOfLang}`);

  // ── V-1-3 长文折叠 + 折叠内代码复制 ───────────────────────────────
  const longBody = `${'x\n'.repeat(13)}${'```js\nlongcode\n```'}`;
  const longId = 'b36md02';
  groupMsg(server, longId, longBody, 'zcode-task');
  await waitFor(async () => evalJs(`!!document.querySelector('.group-msg[data-msg-id="${longId}"]')`),
    8000, '长文折叠消息');
  const collapsed = await evalJs(`(() => {
    const row = document.querySelector('.group-msg[data-msg-id="${longId}"]');
    return row.querySelector('.group-msg__body').classList.contains('is-collapsed');
  })()`);
  await click(`document.querySelector('.group-msg[data-msg-id="${longId}"] .group-msg__expand')`);
  const expanded = await evalJs(`(() => {
    const row = document.querySelector('.group-msg[data-msg-id="${longId}"]');
    return !row.querySelector('.group-msg__body').classList.contains('is-collapsed');
  })()`);
  await evalJs(`window.__clip = null`);
  await click(`document.querySelector('.group-msg[data-msg-id="${longId}"] .md-code__copy')`);
  const longClip = await waitFor(async () => evalJs(`window.__clip`), 4000, '折叠内代码复制');
  add(assertions, 'V-1-3-collapse',
    collapsed && expanded && longClip === 'longcode',
    `collapsed=${collapsed} expanded=${expanded} codeCopy=${q(longClip)}`);

  // ── V-1-3 短行居中 vs 块级顶对齐 ─────────────────────────────────
  const shortHead = 'b36md03'; const shortBold = 'b36md04'; const shortList = 'b36md05';
  groupMsg(server, shortHead, '### 短标题', 'zcode-coord');
  groupMsg(server, shortBold, '**短粗**', 'human-user');
  groupMsg(server, shortList, '- 一\n- 二', 'zcode-main');
  await waitFor(async () => evalJs(`(() => {
    const ids = ['${shortHead}', '${shortBold}', '${shortList}'];
    return ids.every((id) => !!document.querySelector('.group-msg[data-msg-id="' + id + '"]'));
  })()`), 8000, '短行样本');
  await sleep(400);
  const shortState = await evalJs(`(() => {
    const get = (id) => document.querySelector('.group-msg[data-msg-id="' + id + '"]');
    return {
      head: get('${shortHead}').classList.contains('group-msg--short'),
      bold: get('${shortBold}').classList.contains('group-msg--short'),
      list: get('${shortList}').classList.contains('group-msg--short'),
    };
  })()`);
  add(assertions, 'V-1-3-short-row',
    shortState.head === false && shortState.bold === true && shortState.list === false,
    `单行标题 short=${shortState.head}（须 false） / 单行粗体 short=${shortState.bold}（须 true） / 两行列表 short=${shortState.list}（须 false）`);

  // ── V-1-4 双主题 + 390px 防溢出 ──────────────────────────────────
  const wideId = 'b36md06';
  const wideBody = [
    '| 列A | 列B | 列C | 列D |',
    '| --- | --- | --- | --- |',
    '| 很长的单元格内容很长的单元格内容 | 很长的单元格内容很长的单元格内容 | 很长的单元格内容很长的单元格内容 | 很长的单元格内容很长的单元格内容 |',
    '```js',
    `const wide = '${'w'.repeat(120)}';`,
    '```',
  ].join('\n');
  groupMsg(server, wideId, wideBody, 'zcode-task');
  await waitFor(async () => evalJs(`!!document.querySelector('.group-msg[data-msg-id="${wideId}"]')`),
    8000, '宽表格样本');
  const themes = await evalJs(`(() => {
    const de = document.documentElement;
    de.dataset.theme = 'dark';
    const dark = getComputedStyle(de).getPropertyValue('--bg').trim();
    de.dataset.theme = 'light';
    const light = getComputedStyle(de).getPropertyValue('--bg').trim();
    return { dark, light };
  })()`);
  await setViewport(390, 844, true);
  await sleep(500);
  const mobile = await evalJs(`(() => {
    const row = document.querySelector('.group-msg[data-msg-id="${wideId}"]');
    const wrap = row.querySelector('.md-table-wrap');
    const pre = row.querySelector('.md-code__pre');
    const de = document.documentElement;
    return {
      pageOverflow: de.scrollWidth - de.clientWidth,
      wrapOverflow: wrap ? wrap.scrollWidth - wrap.clientWidth : -1,
      preOverflow: pre ? pre.scrollWidth - pre.clientWidth : -1,
      wrapX: wrap ? getComputedStyle(wrap).overflowX : '',
      preX: pre ? getComputedStyle(pre).overflowX : '',
    };
  })()`);
  await setViewport(1440, 900, false);
  await sleep(400);
  await evalJs(`document.documentElement.dataset.theme = 'light'`);
  add(assertions, 'V-1-4-theme-mobile',
    themes.dark !== themes.light && themes.dark !== '' && themes.light !== ''
    && mobile.pageOverflow <= 0
    && mobile.wrapOverflow > 0 && mobile.preOverflow > 0
    && mobile.wrapX === 'auto' && mobile.preX === 'auto',
    `theme=${q(themes)} mobile=${q(mobile)}（390px 整页零横向溢出；表格/代码容器内部滚动）`);

  // ── V-1-2 动态 XSS ──────────────────────────────────────────────
  const xssId = 'b36md07';
  const xssBody = [
    '<img src=x onerror="window.__xss=1">',
    '<script>window.__xss=2</script>',
    '[点我](javascript:window.__xss=3)',
    '[点我](data:text/html,<script>window.__xss=4</script>)',
    '[点我](file:///etc/passwd)',
    '//evil.com',
    '[点我](JAVASCRIPT:window.__xss=5)',
    '[点我](DATA:text/html,<script>window.__xss=6</script>)',
    '[点我](FILE:///etc/passwd)',
    '[点我](java\tscript:window.__xss=7)',
    '**safe** https://example.com/ok',
  ].join('\n');
  groupMsg(server, xssId, xssBody, 'human-user');
  await waitFor(async () => evalJs(`!!document.querySelector('.group-msg[data-msg-id="${xssId}"]')`),
    8000, 'XSS 样本');
  const xss = await evalJs(`(() => {
    const row = document.querySelector('.group-msg[data-msg-id="${xssId}"]');
    const body = row.querySelector('.group-msg__body');
    body.click();
    const links = Array.from(body.querySelectorAll('a')).map((a) => a.getAttribute('href') || '');
    return {
      xss: typeof window.__xss === 'undefined' ? null : window.__xss,
      scripts: body.querySelectorAll('script').length,
      iframes: body.querySelectorAll('iframe').length,
      imgs: body.querySelectorAll('img').length,
      bad: links.filter((h) => /^(javascript|data|file):/i.test(h) || h.startsWith('//')),
      safe: links.filter((h) => /^https?:\\/\\//i.test(h)),
      text: body.textContent,
    };
  })()`);
  add(assertions, 'V-1-2-xss-dynamic',
    xss.xss === null && xss.scripts === 0 && xss.iframes === 0 && xss.imgs === 0
    && xss.bad.length === 0 && xss.safe.length === 1
    && xss.text.includes('<img src=x onerror=') && xss.text.includes('[点我](javascript:'),
    `xss=${q(xss.xss)} scripts=${xss.scripts} iframes=${xss.iframes} imgs=${xss.imgs} `
    + `bad=${q(xss.bad)} safe=${q(xss.safe)}`);

  await runMutationSelfCheck(assertions);
}

/** 自包含变异红锚：临时拷贝 webui 放行 javascript:，同一 XSS 判据必翻红。 */
async function runMutationSelfCheck(assertions) {
  const tree = resolveTree();
  if (!tree) {
    add(assertions, 'V-1-2-mutation-red', false, '变异自检：无法定位被测树');
    return;
  }
  const webui = layoutOf(tree).webui;
  const browserPath = findBrowser();
  if (!browserPath) {
    add(assertions, 'V-1-2-mutation-red', false, '变异自检：浏览器不可用');
    return;
  }
  const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'b36-md-mut-'));
  const dst = path.join(tempRoot, 'webui');
  let srv = null;
  let handle = null;
  try {
    fs.cpSync(webui, dst, { recursive: true });
    const mdPath = path.join(dst, 'js', 'markdown.js');
    const src = fs.readFileSync(mdPath, 'utf8');
    const needle = 'return SAFE_URL_RE.test(u) && u.length > 8 ? u : null;';
    if (!src.includes(needle)) {
      add(assertions, 'V-1-2-mutation-red', false, '变异自检：未找到 safeUrl 判据，红锚不可证');
      return;
    }
    fs.writeFileSync(mdPath, src.replace(needle, 'return u || null;'), 'utf8');
    srv = await startServer(dst);
    handle = await launchBrowser(browserPath,
      `http://127.0.0.1:${srv.port}/index.html#/space/demo`);
    const mctx = makeCtx(handle.cdp);
    await waitFor(async () => mctx.evalJs(`!!document.querySelector('.group-msg')`),
      8000, '变异页首屏');
    // 变异页是全新浏览器会话：确定性等 SSE connected（data-sse-state），避免广播落在 open 之前。
    await waitFor(async () => mctx.evalJs(
      `!!document.querySelector('.group-panel[data-sse-state="connected"]')`),
      6000, '变异页 SSE connected');
    await sleep(600);
    const mid = 'b36mut01';
    srv.broadcast('group_message', {
      ns: 'demo',
      msg: { msg_id: mid, ns: 'demo', room: 'default', from: 'zcode-main',
             body: '[点我](javascript:window.__xss=3)', ts: new Date().toISOString() },
    });
    await waitFor(async () => mctx.evalJs(`!!document.querySelector('.group-msg[data-msg-id="${mid}"]')`),
      6000, '变异页消息行');
    let dangerous = null;
    try {
      dangerous = await waitFor(async () => mctx.evalJs(`(() => {
        const row = document.querySelector('.group-msg[data-msg-id="${mid}"]');
        if (!row) return null;
        const a = row.querySelector('a[href^="javascript:"]');
        return a ? a.getAttribute('href') : null;
      })()`), 4000, '变异页危险链接');
    } catch {
      const diag = await mctx.evalJs(`(() => {
        const row = document.querySelector('.group-msg[data-msg-id="${mid}"]');
        return row ? {
          text: row.textContent,
          anchors: Array.from(row.querySelectorAll('a')).map((a) => a.getAttribute('href')),
        } : null;
      })()`);
      add(assertions, 'V-1-2-mutation-red', false,
        `变异树未生成危险链接；diag=${q(diag)}（需检查 safeUrl 变异是否生效）`);
      return;
    }
    let exploited = null;
    let diag = null;
    if (dangerous) {
      await mctx.evalJs(`(() => {
        const row = document.querySelector('.group-msg[data-msg-id="${mid}"]');
        const a = row && row.querySelector('a[href^="javascript:"]');
        if (!a) return false;
        // 产品对外链固定 target=_blank；变异自检去掉 target/rel，证明 href 本身可执行。
        a.removeAttribute('target');
        a.removeAttribute('rel');
        a.scrollIntoView({ block: 'center' });
        return true;
      })()`);
      await sleep(300);
      const pos = await mctx.evalJs(`(() => {
        const row = document.querySelector('.group-msg[data-msg-id="${mid}"]');
        const a = row && row.querySelector('a[href^="javascript:"]');
        if (!a) return null;
        const r = a.getBoundingClientRect();
        const hit = document.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2);
        return {
          x: r.left + r.width / 2, y: r.top + r.height / 2,
          hit: hit ? hit.tagName + '.' + String(hit.className || '') : null,
        };
      })()`);
      if (pos && pos.x > 0 && pos.y > 0) {
        await handle.cdp.send('Input.dispatchMouseEvent', {
          type: 'mousePressed', x: pos.x, y: pos.y, button: 'left', clickCount: 1,
        });
        await handle.cdp.send('Input.dispatchMouseEvent', {
          type: 'mouseReleased', x: pos.x, y: pos.y, button: 'left', clickCount: 1,
        });
        await sleep(250);
        exploited = await mctx.evalJs(
          `typeof window.__xss === 'undefined' ? null : window.__xss`);
      }
      // 同页 DOM click 兜底 + 诊断（headless 对 javascript: 的策略差异时仍能取证）。
      diag = await mctx.evalJs(`(() => {
        const a = document.querySelector('.group-msg[data-msg-id="${mid}"] a[href^="javascript:"]');
        if (!a) return { found: false };
        const before = typeof window.__xss === 'undefined' ? null : window.__xss;
        a.click();
        const after = typeof window.__xss === 'undefined' ? null : window.__xss;
        return { found: true, before, after, pos: ${JSON.stringify(pos)} };
      })()`);
      if (exploited !== 3 && diag && diag.after === 3) exploited = 3;
    }
    add(assertions, 'V-1-2-mutation-red', Boolean(dangerous) && exploited === 3,
      `变异树放行 javascript: 后 href=${q(dangerous)} 实点击 xss=${q(exploited)} diag=${q(diag)}（须 href 非空且 xss===3）`);
  } catch (err) {
    add(assertions, 'V-1-2-mutation-red', false, `变异自检执行失败：${err.message || err}`);
  } finally {
    await stopBrowser(handle);
    if (srv) { try { srv.close(); } catch { /* ignore */ } }
    removeDir(tempRoot);
  }
}

module.exports = { runMarkdown };

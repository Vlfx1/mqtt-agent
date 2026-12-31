#!/usr/bin/env node
/**
 * b28 断言模块：头像垂直对称 / 长消息不沉底 / 批34 4h 横向 0.00px 与 ID 上沿光学对齐。
 * 串行执行，共享同一页面态；本模块不含浏览器生命周期。
 */
'use strict';

const { add, sleep } = require('./b28_cdp_harness.cjs');

async function runAvatar(ctx, assertions) {
  const { evalJs, setViewport } = ctx;

  // ── 批33 T2（V-2-2）：头像垂直对称 / 长消息不沉底 ──────────────────────
  // 判据（spec §三 V-2-2）：
  //   短行（.group-msg--short，含 .group-msg--self）：上下留白差 ≤2px；
  //   长行：头像顶距 ≤6px 且 < 行高/2（顶对齐、不沉底）。
  // 双视口：1440×900（32px 头像）与 390×844（媒体查询降到 28px 头像）。
  // 种子由 groupMessages() 提供：13 的倍数=1 字单行；11 的倍数=3 行未折叠长文。
  const avatarMetrics = () => evalJs(`(() => {
    const rows = Array.from(document.querySelectorAll('.group-msg'));
    const pick = (sel) => rows.filter((r) => r.matches(sel));
    const measure = (r) => {
      const av = r.querySelector('.group-avatar');
      if (!av) return null;
      const rr = r.getBoundingClientRect();
      const ar = av.getBoundingClientRect();
      const from = r.querySelector('.group-msg__from');
      return {
        id: r.dataset.msgId,
        self: r.classList.contains('group-msg--self'),
        short: r.classList.contains('group-msg--short'),
        left: ar.left,
        top: ar.top - rr.top,
        fromTop: from ? from.getBoundingClientRect().top - rr.top : null,
        topDelta: from ? ar.top - from.getBoundingClientRect().top : null,
        bottom: rr.bottom - ar.bottom,
        rowH: rr.height,
        avatarH: ar.height,
      };
    };
    const selfIdx = rows.findIndex((r) => r.classList.contains('group-msg--self') && r.querySelector('.group-avatar'));
    let pair = null;
    if (selfIdx >= 0) {
      let normalIdx = -1;
      for (let d = 1; d < rows.length; d += 1) {
        const cands = [selfIdx - d, selfIdx + d];
        for (const i of cands) {
          if (i >= 0 && i < rows.length && !rows[i].classList.contains('group-msg--self')
              && rows[i].querySelector('.group-avatar')) { normalIdx = i; break; }
        }
        if (normalIdx >= 0) break;
      }
      if (normalIdx >= 0) {
        const a = measure(rows[selfIdx]);
        const b = measure(rows[normalIdx]);
        if (a && b) pair = { selfId: a.id, normalId: b.id, delta: Math.abs(a.left - b.left) };
      }
    }
    return {
      shortRows: pick('.group-msg--short').map(measure).filter(Boolean),
      longRows: pick('.group-msg:not(.group-msg--short)').map(measure).filter(Boolean),
      pair,
      total: rows.length,
    };
  })()`);

  const symmetryFailures = [];
  const sinkFailures = [];
  for (const [tag, w, h, mobile] of [['1440', 1440, 900, false], ['390', 390, 844, true]]) {
    await setViewport(w, h, mobile);
    await sleep(600);   // 等 ResizeObserver 重量 + 布局稳定
    const m = await avatarMetrics();
    // ① 短行对称：仅看带本人高亮框的短行（人裁实拍形态）；同时校验非 self 短行
    const shorts = m.shortRows;
    const selfShorts = shorts.filter((r) => r.self);
    const bad = shorts.filter((r) => Math.abs(r.top - r.bottom) > 2);
    if (bad.length) {
      symmetryFailures.push(`${tag}px: ${bad.length}/${shorts.length} 短行超差 ${JSON.stringify(bad.slice(0, 3))}`);
    }
    add(assertions, `SELF-AVATAR-symmetry-${tag}`,
      shorts.length >= 2 && selfShorts.length >= 1 && bad.length === 0,
      `短行 ${shorts.length} 条（self ${selfShorts.length} 条），超差 ${bad.length} 条；`
      + `样本=${JSON.stringify(shorts.slice(0, 2).map((r) => ({ top: +r.top.toFixed(2), bottom: +r.bottom.toFixed(2) })))}`);
    // ② 长行不沉底：顶距 ≤6px 且 < rowH/2
    const sink = m.longRows.filter((r) => !(r.top <= 6 && r.top < r.rowH / 2));
    if (sink.length) {
      sinkFailures.push(`${tag}px: ${sink.length} 长行沉底 ${JSON.stringify(sink.slice(0, 2))}`);
    }
    add(assertions, `SELF-AVATAR-long-no-sink-${tag}`,
      m.longRows.length >= 1 && sink.length === 0,
      `长行 ${m.longRows.length} 条，沉底 ${sink.length} 条；`
      + `样本=${JSON.stringify(m.longRows.slice(0, 2).map((r) => ({ top: +r.top.toFixed(2), rowH: +r.rowH.toFixed(2) })))}`);

    // ── 批34 4h（V-4-8）：横向 0.00px + 纵向光学下移 ──────────────────
    const leftDelta = m.pair ? m.pair.delta : null;
    add(assertions, `V-4-8-left-${tag}`,
      leftDelta !== null && leftDelta <= 0.5,
      `高亮/普通头像 left 差=${leftDelta === null ? 'missing' : leftDelta.toFixed(3)}px`
      + `（pair=${JSON.stringify(m.pair)}，目标 0.00px，容差 0.5px）`);
    const topDeltas = m.longRows.map((r) => r.topDelta).filter((v) => v !== null);
    const badTop = topDeltas.filter((d) => !(d >= 1.5 && d <= 6));
    add(assertions, `V-4-8-top-${tag}`,
      topDeltas.length >= 1 && badTop.length === 0,
      `非短行 avatar.top - ID 文本 rect.top：样本 ${topDeltas.length} 条，`
      + `超差 ${badTop.length} 条；样本=${JSON.stringify(topDeltas.slice(0, 3).map((d) => +d.toFixed(2)))}`
      + `（期望 1.5~6px，肉眼以放大截图为最终判据）`);
  }
  await setViewport(1440, 900, false);
}

module.exports = { runAvatar };

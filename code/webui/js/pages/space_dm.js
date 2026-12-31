// pages/space_dm.js —— 私聊**纯函数**（v1.0.1：会话墙与旧底栏已彻底删除）
//
// v1.0.1 人裁拍板「统一 IM 单流 + 零席位胶囊墙」后，本模块只保留两个纯函数：
//   · `parseRecipients`  收件人格式预检（供 space_composer.js 复用）
//   · `sendErrorText`    后端错误码 → 可读文案（同上）
// 批35 D-3=B：`buildConversations` 全仓 0 引用，已物理删除。
// 会话列表 UI（`.dm-sessions` 胶囊墙）与旧私信底栏**已删除**。

import { extractError } from '../api.js';
import { errorMessage } from '../ui.js';

/** 收件人格式预检（权威解析在后端 webui_delivery._parse_explicit_target）。 */
const RECIPIENT_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const RECIPIENT_NAME_RE = /^[\u3400-\u9fffA-Za-z0-9][\u3400-\u9fffA-Za-z0-9_-]{0,63}$/;

export function parseRecipients(raw) {
  const s = String(raw || '').trim();
  if (!s) return { error: '请填写收件人（名称或名称@namespace，多目标用逗号分隔）' };
  const out = [];
  const seen = new Set();
  for (const seg of s.split(',')) {
    const t = seg.trim();
    if (!t) return { error: '逗号列表含空段（如 "a,,b"）' };
    const at = t.indexOf('@');
    const id = at < 0 ? t : t.slice(0, at);
    const nsPart = at < 0 ? null : t.slice(at + 1);
    if (!RECIPIENT_ID_RE.test(id) && !RECIPIENT_NAME_RE.test(id)) {
      return { error: `收件人格式不对：${id}（中英文/数字/-_，≤64 字符）` };
    }
    if (nsPart !== null) {
      const bad = !nsPart || /[+#\s]/.test(nsPart)
        || nsPart.startsWith('/') || nsPart.endsWith('/') || nsPart.includes('//')
        || nsPart.split('/').some((seg2) => seg2 === '.' || seg2 === '..');
      if (bad) return { error: `namespace 格式不对：${nsPart}` };
    }
    if (seen.has(t)) continue;
    seen.add(t);
    out.push(t);
  }
  return { targets: out };
}

/** 后端错误码 → 可读文案（与 compose.js 同口径，extractError 兼容新旧信封）。 */
export function sendErrorText(err) {
  const st = err && err.status;
  const info = extractError(err && err.payload);
  const code = info.legacyCode || info.code;
  if (st === 400 && code === 'bad-format') return '收件人格式不对：应为名称或名称@namespace';
  if (code === 'no-card') return '收件人不存在：目标 Space 内没有该席位的 card';
  if (code === 'ambiguous' || code === 'ambiguous_target') return '该 id 在多个 Space 存在，请用 id@namespace 指定';
  if (code === 'ns-unknown') return '未在已知 Space 中找到该 namespace（不存在或尚未同步）';
  if (code === 'broker-disconnected' || code === 'broker_disconnected') return '总线未连接，请稍后重试';
  if (st === 400 && code === 'bad-wake') return '静默开关取值非法';
  if (st === 400 && code === 'bad-track') return '追回票开关取值非法';
  return info.message || errorMessage(err);
}

// v1.0.1（人裁拍板）：旧「私信会话」席位胶囊墙组件与旧私信底栏已**彻底删除**
// —— 会话层并入 `space_stream.js` 统一单流，发信栏并入 `space_composer.js`
// 唯一底栏。本模块现只保留纯函数（收件人预检 / 错误文案）。

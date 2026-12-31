// b28_mock_server.cjs —— b28 探针的 mock HTTP/SSE 服务端（批33 T4 拆分）
//
// 从 b28_webui_ui_probe.cjs 抽出（原文件因新增统一工作台断言逼近 800 行红线）。
// 提供：静态资源服务 + /api/* mock（group/messages 分页、seats、overview、
//       namespaces、events/stream SSE）+ **写端点 body 取证**（posted 数组）。
// 用途：CDP 探针在无真实后端时渲染 Space 页并截获 /api/send、/api/group/send
//       的 request body，断言 wake/track 透传（真行为，非源码串）。
'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
};

function json(res, obj, status = 200) {
  const body = JSON.stringify(obj);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(body);
}

function groupMessages(before) {
  const all = [];
  for (let seq = 1; seq <= 120; seq += 1) {
    const from = seq % 3 === 0 ? 'human-user' : (seq % 3 === 1 ? 'zcode-main' : 'zcode-task');
    // 批33 T2（V-2-2）：种子必须同时含「极短单行」与「多行长文」两类，
    // 供 SELF-AVATAR-symmetry / SELF-AVATAR-long-no-sink 断言取证。
    //   13 的倍数 ⇒ 1 字正文（任何视口下必为单行，含 390px 移动端）；
    //   11 的倍数 ⇒ 3 行正文（必折行，且 <12 行不触发折叠 ⇒ 未折叠的多行样本）。
    let body;
    if (seq % 13 === 0) {
      body = '好';
    } else if (seq % 11 === 0) {
      body = `第 ${seq} 条多行长文样本第一行：\n第二行用于验证头像不沉底；\n第三行收尾。`;
    } else if (seq % 7 === 0) {
      body = `@zcode-task 第 ${seq} 条：这是一条用于验证 @ 提及胶囊与长文排版的群聊消息。`;
    } else {
      body = `第 ${seq} 条群聊消息 · 用于视觉与滚动锚点验证。`;
    }
    all.push({
      msg_id: String(seq).padStart(32, '0'),
      seq,
      ns: 'demo',
      room: 'default',
      from,
      from_ns: 'demo',
      body,
      ts: new Date(Date.now() - (120 - seq) * 3600 * 1000).toISOString(),
      received_at: new Date(Date.now() - (120 - seq) * 3600 * 1000).toISOString(),
    });
  }
  let start = 70;
  let end = 120;
  if (before !== null && before !== undefined && before !== '') {
    const b = Number(before);
    end = Math.max(0, Math.min(120, b - 1));
    start = Math.max(0, end - 50);
  }
  const page = all.slice(start, end);
  return {
    messages: page,
    has_more: start > 0,
    next_before: page.length ? page[0].seq : null,
  };
}

function startServer(root, opts = {}) {
  const rootResolved = path.resolve(root);
  const sseClients = new Set();
  const posted = [];      // 批33 T4：写端点 request body 取证（wake/track 透传断言）
  // 批34 4c（V-4-3）：可配置失败目标——探针加入目标 id 后 /api/send 回 500。
  const failTargets = new Set();
  // 批39 T3：/api 请求 ground-truth 计数 + 可配置 messages 阻断（错误态腿）。
  const hits = [];
  const state = { failMessages: false };
  const srv = http.createServer((req, res) => {
    let url;
    try {
      url = new URL(req.url || '/', 'http://127.0.0.1');
    } catch {
      res.writeHead(400); res.end('bad url'); return;
    }
    const p = decodeURIComponent(url.pathname);
    if (p.startsWith('/api/')) {
      hits.push({ method: req.method, path: p, at: Date.now(), headers: req.headers });
    }
    if (typeof opts.handle === 'function' && opts.handle(req, res, p, url)) return;
    if (p.startsWith('/api/')) {
      if (state.failMessages && (p === '/api/ns/demo/messages' || p === '/api/ns/demo/group/messages')) {
        json(res, { error: 'mock-unavailable' }, 503);
        return;
      }
      // 批33 T4：写端点 request body 取证（工作台 wake/track 透传断言用）。
      if (req.method === 'POST' && (p === '/api/send' || p === '/api/group/send')) {
        let raw = '';
        req.on('data', (c) => { raw += c; });
        req.on('end', () => {
          let body = {};
          try { body = raw ? JSON.parse(raw) : {}; } catch { body = {}; }
          posted.push({ path: p, body });
          // 批34 4c（V-4-3）：命中失败目标 ⇒ 500，供部分失败 toast 断言。
          if (p === '/api/send' && failTargets.has(String(body.to))) {
            json(res, { ok: false, error: 'mock-send-fail' }, 500);
            return;
          }
          if (p === '/api/group/send') {
            json(res, { ok: true, msg_id: '0'.repeat(31) + '1', ns: 'demo',
                        room: body.room || 'default',
                        mentions: body.mentions || [], mention_all: false });
          } else {
            json(res, { msg_id: '0'.repeat(31) + '2', ns: 'demo' });
          }
        });
        return;
      }
      if (p.endsWith('/group/messages')) {
        json(res, groupMessages(url.searchParams.get('before')));
        return;
      }
      if (p === '/api/overview') {
        json(res, {
          ok: true,
          health: { mqtt: 'connected', last_update: new Date().toISOString() },
          namespaces: 1,
          seats: { online: 1, total: 1 },
          pending: 0,
          unread: 0,
          messages_24h: 0,
          recent_events: [],
        });
        return;
      }
      if (p === '/api/namespaces') {
        json(res, { namespaces: [{ ns: 'demo', seats_online: 3, seats_total: 3 }, { ns: 'public', seats_online: 0, seats_total: 2 }] });
        return;
      }
      if (p === '/api/ns/demo/seats') {
        json(res, {
          seats: [
            { id: 'zcode-main', ns: 'demo', kind: 'ai', worktree: 'wt-main', online: true, liveness: 'fresh' },
            { id: 'zcode-task', ns: 'demo', kind: 'ai', worktree: 'wt-task', online: true, liveness: 'fresh' },
            { id: 'zcode-coord', ns: 'demo', kind: 'ai', worktree: 'wt-coord', online: true, liveness: 'fresh' },
          ],
        });
        return;
      }
      if (p === '/api/ns/demo/messages') {
        // v1.0.1：统一单流需私信侧也有数据，才能断言「群聊+私聊同流混排」。
        // 造 12 条私信（含 1 字单行 / 3 行长文 / 带 reply_to），与群聊时间交错。
        const dm = [];
        for (let i = 1; i <= 12; i += 1) {
          const from = i % 4 === 0 ? 'human-user' : (i % 2 === 0 ? 'zcode-task' : 'zcode-main');
          const to = from === 'human-user' ? 'zcode-main' : 'human-user';
          let body;
          if (i % 6 === 0) body = '好';
          else if (i % 5 === 0) body = `第 ${i} 条私信多行长文第一行：\n第二行验证头像不沉底；\n第三行收尾。`;
          else body = `第 ${i} 条私信 · 用于统一单流混排验证。`;
          dm.push({
            msg_id: 'd'.repeat(30) + String(i).padStart(2, '0'),
            ns: 'demo',
            topic: 'demo/tasks/x/inbox',
            direction: i % 2 === 0 ? 'inbox' : 'send',
            from,
            to,
            body,
            reply_to: i % 4 === 0 ? 'd'.repeat(30) + '01' : null,
            ts: new Date(Date.now() - (12 - i) * 3600 * 1000).toISOString(),
            received_at: new Date(Date.now() - (12 - i) * 3600 * 1000).toISOString(),
            via: 'inbox',
          });
        }
        // 批34 4f（V-4-6）：回执三态种子——sync-result / inbox+ack: / 正常正文。
        // 前两条必须被 isReceipt 滤掉，第三条必须渲染（防过度过滤）。
        const t30 = new Date(Date.now() - 30 * 60 * 1000).toISOString();
        dm.push({
          msg_id: 'e'.repeat(30) + '01', ns: 'demo', topic: 'demo/tasks/x/result',
          direction: 'sync-result', from: 'zcode-main', to: 'human-user',
          body: 'ack:' + 'a'.repeat(32), reply_to: 'd'.repeat(30) + '01',
          ts: t30, received_at: t30, via: 'sync-result',
        });
        dm.push({
          msg_id: 'f'.repeat(30) + '01', ns: 'demo', topic: 'demo/tasks/x/result',
          direction: 'inbox', from: 'zcode-main', to: 'human-user',
          body: 'ack:' + 'b'.repeat(32), reply_to: 'd'.repeat(30) + '02',
          ts: t30, received_at: t30, via: 'inbox',
        });
        dm.push({
          msg_id: '9'.repeat(30) + '01', ns: 'demo', topic: 'demo/tasks/x/inbox',
          direction: 'inbox', from: 'zcode-main', to: 'human-user',
          body: 'V-4-6 正常正文（必须渲染）', reply_to: null,
          ts: t30, received_at: t30, via: 'inbox',
        });
        json(res, { messages: dm, has_more: false, next_before: null });
        return;
      }
      if (p === '/api/events/stream') {
        res.writeHead(200, {
          'Content-Type': 'text/event-stream; charset=utf-8',
          'Cache-Control': 'no-store',
          Connection: 'keep-alive',
        });
        res.write(': ready\n\n');
        sseClients.add(res);
        res.on('close', () => sseClients.delete(res));
        return;
      }
      json(res, {});
      return;
    }
    let fp;
    try {
      fp = path.resolve(path.join(rootResolved, p === '/' ? '/index.html' : p));
    } catch {
      res.writeHead(400); res.end('bad path'); return;
    }
    const lr = rootResolved.toLowerCase();
    const lf = fp.toLowerCase();
    if (lf !== lr && !lf.startsWith(lr + path.sep.toLowerCase())) {
      res.writeHead(403); res.end('forbidden'); return;
    }
    fs.readFile(fp, (err, buf) => {
      if (err) { res.writeHead(404); res.end('404'); return; }
      res.writeHead(200, {
        'Content-Type': MIME[path.extname(fp).toLowerCase()] || 'application/octet-stream',
        'Cache-Control': 'no-store',
      });
      res.end(buf);
    });
  });
  return new Promise((resolve, reject) => {
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => resolve({
      srv,
      port: srv.address().port,
      posted,                     // 批33 T4：写端点 body 取证（wake/track 透传）
      failTargets,                // 批34 4c：可配置 /api/send 失败目标
      hits,                       // 批39 T3：/api 请求 ground truth（path/method/at/headers）
      state,                      // 批39 T3：state.failMessages=true ⇒ messages 两路 503
      // 批34 4f：SSE 注入口——探针用真实 EventSource 路径验证过滤判据。
      broadcast: (event, data) => {
        const frame = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
        for (const c of sseClients) { try { c.write(frame); } catch { /* ignore */ } }
      },
      close: () => {
        for (const c of sseClients) { try { c.destroy(); } catch { /* ignore */ } }
        sseClients.clear();
        try { srv.closeAllConnections(); } catch { /* ignore */ }
        srv.close();
      },
    }));
  });
}
module.exports = { startServer, groupMessages, MIME };

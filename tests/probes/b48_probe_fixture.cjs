// b48_probe_fixture.cjs —— 批51 T1 从 b48 UI 探针抽出的 mock fixture / HTTP 路由 / SSE 注入。
'use strict';

function sendJson(res, status, obj) {
  if (res.writableEnded) return;
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(obj));
}

function readBody(req) {
  return new Promise((resolve) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      try { resolve(raw ? JSON.parse(raw) : {}); } catch { resolve({}); }
    });
  });
}

function truthVersion() {
  try {
    const fs = require('node:fs'), path = require('node:path');
    const m = fs.readFileSync(path.resolve(__dirname, '../../code/common_config.py'), 'utf8').match(/^[ \t]*MQTT_AGENT_VERSION[ \t]*=[ \t]*["']([^"']+)["']/m);
    if (m) return m[1];
  } catch {}
  console.error('[b48] warn: read common_config.py MQTT_AGENT_VERSION failed, fallback 0.0.0'); return '0.0.0';
}
const VER = truthVersion();

function makeFixture() {
  const seat = (id, over = {}) => {
    const s = {
      id, kind: 'ai', status: 'offline', liveness: 'offline', online: false,
      ghost: false, liveness_detail: 'offline', worktree: 'wt-' + id, machine: 'local',
      machine_local: null, heartbeat_age_s: 900, holder: '', mcp_registered: false,
      mcp_broadcast: false,
      card: { namespace: 'demo', name: id, worktree: 'wt-' + id, machine: 'local',
        capabilities: [], version: '3', space_attrs: {} },
      ...over,
    };
    s.name = (s.card && s.card.name) || id;
    s.broadcast = s.mcp_registered ? Boolean(s.mcp_broadcast) : Boolean(s.card && s.card.space_attrs && s.card.space_attrs.broadcast);
    return s;
  };
  let nextAgSeq = 1;
  const nextAgId = () => { const id = `ag_${(0xc0000000 + nextAgSeq++).toString(16).padStart(8, '0')}`; return id; };
  const archived = (id, at) => seat(id, {
    archived_at: at, status: 'offline', liveness: 'offline', online: false,
    heartbeat_age_s: 9999, holder: '', worktree: '',
    card: { namespace: 'demo', name: id, worktree: '', machine: 'cloud',
      capabilities: [], version: '3', space_attrs: {} },
  });
  const st = {
    calls: [],
    spaceSeats: [
      seat('online-seat', {
        status: 'online', liveness: 'fresh', online: true, heartbeat_age_s: 5,
        holder: '1-a', worktree: 'wt-on', mcp_registered: true, mcp_broadcast: true,
        card: { namespace: 'demo', name: '在线席', worktree: 'wt-on', machine: 'local',
          capabilities: ['review'], version: '3', space_attrs: {}, description: '在线席位样本' },
      }),
      seat('offline-seat', {
        mcp_registered: true, mcp_broadcast: false, worktree: 'wt-off',
        card: { namespace: 'demo', name: '离线席', worktree: 'wt-off', machine: 'local',
          capabilities: [], version: '3', space_attrs: { broadcast: true },
          description: '离线席位样本' },
      }),
      seat('legacy-seat', {
        worktree: 'wt-legacy',
        card: { namespace: 'demo', name: '旧广播席', worktree: 'wt-legacy', machine: 'local',
          capabilities: [], version: '3', space_attrs: { broadcast: true },
          description: '仅名片广播（无 mcp 行）' },
      }),
      seat('xss-seat', {
        worktree: 'wt-x',
        card: { namespace: 'demo', name: '<img src=x onerror=window.__xss=1>',
          worktree: 'wt-x', machine: 'local', capabilities: ['x'], version: '3',
          space_attrs: {}, description: '<b>literal</b>' },
      }),
      seat('webui-gateway', {
        kind: 'gateway', status: 'online', liveness: 'fresh', online: true,
        heartbeat_age_s: 5, holder: '1-b', worktree: '',
        card: { namespace: 'demo', name: '网关', worktree: '', machine: 'local',
          capabilities: [], version: '3', space_attrs: {} },
      }),
    ],
    archivedSeats: [
      archived('old-seat', '2026-12-01T00:00:00+08:00'),
      archived('human-user', '2026-11-20T00:00:00+08:00'),
    ],
    delay401: false,
    delaySeatsMs: 0,
    seatsInFlight: 0,
    sseClients: new Set(),
  };
  const namespaces = [
    { ns: 'demo', seats_online: 2, seats_total: 4, unread: 0, is_public: false },
    { ns: 'public', seats_online: 1, seats_total: 1, unread: 0, is_public: true },
  ];
  for (let i = 1; i <= 22; i += 1) {
    namespaces.push({ ns: `space-${String(i).padStart(2, '0')}`, seats_online: 0,
      seats_total: 0, unread: 0, is_public: false });
  }
  const health = () => ({
    ok: true, mqtt: 'connected', broker: 'mock:1883',
    version: VER, last_update: new Date().toISOString(),
    auth: { enabled: true, source: 'panel', has_token: true },
  });
  const mcp = () => ({
    ok: true, auth: { enabled: true, source: 'panel' }, tokens_corrupt: false,
    pending: { cap: 16, ttl_s: 900, items: [] },
    tokens: [{ machine: 'win-dev', token_id: 'bebc326c', created_at: '2026-12-12T18:40:00+08:00' }],
  });
  const record = (req, p, url, body) => {
    st.calls.push({ method: req.method, path: p, query: url.search || '',
      body: body || null, headers: req.headers });
  };
  const findSeat = (id) => st.spaceSeats.find((s) => s.id === id)
    || st.archivedSeats.find((s) => s.id === id);
  const now = Date.now();
  const mkMsg = (i, g) => {
    const from = g ? (i % 3 === 0 ? 'online-seat' : 'zcode-main')
      : (i % 4 === 0 ? 'online-seat' : 'offline-seat');
    const ts = new Date(now - (90 - i) * 60000).toISOString();
    const base = { msg_id: (g ? '2' : '1').repeat(30) + String(i).padStart(2, '0'),
      ns: 'demo', from, body: `滚动样本 #${i} seat=${from}`, ts, received_at: ts,
      mentions: [], mention_all: false };
    return g ? { ...base, seq: i, room: 'default', from_ns: 'demo' }
      : { ...base, to: 'zcode-exp', via: 'inbox', direction: 'inbox' };
  };
  const dms = Array.from({ length: 24 }, (_, k) => mkMsg(k + 1, false));
  const grps = Array.from({ length: 24 }, (_, k) => mkMsg(k + 1, true));
  const handle = (req, res, p, url) => {
    if (!p.startsWith('/api/')) return false;
    if (p === '/api/events/stream') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-store', Connection: 'keep-alive',
      });
      res.write(': ready\n\n');
      st.sseClients.add(res);
      res.on('close', () => st.sseClients.delete(res));
      return true;
    }
    if (p === '/api/health' && req.method === 'GET') {
      if (st.delay401) return sendJson(res, 401, { error: 'unauthorized' }), true;
      sendJson(res, 200, health());
      return true;
    }
    if (p === '/api/namespaces' && req.method === 'GET') {
      record(req, p, url);
      sendJson(res, 200, { namespaces, hidden: [] });
      return true;
    }
    if (p === '/api/overview' && req.method === 'GET') {
      sendJson(res, 200, { ok: true, health: { mqtt: 'connected', last_update: new Date().toISOString() },
        namespaces: namespaces.length, seats: { online: 3, total: 5 }, pending: 0, unread: 0,
        messages_24h: 0, events: [] });
      return true;
    }
    if (p === '/api/admin/mcp/overview' && req.method === 'GET') {
      record(req, p, url);
      sendJson(res, 200, mcp());
      return true;
    }
    if (p === '/api/admin/seats' && req.method === 'GET') {
      record(req, p, url);
      sendJson(res, 200, { ok: true, spaces: ['demo', 'public'], seats: [] });
      return true;
    }
    if (p === '/api/admin/update/status' && req.method === 'GET') {
      sendJson(res, 200, { state: 'idle', busy: false, updated_at: new Date().toISOString(),
        versions: { current: VER, latest: VER, up_to_date: true },
        rollback_candidates: [], events: [] });
      return true;
    }
    if (p === '/api/admin/update/retention' && req.method === 'GET') {
      sendJson(res, 200, { keep_n: 3 });
      return true;
    }
    if (p === '/api/ns/demo/seats' && req.method === 'GET') {
      record(req, p, url);
      st.seatsInFlight += 1;
      const reply = () => {
        st.seatsInFlight = Math.max(0, st.seatsInFlight - 1);
        const online = st.spaceSeats.filter((s) => s.online).length;
        sendJson(res, 200, {
          ns: 'demo', seats: st.spaceSeats, seats_online: online,
          seats_total: st.spaceSeats.length, is_public: false,
          archived: st.archivedSeats, archived_total: st.archivedSeats.length,
        });
      };
      if (st.delaySeatsMs > 0) {
        const ms = st.delaySeatsMs; st.delaySeatsMs = 0;
        setTimeout(reply, ms);
        return true;
      }
      reply();
      return true;
    }
    if (p.startsWith('/api/ns/demo/seats/') && req.method === 'GET') {
      const id = decodeURIComponent(p.slice('/api/ns/demo/seats/'.length));
      const s = findSeat(id);
      if (!s || !s.card) return sendJson(res, 404, { error: 'no-card' }), true;
      sendJson(res, 200, {
        card: s.card, status: s.status, mcp_registered: Boolean(s.mcp_registered),
        mcp_broadcast: Boolean(s.mcp_broadcast),
        liveness: { liveness: s.liveness, liveness_detail: s.liveness_detail,
          ghost: s.ghost, machine: s.machine, machine_local: s.machine_local,
          online: s.online, heartbeat_age_s: s.heartbeat_age_s, holder: s.holder },
      });
      return true;
    }
    if (p === '/api/ns/demo/messages' && req.method === 'GET') {
      sendJson(res, 200, { messages: dms, has_more: false, next_before: null });
      return true;
    }
    if (p === '/api/ns/demo/group/messages' && req.method === 'GET') {
      sendJson(res, 200, { messages: grps, has_more: false, next_before: null });
      return true;
    }
    if (req.method === 'POST' && p === '/api/seats') {
      return readBody(req).then((b) => {
        record(req, p, url, b);
        const item = seat(String(b.id || nextAgId()), {
          worktree: '',
          mcp_registered: b.mcp_allow !== undefined ? Boolean(b.mcp_allow) : true,
          mcp_broadcast: Boolean(b.mcp_broadcast !== undefined ? b.mcp_broadcast : b.broadcast),
          card: { namespace: String(b.ns || ''), name: String(b.name || b.id || ''),
            worktree: '', version: '3',
            capabilities: [], description: String(b.description || ''), space_attrs: {} },
        });
        st.spaceSeats.push(item);
        sendJson(res, 201, { ok: true, ns: item.card.namespace, id: item.id, created: true,
          mcp_registered: item.mcp_registered, mcp_broadcast: item.mcp_broadcast, card: item.card });
      }), true;
    }
    if (req.method === 'POST' && /^\/api\/seats\/[^/]+\/edit$/.test(p)) {
      return readBody(req).then((b) => {
        record(req, p, url, b);
        const id = decodeURIComponent(p.split('/')[3]);
        const s = findSeat(id);
        if (s) {
          for (const k of ['name', 'description']) {
            if (b[k] !== undefined) s.card[k] = b[k];
          }
          if (b.name !== undefined) s.name = String(b.name);
          if ('mcp_broadcast' in b) {
            s.mcp_registered = true;
            s.mcp_broadcast = Boolean(b.mcp_broadcast);
          }
          s.broadcast = s.mcp_registered ? Boolean(s.mcp_broadcast) : Boolean(s.card && s.card.space_attrs && s.card.space_attrs.broadcast);
        }
        const out = { ok: true, ns: 'demo', id, edited: true,
          mcp_registered: Boolean(s && s.mcp_registered),
          mcp_broadcast: Boolean(s && s.mcp_broadcast) };
        if (s && s.online) out.warning = 'online_seat_heartbeat_overwrite';
        sendJson(res, s ? 200 : 404, s ? out : { error: 'seat_not_found' });
      }), true;
    }
    if (req.method === 'POST' && /^\/api\/seats\/[^/]+\/archive$/.test(p)) {
      return readBody(req).then(() => {
        record(req, p, url);
        const id = decodeURIComponent(p.split('/')[3]);
        const i = st.spaceSeats.findIndex((s) => s.id === id);
        if (i < 0) { sendJson(res, 404, { error: 'seat_not_found' }); return; }
        const cur = st.spaceSeats.splice(i, 1)[0];
        st.archivedSeats.push({
          ...cur, status: 'offline', liveness: 'offline', online: false,
          heartbeat_age_s: 9999, holder: '', archived_at: new Date().toISOString(),
        });
        sendJson(res, 200, { ok: true, ns: 'demo', id, archived: true });
      }), true;
    }
    if (req.method === 'DELETE' && /^\/api\/seats\/[^/]+\/archive$/.test(p)) {
      return readBody(req).then(() => {
        record(req, p, url);
        const id = decodeURIComponent(p.split('/')[3]);
        const before = st.archivedSeats.length;
        st.archivedSeats = st.archivedSeats.filter((s) => s.id !== id);
        st.spaceSeats = st.spaceSeats.filter((s) => s.id !== id);
        if (before === st.archivedSeats.length && !findSeat(id)) {
          sendJson(res, 404, { error: 'seat_not_found' });
          return;
        }
        sendJson(res, 200, { ok: true, ns: 'demo', id, deleted: true });
      }), true;
    }
    if (req.method === 'DELETE' && /^\/api\/cards\/[^/]+$/.test(p)) {
      return readBody(req).then(() => {
        record(req, p, url);
        const id = decodeURIComponent(p.split('/')[3]);
        const before = st.spaceSeats.length + st.archivedSeats.length;
        st.spaceSeats = st.spaceSeats.filter((s) => s.id !== id);
        st.archivedSeats = st.archivedSeats.filter((s) => s.id !== id);
        const removed = before - (st.spaceSeats.length + st.archivedSeats.length);
        sendJson(res, 200, { ok: true, ns: 'demo', id, seats_removed: removed });
      }), true;
    }
    if (req.method === 'POST' && p === '/api/admin/mcp/seats') {
      return readBody(req).then((b) => {
        record(req, p, url, b);
        const s = findSeat(String(b.id || ''));
        if (s) { s.mcp_registered = true; s.mcp_broadcast = Boolean(b.broadcast); }
        sendJson(res, 200, { ok: true, ns: b.ns, id: b.id, mcp_registered: true,
          mcp_broadcast: Boolean(b.broadcast) });
      }), true;
    }
    if (req.method === 'DELETE' && p.startsWith('/api/admin/mcp/seats/')) {
      return readBody(req).then(() => {
        record(req, p, url);
        const id = decodeURIComponent(p.split('/').pop());
        const s = findSeat(id);
        if (s) { s.mcp_registered = false; s.mcp_broadcast = false; }
        sendJson(res, 200, { ok: true, ns: 'demo', id, revoked: true });
      }), true;
    }
    return false;
  };
  st.broadcast = (event, data) => {
    const frame = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const c of st.sseClients) { try { c.write(frame); } catch { /* ignore */ } }
  };
  return { handle, st };
}

module.exports = { makeFixture, sendJson, readBody };

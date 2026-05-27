import { WebSocketServer } from 'ws';
import http from 'http';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { getEnv, mustGetEnv } from '../lib/env.js';

const port = Number(getEnv('PORT', getEnv('SIGNAL_PORT', '8787')));
const leaderToken = mustGetEnv('LEADER_TOKEN');
const followerToken = mustGetEnv('FOLLOWER_TOKEN');
const dashboardToken = getEnv('DASHBOARD_TOKEN', '');

/** @type {Set<import('ws').WebSocket>} */
const followers = new Set();

/** @type {Set<import('ws').WebSocket>} */
const dashboards = new Set();

/**
 * key: `${role}:${id}`
 * value: { role, id, connectedAt, lastSeen, stats }
 */
const botState = new Map();

/** @type {Array<any>} */
const recentSignals = [];
/** @type {Array<any>} */
const recentEvents = [];

const session = {
  signals: 0
};

let stateSeq = 0;

let broadcastPaused = false;
let broadcastPauseReason = null;

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const dashboardDir = path.resolve(__dirname, '..', 'dashboard');

function pushBounded(arr, item, maxLen) {
  arr.push(item);
  if (arr.length > maxLen) arr.splice(0, arr.length - maxLen);
}

function json(obj) {
  return JSON.stringify(obj);
}

function getSummary() {
  const bots = Array.from(botState.values()).map((b) => ({
    role: b.role,
    id: b.id,
    connectedAt: b.connectedAt,
    lastSeen: b.lastSeen,
    stats: b.stats ?? {}
  }));
  return {
    seq: stateSeq,
    now: Date.now(),
    port,
    broadcastPaused,
    broadcastPauseReason,
    followers: followers.size,
    dashboards: dashboards.size,
    session,
    bots
  };
}

function broadcastDashboards(msg) {
  const payload = json(msg);
  for (const d of dashboards) {
    if (d.readyState === d.OPEN) d.send(payload);
  }
}

let emitTimer = null;
function emitStateNow() {
  stateSeq += 1;
  broadcastDashboards({
    type: 'state',
    data: {
      seq: stateSeq,
      summary: getSummary(),
      recentSignals,
      recentEvents
    }
  });
}

function emitState() {
  // Coalesce bursts of status/trade/events to reduce UI lag.
  if (emitTimer) return;
  emitTimer = setTimeout(() => {
    emitTimer = null;
    emitStateNow();
  }, 200);
}

function serveStatic(req, res) {
  const url = new URL(req.url ?? '/', `http://${req.headers.host ?? 'localhost'}`);
  const pathname = url.pathname;

  const send = (code, headers, body) => {
    res.writeHead(code, headers);
    res.end(body);
  };

  if (pathname === '/health') {
    send(200, { 'content-type': 'application/json; charset=utf-8' }, json({ ok: true, summary: getSummary() }));
    return;
  }

  const fileMap = {
    '/': { file: 'index.html', type: 'text/html; charset=utf-8' },
    '/static/app.js': { file: 'app.js', type: 'text/javascript; charset=utf-8' },
    '/static/styles.css': { file: 'styles.css', type: 'text/css; charset=utf-8' }
  };

  const hit = fileMap[pathname];
  if (!hit) {
    send(404, { 'content-type': 'text/plain; charset=utf-8' }, 'Not found');
    return;
  }

  const fullPath = path.join(dashboardDir, hit.file);
  try {
    const buf = fs.readFileSync(fullPath);
    send(200, { 'content-type': hit.type, 'cache-control': 'no-store' }, buf);
  } catch (e) {
    send(500, { 'content-type': 'text/plain; charset=utf-8' }, `Dashboard asset missing: ${String(e?.message ?? e)}`);
  }
}

const server = http.createServer(serveStatic);
const wss = new WebSocketServer({ server });

wss.on('error', (err) => {
  const code = err?.code ? ` (${err.code})` : '';
  console.error(`[signalServer] websocket server error${code}:`, String(err?.message ?? err));
});

function safeJsonParse(str) {
  try {
    return JSON.parse(str);
  } catch {
    return null;
  }
}

function sendJson(socket, obj) {
  if (socket.readyState === socket.OPEN) socket.send(JSON.stringify(obj));
}

function isBroadcastBlockingPauseReason(reason) {
  const normalized = String(reason || '').trim().toLowerCase();
  if (!normalized) return true;

  // IP whitelist failures are exchange-side network restrictions.
  // Keep broadcasting so the system stays alive and resumes naturally once
  // the key/IP settings are fixed.
  if (normalized === 'ip_not_whitelisted' || normalized.includes('ip_not_whitelist')) return false;

  return true;
}

function recomputeBroadcastPause() {
  const followerStates = Array.from(botState.values()).filter((b) => b.role === 'follower');
  const pausedFollower = followerStates.find(
    (b) => b?.stats?.tradingPaused && isBroadcastBlockingPauseReason(b?.stats?.pauseReason)
  );

  const nextPaused = Boolean(pausedFollower);
  const nextReason = pausedFollower?.stats?.pauseReason
    ? `follower:${pausedFollower.id} ${pausedFollower.stats.pauseReason}`
    : pausedFollower
      ? `follower:${pausedFollower.id} paused`
      : null;

  if (nextPaused !== broadcastPaused || nextReason !== broadcastPauseReason) {
    broadcastPaused = nextPaused;
    broadcastPauseReason = nextReason;
    console.log(
      broadcastPaused
        ? `[signalServer] broadcast paused: ${broadcastPauseReason}`
        : '[signalServer] broadcast resumed'
    );
    emitState();
  }
}

wss.on('connection', (socket) => {
  let role = null;
  let id = null;
  console.log('[signalServer] client connected');

  socket.on('message', (raw) => {
    const msg = safeJsonParse(String(raw));
    if (!msg) return;

    if (msg.type === 'auth') {
      if (msg.role === 'leader' && msg.token === leaderToken) {
        role = 'leader';
        id = String(msg.id || 'leader');
        botState.set(`${role}:${id}`, { role, id, connectedAt: Date.now(), lastSeen: Date.now(), stats: {} });
        sendJson(socket, { type: 'auth_ok', role, id });
        console.log('[signalServer] leader authed', id);
        emitState();
        return;
      }

      if (msg.role === 'follower' && msg.token === followerToken) {
        role = 'follower';
        id = String(msg.id || 'default');
        followers.add(socket);
        botState.set(`${role}:${id}`, {
          role,
          id,
          connectedAt: Date.now(),
          lastSeen: Date.now(),
          stats: { tradingPaused: true, pauseReason: 'awaiting_status' }
        });
        sendJson(socket, { type: 'auth_ok', role, id });
        console.log('[signalServer] follower authed', id, 'followers=', followers.size);
        recomputeBroadcastPause();
        emitState();
        return;
      }

      if (msg.role === 'dashboard') {
        const tokenOk = dashboardToken ? msg.token === dashboardToken : true;
        if (!tokenOk) {
          sendJson(socket, { type: 'auth_error', message: 'invalid dashboard token' });
          socket.close();
          return;
        }
        role = 'dashboard';
        id = String(msg.id || 'dashboard');
        dashboards.add(socket);
        sendJson(socket, { type: 'auth_ok', role, id });
        console.log('[signalServer] dashboard authed', id, 'dashboards=', dashboards.size);
        // Immediately send full state snapshot.
        sendJson(socket, {
          type: 'state',
          data: {
            seq: stateSeq,
            summary: getSummary(),
            recentSignals,
            recentEvents
          }
        });
        emitState();
        return;
      }

      sendJson(socket, { type: 'auth_error' });
      socket.close();
      return;
    }

    // Bot status/event reporting (used for pause-on-no-funds)
    if (msg.type === 'status' && (role === 'leader' || role === 'follower')) {
      const key = `${role}:${id}`;
      const st = botState.get(key);
      if (st) {
        st.lastSeen = Date.now();
        st.stats = msg.data && typeof msg.data === 'object' ? msg.data : {};
        botState.set(key, st);
        if (role === 'follower') recomputeBroadcastPause();
      }
      emitState();
      return;
    }

    if (msg.type === 'event' && (role === 'leader' || role === 'follower')) {
      const level = String(msg.level || 'info').toUpperCase();
      const message = String(msg.message || 'event');
      console.log(`[signalServer] ${level} ${role}:${id} ${message}`);
      pushBounded(
        recentEvents,
        {
          ts: Date.now(),
          level: String(msg.level || 'info'),
          source: { role, id },
          message,
          data: msg.data && typeof msg.data === 'object' ? msg.data : undefined
        },
        200
      );
      emitState();
      return;
    }

    // Leader -> followers signal broadcast
    if (role !== 'leader') return;

    if (msg.type === 'signal') {
      session.signals += 1;

      pushBounded(
        recentSignals,
        { ts: Date.now(), leaderId: id, data: msg.data && typeof msg.data === 'object' ? msg.data : msg.data },
        200
      );
      emitState();

      if (broadcastPaused) {
        console.log('[signalServer] signal recorded but not broadcast to followers (paused):', broadcastPauseReason);
        sendJson(socket, { type: 'signal_dropped', reason: broadcastPauseReason });
        return;
      }

      const payload = JSON.stringify({ type: 'signal', data: msg.data });
      console.log('[signalServer] broadcasting signal to', followers.size, 'followers');
      for (const follower of followers) {
        if (follower.readyState === follower.OPEN) follower.send(payload);
      }
    }
  });

  socket.on('close', () => {
    if (role === 'follower') followers.delete(socket);
    if (role === 'dashboard') dashboards.delete(socket);
    if (role === 'leader' || role === 'follower') {
      botState.delete(`${role}:${id}`);
      recomputeBroadcastPause();
    }
    console.log('[signalServer] client closed', role ?? 'unknown', 'followers=', followers.size);
    emitState();
  });
});

server.listen(port, () => {
  console.log(`[signalServer] listening http://localhost:${port} (ws same port)`);
});

server.on('error', (err) => {
  const code = err?.code ? ` (${err.code})` : '';
  console.error(`[signalServer] listen failed${code}:`, String(err?.message ?? err));
  if (err?.code === 'EADDRINUSE') {
    console.error('[signalServer] port is already in use; change SIGNAL_PORT or stop the existing process');
  }
  process.exit(1);
});

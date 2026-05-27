const $ = (id) => document.getElementById(id);

const connPill = $('connPill');
const modePill = $('modePill');
const serverAddr = $('serverAddr');
const lastUpdate = $('lastUpdate');
const stateAge = $('stateAge');
const stateAgeWrap = $('stateAgeWrap');
const ageWrap = $('ageWrap');
const reconnectBtn = $('reconnectBtn');

const broadcastCard = $('broadcastCard');
const broadcastState = $('broadcastState');
const broadcastReason = $('broadcastReason');
const followersCount = $('followersCount');
const followersPaused = $('followersPaused');
const openPositionsTitle = $('openPositionsTitle');
const recentSignalsTitle = $('recentSignalsTitle');
const totalUpl = $('totalUpl');
const totalUplSub = $('totalUplSub');
const exposureValue = $('exposureValue');
const exposureSub = $('exposureSub');
const protectionValue = $('protectionValue');
const protectionSub = $('protectionSub');
const circuitValue = $('circuitValue');
const circuitSub = $('circuitSub');

const signalsTableBody = $('signalsTable').querySelector('tbody');
const positionsTableBody = $('positionsTable').querySelector('tbody');

function fmtTs(ts) {
  if (!ts) return '—';
  try {
    return new Date(ts).toLocaleTimeString();
  } catch {
    return String(ts);
  }
}

function fmtNum(n, digits = 4) {
  return Number.isFinite(n) ? Number(n).toFixed(digits) : '—';
}

function fmtSigned(n, digits = 4) {
  if (!Number.isFinite(n)) return '—';
  const abs = Math.abs(Number(n)).toFixed(digits);
  if (n > 0) return `+${abs}`;
  if (n < 0) return `-${abs}`;
  return abs;
}

function fmtPct(n, digits = 2) {
  return Number.isFinite(n) ? `${Number(n).toFixed(digits)}%` : '—';
}

function fmtUsd(n, digits = 2) {
  return Number.isFinite(n) ? `$${Number(n).toFixed(digits)}` : '—';
}

function fmtAge(ms) {
  const s = Math.max(0, Math.round(ms / 1000));
  if (s < 60) return `${s}s`;
  const m = Math.round(s / 60);
  return `${m}m`;
}

function renderEmptyRow(tbody, text, colSpan) {
  const tr = document.createElement('tr');
  tr.innerHTML = `<td class="table__empty" colspan="${colSpan}">${escapeHtml(text)}</td>`;
  tbody.appendChild(tr);
}

function badge(text, kind) {
  const cls = kind ? `badge badge--${kind}` : 'badge';
  return `<span class="${cls}"><span class="dot dot--${kind ?? 'muted'}"></span>${escapeHtml(text)}</span>`;
}

function escapeHtml(s) {
  return String(s)
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#039;');
}

function formatEventData(data) {
  if (!data || typeof data !== 'object') return '';
  try {
    const text = JSON.stringify(data);
    return text.length > 240 ? `${text.slice(0, 240)}…` : text;
  } catch {
    return '';
  }
}

function pickKindFromStatus(status) {
  const s = String(status ?? '').toUpperCase();
  if (s.includes('ERROR')) return 'bad';
  if (s.includes('DRY')) return 'warn';
  if (s.includes('ACTIVE')) return 'warn';
  if (s === 'OK' || s === '00000' || s === 'SUCCESS') return 'good';
  if (s === 'SENT') return 'muted';
  return 'muted';
}

function pickKindFromSide(side) {
  const s = String(side ?? '').toLowerCase();
  if (s === 'buy') return 'good';
  if (s === 'sell') return 'bad';
  if (s === 'long') return 'good';
  if (s === 'short') return 'bad';
  return 'muted';
}

function parseSearchToken() {
  const sp = new URLSearchParams(window.location.search);
  return sp.get('token') || '';
}

function setWrappedText(el, text) {
  const wrap = el?.querySelector(':scope > span');
  if (wrap) {
    wrap.textContent = text;
    return;
  }
  el.textContent = text;
}

function prettyPauseReason(reason) {
  const text = String(reason ?? '').trim();
  if (!text) return '';
  return text
    .replaceAll('_', ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

let ws;
let lastState;
let lastSeq = 0;

function setConn(state, detail) {
  const text = detail ? `${state}: ${detail}` : state;
  setWrappedText(connPill, text);
  if (state === 'Connected') {
    connPill.style.borderColor = 'rgba(22, 199, 132, 0.35)';
  } else if (state === 'Error') {
    connPill.style.borderColor = 'rgba(234, 57, 67, 0.35)';
  } else {
    connPill.style.borderColor = 'rgba(255, 255, 255, 0.10)';
  }
}

function computeMode(bots) {
  const follower = bots.find((b) => b.role === 'follower');
  if (!follower) return '—';
  const dry = follower?.stats?.dryRun;
  const live = follower?.stats?.liveMode;
  if (dry) return 'DRY_RUN';
  if (live) return 'LIVE';
  return '—';
}

function render(state) {
  lastState = state;
  const { summary, recentSignals, recentEvents } = state;

  serverAddr.textContent = `${window.location.hostname}:${summary.port}`;

  if (summary?.now) {
    lastUpdate.textContent = fmtTs(summary.now);
    const ageMs = Date.now() - summary.now;
    stateAge.textContent = fmtAge(ageMs);
    const stale = ageMs > 15000;
    stateAgeWrap.classList.toggle('kv--stale', stale);
    ageWrap.classList.toggle('kv--stale', stale);
  }

  const mode = computeMode(summary.bots ?? []);
  setWrappedText(modePill, mode);

  if (summary.broadcastPaused) {
    broadcastCard.classList.add('card--broadcast-paused');
    broadcastCard.classList.remove('card--broadcast-running');
    broadcastState.innerHTML = badge('PAUSED', 'warn');
    const reason = prettyPauseReason(summary.broadcastPauseReason);
    setWrappedText(broadcastReason, reason ? `Reason: ${reason}` : 'Reason: paused by server state');
  } else {
    broadcastCard.classList.add('card--broadcast-running');
    broadcastCard.classList.remove('card--broadcast-paused');
    broadcastState.innerHTML = badge('RUNNING', 'good');
    const followers = Number(summary.followers ?? 0);
    setWrappedText(broadcastReason, followers > 0 ? `Relaying signals to ${followers} follower${followers === 1 ? '' : 's'}` : 'Relaying enabled (no followers connected yet)');
  }

  setWrappedText(followersCount, String(summary.followers ?? 0));
  const followerBots = (summary.bots ?? []).filter((b) => b.role === 'follower');
  const followerNames = followerBots
    .map((b) => String(b?.stats?.followerName || b?.stats?.followerId || b?.id || '').trim())
    .filter(Boolean);
  const pausedFollowers = followerBots.filter((b) => b?.stats?.tradingPaused).length;
  const namesText = followerNames.length ? followerNames.join(', ') : 'unnamed follower';
  setWrappedText(followersPaused, pausedFollowers ? `${pausedFollowers} paused · ${namesText}` : `${namesText}`);

  // Session counters from server (not bounded by recent arrays)
  const sess = summary.session ?? {};
  const totalSignals = Number(sess.signals ?? (Array.isArray(recentSignals) ? recentSignals.length : 0));

  // Position stats from follower status snapshots
  const openPosCount = followerBots.reduce((acc, b) => acc + Number(b?.stats?.openPositionsCount ?? 0), 0);
  const openPosSize = followerBots.reduce((acc, b) => acc + Number(b?.stats?.openPositionsTotalSize ?? 0), 0);
  const closedPos = followerBots.reduce((acc, b) => acc + Number(b?.stats?.closedPositionsSession ?? 0), 0);
  const pendingEntries = followerBots.reduce((acc, b) => acc + Number(b?.stats?.pendingEntryOrdersCount ?? 0), 0);
  const openExposure = followerBots.reduce((acc, b) => acc + Number(b?.stats?.portfolioExposure?.openNotional ?? 0), 0);
  const pendingExposure = followerBots.reduce((acc, b) => acc + Number(b?.stats?.portfolioExposure?.pendingEntryNotional ?? 0), 0);
  const riskViolations = followerBots.reduce((acc, b) => acc + Number(b?.stats?.protectionSummary?.riskBudgetViolations ?? 0), 0);
  const orphanCount = followerBots.reduce((acc, b) => acc + Number(b?.stats?.protectionSummary?.orphanCount ?? 0), 0);
  const timeExitDue = followerBots.reduce((acc, b) => acc + Number(b?.stats?.protectionSummary?.timeExitDue ?? 0), 0);
  const deteriorationCount = followerBots.reduce((acc, b) => acc + Number(b?.stats?.protectionSummary?.deteriorationCount ?? 0), 0);
  const scaleOutReady = followerBots.reduce((acc, b) => acc + Number(b?.stats?.protectionSummary?.scaleOutReady ?? 0), 0);
  const activeCircuit = followerBots.find((b) => b?.stats?.circuitBreaker?.active);

  setWrappedText(openPositionsTitle, `Open Positions (${openPosCount})`);
  setWrappedText(recentSignalsTitle, `Recent Signals (${totalSignals})`);
  setWrappedText(exposureValue, fmtUsd(openExposure + pendingExposure, 0));
  setWrappedText(exposureSub, `${fmtUsd(openExposure, 0)} open · ${fmtUsd(pendingExposure, 0)} pending · ${pendingEntries} entry orders`);
  setWrappedText(protectionValue, `${riskViolations + orphanCount + timeExitDue + deteriorationCount}`);
  setWrappedText(protectionSub, `${riskViolations} risk · ${orphanCount} orphan · ${timeExitDue} timed · ${deteriorationCount} deteriorating · ${scaleOutReady} scale-out ready`);
  circuitValue.innerHTML = activeCircuit ? badge('ACTIVE', 'warn') : badge('CLEAR', 'good');
  setWrappedText(circuitSub, activeCircuit
    ? `${activeCircuit?.stats?.circuitBreaker?.reason || 'limit hit'} · ${fmtUsd(activeCircuit?.stats?.circuitBreaker?.dailyPnl)} · DD ${fmtPct(activeCircuit?.stats?.circuitBreaker?.drawdownPct)}`
    : 'Daily loss and drawdown limits clear');

  // Recent strategy signals table
  signalsTableBody.innerHTML = '';
  const signalsSlice = (recentSignals ?? []).slice(-12).reverse();
  if (!signalsSlice.length) {
    renderEmptyRow(signalsTableBody, 'No signals relayed yet', 3);
  }
  for (const signal of signalsSlice) {
    const data = signal?.data ?? {};
    const tr = document.createElement('tr');
    tr.innerHTML = `
      <td><span>${escapeHtml(fmtTs(signal.ts))}</span></td>
      <td><span>${escapeHtml(data.symbol ?? '—')}</span></td>
      <td>${badge(String(data.side ?? '—').toUpperCase(), pickKindFromSide(data.side))}</td>
    `;
    signalsTableBody.appendChild(tr);
  }

  // Positions table
  positionsTableBody.innerHTML = '';
  const positions = [];
  for (const b of followerBots) {
    const list = Array.isArray(b?.stats?.positions) ? b.stats.positions : [];
    for (const p of list) {
      positions.push({
        symbol: p?.symbol ?? '—',
        holdSide: p?.holdSide ?? '—',
        size: Number(p?.size ?? 0),
        entryPrice: Number(p?.entryPrice ?? NaN),
        markPrice: Number(p?.markPrice ?? NaN),
        unrealizedPnl: Number(p?.unrealizedPnl ?? NaN),
        updatedTs: p?.updatedTs ?? b?.stats?.positionsUpdatedTs,
        ageMs: Number(p?.ageMs ?? NaN),
        currentRiskUsdt: Number(p?.currentRiskUsdt ?? NaN),
        maxRiskUsdt: Number(p?.maxRiskUsdt ?? NaN),
        riskViolation: Boolean(p?.riskViolation),
        stage: p?.stage ?? 'initial',
        scaleOutReady: Boolean(p?.scaleOutReady),
        timeExitDue: Boolean(p?.timeExitDue),
        deteriorationTriggered: Boolean(p?.deteriorationTriggered),
        orphanReason: p?.orphanReason ?? null
      });
    }
  }

  positions.sort((a, b) => Number(b.size) - Number(a.size));

  const totalUnrealizedPnl = positions.reduce((acc, p) => {
    const upl = Number(p?.unrealizedPnl);
    return acc + (Number.isFinite(upl) ? upl : 0);
  }, 0);
  const uplClass = totalUnrealizedPnl > 0 ? 'upl--pos' : totalUnrealizedPnl < 0 ? 'upl--neg' : 'upl--flat';
  totalUpl.innerHTML = `<span class="upl ${uplClass}">${escapeHtml(fmtSigned(totalUnrealizedPnl, 4))}</span>`;
  setWrappedText(totalUplSub, positions.length ? `${positions.length} open positions · ${fmtNum(openPosSize, 4)} total size · ${closedPos} closed this session` : 'No open positions');

  if (!positions.length) {
    renderEmptyRow(positionsTableBody, 'No open positions', 11);
  }

  for (const p of positions) {
    const upl = Number(p.unrealizedPnl);
    const uplClass = upl > 0 ? 'upl--pos' : upl < 0 ? 'upl--neg' : 'upl--flat';
    const protect = [];
    if (p.riskViolation) protect.push(badge('Risk', 'bad'));
    if (p.timeExitDue) protect.push(badge('Timed', 'warn'));
    if (p.deteriorationTriggered) protect.push(badge('Det', 'warn'));
    if (p.orphanReason) protect.push(badge('Orphan', 'bad'));
    if (p.scaleOutReady) protect.push(badge('Scale', 'good'));
    const tr = document.createElement('tr');
    tr.innerHTML = `
      <td>${escapeHtml(fmtTs(p.updatedTs))}</td>
      <td>${escapeHtml(p.symbol ?? '—')}</td>
      <td>${badge(String(p.holdSide ?? '—').toUpperCase(), pickKindFromSide(p.holdSide))}</td>
      <td>${escapeHtml(fmtNum(p.size, 6))}</td>
      <td>${escapeHtml(fmtAge(p.ageMs ?? 0))}</td>
      <td>${escapeHtml(fmtNum(p.entryPrice, 6))}</td>
      <td>${escapeHtml(fmtNum(p.markPrice, 6))}</td>
      <td><span class="upl ${uplClass}">${escapeHtml(fmtNum(p.unrealizedPnl, 4))}</span></td>
      <td>${escapeHtml(fmtUsd(p.currentRiskUsdt))} / ${escapeHtml(fmtUsd(p.maxRiskUsdt))}</td>
      <td>${badge(String(p.stage ?? 'initial').replaceAll('_', ' '), p.stage === 'profit_lock' || p.stage === 'breakeven' ? 'good' : p.stage?.includes('circuit') || p.stage?.includes('deterioration') ? 'warn' : 'muted')}</td>
      <td>${protect.length ? protect.join(' ') : badge('OK', 'good')}</td>
    `;
    positionsTableBody.appendChild(tr);
  }
}

function connect() {
  if (ws) {
    try { ws.close(); } catch {}
    ws = null;
  }

  const token = parseSearchToken();
  const proto = window.location.protocol === 'https:' ? 'wss' : 'ws';
  const wsUrl = `${proto}://${window.location.host}`;

  setConn('Connecting');
  ws = new WebSocket(wsUrl);

  ws.addEventListener('open', () => {
    setConn('Connected');
    ws.send(JSON.stringify({ type: 'auth', role: 'dashboard', id: 'ui', token }));
  });

  ws.addEventListener('message', (ev) => {
    let msg;
    try {
      msg = JSON.parse(String(ev.data));
    } catch {
      return;
    }

    if (msg.type === 'auth_error') {
      setConn('Error', msg.message || 'auth_error');
      return;
    }

    if (msg.type === 'state' && msg.data) {
      const seq = Number(msg?.data?.seq ?? msg?.data?.summary?.seq ?? 0);
      if (Number.isFinite(seq) && seq > 0) {
        if (seq <= lastSeq) return;
        lastSeq = seq;
      }
      render(msg.data);
    }
  });

  ws.addEventListener('close', () => {
    setConn('Disconnected');
  });

  ws.addEventListener('error', () => {
    setConn('Error');
  });
}

reconnectBtn.addEventListener('click', () => connect());
connect();

// Safety: if the server stops pushing state, refresh by reconnect.
setInterval(() => {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  if (!lastState?.summary?.now) return;
  const ageMs = Date.now() - lastState.summary.now;
  if (ageMs > 15000) connect();
}, 5000);

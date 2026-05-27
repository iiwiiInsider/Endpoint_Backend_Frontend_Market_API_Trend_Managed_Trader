import WebSocket from 'ws';
import { getEnv, mustGetEnv } from '../lib/env.js';
import { BinanceRestClient } from '../binance/restClient.js';
import { BinanceUsdmFutures } from '../binance/usdmFutures.js';
import { makeOrderSignal } from '../signal/protocol.js';

// This script publishes simple trend signals based on public ticker data.
// It does NOT require Binance API keys.

const wsUrl = getEnv('SIGNAL_WS_URL', `ws://localhost:${getEnv('SIGNAL_PORT', '8787')}`);
const leaderToken = mustGetEnv('LEADER_TOKEN');

const productType = getEnv('TREND_PRODUCT_TYPE', 'USDT-M');
const minUsdtVolume = Number(getEnv('TREND_MIN_USDT_VOLUME', '1000000'));
const minChange24h = Number(getEnv('TREND_MIN_CHANGE_24H', '0.02'));
const maxAbsChange24h = Number(getEnv('TREND_MAX_ABS_CHANGE_24H', '0'));
const intervalMs = Number(getEnv('TREND_INTERVAL_MS', '60000'));
const cooldownMs = Number(getEnv('TREND_COOLDOWN_MS', '900000')); // 15m
const sendOnChangeOnly = String(getEnv('TREND_SEND_ON_CHANGE_ONLY', 'true')).toLowerCase() !== 'false';
const requireTradableSymbolCache = String(getEnv('TREND_REQUIRE_TRADABLE_SYMBOL_CACHE', 'true')).toLowerCase() !== 'false';

const orderTradeSide = getEnv('TREND_ORDER_TRADESIDE', 'open');
const orderType = getEnv('TREND_ORDER_TYPE', 'market');
const leaderSize = getEnv('TREND_LEADER_SIZE', '0.01');
const topNCandidates = Number(getEnv('TREND_TOP_N', '8'));
const confirmGranularity = getEnv('TREND_CONFIRM_GRANULARITY', '5m');
const confirmCandles = Number(getEnv('TREND_CONFIRM_CANDLES', '40'));
const minMomentum15m = Number(getEnv('TREND_MIN_MOMENTUM_15M', '0.001'));
const minMomentum60m = Number(getEnv('TREND_MIN_MOMENTUM_60M', '0.002'));
const maxAtrPct = Number(getEnv('TREND_MAX_ATR_PCT', '0.025'));
const maxSpreadPct = Number(getEnv('TREND_MAX_SPREAD_PCT', '0.0015'));
const minTrendEfficiency = Number(getEnv('TREND_MIN_TREND_EFFICIENCY', '0.35'));
const minAlignedClosesRatio = Number(getEnv('TREND_MIN_ALIGNED_CLOSES_RATIO', '0.55'));
const alignedClosesLookback = Number(getEnv('TREND_ALIGNED_CLOSES_LOOKBACK', '8'));
const scoreChangeW = Number(getEnv('TREND_SCORE_CHANGE_W', '0.6'));
const scoreMom60W = Number(getEnv('TREND_SCORE_MOM_60_W', '0.25'));
const scoreMom15W = Number(getEnv('TREND_SCORE_MOM_15_W', '0.15'));
const scoreAtrPenaltyW = Number(getEnv('TREND_SCORE_ATR_PENALTY_W', '0.35'));
const scoreSpreadPenaltyW = Number(getEnv('TREND_SCORE_SPREAD_PENALTY_W', '1.5'));
const scoreVolSurgeW = Number(getEnv('TREND_SCORE_VOL_SURGE_W', '0.15'));
const scoreTrendEfficiencyW = Number(getEnv('TREND_SCORE_EFFICIENCY_W', '0.2'));
const scoreAlignedClosesW = Number(getEnv('TREND_SCORE_ALIGNED_CLOSES_W', '0.1'));

const allowlistRaw = getEnv('TREND_SYMBOL_ALLOWLIST', '');
const allowlist = allowlistRaw
  ? new Set(
      allowlistRaw
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
    )
  : null;

// RSI filter: skip longs when RSI is overbought, shorts when oversold
const rsiPeriod = Number(getEnv('TREND_RSI_PERIOD', '14'));
const rsiOverbought = Number(getEnv('TREND_RSI_OVERBOUGHT', '72'));
const rsiOversold = Number(getEnv('TREND_RSI_OVERSOLD', '28'));
const rsiFilterEnabled = String(getEnv('TREND_RSI_FILTER', 'true')).toLowerCase() !== 'false';

// Volume surge: optionally require recent candle volume above rolling baseline
const volSurgeEnabled = String(getEnv('TREND_VOL_SURGE_ENABLED', 'false')).toLowerCase() === 'true';
const volSurgeMinMult = Number(getEnv('TREND_VOL_SURGE_MIN_MULT', '1.3'));
const volSurgeRecentBars = Number(getEnv('TREND_VOL_SURGE_RECENT_BARS', '3'));
const volSurgeBaselineBars = Number(getEnv('TREND_VOL_SURGE_BASELINE_BARS', '20'));

// Prevent any signal within this window, regardless of symbol (0 = disabled)
const globalCooldownMs = Number(getEnv('TREND_GLOBAL_COOLDOWN_MS', '0'));

const rest = new BinanceRestClient({ apiKey: '', apiSecret: '', baseUrl: getEnv('BINANCE_BASE_URL', 'https://fapi.binance.com') });
const futures = new BinanceUsdmFutures(rest);

const leaderId = getEnv('LEADER_ID', 'trend');
const leaderStats = {
  leaderId,
  productType,
  minUsdtVolume,
  minChange24h,
  maxAbsChange24h,
  intervalMs,
  cooldownMs,
  sendOnChangeOnly,
  requireTradableSymbolCache,
  orderType,
  topNCandidates,
  confirmGranularity,
  confirmCandles,
  minMomentum15m,
  minMomentum60m,
  maxAtrPct,
  maxSpreadPct,
  minTrendEfficiency,
  minAlignedClosesRatio,
  alignedClosesLookback,
  lastSentSymbol: null,
  lastSentTs: null,
  lastPickedSymbol: null,
  lastPickedChange: null,
  lastPickedUsdtVol: null,
  lastPickedScore: null,
  lastPickedMom15m: null,
  lastPickedMom60m: null,
  lastPickedAtrPct: null,
  lastPickedSpreadPct: null,
  lastPickedRsi: null,
  lastPickedVolSurge: null,
  lastPickedTrendEfficiency: null,
  lastPickedAlignedClosesRatio: null,
  rsiFilterEnabled,
  rsiOverbought,
  rsiOversold,
  volSurgeEnabled,
  volSurgeMinMult,
  globalCooldownMs,
  lastOrderPrice: null,
  lastDecision: null
};

const decisionLogThrottleMs = 60000;
const decisionLogTs = new Map();
let contractsCache = { ts: 0, symbols: new Set() };
const contractsCacheTtlMs = Number(getEnv('CONTRACTS_CACHE_TTL_MS', '1800000')); // 30 min
const contractsMissRefreshThrottleMs = 15000;
let contractsLastMissRefreshTs = 0;

function logDecisionThrottled(key, message, data) {
  const now = Date.now();
  const lastTs = decisionLogTs.get(key) ?? 0;
  if (now - lastTs < decisionLogThrottleMs) return;
  decisionLogTs.set(key, now);
  if (data !== undefined) console.log(message, data);
  else console.log(message);
}

function sendStatus(ws) {
  if (ws.readyState !== ws.OPEN) return;
  ws.send(JSON.stringify({ type: 'status', data: leaderStats }));
}

function sendEvent(ws, { level = 'info', message, data }) {
  if (ws.readyState !== ws.OPEN) return;
  ws.send(JSON.stringify({ type: 'event', level, message, data }));
}

function safeNum(x) {
  const n = Number(x);
  return Number.isFinite(n) ? n : null;
}

function normalizeRatioMaybePercent(value) {
  const n = safeNum(value);
  if (!Number.isFinite(n)) return null;
  if (Math.abs(n) > 1 && Math.abs(n) <= 100) return n / 100;
  return n;
}

function pick24hChange(row, last) {
  const direct = [
    row?.changeUtc24h,
    row?.change24h,
    row?.priceChangePercent,
    row?.riseFallRate,
    row?.chgUtc,
    row?.chg
  ];

  for (const value of direct) {
    const parsed = normalizeRatioMaybePercent(value);
    if (Number.isFinite(parsed)) return parsed;
  }

  const open24h = safeNum(row?.open24h) ?? safeNum(row?.openPrice24h);
  if (Number.isFinite(last) && last > 0 && Number.isFinite(open24h) && open24h > 0) {
    return last / open24h - 1;
  }

  return null;
}

async function refreshContractsCache(now) {
  const res = await futures.getContracts({ productType });
  const rows = Array.isArray(res?.data) ? res.data : [];
  const symbols = new Set();
  for (const row of rows) {
    const symbol = String(row?.symbol || '').trim();
    if (symbol) symbols.add(symbol);
  }
  contractsCache = { ts: now, symbols };
}

async function getTradableSymbolSet() {
  const now = Date.now();
  if (!contractsCache.symbols.size || now - contractsCache.ts > contractsCacheTtlMs) {
    try {
      await refreshContractsCache(now);
    } catch {
      return contractsCache.symbols;
    }
  }
  return contractsCache.symbols;
}

function pickUsdtVolume(row, last) {
  const direct = [
    row?.usdtVolume,
    row?.quoteVolume,
    row?.turnover24h,
    row?.quoteVol,
    row?.amount24h
  ];

  for (const value of direct) {
    const parsed = safeNum(value);
    if (Number.isFinite(parsed)) return parsed;
  }

  const baseVol = safeNum(row?.baseVolume) ?? safeNum(row?.baseVol) ?? safeNum(row?.volume24h);
  if (Number.isFinite(baseVol) && baseVol >= 0 && Number.isFinite(last) && last > 0) {
    return baseVol * last;
  }

  return 0;
}

function clamp(n, min, max) {
  const x = Number(n);
  if (!Number.isFinite(x)) return null;
  return Math.min(max, Math.max(min, x));
}

function normalizePct(value) {
  let pct = Number(value);
  if (!Number.isFinite(pct) || pct <= 0) return 0;
  if (pct > 1 && pct <= 100) pct = pct / 100;
  if (pct > 1) pct = 1;
  return pct;
}

function parseCandleRow(row) {
  if (!Array.isArray(row) || row.length < 5) return null;
  const high = Number(row[2]);
  const low = Number(row[3]);
  const close = Number(row[4]);
  if (![high, low, close].every((v) => Number.isFinite(v))) return null;
  // row[5] = base volume (contracts); row[6] = quote volume (USDT notional)
  const volume = row.length > 5 ? Number(row[5]) : null;
  return { high, low, close, volume: Number.isFinite(volume) && volume >= 0 ? volume : null };
}

function pickSpreadPct(row, last) {
  const bid = safeNum(row?.bidPr);
  const ask = safeNum(row?.askPr);
  if (!Number.isFinite(last) || last <= 0) return null;
  if (!Number.isFinite(bid) || !Number.isFinite(ask) || bid <= 0 || ask <= 0 || ask < bid) return null;
  return (ask - bid) / last;
}

function computeAtrPct(candles) {
  if (!Array.isArray(candles) || candles.length < 15) return null;
  const trs = [];
  for (let i = 1; i < candles.length; i++) {
    const prevClose = candles[i - 1].close;
    const { high, low } = candles[i];
    const tr = Math.max(high - low, Math.abs(high - prevClose), Math.abs(low - prevClose));
    if (Number.isFinite(tr)) trs.push(tr);
  }
  if (trs.length < 14) return null;
  const recent = trs.slice(-14);
  const atr = recent.reduce((a, b) => a + b, 0) / recent.length;
  const lastClose = candles[candles.length - 1]?.close;
  if (!Number.isFinite(lastClose) || lastClose <= 0) return null;
  return atr / lastClose;
}

function computeMomentum(candles, lookbackBars) {
  if (!Array.isArray(candles) || candles.length < lookbackBars + 1) return null;
  const last = candles[candles.length - 1]?.close;
  const ref = candles[candles.length - 1 - lookbackBars]?.close;
  if (!Number.isFinite(last) || !Number.isFinite(ref) || ref <= 0) return null;
  return last / ref - 1;
}

function computeTrendEfficiency(candles, lookbackBars = 12) {
  const bars = Math.max(2, Math.floor(Number(lookbackBars) || 12));
  if (!Array.isArray(candles) || candles.length < bars + 1) return null;

  const slice = candles.slice(-(bars + 1));
  const first = slice[0]?.close;
  const last = slice[slice.length - 1]?.close;
  if (!Number.isFinite(first) || !Number.isFinite(last) || first <= 0 || last <= 0) return null;

  let travelled = 0;
  for (let i = 1; i < slice.length; i++) {
    const prev = slice[i - 1]?.close;
    const cur = slice[i]?.close;
    if (!Number.isFinite(prev) || !Number.isFinite(cur)) return null;
    travelled += Math.abs(cur - prev);
  }

  if (!Number.isFinite(travelled) || travelled <= 0) return null;
  return Math.abs(last - first) / travelled;
}

function computeAlignedClosesRatio(candles, side, lookbackBars = 8) {
  const bars = Math.max(2, Math.floor(Number(lookbackBars) || 8));
  if (!Array.isArray(candles) || candles.length < bars + 1) return null;

  const dir = String(side || '').toLowerCase() === 'sell' ? -1 : 1;
  const slice = candles.slice(-(bars + 1));
  let aligned = 0;
  let observed = 0;

  for (let i = 1; i < slice.length; i++) {
    const prev = slice[i - 1]?.close;
    const cur = slice[i]?.close;
    if (!Number.isFinite(prev) || !Number.isFinite(cur)) continue;
    const delta = cur - prev;
    observed += 1;
    if (dir * delta > 0) aligned += 1;
  }

  if (!observed) return null;
  return aligned / observed;
}

// Simple RSI using the last `period` price changes (no Wilder smoothing warm-up).
function computeRsi(candles, period = 14) {
  const p = Math.max(2, Math.floor(Number(period) || 14));
  if (!Array.isArray(candles) || candles.length < p + 2) return null;
  const slice = candles.slice(-(p + 1));
  let gains = 0;
  let losses = 0;
  for (let i = 1; i < slice.length; i++) {
    const delta = slice[i].close - slice[i - 1].close;
    if (delta >= 0) gains += delta;
    else losses += Math.abs(delta);
  }
  const avgGain = gains / p;
  const avgLoss = losses / p;
  if (avgLoss === 0) return avgGain > 0 ? 100 : 50;
  const rs = avgGain / avgLoss;
  const rsi = 100 - 100 / (1 + rs);
  return Number.isFinite(rsi) ? rsi : null;
}

// Volume surge: ratio of recent-bar avg volume to baseline avg volume.
// Returns null if insufficient volume data is available in candles.
function computeVolSurge(candles, recentBars = 3, baselineBars = 20) {
  if (!Array.isArray(candles)) return null;
  const vols = candles.map((c) => c.volume).filter((v) => Number.isFinite(v) && v > 0);
  const needed = recentBars + baselineBars;
  if (vols.length < needed) return null;
  const recent = vols.slice(-recentBars);
  const baseline = vols.slice(-(recentBars + baselineBars), -recentBars);
  const recentAvg = recent.reduce((a, b) => a + b, 0) / recent.length;
  const baselineAvg = baseline.reduce((a, b) => a + b, 0) / baseline.length;
  if (baselineAvg <= 0) return null;
  return recentAvg / baselineAvg;
}

function pickCandidates(rows, tradableSymbols = null) {
  const volFloor = Number.isFinite(minUsdtVolume) ? minUsdtVolume : 0;
  const minChange = Math.max(0, Number.isFinite(minChange24h) ? minChange24h : 0);
  const maxAbs = Number.isFinite(maxAbsChange24h) ? maxAbsChange24h : 0;
  const topN = Math.max(1, Math.floor(Number.isFinite(topNCandidates) ? topNCandidates : 8));

  const candidates = rows
    .map((r) => {
      const symbol = r?.symbol;
      if (!symbol || (allowlist && !allowlist.has(symbol))) return null;
      if (tradableSymbols?.size && !tradableSymbols.has(symbol)) return null;

      const last = safeNum(r?.lastPr) ?? safeNum(r?.markPrice);
      if (last === null || last <= 0) return null;

      const usdtVol = pickUsdtVolume(r, last);
      const change = pick24hChange(r, last);
      if (change === null) return null;

      const side = change >= 0 ? 'buy' : 'sell';

      const spreadPct = pickSpreadPct(r, last);
      return { symbol, usdtVol, change, last, spreadPct, side };
    })
    .filter(Boolean)
    .filter((c) => c.usdtVol >= volFloor)
    .filter((c) => Math.abs(c.change) >= minChange)
    .filter((c) => !(maxAbs > 0) || Math.abs(c.change) <= maxAbs)
    .sort((a, b) => Math.abs(b.change) - Math.abs(a.change));

  return candidates.slice(0, topN);
}

async function enrichCandidate(candidate) {
  const baseLimit = Math.max(20, Math.floor(Number.isFinite(confirmCandles) ? confirmCandles : 40));
  // Extra candles needed for volume surge baseline
  const surgeExtra = volSurgeEnabled ? Math.max(1, volSurgeRecentBars) + Math.max(1, volSurgeBaselineBars) : 0;
  const res = await futures.getCandles({
    symbol: candidate.symbol,
    productType,
    granularity: confirmGranularity,
    limit: baseLimit + surgeExtra
  });
  const rows = Array.isArray(res?.data) ? res.data : [];
  const candles = rows.map(parseCandleRow).filter(Boolean).reverse();
  const mom15 = computeMomentum(candles, 3);
  const mom60 = computeMomentum(candles, 12);
  const atrPct = computeAtrPct(candles);
  const rsi = rsiFilterEnabled ? computeRsi(candles, rsiPeriod) : null;
  const volSurge = volSurgeEnabled ? computeVolSurge(candles, volSurgeRecentBars, volSurgeBaselineBars) : null;
  const trendEfficiency = computeTrendEfficiency(candles, 12);
  const alignedClosesRatio = computeAlignedClosesRatio(candles, candidate.side, alignedClosesLookback);

  return { ...candidate, mom15, mom60, atrPct, rsi, volSurge, trendEfficiency, alignedClosesRatio };
}

function scoreCandidate(candidate) {
  const side = String(candidate?.side || 'buy').toLowerCase() === 'sell' ? 'sell' : 'buy';
  const dir = side === 'sell' ? -1 : 1;
  const trend24 = dir * (candidate.change ?? 0);
  const m15 = dir * (candidate.mom15 ?? 0);
  const m60 = dir * (candidate.mom60 ?? 0);
  const atr = candidate.atrPct ?? 0;
  const spread = candidate.spreadPct ?? 0;
  const trendEfficiency = candidate.trendEfficiency ?? 0;
  const alignedClosesRatio = candidate.alignedClosesRatio ?? 0;
  // Volume surge bonus: reward coins where recent volume > baseline (normalized so
  // 1x baseline contributes 0, 2x baseline contributes scoreVolSurgeW, etc.)
  const volSurgeBonus = scoreVolSurgeW > 0 ? Math.max(0, (candidate.volSurge ?? 1) - 1) * scoreVolSurgeW : 0;
  return (
    scoreChangeW * trend24 +
    scoreMom60W * m60 +
    scoreMom15W * m15 -
    scoreAtrPenaltyW * atr -
    scoreSpreadPenaltyW * spread +
    scoreTrendEfficiencyW * trendEfficiency +
    scoreAlignedClosesW * alignedClosesRatio +
    volSurgeBonus
  );
}

function passesQualityFilters(candidate) {
  const side = String(candidate?.side || 'buy').toLowerCase() === 'sell' ? 'sell' : 'buy';
  const dir = side === 'sell' ? -1 : 1;
  const m15 = dir * (candidate.mom15 ?? 0);
  const m60 = dir * (candidate.mom60 ?? 0);
  const atr = candidate.atrPct;
  const spread = candidate.spreadPct;
  const trendEfficiency = candidate.trendEfficiency;
  const alignedRatio = candidate.alignedClosesRatio;

  const okM15 = !Number.isFinite(minMomentum15m) || m15 >= minMomentum15m;
  const okM60 = !Number.isFinite(minMomentum60m) || m60 >= minMomentum60m;
  const okAtr = !Number.isFinite(atr) || !Number.isFinite(maxAtrPct) || maxAtrPct <= 0 || atr <= maxAtrPct;
  const okSpread = !Number.isFinite(spread) || !Number.isFinite(maxSpreadPct) || maxSpreadPct <= 0 || spread <= maxSpreadPct;
  const okTrendEfficiency = !Number.isFinite(minTrendEfficiency) || minTrendEfficiency <= 0 || (Number.isFinite(trendEfficiency) && trendEfficiency >= minTrendEfficiency);
  const okAlignedRatio = !Number.isFinite(minAlignedClosesRatio) || minAlignedClosesRatio <= 0 || (Number.isFinite(alignedRatio) && alignedRatio >= minAlignedClosesRatio);

  if (!okM15 || !okM60 || !okAtr || !okSpread || !okTrendEfficiency || !okAlignedRatio) return false;

  // RSI filter: avoid entering longs in overbought territory and shorts in oversold.
  // Catching momentum at exhaustion is a common false-signal source.
  if (rsiFilterEnabled) {
    const rsi = candidate.rsi;
    if (Number.isFinite(rsi)) {
      if (side === 'buy' && rsiOverbought > 0 && rsi > rsiOverbought) return false;
      if (side === 'sell' && rsiOversold > 0 && rsi < rsiOversold) return false;
    }
  }

  // Volume surge filter: require recent volume to be meaningfully above baseline.
  // Trend moves without volume backing are more likely to reverse.
  if (volSurgeEnabled && volSurgeMinMult > 0) {
    const vs = candidate.volSurge;
    if (Number.isFinite(vs) && vs < volSurgeMinMult) return false;
  }

  return true;
}

async function runOnce(ws) {
  const tradableSymbols = await getTradableSymbolSet();
  if (!tradableSymbols.size) {
    if (requireTradableSymbolCache) {
      logDecisionThrottled('contracts_cache_empty', '[trendLeader] tradable contract cache unavailable, skipping signal generation');
      leaderStats.lastDecision = 'contracts_cache_unavailable';
      sendStatus(ws);
      return;
    }

    if (Date.now() - contractsLastMissRefreshTs > contractsMissRefreshThrottleMs) {
      contractsLastMissRefreshTs = Date.now();
      logDecisionThrottled('contracts_cache_empty', '[trendLeader] tradable contract cache empty, using raw ticker feed');
    }
  }

  const res = await futures.getAllTickers({ productType });
  const rows = Array.isArray(res?.data) ? res.data : [];
  const candidates = pickCandidates(rows, tradableSymbols);

  if (!candidates.length) {
    logDecisionThrottled('no_symbol_met_filters', '[trendLeader] no symbol met filters');
    leaderStats.lastDecision = 'no_symbol_met_filters';
    sendStatus(ws);
    return;
  }

  const enriched = await Promise.all(
    candidates.map(async (candidate) => {
      try {
        return await enrichCandidate(candidate);
      } catch {
        return null;
      }
    })
  );
  const filtered = enriched.filter(Boolean).filter(passesQualityFilters);
  if (!filtered.length) {
    logDecisionThrottled('no_symbol_passed_quality_filters', '[trendLeader] no symbol passed quality filters');
    leaderStats.lastDecision = 'no_symbol_passed_quality_filters';
    sendStatus(ws);
    return;
  }

  const ranked = filtered
    .map((c) => ({ ...c, score: scoreCandidate(c) }))
    .sort((a, b) => (b.score ?? -Infinity) - (a.score ?? -Infinity));
  const top = ranked[0];

  leaderStats.lastPickedSymbol = top.symbol;
  leaderStats.lastPickedChange = top.change;
  leaderStats.lastPickedUsdtVol = top.usdtVol;
  leaderStats.lastPickedScore = top.score ?? null;
  leaderStats.lastPickedMom15m = top.mom15 ?? null;
  leaderStats.lastPickedMom60m = top.mom60 ?? null;
  leaderStats.lastPickedAtrPct = top.atrPct ?? null;
  leaderStats.lastPickedSpreadPct = top.spreadPct ?? null;
  leaderStats.lastPickedRsi = top.rsi ?? null;
  leaderStats.lastPickedVolSurge = top.volSurge ?? null;
  leaderStats.lastPickedTrendEfficiency = top.trendEfficiency ?? null;
  leaderStats.lastPickedAlignedClosesRatio = top.alignedClosesRatio ?? null;

  const directionalSide = String(top?.side || 'buy').toLowerCase() === 'sell' ? 'sell' : 'buy';

  // Global cooldown: block any signal within globalCooldownMs of the last one,
  // regardless of symbol. Prevents rapid-fire position accumulation across coins.
  if (globalCooldownMs > 0 && runOnce.lastSent) {
    const msSinceLast = Date.now() - runOnce.lastSent.ts;
    if (msSinceLast < globalCooldownMs) {
      logDecisionThrottled('global_cooldown_skip', '[trendLeader] global cooldown active, skipping', { msSinceLast, globalCooldownMs, symbol: top.symbol });
      leaderStats.lastDecision = 'global_cooldown_skip';
      sendStatus(ws);
      return;
    }
  }

  // Avoid spamming repeated opens.
  if (runOnce.lastSent) {
    const { symbol, ts } = runOnce.lastSent;
    const withinCooldown = Date.now() - ts < cooldownMs;
    if (withinCooldown && (sendOnChangeOnly ? top.symbol === symbol : true)) {
      logDecisionThrottled('cooldown_skip', '[trendLeader] cooldown active, skipping', { symbol: top.symbol });
      leaderStats.lastDecision = 'cooldown_skip';
      sendStatus(ws);
      return;
    }
  }

  const signal = makeOrderSignal({
    symbol: top.symbol,
    productType,
    marginMode: 'isolated',
    marginCoin: 'USDT',
    side: directionalSide,
    tradeSide: orderTradeSide,
    orderType,
    size: leaderSize,
    clientOid: `trend_${Date.now()}`
  });

  ws.send(JSON.stringify({ type: 'signal', data: signal }));
  runOnce.lastSent = { symbol: top.symbol, ts: Date.now() };
  console.log('[trendLeader] sent', { symbol: top.symbol, change: top.change, usdtVol: top.usdtVol });

  leaderStats.lastSentSymbol = top.symbol;
  leaderStats.lastSentTs = runOnce.lastSent.ts;
  leaderStats.lastOrderPrice = null;
  leaderStats.lastDecision = 'sent';
  sendEvent(ws, {
    message: 'trend signal sent',
    data: {
      symbol: top.symbol,
      change: top.change,
      usdtVol: top.usdtVol,
      score: top.score,
      mom15: top.mom15,
      mom60: top.mom60,
      atrPct: top.atrPct,
      spreadPct: top.spreadPct,
      trendEfficiency: top.trendEfficiency ?? null,
      alignedClosesRatio: top.alignedClosesRatio ?? null,
      side: directionalSide,
      orderType,
      rsi: top.rsi ?? null,
      volSurge: top.volSurge ?? null
    }
  });
  sendStatus(ws);
}

let hb;
let loopTimer;
let reconnectAttempts = 0;

process.on('uncaughtException', (err) => console.error('[trendLeader] uncaughtException:', err));
process.on('unhandledRejection', (reason) => console.error('[trendLeader] unhandledRejection:', reason));

function connect() {
  const ws = new WebSocket(wsUrl);

  ws.on('open', () => {
    reconnectAttempts = 0;
    console.log('[trendLeader] connected', wsUrl);
    ws.send(JSON.stringify({ type: 'auth', role: 'leader', token: leaderToken, id: leaderId }));

    const loop = async () => {
      try {
        await runOnce(ws);
      } catch (e) {
        console.error('[trendLeader] error', e);
        leaderStats.lastDecision = 'error';
        sendEvent(ws, { level: 'error', message: 'trendLeader error', data: { error: String(e?.message ?? e) } });
        sendStatus(ws);
      }
    };

    loop();
    if (loopTimer) clearInterval(loopTimer);
    loopTimer = setInterval(loop, intervalMs);
    sendEvent(ws, { message: 'trend leader started', data: { leaderId, productType } });
    sendStatus(ws);
    if (!hb) hb = setInterval(() => sendStatus(ws), 2000);
  });

  ws.on('message', (m) => {
    let msg;
    try {
      msg = JSON.parse(String(m));
    } catch {
      return;
    }
    if (msg.type === 'auth_ok') console.log('[trendLeader] authed');
    if (msg.type === 'auth_error') console.error('[trendLeader] auth_error', msg?.message ?? msg);
  });

  ws.on('error', (e) => console.error('[trendLeader] ws error', e));

  ws.on('close', () => {
    if (hb) { clearInterval(hb); hb = null; }
    if (loopTimer) { clearInterval(loopTimer); loopTimer = null; }
    const delay = Math.min(1000 * Math.pow(2, Math.min(reconnectAttempts, 5)), 30000);
    reconnectAttempts += 1;
    console.log(`[trendLeader] disconnected — reconnecting in ${delay / 1000}s (attempt #${reconnectAttempts})`);
    setTimeout(connect, delay);
  });
}

connect();

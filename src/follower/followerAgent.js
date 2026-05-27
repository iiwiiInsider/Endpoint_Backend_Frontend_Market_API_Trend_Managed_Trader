import WebSocket from 'ws';
import { getBoolEnv, getEnv, mustGetEnv } from '../lib/env.js';
import { BinanceRestClient } from '../binance/restClient.js';
import { BinanceUsdmFutures } from '../binance/usdmFutures.js';
import fs from 'fs';
import path from 'path';

const wsUrl = getEnv('SIGNAL_WS_URL', `ws://localhost:${getEnv('SIGNAL_PORT', '8787')}`);
const followerToken = mustGetEnv('FOLLOWER_TOKEN');

let dryRun = getBoolEnv('DRY_RUN', true);
let liveMode = getBoolEnv('LIVE_MODE', false);

const followerId = getEnv('FOLLOWER_ID', 'default');
const followerName = getEnv('FOLLOWER_NAME', followerId);

// Follower-side risk controls (simple defaults)
const sizeMultiplier = Number(getEnv('FOLLOWER_SIZE_MULT', '1'));
const maxAbsSize = Number(getEnv('FOLLOWER_MAX_SIZE', '999999'));
const usdtPerTrade = Number(getEnv('FOLLOWER_USDT_PER_TRADE', '0'));
const usdtPctPerTrade = Number(getEnv('FOLLOWER_USDT_PCT_PER_TRADE', '0'));
// Hard cap on USDT notional per trade — applies regardless of pct sizing.
// Prevents runaway position sizes as the account grows.
const maxUsdtPerTrade = Number(getEnv('FOLLOWER_MAX_USDT_PER_TRADE', '0'));

// Minimum order value guardrail for USDT-margined futures.
const minOrderNotionalUsdt = Number(getEnv('MIN_ORDER_NOTIONAL_USDT', '5'));
const autoBumpToMinNotional = getBoolEnv('AUTO_BUMP_TO_MIN_NOTIONAL', true);

const marketSlippageLimitPct = Number(getEnv('MARKET_SLIPPAGE_LIMIT_PCT', '0'));

// Auto-pause when no funds (prevents repeated failures)
const pauseWhenNoFunds = getBoolEnv('PAUSE_WHEN_NO_FUNDS', true);
const minAvailableUsdtToTrade = Number(getEnv('MIN_AVAILABLE_USDT_TO_TRADE', '5'));
const fundsCheckIntervalMs = Number(getEnv('FUNDS_CHECK_INTERVAL_MS', '10000'));
const correlationCapEnabled = getBoolEnv('CORRELATION_CAP_ENABLED', true);
const correlationMaxPositionsPerGroup = Number(getEnv('CORRELATION_MAX_POSITIONS_PER_GROUP', '1'));
const correlationGroupPrefixesRaw = getEnv(
  'CORRELATION_GROUP_PREFIXES',
  'BTC:BTC,ETH:ETH,SOL:SOL,BNB:BNB,XRP:XRP,DOGE:MEME,SHIB:MEME,PEPE:MEME,WIF:MEME,BONK:MEME,FLOKI:MEME,1000PEPE:MEME,1000BONK:MEME'
);

// User manually opens positions; follower only manages exits.
const trailingEnabled = getBoolEnv('TRAILING_ENABLED', true);
const manageManualPositionsOnly = getBoolEnv('MANAGE_MANUAL_POSITIONS_ONLY', true);
const managerCloseCooldownMs = Number(getEnv('MANAGER_CLOSE_COOLDOWN_MS', '30000'));
const trailingProductType = getEnv('TRAILING_PRODUCT_TYPE', 'USDT-M');
const trailingMarginCoin = getEnv('TRAILING_MARGIN_COIN', 'USDT');
const trailingPollMs = Number(getEnv('TRAILING_POLL_MS', '5000'));
const trailingAtrGranularity = getEnv('TRAILING_ATR_GRANULARITY', '5m');
const trailingAtrPeriod = Number(getEnv('TRAILING_ATR_PERIOD', '14'));
const trailingCallbackAtrMult = Number(getEnv('TRAILING_CALLBACK_ATR_MULT', '1.2'));
const trailingCallbackMinPct = Number(getEnv('TRAILING_CALLBACK_MIN_PCT', '0.2'));
const trailingCallbackMaxPct = Number(getEnv('TRAILING_CALLBACK_MAX_PCT', '6'));
const trailingHardSlAtrMult = Number(getEnv('TRAILING_HARD_SL_ATR_MULT', '2.5'));
const trailingProtectProfitEnabled = getBoolEnv('TRAILING_PROTECT_PROFIT_ENABLED', true);
const trailingProtectProfitAfterAtr = Number(getEnv('TRAILING_PROTECT_PROFIT_AFTER_ATR', '1.2'));
const trailingProtectProfitLockPct = Number(getEnv('TRAILING_PROTECT_PROFIT_LOCK_PCT', '0.002'));
const trailingManageOnlySymbolsRaw = getEnv('TRAILING_SYMBOL_ALLOWLIST', '');
const trailingAllowlist = trailingManageOnlySymbolsRaw
  ? new Set(
      trailingManageOnlySymbolsRaw
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
    )
  : null;

const positionMaxLossPct = Number(getEnv('POSITION_MAX_LOSS_PCT', '0'));
const positionMaxLossUsdt = Number(getEnv('POSITION_MAX_LOSS_USDT', '0'));
const scaleOutEnabled = getBoolEnv('SCALE_OUT_ENABLED', false);
const scaleOutTargetsPctRaw = getEnv('SCALE_OUT_PROFIT_TARGETS_PCT', '0.75,1.5,2.5');
const scaleOutSizeRatiosRaw = getEnv('SCALE_OUT_SIZE_RATIOS', '0.25,0.25,0.25');
const timeExitEnabled = getBoolEnv('TIME_EXIT_ENABLED', false);
const timeExitSeconds = Number(getEnv('TIME_EXIT_SECONDS', '0'));
const timeExitMinProfitPct = Number(getEnv('TIME_EXIT_MIN_PROFIT_PCT', '0'));
const portfolioMaxOpenNotionalUsdt = Number(getEnv('PORTFOLIO_MAX_OPEN_NOTIONAL_USDT', '0'));
const portfolioMaxOpenPositions = Number(getEnv('PORTFOLIO_MAX_OPEN_POSITIONS', '0'));
const portfolioMaxGroupNotionalUsdt = Number(getEnv('PORTFOLIO_MAX_GROUP_NOTIONAL_USDT', '0'));
const pendingOrderAwareExposure = getBoolEnv('PENDING_ORDER_AWARE_EXPOSURE', true);
const breakevenEnabled = getBoolEnv('BREAKEVEN_ENABLED', true);
const breakevenAfterAtr = Number(getEnv('BREAKEVEN_AFTER_ATR', '1.0'));
const profitLockEnabled = getBoolEnv('PROFIT_LOCK_ENABLED', true);
const profitLockAfterAtr = Number(getEnv('PROFIT_LOCK_AFTER_ATR', '2.0'));
const profitLockLockPct = Number(getEnv('PROFIT_LOCK_LOCK_PCT', '0.0025'));
const deteriorationCheckEnabled = getBoolEnv('DETERIORATION_CHECK_ENABLED', false);
const deteriorationMaxRetracePct = Number(getEnv('DETERIORATION_MAX_RETRACE_PCT', '0.5'));
const deteriorationMaxLossAccelUsdtPerMin = Number(getEnv('DETERIORATION_MAX_LOSS_ACCEL_USDT_PER_MIN', '0'));
const circuitBreakerEnabled = getBoolEnv('CIRCUIT_BREAKER_ENABLED', false);
const circuitBreakerDailyLossUsdt = Number(getEnv('CIRCUIT_BREAKER_DAILY_LOSS_USDT', '0'));
const circuitBreakerMaxDrawdownPct = Number(getEnv('CIRCUIT_BREAKER_MAX_DRAWDOWN_PCT', '0'));
const orphanDetectionEnabled = getBoolEnv('ORPHAN_DETECTION_ENABLED', true);
const orphanProtectionGraceMs = Number(getEnv('ORPHAN_PROTECTION_GRACE_MS', '120000'));

const apiKey = (getEnv('BINANCE_API_KEY', '') || '').trim();
const apiSecret = (getEnv('BINANCE_API_SECRET', '') || '').trim();
const baseUrl = getEnv('BINANCE_BASE_URL', 'https://fapi.binance.com');
const positionMode = getEnv('BINANCE_POSITION_MODE', 'ONE_WAY');

const hasApiKeys = Boolean(apiKey && apiSecret);

if (!dryRun && !liveMode) {
  console.warn('[follower] LIVE_MODE=false while DRY_RUN=false; forcing DRY_RUN=true');
  dryRun = true;
}

if (!dryRun && liveMode && !hasApiKeys) {
  console.warn('[follower] live requested but API keys missing; forcing DRY_RUN=true until keys are added');
  dryRun = true;
  liveMode = false;
}

const rest = new BinanceRestClient({ apiKey, apiSecret, baseUrl });
const futures = new BinanceUsdmFutures(rest, { positionMode });

const followerStats = {
  dryRun,
  liveMode,
  followerId,
  followerName,
  usdtPerTrade,
  usdtPctPerTrade,
  maxUsdtPerTrade,
  sizeMultiplier,
  maxAbsSize,
  lastSignalTs: null,
  lastSignalSymbol: null,
  lastSignalSide: null,
  lastSignalTradeSide: null,
  lastSignalOrderType: null,
  lastOrderTs: null,
  lastOrderStatus: null,
  lastOrderSymbol: null,
  lastOrderError: null,
  equityUsdt: null,
  availableUsdt: null,
  availableUsdtTs: null,
  tradingPaused: false,
  pauseReason: null,
  trailingEnabled,
  trailingProductType,
  trailingMarginCoin,
  trailingPollMs,
  trailingAtrGranularity,
  trailingAtrPeriod,
  trailingProtectProfitEnabled,
  trailingProtectProfitAfterAtr,
  trailingProtectProfitLockPct,
  correlationCapEnabled,
  correlationMaxPositionsPerGroup,
  lastCorrelationGroup: null,
  lastCorrelationSkipTs: null,
  lastCorrelationSkipReason: null,
  trailingManagedPositions: 0,
  trailingExecutionMode: 'exchange',
  trailingLastLoopTs: null,
  trailingLastError: null,
  openPositionsCount: 0,
  openPositionsTotalSize: 0,
  closedPositionsSession: 0,
  positions: [],
  positionsUpdatedTs: null,
  positionsLastPollTs: null,
  positionsLastPollError: null,
  pendingOrders: [],
  pendingEntryOrdersCount: 0,
  pendingEntryOrdersNotional: 0,
  openOrdersLastPollTs: null,
  openOrdersLastPollError: null,
  portfolioExposure: {
    openNotional: 0,
    pendingEntryNotional: 0,
    combinedNotional: 0,
    openPositions: 0,
    pendingEntries: 0,
    byGroup: []
  },
  riskControls: {
    positionMaxLossPct,
    positionMaxLossUsdt,
    scaleOutEnabled,
    timeExitEnabled,
    portfolioMaxOpenNotionalUsdt,
    portfolioMaxOpenPositions,
    portfolioMaxGroupNotionalUsdt,
    pendingOrderAwareExposure,
    breakevenEnabled,
    profitLockEnabled,
    deteriorationCheckEnabled,
    circuitBreakerEnabled,
    orphanDetectionEnabled
  },
  protectionSummary: {
    riskBudgetViolations: 0,
    orphanCount: 0,
    timeExitDue: 0,
    deteriorationCount: 0,
    scaleOutReady: 0,
    circuitBreakerActive: false,
    circuitBreakerReason: null,
    alerts: []
  },
  circuitBreaker: {
    active: false,
    reason: null,
    dailyStartEquity: null,
    dailyStartTs: null,
    peakEquity: null,
    dailyPnl: null,
    drawdownPct: null,
    lastUpdatedTs: null
  }
};

if (!hasApiKeys) {
  // Safety: prevent live calls when keys are missing.
  followerStats.dryRun = true;
  followerStats.liveMode = false;
  console.warn('[follower] API keys missing, forcing DRY_RUN=true and disabling live trading');
}

// Safety: if we're in live mode and auto-pause is enabled, start paused until we
// successfully fetch balances at least once.
if (!dryRun && pauseWhenNoFunds) {
  followerStats.tradingPaused = true;
  followerStats.pauseReason = 'checking_funds';
}

function setPause(paused, reason) {
  const nextPaused = Boolean(paused);
  const nextReason = nextPaused ? String(reason || 'paused') : null;
  const changed = nextPaused !== followerStats.tradingPaused || nextReason !== followerStats.pauseReason;

  followerStats.tradingPaused = nextPaused;
  followerStats.pauseReason = nextReason;
  return changed;
}

function parseCorrelationPrefixGroups(raw) {
  return String(raw || '')
    .split(',')
    .map((part) => part.trim())
    .filter(Boolean)
    .map((part) => {
      const [prefix, group] = part.split(':').map((x) => String(x || '').trim().toUpperCase());
      if (!prefix) return null;
      return { prefix, group: group || prefix };
    })
    .filter(Boolean)
    .sort((a, b) => b.prefix.length - a.prefix.length);
}

const correlationPrefixGroups = parseCorrelationPrefixGroups(correlationGroupPrefixesRaw);

function normalizeSymbolRoot(symbol) {
  let root = String(symbol || '').toUpperCase();
  if (!root) return '';

  root = root.replace(/_UMCBL$|_DMCBL$|_CMCBL$/g, '');
  root = root.replace(/PERP$/g, '');
  root = root.replace(/USDT$|USDC$|BUSD$|USD$/g, '');
  return root;
}

function getCorrelationGroupForSymbol(symbol) {
  const root = normalizeSymbolRoot(symbol);
  if (!root) return '';

  for (const entry of correlationPrefixGroups) {
    if (root.startsWith(entry.prefix)) return entry.group;
  }

  return root;
}

function hasOpenPositionForSymbol(symbol) {
  const target = String(symbol || '').toUpperCase();
  return (followerStats.positions || []).some(
    (p) => String(p?.symbol || '').toUpperCase() === target && Number(p?.size || 0) > 0
  );
}

function countOpenPositionsForGroup(group) {
  let count = 0;
  for (const p of followerStats.positions || []) {
    if (Number(p?.size || 0) <= 0) continue;
    const g = getCorrelationGroupForSymbol(p?.symbol);
    if (g && g === group) count += 1;
  }
  return count;
}

function clampSize(size) {
  const s = Number(size) * sizeMultiplier;
  if (!Number.isFinite(s) || s <= 0) return null;
  return Math.min(Math.abs(s), maxAbsSize);
}

function safeNum(x) {
  const n = Number(x);
  return Number.isFinite(n) ? n : null;
}

function pickUsdtEquity(row) {
  return safeNum(row?.accountEquity) ?? safeNum(row?.usdtEquity) ?? safeNum(row?.equity);
}

function pickUsdtAvailable(row) {
  return (
    safeNum(row?.available) ??
    safeNum(row?.availableBalance) ??
    safeNum(row?.availableMargin) ??
    safeNum(row?.crossMaxAvailable) ??
    safeNum(row?.maxWithdrawAmount)
  );
}

async function getAvailableUsdtNow() {
  const accounts = await futures.getAccounts({ productType: trailingProductType });
  const rows = Array.isArray(accounts?.data) ? accounts.data : [];
  const usdtRow = rows.find((r) => String(r?.marginCoin).toUpperCase() === 'USDT');
  if (!usdtRow) return null;

  const equity = pickUsdtEquity(usdtRow);
  const available = pickUsdtAvailable(usdtRow);
  if (equity === null || available === null) return null;

  followerStats.equityUsdt = equity;
  followerStats.availableUsdt = available;
  followerStats.availableUsdtTs = Date.now();
  return available;
}

let contractsCache = { ts: 0, bySymbol: new Map() };
const contractsCacheTtlMs = Number(getEnv('CONTRACTS_CACHE_TTL_MS', '1800000')); // 30 min
const contractsMissRefreshThrottleMs = 15000;
let contractsLastMissRefreshTs = 0;

async function refreshContractsCache(productType, now) {
  const res = await futures.getContracts({ productType });
  const rows = Array.isArray(res?.data) ? res.data : [];
  const map = new Map();
  for (const r of rows) {
    const sym = r?.symbol;
    if (!sym) continue;
    map.set(String(sym), r);
  }
  contractsCache = { ts: now, bySymbol: map };
}

async function getContractMeta({ symbol, productType }) {
  const now = Date.now();
  if (!contractsCache.bySymbol.size || now - contractsCache.ts > contractsCacheTtlMs) {
    try {
      await refreshContractsCache(productType, now);
    } catch {
      // If this fails, continue without metadata.
    }
  }

  let meta = contractsCache.bySymbol.get(String(symbol)) ?? null;
  if (!meta && now - contractsLastMissRefreshTs > contractsMissRefreshThrottleMs) {
    contractsLastMissRefreshTs = now;
    try {
      await refreshContractsCache(productType, now);
      meta = contractsCache.bySymbol.get(String(symbol)) ?? null;
    } catch {
      // best effort only
    }
  }

  return meta;
}

async function getContractMetaStrict({ symbol, productType }) {
  const cached = await getContractMeta({ symbol, productType });
  if (cached) return cached;
  // Force refresh once (do not swallow errors here; caller will handle)
  const res = await futures.getContracts({ productType });
  const rows = Array.isArray(res?.data) ? res.data : [];
  for (const r of rows) {
    const sym = r?.symbol;
    if (!sym) continue;
    contractsCache.bySymbol.set(String(sym), r);
  }
  contractsCache.ts = Date.now();
  return contractsCache.bySymbol.get(String(symbol)) ?? null;
}

function decimalsFromStep(step) {
  const raw = String(step ?? '').trim();
  if (!raw) return null;
  if (!raw.includes('.')) return 0;
  return raw.replace(/0+$/, '').split('.')[1]?.length ?? 0;
}

function roundToPlacesUp(value, places) {
  const p = Number(places);
  if (!Number.isFinite(p) || p < 0) return value;
  const factor = 10 ** p;
  return Math.ceil(value * factor) / factor;
}

function roundToPlacesDown(value, places) {
  const p = Number(places);
  if (!Number.isFinite(p) || p < 0) return value;
  const factor = 10 ** p;
  return Math.floor(value * factor) / factor;
}

function roundToStep(value, step, rounding = 'nearest') {
  const n = Number(value);
  const s = Number(step);
  if (!Number.isFinite(n) || !Number.isFinite(s) || s <= 0) return value;
  const unitsRaw = n / s;
  let units;
  if (rounding === 'up') units = Math.ceil(unitsRaw - 1e-12);
  else if (rounding === 'down') units = Math.floor(unitsRaw + 1e-12);
  else units = Math.round(unitsRaw);
  const places = decimalsFromStep(s);
  const rounded = units * s;
  return places !== null ? Number(rounded.toFixed(places)) : rounded;
}

function formatDecimalPlaces(value, places) {
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  const p = Number(places);
  if (!Number.isFinite(p) || p < 0) return String(n);
  return n.toFixed(p).replace(/\.0+$/, '').replace(/(\.\d*?)0+$/, '$1');
}

function formatValueForContract({ value, contractMeta, kind }) {
  const n = Number(value);
  if (!Number.isFinite(n)) return null;

  const isPrice = kind === 'price';
  const step = safeNum(isPrice ? contractMeta?.tickSize : contractMeta?.stepSize);
  const places = isPrice
    ? safeNum(contractMeta?.pricePlace) ?? safeNum(contractMeta?.priceScale)
    : safeNum(contractMeta?.volumePlace) ?? safeNum(contractMeta?.sizePlace);

  if (Number.isFinite(step) && step > 0) {
    const stepPlaces = decimalsFromStep(step);
    return formatDecimalPlaces(n, stepPlaces ?? places);
  }

  return places !== null ? formatDecimalPlaces(n, places) : String(n);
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

function normalizeTrailingCallbackRate(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) return null;
  return Number(clamp(n, 0.1, 10).toFixed(2));
}

function parsePositiveNumberList(raw) {
  return String(raw || '')
    .split(',')
    .map((part) => Number(part.trim()))
    .filter((value) => Number.isFinite(value) && value > 0);
}

function getContractSizeMultiplier(contractMeta) {
  const multiplier = safeNum(contractMeta?.sizeMultiplier);
  return Number.isFinite(multiplier) && multiplier > 0 ? multiplier : 1;
}

function estimateNotionalUsdt({ size, price, contractMeta }) {
  const qty = Number(size);
  const px = Number(price);
  if (!Number.isFinite(qty) || qty <= 0 || !Number.isFinite(px) || px <= 0) return null;
  return qty * px * getContractSizeMultiplier(contractMeta);
}

function calcProfitPct({ entryPrice, markPrice, holdSide }) {
  const entry = Number(entryPrice);
  const mark = Number(markPrice);
  if (!Number.isFinite(entry) || entry <= 0 || !Number.isFinite(mark) || mark <= 0) return null;
  if (String(holdSide || '').toLowerCase() === 'short') return ((entry - mark) / entry) * 100;
  return ((mark - entry) / entry) * 100;
}

function makePositionKey(symbol, holdSide) {
  return orderKey({ productType: trailingProductType, symbol, holdSide });
}

function getScaleOutTargets() {
  const profitTargets = parsePositiveNumberList(scaleOutTargetsPctRaw);
  const sizeRatios = parsePositiveNumberList(scaleOutSizeRatiosRaw);
  if (!profitTargets.length) return [];

  return profitTargets.map((targetPct, index) => {
    const ratio = Number.isFinite(sizeRatios[index]) && sizeRatios[index] > 0
      ? sizeRatios[index]
      : Number.isFinite(sizeRatios[0]) && sizeRatios[0] > 0
        ? sizeRatios[0]
        : 1 / profitTargets.length;
    return {
      targetPct,
      ratio: Math.min(1, ratio)
    };
  });
}

function upsertTrackedOrderState(key, defaults = {}) {
  const existing = trailingState.orders[key] && typeof trailingState.orders[key] === 'object'
    ? trailingState.orders[key]
    : { key };
  const next = { ...defaults, ...existing, key };
  trailingState.orders[key] = next;
  return next;
}

function resetProtectionSummary() {
  followerStats.protectionSummary = {
    riskBudgetViolations: 0,
    orphanCount: 0,
    timeExitDue: 0,
    deteriorationCount: 0,
    scaleOutReady: 0,
    circuitBreakerActive: Boolean(followerStats.circuitBreaker?.active),
    circuitBreakerReason: followerStats.circuitBreaker?.reason ?? null,
    alerts: []
  };
}

function markProtectionPending(key, reason, retryAfterMs = orphanProtectionGraceMs) {
  const now = Date.now();
  const tracked = upsertTrackedOrderState(key, {
    openedAtTs: now,
    scaleOut: { executed: [] },
    stage: 'initial'
  });

  tracked.protectionPendingReason = String(reason || 'pending');
  tracked.protectionPendingUntilTs = now + Math.max(10000, Number.isFinite(retryAfterMs) ? retryAfterMs : orphanProtectionGraceMs);
  trailingState.orders[key] = tracked;
  saveTrailingState(trailingState);
  return tracked;
}

function clearProtectionPending(tracked) {
  if (!tracked || typeof tracked !== 'object') return;
  delete tracked.protectionPendingReason;
  delete tracked.protectionPendingUntilTs;
}

const scaleOutTargets = getScaleOutTargets();

function buildCompactClientOid(prefix, symbol, holdSide) {
  const clean = (value, maxLen) => String(value ?? '')
    .toLowerCase()
    .replace(/[^a-z0-9_-]/g, '')
    .slice(0, maxLen);

  const prefixPart = clean(prefix, 3) || 'ord';
  const followerPart = clean(followerId, 6) || 'f';
  const symbolPart = clean(symbol, 10) || 'sym';
  const sidePart = String(holdSide || '').toLowerCase() === 'short' ? 's' : 'l';
  const tsPart = Date.now().toString(36);
  return `${prefixPart}_${followerPart}_${symbolPart}_${sidePart}_${tsPart}`.slice(0, 36);
}

function parseCandleRow(row) {
  // Expected: [ts, open, high, low, close, ...]
  if (!Array.isArray(row) || row.length < 5) return null;
  const high = Number(row[2]);
  const low = Number(row[3]);
  const close = Number(row[4]);
  if (![high, low, close].every((v) => Number.isFinite(v))) return null;
  return { high, low, close };
}

let candlesCache = new Map();
function candlesCacheKey({ symbol, productType, granularity, period }) {
  return `${productType}:${symbol}:${granularity}:${period}`;
}

async function getAtr({ symbol, productType, granularity, period }) {
  const key = candlesCacheKey({ symbol, productType, granularity, period });
  const now = Date.now();
  const cached = candlesCache.get(key);
  if (cached && now - cached.ts < 15000) return cached.atr;

  // Grab enough candles to compute ATR(period)
  const limit = Math.max(30, Number(period) + 2);
  const res = await futures.getCandles({ symbol, productType, granularity, limit });
  const rows = Array.isArray(res?.data) ? res.data : [];
  const candles = rows
    .map(parseCandleRow)
    .filter(Boolean)
    // API can return newest-first; compute in chronological order.
    .reverse();

  const p = Number(period);
  if (!Number.isFinite(p) || p < 2 || candles.length < p + 1) {
    candlesCache.set(key, { ts: now, atr: null });
    return null;
  }

  /** @type {number[]} */
  const trs = [];
  for (let i = 1; i < candles.length; i++) {
    const prevClose = candles[i - 1].close;
    const { high, low } = candles[i];
    const tr = Math.max(high - low, Math.abs(high - prevClose), Math.abs(low - prevClose));
    if (Number.isFinite(tr)) trs.push(tr);
  }

  if (trs.length < p) {
    candlesCache.set(key, { ts: now, atr: null });
    return null;
  }

  const recent = trs.slice(-p);
  const atr = recent.reduce((a, b) => a + b, 0) / recent.length;
  candlesCache.set(key, { ts: now, atr });
  return atr;
}

function pickHoldSide(pos) {
  const hs = String(pos?.holdSide ?? pos?.positionSide ?? pos?.posSide ?? '').toLowerCase();
  if (hs === 'long' || hs === 'short') return hs;
  if (hs === 'buy') return 'long';
  if (hs === 'sell') return 'short';
  const positionAmt = safeNum(pos?.positionAmt);
  if (Number.isFinite(positionAmt) && positionAmt > 0) return 'long';
  if (Number.isFinite(positionAmt) && positionAmt < 0) return 'short';
  return null;
}

function pickPosSize(pos) {
  return (
    safeNum(pos?.available) ??
    safeNum(pos?.availableSize) ??
    safeNum(pos?.total) ??
    safeNum(pos?.totalSize) ??
    safeNum(pos?.openSize) ??
    safeNum(pos?.positionSize) ??
    Math.abs(safeNum(pos?.positionAmt) ?? NaN)
  );
}

function pickEntryPrice(pos) {
  return (
    safeNum(pos?.openPriceAvg) ??
    safeNum(pos?.avgOpenPrice) ??
    safeNum(pos?.averageOpenPrice) ??
    safeNum(pos?.openPrice) ??
    safeNum(pos?.entryPrice)
  );
}

function pickMarkPrice(pos) {
  return safeNum(pos?.markPrice) ?? safeNum(pos?.markPriceAvg) ?? safeNum(pos?.last) ?? safeNum(pos?.lastPrice);
}

function pickUpl(pos) {
  return safeNum(pos?.unrealizedPL) ?? safeNum(pos?.upl) ?? safeNum(pos?.unrealizedPnl) ?? safeNum(pos?.unRealizedProfit);
}

function approxEqual(a, b, epsPct = 0.2) {
  const x = Number(a);
  const y = Number(b);
  if (!Number.isFinite(x) || !Number.isFinite(y) || x === 0) return false;
  return Math.abs(x - y) / Math.abs(x) <= epsPct / 100;
}

const trailingStatePath = path.resolve('.data', `trailing_state_${followerId}.json`);
function loadTrailingState() {
  try {
    if (!fs.existsSync(trailingStatePath)) return { orders: {} };
    return JSON.parse(fs.readFileSync(trailingStatePath, 'utf8'));
  } catch {
    return { orders: {} };
  }
}

function saveTrailingState(state) {
  try {
    fs.mkdirSync(path.dirname(trailingStatePath), { recursive: true });
    fs.writeFileSync(trailingStatePath, JSON.stringify(state, null, 2));
  } catch {
    // ignore
  }
}

let trailingState = loadTrailingState();
let pendingEntryOrders = [];

function orderKey({ productType, symbol, holdSide }) {
  return `${productType}:${symbol}:${holdSide}`;
}

function buildPortfolioExposureSummary() {
  const byGroup = new Map();
  let openNotional = 0;
  let pendingNotional = 0;

  for (const pos of followerStats.positions || []) {
    const notional = Number(pos?.notionalUsdt);
    if (Number.isFinite(notional) && notional > 0) {
      openNotional += notional;
      const group = getCorrelationGroupForSymbol(pos?.symbol);
      byGroup.set(group, (byGroup.get(group) ?? 0) + notional);
    }
  }

  for (const order of pendingEntryOrders) {
    const notional = Number(order?.notionalUsdt);
    if (Number.isFinite(notional) && notional > 0) {
      pendingNotional += notional;
      const group = getCorrelationGroupForSymbol(order?.symbol);
      byGroup.set(group, (byGroup.get(group) ?? 0) + notional);
    }
  }

  return {
    openNotional,
    pendingEntryNotional: pendingNotional,
    combinedNotional: openNotional + pendingNotional,
    openPositions: followerStats.positions.length,
    pendingEntries: pendingEntryOrders.length,
    byGroup: Array.from(byGroup.entries())
      .map(([group, notional]) => ({ group, notionalUsdt: notional }))
      .sort((a, b) => b.notionalUsdt - a.notionalUsdt)
  };
}

function syncPortfolioExposure() {
  followerStats.pendingOrders = pendingEntryOrders;
  followerStats.pendingEntryOrdersCount = pendingEntryOrders.length;
  followerStats.pendingEntryOrdersNotional = pendingEntryOrders.reduce((sum, row) => {
    const notional = Number(row?.notionalUsdt);
    return sum + (Number.isFinite(notional) ? notional : 0);
  }, 0);
  followerStats.portfolioExposure = buildPortfolioExposureSummary();
}

function pushProtectionAlert(kind, payload) {
  const alerts = Array.isArray(followerStats.protectionSummary?.alerts)
    ? followerStats.protectionSummary.alerts
    : [];
  alerts.push({ kind, ...payload });
  if (alerts.length > 24) alerts.splice(0, alerts.length - 24);
  followerStats.protectionSummary.alerts = alerts;
}

// --- Position reconciliation (for dashboard correctness) ---
const positionsPollMs = Number(getEnv('POSITIONS_POLL_MS', '10000'));
let lastPositionsMap = new Map();
let positionsWarm = false;

function posKeyFromRow(p) {
  const symbol = String(p?.symbol ?? '');
  const holdSide = pickHoldSide(p) ?? String(p?.holdSide ?? '').toLowerCase();
  return `${symbol}:${holdSide}`;
}

function updatePositionStatsFromRows(rows) {
  resetProtectionSummary();
  const open = (rows ?? [])
    .filter((p) => p && String(p?.symbol || '').length)
    .filter((p) => {
      const s = pickPosSize(p);
      return Number.isFinite(s) && s > 0;
    });

  const nextMap = new Map();
  let totalSize = 0;
  const positions = [];
  let stateChanged = false;
  for (const p of open) {
    const key = posKeyFromRow(p);
    const symbol = String(p?.symbol ?? '');
    const holdSide = pickHoldSide(p) ?? String(p?.holdSide ?? '');
    const sz = pickPosSize(p) ?? 0;
    const entryPrice = pickEntryPrice(p);
    const markPrice = pickMarkPrice(p);
    const unrealizedPnl = pickUpl(p);
    const now = Date.now();
    const tracked = upsertTrackedOrderState(makePositionKey(symbol, holdSide), {
      openedAtTs: now,
      peakPrice: markPrice,
      troughPrice: markPrice,
      maxProfitPct: null,
      minProfitPct: null,
      scaleOut: { executed: [] },
      stage: 'initial'
    });

    if (!Number.isFinite(Number(tracked.openedAtTs))) {
      tracked.openedAtTs = now;
      stateChanged = true;
    }

    if (Number.isFinite(markPrice) && markPrice > 0) {
      const peakPrice = Number(tracked.peakPrice);
      const troughPrice = Number(tracked.troughPrice);
      const nextPeak = Number.isFinite(peakPrice) && peakPrice > 0 ? Math.max(peakPrice, markPrice) : markPrice;
      const nextTrough = Number.isFinite(troughPrice) && troughPrice > 0 ? Math.min(troughPrice, markPrice) : markPrice;
      if (nextPeak !== peakPrice || nextTrough !== troughPrice) stateChanged = true;
      tracked.peakPrice = nextPeak;
      tracked.troughPrice = nextTrough;
    }

    const profitPct = calcProfitPct({ entryPrice, markPrice, holdSide });
    if (Number.isFinite(profitPct)) {
      const prevMaxProfitPct = Number(tracked.maxProfitPct);
      const prevMinProfitPct = Number(tracked.minProfitPct);
      tracked.maxProfitPct = Number.isFinite(prevMaxProfitPct) ? Math.max(prevMaxProfitPct, profitPct) : profitPct;
      tracked.minProfitPct = Number.isFinite(prevMinProfitPct) ? Math.min(prevMinProfitPct, profitPct) : profitPct;
      tracked.lastProfitPct = profitPct;
      tracked.lastSeenTs = now;
    }

    const ageMs = Math.max(0, now - Number(tracked.openedAtTs || now));
    const notionalUsdt = Number.isFinite(markPrice) && Number.isFinite(sz) ? Math.abs(markPrice * sz) : null;
    const stopTrigger = Number(tracked?.sl?.triggerPrice ?? tracked?.local?.sl?.triggerPrice);
    const riskBudgetCandidates = [];
    if (Number.isFinite(positionMaxLossUsdt) && positionMaxLossUsdt > 0) riskBudgetCandidates.push(positionMaxLossUsdt);
    const equity = Number(followerStats.equityUsdt);
    const riskPct = normalizePct(positionMaxLossPct);
    if (Number.isFinite(equity) && equity > 0 && riskPct > 0) riskBudgetCandidates.push(equity * riskPct);
    const maxRiskUsdt = riskBudgetCandidates.length ? Math.min(...riskBudgetCandidates) : null;
    const currentRiskUsdt = Number.isFinite(stopTrigger) && Number.isFinite(entryPrice)
      ? Math.abs(entryPrice - stopTrigger) * sz
      : null;
    const riskViolation = Number.isFinite(maxRiskUsdt) && Number.isFinite(currentRiskUsdt) && currentRiskUsdt > maxRiskUsdt * 1.01;

    let retracePct = null;
    if (Number.isFinite(markPrice) && markPrice > 0) {
      if (holdSide === 'long') {
        const peakPrice = Number(tracked.peakPrice);
        if (Number.isFinite(peakPrice) && peakPrice > 0) retracePct = ((peakPrice - markPrice) / peakPrice) * 100;
      } else {
        const troughPrice = Number(tracked.troughPrice);
        if (Number.isFinite(troughPrice) && troughPrice > 0) retracePct = ((markPrice - troughPrice) / troughPrice) * 100;
      }
    }

    let lossAccelUsdtPerMin = null;
    if (Number.isFinite(unrealizedPnl)) {
      const prevPnl = Number(tracked.lastObservedPnlUsdt);
      const prevTs = Number(tracked.lastObservedPnlTs);
      if (Number.isFinite(prevPnl) && Number.isFinite(prevTs) && now > prevTs) {
        const deltaMin = (now - prevTs) / 60000;
        if (deltaMin > 0) lossAccelUsdtPerMin = (prevPnl - unrealizedPnl) / deltaMin;
      }
      tracked.lastObservedPnlUsdt = unrealizedPnl;
      tracked.lastObservedPnlTs = now;
    }

    const scaleOutExecuted = Array.isArray(tracked?.scaleOut?.executed) ? tracked.scaleOut.executed : [];
    const scaleOutNext = scaleOutTargets.find((target) => !scaleOutExecuted.some((done) => Number(done?.targetPct) === Number(target.targetPct))) ?? null;
    const scaleOutReady = Boolean(scaleOutEnabled && scaleOutNext && Number.isFinite(profitPct) && profitPct >= scaleOutNext.targetPct);
    const timeExitDue = Boolean(timeExitEnabled && Number.isFinite(timeExitSeconds) && timeExitSeconds > 0 && ageMs >= timeExitSeconds * 1000 && profitPct < timeExitMinProfitPct);
    const deteriorationTriggered = Boolean(
      deteriorationCheckEnabled &&
      ((Number.isFinite(retracePct) && retracePct >= deteriorationMaxRetracePct) ||
        (Number.isFinite(lossAccelUsdtPerMin) && Number.isFinite(deteriorationMaxLossAccelUsdtPerMin) && deteriorationMaxLossAccelUsdtPerMin > 0 && lossAccelUsdtPerMin >= deteriorationMaxLossAccelUsdtPerMin))
    );
    const protectionPendingUntilTs = Number(tracked?.protectionPendingUntilTs ?? 0);
    const protectionPending = protectionPendingUntilTs > now;
    const orphanReason = orphanDetectionEnabled && trailingEnabled && !tracked?.closing && !protectionPending
      ? (!tracked?.sl && !tracked?.local?.sl ? 'missing_stop' : (!tracked?.tp && !tracked?.local?.tp ? 'missing_take_profit' : null))
      : null;

    nextMap.set(key, sz);
    totalSize += Number(sz) || 0;

    positions.push({
      symbol,
      holdSide,
      size: Number(sz) || 0,
      entryPrice,
      markPrice,
      unrealizedPnl,
      marginCoin: String(p?.marginCoin ?? ''),
      updatedTs: now,
      ageMs,
      notionalUsdt,
      profitPct,
      stopPrice: Number.isFinite(stopTrigger) ? stopTrigger : null,
      currentRiskUsdt,
      maxRiskUsdt: Number.isFinite(maxRiskUsdt) ? maxRiskUsdt : null,
      riskViolation,
      stage: tracked?.stage ?? 'initial',
      trailingMode: tracked?.local?.mode === 'client' ? 'client' : followerStats.trailingExecutionMode,
      scaleOutReady,
      scaleOutCompleted: scaleOutExecuted.length,
      scaleOutTotal: scaleOutTargets.length,
      timeExitDue,
      deteriorationTriggered,
      retracePct,
      lossAccelUsdtPerMin,
      orphanReason,
      openedAtTs: Number(tracked.openedAtTs) || now
    });

    if (riskViolation) {
      followerStats.protectionSummary.riskBudgetViolations += 1;
      pushProtectionAlert('risk_budget', { symbol, holdSide, currentRiskUsdt, maxRiskUsdt });
    }
    if (orphanReason) {
      followerStats.protectionSummary.orphanCount += 1;
      pushProtectionAlert('orphan', { symbol, holdSide, orphanReason });
    }
    if (timeExitDue) {
      followerStats.protectionSummary.timeExitDue += 1;
      pushProtectionAlert('time_exit', { symbol, holdSide, ageMs, profitPct });
    }
    if (deteriorationTriggered) {
      followerStats.protectionSummary.deteriorationCount += 1;
      pushProtectionAlert('deterioration', { symbol, holdSide, retracePct, lossAccelUsdtPerMin });
    }
    if (scaleOutReady) followerStats.protectionSummary.scaleOutReady += 1;
  }

  if (positionsWarm) {
    let closedCount = 0;
    for (const [k, prevSize] of lastPositionsMap.entries()) {
      if (!nextMap.has(k) && Number(prevSize) > 0) {
        closedCount += 1;
        followerStats.closedPositionsSession += 1;
        sendEvent({ message: 'position closed', data: { key: k, prevSize } });
      }
    }
  }

  lastPositionsMap = nextMap;
  positionsWarm = true;
  followerStats.openPositionsCount = open.length;
  followerStats.openPositionsTotalSize = totalSize;
  followerStats.positions = positions;
  followerStats.positionsUpdatedTs = Date.now();
  syncPortfolioExposure();
  if (stateChanged) saveTrailingState(trailingState);
}

async function pollPositionsOnce() {
  if (dryRun || !hasApiKeys) return;
  if (apiAuthInvalid) return;
  if (ipWhitelistBackoffUntilTs && Date.now() < ipWhitelistBackoffUntilTs) return;
  try {
    const res = await futures.getAllPositions({ productType: trailingProductType, marginCoin: trailingMarginCoin });
    const rows = Array.isArray(res?.data) ? res.data : [];
    updatePositionStatsFromRows(rows);

    if (trailingEnabled && manageManualPositionsOnly) {
      const open = rows
        .filter((p) => p && String(p?.symbol || '').length)
        .filter((p) => {
          const s = pickPosSize(p);
          return Number.isFinite(s) && s > 0;
        });

      for (const p of open) {
        try {
          await ensureTrailingForPosition(p);
        } catch (e) {
          const symbol = String(p?.symbol ?? '');
          const holdSide = pickHoldSide(p) ?? 'unknown';
          const key = symbol && holdSide !== 'unknown' ? makePositionKey(symbol, holdSide) : null;
          if (key) markProtectionPending(key, `manage_failed:${prettyError(e)}`);
          sendEvent({ level: 'warn', message: 'position management retry scheduled', data: { symbol, holdSide, error: prettyError(e) } });
        }
      }
    }

    followerStats.positionsLastPollTs = Date.now();
    followerStats.positionsLastPollError = null;
    sendStatus();
  } catch (e) {
    if (isIpWhitelistError(e)) {
      setIpWhitelistBackoff(e);
      return;
    }
    if (isAuthCredentialsError(e)) {
      markApiAuthInvalid(e, 'positions_poll');
      return;
    }
    followerStats.positionsLastPollTs = Date.now();
    followerStats.positionsLastPollError = prettyError(e);
    sendStatus();
  }
}

function prettyError(err) {
  if (!err) return 'Unknown error';
  if (typeof err === 'string') return err;

  // Our REST client throws Error with `.response` set to exchange JSON.
  const resp = err?.response;
  if (resp && typeof resp === 'object') {
    const code = resp?.code;
    const msg = resp?.msg;
    const data = resp?.data;
    const trimmed = { code, msg, data };
    try {
      return JSON.stringify(trimmed);
    } catch {
      return String(msg ?? code ?? 'Exchange error');
    }
  }

  if (err instanceof Error) return String(err.message || err);
  try {
    return JSON.stringify(err);
  } catch {
    return String(err);
  }
}

function getBitgetErrorPayload(errOrResp) {
  if (!errOrResp || typeof errOrResp !== 'object') return null;
  if (errOrResp.response && typeof errOrResp.response === 'object') return errOrResp.response;

  const hasCode = Object.prototype.hasOwnProperty.call(errOrResp, 'code');
  const hasMsg = Object.prototype.hasOwnProperty.call(errOrResp, 'msg');
  const hasData = Object.prototype.hasOwnProperty.call(errOrResp, 'data');
  return hasCode || hasMsg || hasData ? errOrResp : null;
}

function isNoFundsError(errOrResp) {
  const payload = getBitgetErrorPayload(errOrResp);
  if (!payload) return false;

  const code = String(payload?.code ?? '');
  if (code === '40762' || code === '-2019') return true;

  const msg = String(payload?.msg ?? '').toLowerCase();
  let dataText = '';
  try {
    dataText = payload?.data === undefined ? '' : JSON.stringify(payload.data).toLowerCase();
  } catch {
    dataText = String(payload?.data ?? '').toLowerCase();
  }
  const text = `${msg} ${dataText}`;

  // Match common insufficient balance/margin phrasing from exchange APIs.
  return (
    text.includes('insufficient') ||
    text.includes('not enough') ||
    text.includes('insufficient margin') ||
    text.includes('insufficient balance') ||
    text.includes('exceeds the balance') ||
    text.includes('exceeds balance') ||
    text.includes('order amount exceeds') ||
    text.includes('available balance') ||
    text.includes('balance is not enough') ||
    text.includes('margin is not enough')
  );
}

function isRateLimitError(errOrResp) {
  const payload = getBitgetErrorPayload(errOrResp);
  const code = String(payload?.code ?? '').toLowerCase();
  const msg = String(payload?.msg ?? '').toLowerCase();
  const emsg = String(errOrResp?.message ?? '').toLowerCase();

  return (
    code === '429' ||
    code === '-1003' ||
    msg.includes('too many requests') ||
    msg.includes('rate limit') ||
    emsg.includes('http 429') ||
    emsg.includes('too many requests') ||
    emsg.includes('rate limit')
  );
}

function isTransientNetworkError(errOrResp) {
  const msg = String(errOrResp?.message ?? errOrResp ?? '').toLowerCase();
  return (
    msg.includes('fetch failed') ||
    msg.includes('networkerror') ||
    msg.includes('network error') ||
    msg.includes('socket hang up') ||
    msg.includes('timed out') ||
    msg.includes('timeout') ||
    msg.includes('econnreset') ||
    msg.includes('econnrefused') ||
    msg.includes('etimedout') ||
    msg.includes('enotfound') ||
    msg.includes('eai_again') ||
    msg.includes('und_err')
  );
}

function isAuthCredentialsError(errOrResp) {
  const payload = getBitgetErrorPayload(errOrResp);
  const code = String(payload?.code ?? '').trim();
  const msg = String(payload?.msg ?? '').toLowerCase();
  const emsg = String(errOrResp?.message ?? '').toLowerCase();
  const combined = `${msg} ${emsg}`;

  return (
    code === '40012' ||
    code === '-2014' ||
    combined.includes('apikey/password is incorrect') ||
    combined.includes('api key') && combined.includes('incorrect') ||
    combined.includes('passphrase') && combined.includes('incorrect') ||
    combined.includes('invalid api') ||
    (code === '-2015' && !combined.includes('ip'))
  );
}

function isIpWhitelistError(errOrResp) {
  const payload = getBitgetErrorPayload(errOrResp);
  const code = String(payload?.code ?? '').trim();
  const msg = String(payload?.msg ?? '').toLowerCase();
  return code === '40018' || (code === '-2015' && (msg.includes('ip') || msg.includes('whitelist') || msg.includes('permissions')));
}

function setIpWhitelistBackoff(error) {
  const now = Date.now();
  const retryMs = 5 * 60 * 1000; // retry after 5 minutes automatically
  ipWhitelistBackoffUntilTs = now + retryMs;
  followerStats.trailingLastError = 'ip_not_whitelisted_backoff_5m';
  followerStats.lastOrderStatus = 'PAUSED_IP_WHITELIST';
  followerStats.lastOrderError = prettyError(error);
  setPause(true, 'ip_not_whitelisted');
  if (!ipWhitelistLastWarnTs || now - ipWhitelistLastWarnTs >= retryMs) {
    ipWhitelistLastWarnTs = now;
    const payload = getBitgetErrorPayload(error);
    const ip = String(payload?.msg ?? 'unknown');
    console.warn(`[follower] IP not allowed on API key (ip=${ip}) — will retry in 5m. Verify Binance API IP restrictions and futures permissions.`);
    sendEvent({
      level: 'warn',
      message: `API key IP or permission restriction detected — will retry in 5m. Verify Binance API IP rules and futures permissions for ${ip}.`,
      data: { ip, retryAt: ipWhitelistBackoffUntilTs }
    });
  }
  sendStatus();
}

function markApiAuthInvalid(error, source = 'unknown') {
  const now = Date.now();
  apiAuthInvalid = true;
  followerStats.lastOrderStatus = 'PAUSED_AUTH';
  followerStats.lastOrderError = prettyError(error);
  followerStats.trailingLastError = followerStats.lastOrderError;
  setPause(true, 'api_credentials_invalid');

  if (!apiAuthInvalidLastWarnTs || now - apiAuthInvalidLastWarnTs >= 60000) {
    apiAuthInvalidLastWarnTs = now;
    sendEvent({
      level: 'warn',
      message: 'trading paused (invalid API credentials)',
      data: {
        source,
        error: followerStats.lastOrderError
      }
    });
  }
  sendStatus();
}

function formatPriceForContract({ price, contractMeta, rounding }) {
  const p = Number(price);
  if (!Number.isFinite(p) || p <= 0) return null;
  const tickSize = safeNum(contractMeta?.tickSize);
  if (Number.isFinite(tickSize) && tickSize > 0) {
    return roundToStep(p, tickSize, rounding);
  }
  const place = safeNum(contractMeta?.pricePlace) ?? safeNum(contractMeta?.priceScale);
  if (place === null) return p;
  if (rounding === 'up') return roundToPlacesUp(p, place);
  if (rounding === 'down') return roundToPlacesDown(p, place);
  // nearest
  const factor = 10 ** place;
  return Math.round(p * factor) / factor;
}

function computeMinSize({ contractMeta, price }) {
  let minSize = 0;
  const stepSize = safeNum(contractMeta?.stepSize);
  const sizePlace = safeNum(contractMeta?.volumePlace) ?? safeNum(contractMeta?.sizePlace);
  const minTradeNum = safeNum(contractMeta?.minTradeNum) ?? safeNum(contractMeta?.minTradeSize);
  const minTradeUSDT = safeNum(contractMeta?.minTradeUSDT) ?? safeNum(contractMeta?.minOrderNotional);
  const sizeMultiplier = safeNum(contractMeta?.sizeMultiplier);

  if (Number.isFinite(minTradeNum) && minTradeNum > 0) minSize = Math.max(minSize, minTradeNum);

  const effectiveMinNotional =
    (Number.isFinite(minTradeUSDT) && minTradeUSDT > 0 ? minTradeUSDT : 0) ||
    (Number.isFinite(minOrderNotionalUsdt) && minOrderNotionalUsdt > 0 ? minOrderNotionalUsdt : 0);

  if (effectiveMinNotional > 0 && Number.isFinite(price) && price > 0) {
    const denom = sizeMultiplier && sizeMultiplier > 0 ? sizeMultiplier * price : price;
    const minByNotional = effectiveMinNotional / denom;
    if (Number.isFinite(minByNotional) && minByNotional > 0) minSize = Math.max(minSize, minByNotional);
  }

  if (Number.isFinite(stepSize) && stepSize > 0) minSize = roundToStep(minSize, stepSize, 'up');
  else if (sizePlace !== null) minSize = roundToPlacesUp(minSize, sizePlace);
  return minSize;
}

function shouldManageTrailingSymbol(symbol) {
  if (!symbol) return false;
  if (!trailingAllowlist) return true;
  return trailingAllowlist.has(String(symbol));
}

async function submitManagedClose({ symbol, holdSide, size, contractMeta, reason }) {
  const serializedSize = formatValueForContract({ value: size, contractMeta, kind: 'size' }) || String(size);
  if (!serializedSize || Number(serializedSize) <= 0) throw new Error('invalid_close_size');

  const clientOid = buildCompactClientOid('mcl', symbol, holdSide);
  const res = await futures.closePositionMarket({ symbol, holdSide, size: serializedSize, clientOid });
  followerStats.lastOrderTs = Date.now();
  followerStats.lastOrderStatus = String(res?.code || 'OK');
  followerStats.lastOrderSymbol = symbol;
  followerStats.lastOrderError = null;
  sendEvent({ message: 'managed close sent', data: { symbol, holdSide, size: serializedSize, reason, clientOid } });
  return clientOid;
}

async function ensureTrailingForPosition(pos) {
  if (!trailingEnabled || dryRun || !hasApiKeys) return;

  const symbol = String(pos?.symbol ?? '');
  if (!shouldManageTrailingSymbol(symbol)) return;

  const holdSide = pickHoldSide(pos);
  if (!holdSide) return;

  const size = pickPosSize(pos);
  const entry = pickEntryPrice(pos);
  const mark = pickMarkPrice(pos);
  if (!Number.isFinite(size) || size <= 0 || !Number.isFinite(entry) || entry <= 0 || !Number.isFinite(mark) || mark <= 0) return;

  const key = makePositionKey(symbol, holdSide);
  const now = Date.now();
  const tracked = upsertTrackedOrderState(key, {
    openedAtTs: now,
    peakPrice: mark,
    troughPrice: mark,
    scaleOut: { executed: [] },
    stage: 'initial'
  });

  const contractMeta = await getContractMetaStrict({ symbol, productType: trailingProductType });
  if (!contractMeta) return markProtectionPending(key, 'missing_contract_metadata');

  const atr = await getAtr({ symbol, productType: trailingProductType, granularity: trailingAtrGranularity, period: trailingAtrPeriod });
  const usedAtr = Number.isFinite(atr) && atr > 0 ? atr : mark * 0.0025;
  if (!Number.isFinite(usedAtr) || usedAtr <= 0) return markProtectionPending(key, 'missing_atr');

  const profitDist = holdSide === 'long' ? mark - entry : entry - mark;
  const profitAtrMult = usedAtr > 0 ? profitDist / usedAtr : 0;

  let stopPrice = holdSide === 'long'
    ? entry - usedAtr * trailingHardSlAtrMult
    : entry + usedAtr * trailingHardSlAtrMult;

  if (breakevenEnabled && Number.isFinite(profitAtrMult) && profitAtrMult >= breakevenAfterAtr) {
    stopPrice = holdSide === 'long' ? Math.max(stopPrice, entry) : Math.min(stopPrice, entry);
    tracked.stage = 'breakeven';
  }

  if (profitLockEnabled && Number.isFinite(profitAtrMult) && profitAtrMult >= profitLockAfterAtr) {
    const lockPct = normalizePct(profitLockLockPct);
    const lockPrice = holdSide === 'long' ? entry * (1 + lockPct) : entry * (1 - lockPct);
    stopPrice = holdSide === 'long' ? Math.max(stopPrice, lockPrice) : Math.min(stopPrice, lockPrice);
    tracked.stage = 'profit_lock';
  }

  if (Number.isFinite(profitAtrMult) && trailingProtectProfitEnabled && profitAtrMult >= trailingProtectProfitAfterAtr) {
    const lockPct = normalizePct(trailingProtectProfitLockPct);
    const lockPrice = holdSide === 'long' ? entry * (1 + lockPct) : entry * (1 - lockPct);
    stopPrice = holdSide === 'long' ? Math.max(stopPrice, lockPrice) : Math.min(stopPrice, lockPrice);
  }

  const callbackPct = clamp((usedAtr / mark) * 100 * trailingCallbackAtrMult, trailingCallbackMinPct, trailingCallbackMaxPct);
  const normalizedCallbackPct = normalizeTrailingCallbackRate(callbackPct);
  if (!normalizedCallbackPct) return markProtectionPending(key, 'invalid_callback');

  const trailingDistance = mark * (normalizedCallbackPct / 100);
  if (holdSide === 'long') {
    const peak = Number.isFinite(Number(tracked.peakPrice)) ? Math.max(Number(tracked.peakPrice), mark) : mark;
    tracked.peakPrice = peak;
    stopPrice = Math.max(stopPrice, peak - trailingDistance);
  } else {
    const trough = Number.isFinite(Number(tracked.troughPrice)) ? Math.min(Number(tracked.troughPrice), mark) : mark;
    tracked.troughPrice = trough;
    stopPrice = Math.min(stopPrice, trough + trailingDistance);
  }

  const prevStop = Number(tracked?.sl?.triggerPrice);
  if (Number.isFinite(prevStop) && prevStop > 0) {
    stopPrice = holdSide === 'long' ? Math.max(stopPrice, prevStop) : Math.min(stopPrice, prevStop);
  }

  const roundedStop = formatPriceForContract({
    price: stopPrice,
    contractMeta,
    rounding: holdSide === 'long' ? 'up' : 'down'
  });
  if (!Number.isFinite(roundedStop) || roundedStop <= 0) return markProtectionPending(key, 'invalid_stop');

  tracked.entryPrice = entry;
  tracked.lastMarkPrice = mark;
  tracked.lastProfitPct = calcProfitPct({ entryPrice: entry, markPrice: mark, holdSide });
  tracked.sl = { triggerPrice: roundedStop };
  tracked.tp = { callbackRatio: normalizedCallbackPct };
  clearProtectionPending(tracked);
  trailingState.orders[key] = tracked;
  saveTrailingState(trailingState);

  const recentClosingTs = Number(tracked?.closing?.ts);
  if (Number.isFinite(recentClosingTs) && now - recentClosingTs < Math.max(10000, managerCloseCooldownMs)) return;

  const hitStop = holdSide === 'long' ? mark <= roundedStop : mark >= roundedStop;
  if (!hitStop) return;

  const minSize = computeMinSize({ contractMeta, price: mark });
  const closeSize = Number.isFinite(minSize) && minSize > 0 ? Math.max(size, minSize) : size;
  const clientOid = await submitManagedClose({ symbol, holdSide, size: closeSize, contractMeta, reason: 'managed_trailing_stop' });
  tracked.closing = { reason: 'managed_trailing_stop', ts: now, clientOid };
  trailingState.orders[key] = tracked;
  saveTrailingState(trailingState);
}


// ws is reassigned on every reconnect; all send helpers read the module-level variable.
let ws = null;
let hb;
let fundsLoop;
let positionsLoop;
let wsReconnectAttempts = 0;
let apiAuthInvalid = false;
let apiAuthInvalidLastWarnTs = 0;
let ipWhitelistBackoffUntilTs = 0;
let ipWhitelistLastWarnTs = 0;

process.on('uncaughtException', (err) => console.error('[follower] uncaughtException:', err));
process.on('unhandledRejection', (reason) => console.error('[follower] unhandledRejection:', reason));

function sendStatus() {
  if (!ws || ws.readyState !== ws.OPEN) return;
  ws.send(JSON.stringify({ type: 'status', data: followerStats }));
}

function sendEvent({ level = 'info', message, data }) {
  if (!ws || ws.readyState !== ws.OPEN) return;
  ws.send(JSON.stringify({ type: 'event', level, message, data }));
}

function startOfUtcDay(ts) {
  const d = new Date(ts);
  d.setUTCHours(0, 0, 0, 0);
  return d.getTime();
}

function updateCircuitBreakerState(equity) {
  if (!circuitBreakerEnabled || !Number.isFinite(equity) || equity <= 0) return;

  const now = Date.now();
  const resetAtTs = startOfUtcDay(now);
  const circuit = followerStats.circuitBreaker && typeof followerStats.circuitBreaker === 'object'
    ? followerStats.circuitBreaker
    : {};

  if (!Number.isFinite(circuit.dailyStartTs) || circuit.dailyStartTs !== resetAtTs) {
    circuit.dailyStartTs = resetAtTs;
    circuit.dailyStartEquity = equity;
    circuit.peakEquity = equity;
    circuit.active = false;
    circuit.reason = null;
  }

  circuit.peakEquity = Number.isFinite(circuit.peakEquity) ? Math.max(circuit.peakEquity, equity) : equity;
  circuit.dailyPnl = equity - circuit.dailyStartEquity;
  circuit.drawdownPct = circuit.peakEquity > 0 ? ((circuit.peakEquity - equity) / circuit.peakEquity) * 100 : 0;
  circuit.lastUpdatedTs = now;

  let nextReason = null;
  if (Number.isFinite(circuitBreakerDailyLossUsdt) && circuitBreakerDailyLossUsdt > 0 && circuit.dailyPnl <= -Math.abs(circuitBreakerDailyLossUsdt)) {
    nextReason = 'daily_loss_limit';
  }
  if (!nextReason && Number.isFinite(circuitBreakerMaxDrawdownPct) && circuitBreakerMaxDrawdownPct > 0 && circuit.drawdownPct >= circuitBreakerMaxDrawdownPct) {
    nextReason = 'drawdown_limit';
  }

  const wasActive = Boolean(circuit.active);
  circuit.active = Boolean(nextReason);
  circuit.reason = nextReason;
  followerStats.circuitBreaker = circuit;

  if (circuit.active && (!wasActive || circuit.reason !== nextReason)) {
    setPause(true, `circuit_breaker:${nextReason}`);
    sendEvent({
      level: 'warn',
      message: 'circuit breaker active',
      data: {
        reason: nextReason,
        dailyPnl: circuit.dailyPnl,
        drawdownPct: circuit.drawdownPct,
        dailyStartEquity: circuit.dailyStartEquity,
        peakEquity: circuit.peakEquity
      }
    });
  } else if (!circuit.active && wasActive && String(followerStats.pauseReason || '').startsWith('circuit_breaker:')) {
    setPause(false, null);
    sendEvent({
      level: 'info',
      message: 'circuit breaker reset',
      data: {
        dailyPnl: circuit.dailyPnl,
        drawdownPct: circuit.drawdownPct,
        dailyStartEquity: circuit.dailyStartEquity,
        peakEquity: circuit.peakEquity
      }
    });
  }
}

async function refreshFunds() {
  if (dryRun) return;
  if (!pauseWhenNoFunds && !circuitBreakerEnabled) return;
  if (apiAuthInvalid) return;
  if (pauseWhenNoFunds && (!Number.isFinite(minAvailableUsdtToTrade) || minAvailableUsdtToTrade < 0) && !circuitBreakerEnabled) return;

  const accounts = await futures.getAccounts({ productType: trailingProductType });
  const rows = Array.isArray(accounts?.data) ? accounts.data : [];
  const usdtRow = rows.find((r) => String(r?.marginCoin).toUpperCase() === 'USDT');
  if (!usdtRow) return;

  const equity = pickUsdtEquity(usdtRow);
  const available = pickUsdtAvailable(usdtRow);
  if (equity === null || available === null) return;

  followerStats.equityUsdt = equity;
  followerStats.availableUsdt = available;
  followerStats.availableUsdtTs = Date.now();
  apiAuthInvalid = false;
  updateCircuitBreakerState(equity);

  const noFundsPause = pauseWhenNoFunds && available < minAvailableUsdtToTrade;
  const noFundsReason = `availableUsdt=${available} < min=${minAvailableUsdtToTrade}`;
  const circuitReason = followerStats.circuitBreaker?.active ? `circuit_breaker:${followerStats.circuitBreaker.reason}` : null;
  const shouldPause = Boolean(circuitReason || noFundsPause);
  const changed = setPause(shouldPause, circuitReason || (noFundsPause ? noFundsReason : null));
  if (pauseWhenNoFunds && !circuitReason && changed) {
    sendEvent({
      level: noFundsPause ? 'warn' : 'info',
      message: noFundsPause ? 'trading paused (no funds)' : 'trading resumed',
      data: noFundsPause
        ? { available, equity, minAvailableUsdtToTrade, hint: 'available is your free margin for new positions; equity is total account value' }
        : { available, equity }
    });
  }
  sendStatus();
}

function connect() {
  ws = new WebSocket(wsUrl);

ws.on('open', () => {
  wsReconnectAttempts = 0;
  console.log('[follower] connected', wsUrl);
  ws.send(JSON.stringify({ type: 'auth', role: 'follower', token: followerToken, id: followerId }));
});

ws.on('message', async (raw) => {
  let msg;
  try {
    msg = JSON.parse(String(raw));
  } catch {
    return;
  }

  if (msg.type === 'auth_ok') {
    console.log('[follower] authed');
    sendEvent({
      message: 'follower started',
      data: {
        followerId,
        dryRun,
        liveMode
      }
    });
    sendStatus();
    if (!hb) hb = setInterval(sendStatus, 2000);

    if (!dryRun && (pauseWhenNoFunds || circuitBreakerEnabled) && !fundsLoop) {
      // Don’t block startup; update shortly after auth.
      refreshFunds().catch((e) => {
        if (isIpWhitelistError(e)) { setIpWhitelistBackoff(e); return; }
        if (isAuthCredentialsError(e)) {
          markApiAuthInvalid(e, 'funds_check_startup');
          return;
        }
        sendEvent({ level: 'error', message: 'funds check failed', data: { error: String(e?.message ?? e) } });
      });
      fundsLoop = setInterval(() => {
        refreshFunds().catch((e) => {
          if (isIpWhitelistError(e)) { setIpWhitelistBackoff(e); return; }
          if (isAuthCredentialsError(e)) {
            markApiAuthInvalid(e, 'funds_check_interval');
            return;
          }
          sendEvent({ level: 'error', message: 'funds check failed', data: { error: String(e?.message ?? e) } });
        });
      }, fundsCheckIntervalMs);
    }

    if (!dryRun && !positionsLoop) {
      pollPositionsOnce().catch(() => {});
      positionsLoop = setInterval(() => {
        pollPositionsOnce().catch(() => {});
      }, positionsPollMs);
    }
    return;
  }

  if (msg.type === 'signal') {
    const signal = msg.data;
    followerStats.lastSignalTs = Date.now();
    followerStats.lastSignalSymbol = signal?.symbol ?? null;
    followerStats.lastSignalSide = signal?.side ?? null;
    followerStats.lastSignalTradeSide = signal?.tradeSide ?? null;
    followerStats.lastSignalOrderType = signal?.orderType ?? null;

    sendEvent({
      level: 'info',
      message: 'signal observed (manual-entry mode)',
      data: { symbol: signal?.symbol ?? null }
    });
    sendStatus();
    return;
  }
});

ws.on('close', () => {
  if (hb) { clearInterval(hb); hb = null; }
  if (fundsLoop) { clearInterval(fundsLoop); fundsLoop = null; }
  if (positionsLoop) { clearInterval(positionsLoop); positionsLoop = null; }
  // Reset pause state so fresh funds check runs immediately after reconnect
  if (pauseWhenNoFunds && !dryRun) {
    followerStats.tradingPaused = true;
    followerStats.pauseReason = 'checking_funds';
  }
  const delay = Math.min(1000 * Math.pow(2, Math.min(wsReconnectAttempts, 5)), 30000);
  wsReconnectAttempts += 1;
  console.log(`[follower] disconnected — reconnecting in ${delay / 1000}s (attempt #${wsReconnectAttempts})`);
  setTimeout(connect, delay);
});
ws.on('error', (e) => console.error('[follower] ws error', e));

} // end connect()

connect();

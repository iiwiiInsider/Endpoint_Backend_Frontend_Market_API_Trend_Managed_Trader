import { getEnv, getBoolEnv } from '../lib/env.js';
import { BinanceRestClient } from '../binance/restClient.js';
import { BinanceUsdmFutures } from '../binance/usdmFutures.js';

const dryRun = getBoolEnv('DRY_RUN', true);
if (dryRun) {
  console.error('Set DRY_RUN=false and provide Binance API keys to query equity.');
  process.exit(1);
}

const apiKey = (getEnv('BINANCE_API_KEY', '') || '').trim();
const apiSecret = (getEnv('BINANCE_API_SECRET', '') || '').trim();
const baseUrl = getEnv('BINANCE_BASE_URL', 'https://fapi.binance.com');

if (!apiKey || !apiSecret) {
  console.error('Missing BINANCE_API_KEY / BINANCE_API_SECRET');
  process.exit(1);
}

const productType = getEnv('TREND_PRODUCT_TYPE', 'USDT-M');

const rest = new BinanceRestClient({ apiKey, apiSecret, baseUrl });
const futures = new BinanceUsdmFutures(rest, { positionMode: getEnv('BINANCE_POSITION_MODE', 'ONE_WAY') });

const res = await futures.getAccounts({ productType });
console.log(JSON.stringify(res, null, 2));

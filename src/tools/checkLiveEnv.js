import { getEnv, getBoolEnv } from '../lib/env.js';

const dryRun = getBoolEnv('DRY_RUN', true);
const liveMode = getBoolEnv('LIVE_MODE', false);

const apiKeySet = (getEnv('BINANCE_API_KEY', '') || '').trim().length > 0;
const apiSecretSet = (getEnv('BINANCE_API_SECRET', '') || '').trim().length > 0;

console.log(
  JSON.stringify(
    {
      DRY_RUN: dryRun,
      LIVE_MODE: liveMode,
      BINANCE_API_KEY_SET: apiKeySet,
      BINANCE_API_SECRET_SET: apiSecretSet
    },
    null,
    2
  )
);

if (!dryRun) {
  if (!liveMode) {
    console.error('LIVE blocked: set LIVE_MODE=true');
    process.exit(2);
  }
  if (!apiKeySet || !apiSecretSet) {
    console.error('LIVE blocked: missing Binance API key/secret');
    process.exit(2);
  }
}
